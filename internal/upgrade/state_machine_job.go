// ============================================================
// state_machine_job.go: driver Job 모드 상태 핸들러 (Mode=job)
// 상세: state_machine.go 의 handleUpgrading/handleValidating/handleRollback 의 Mode=job 대체
//       경로다. DS patch 를 install Job 생성/재생성으로, Pod Ready 관찰을 Job 완료+NDR 일치로 재정의한다.
// 생성일: 2026-07-16 | 수정일: 2026-11-29
// ============================================================

package upgrade

import (
	"context"
	"fmt"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	utilversion "k8s.io/apimachinery/pkg/util/version"

	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	v1alpha1 "kcloud-operator/api/v1alpha1"
	"kcloud-operator/internal/driverjob"
	"kcloud-operator/internal/metrics"
	"kcloud-operator/internal/naming"
)

// isJobMode 는 정책이 install-Job 모드(Mode=job)인지 반환한다.
// 빈 값/"daemonset" 은 기존 DS 경로(false).
func isJobMode(policy *v1alpha1.DriverInstallPolicy) bool {
	return policy != nil && policy.Spec.Driver.Mode == "job"
}

// liveReader 는 캐시를 거치지 않는 읽기 경로다(APIReader, 없으면 캐시 Client). install·rollback·reboot Job 의 재사용
// 판단과 Validating 의 install Job 조회(Job 상태·재부팅 마커 판정)가 쓴다 — 방금 지운 Job(재부팅 뒤 handleRebooting 의
// 삭제 등)이 캐시에 남아 보이면 그 Job 을 재사용하거나 그 Job 의 결과로 검증·재부팅을 판정한다. 시도 횟수를 세기 전의
// DUS 신선도 확인(staleCopy)도 쓴다.
func (m *UpgradeStateMachine) liveReader() client.Reader {
	if m.APIReader != nil {
		return m.APIReader
	}
	return m.Client
}

// driverNotLoaded 는 노드의 NDR 이 vendor/model 매칭 device 를 "존재하지만 driverLoaded=false"
// 로 보고하는지 반환한다(Job 모드 self-heal 트리거용, handleIdle). Job 모드는 상주 DS 가 없어
// detector 는 driverVersion 을 dpkg 패키지에서 읽으므로, 모듈만 언로드(재부팅/수동 rmmod)되면
// driverLoaded=false 이지만 driverVersion 은 남는다 — 버전 일치만으로는 복구를 트리거하지 못하는
// 갭을 이 헬퍼가 메운다. NDR 미존재 / 매칭 device 없음 / 로드됨 이면 false. 빈 model 정책은
// vendor 만 매칭한다.
func (m *UpgradeStateMachine) driverNotLoaded(ctx context.Context, nodeName, vendor, model string) (bool, error) {
	var ndr v1alpha1.NodeDeviceReport
	if err := m.Get(ctx, types.NamespacedName{Name: nodeName}, &ndr); err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, err
	}
	for _, d := range ndr.Status.Devices {
		if !strings.EqualFold(d.Vendor, vendor) {
			continue
		}
		if !DeviceModelMatches(d.Model, model) {
			continue
		}
		if !d.DriverLoaded {
			return true, nil
		}
	}
	return false, nil
}

// LoadedHostVersion 은 vendor·model 과 맞고 모듈이 로드된 첫 장치의 드라이버 버전이다. 맞는 로드
// 장치가 없으면 빈 문자열이다. 로드되지 않은 장치는 보지 않는다 — 그 노드는 self-heal 재설치가
// 맡는다. 상태 기계와 컨트롤러가 같은 NDR 장치 목록에서 같은 값을 얻도록 이 함수 하나가 정한다.
func LoadedHostVersion(devices []v1alpha1.DeviceEntry, vendor, model string) string {
	for _, d := range devices {
		if strings.EqualFold(d.Vendor, vendor) && DeviceModelMatches(d.Model, model) &&
			d.DriverLoaded && d.DriverVersion != "" {
			return d.DriverVersion
		}
	}
	return ""
}

// loadedHostVersion 은 이 DUS 의 vendor·model 로 NDR 에서 구한 LoadedHostVersion 이다.
// NDR 이 없으면 빈 문자열이다.
func (m *UpgradeStateMachine) loadedHostVersion(ctx context.Context, state *v1alpha1.DriverUpgradeState) (string, error) {
	var ndr v1alpha1.NodeDeviceReport
	if err := m.Get(ctx, types.NamespacedName{Name: state.Spec.NodeName}, &ndr); err != nil {
		return "", client.IgnoreNotFound(err)
	}
	return LoadedHostVersion(ndr.Status.Devices, state.Spec.Vendor, state.Spec.Model), nil
}

// hostDriverAhead 는 로드된 호스트 드라이버가 정책 버전보다 높고 다운그레이드가 막혀 있는지다.
// 버전을 파싱할 수 없으면 판정하지 않는다(종전 동작). 비교는 점으로 나뉜 숫자 기준이며
// Debian revision 은 무시한다 — 설치기의 다운그레이드 가드와 같은 결과다. versionSource=Host 는
// 호스트 버전을 목표로 채택하므로 상위 판정이 없다.
func (m *UpgradeStateMachine) hostDriverAhead(ctx context.Context, state *v1alpha1.DriverUpgradeState,
	policy *v1alpha1.DriverInstallPolicy) (string, bool, error) {
	if policy.Spec.Driver.AllowDowngrade || policy.Spec.Driver.Version == "" ||
		strings.EqualFold(policy.Spec.Driver.VersionSource, versionSourceHost) {
		return "", false, nil
	}
	want, err := utilversion.ParseGeneric(policy.Spec.Driver.Version)
	if err != nil {
		return "", false, nil
	}
	host, err := m.loadedHostVersion(ctx, state)
	if err != nil || host == "" {
		return "", false, err
	}
	got, err := utilversion.ParseGeneric(host)
	if err != nil || !got.GreaterThan(want) {
		return "", false, nil
	}
	return host, true, nil
}

// ─────────────────────────────────────────────
// Upgrading (job): install Job 생성/재생성
// ─────────────────────────────────────────────

// handleUpgradingJob 은 desired 이미지로 install Job 을 생성(또는 잔여 Job 재생성)하고
// Validating 으로 전이한다. 결정적 Job 이름이 곧 lease 이므로 Get-before-Create 로
// 중복 생성을 방지한다.
func (m *UpgradeStateMachine) handleUpgradingJob(
	ctx context.Context,
	state *v1alpha1.DriverUpgradeState,
	policy *v1alpha1.DriverInstallPolicy,
) (bool, time.Duration, error) {
	logger := logf.FromContext(ctx)

	// preflight 이 노드 커널로 고른 이미지를 우선 쓴다. 비어 있으면(구 DUS·커널맵 미선언) 정책
	// 기본 이미지로 폴백한다.
	desiredImage, desiredVersion := installTargetOf(state, policy)

	// 업그레이드 착수 시점에 rollback 대상(이전 버전 이미지)을 캡처한다. Job 모드는 상주
	// DS 가 없어 이전 이미지를 읽을 소스가 없으므로, previousImageFor 로 고른다(ngc·baked 는 이 노드의
	// 설치 기록, 그 밖에는 DIP image 의 variant 접미사 + PreviousVersion 재구성). 고르지 못하면 빈 값 유지
	// → rollback 은 Failed(안전). 재구성의 입력은 desiredImage(= status.resolvedImage)가 아니라
	// policy.Spec.Driver.Image 다 — 아래 handleRollbackJob 과 같은 함수를 써야 두 자리가 갈리지 않는다.
	captureJobPreviousImage(state, policy)

	// 롤백 보류 중 복구 사이클과 롤백 사이클의 재부팅 뒤 재진입은 보류 목표가 아니라 되돌린 버전을
	// 설치한다. resolvedImage 는 정책 목표로 고른 이미지라 쓰지 않고 롤백과 같은 이전 이미지를 쓴다.
	if held := state.Status.RolledBackVersion; held != "" && desiredVersion != held {
		if state.Status.PreviousImage == "" {
			metrics.RecordUpgradeComplete(state.Spec.Vendor, "failure")
			m.Recorder.Eventf(state, corev1.EventTypeWarning, "RestoreImageRefused",
				"복원 버전 이미지 재구성 실패(job): 수동 조치 필요 (node=%s)", state.Spec.NodeName)
			return m.jobTransitionToFailed(ctx, state, "복원 버전 이미지 재구성 실패(job): 수동 조치 필요")
		}
		desiredImage = state.Status.PreviousImage
	}

	jobName := naming.InstallJobName(state.Spec.Vendor, state.Spec.Model, state.Spec.NodeName)
	var job batchv1.Job
	err := m.liveReader().Get(ctx, types.NamespacedName{Name: jobName, Namespace: driverjob.Namespace}, &job)
	if apierrors.IsNotFound(err) {
		desired := driverjob.RenderInstallJob(policy, state.Spec.NodeName, desiredImage, desiredVersion)
		if err := m.Create(ctx, desired); err != nil && !apierrors.IsAlreadyExists(err) {
			return false, 0, fmt.Errorf("install Job 생성 실패: %w", err)
		}
		m.Recorder.Eventf(state, corev1.EventTypeNormal, "InstallJobCreated",
			"노드 %s install Job 생성: %s (image=%s, version=%s)",
			state.Spec.NodeName, jobName, desiredImage, desiredVersion)
		return m.transitionTo(state, v1alpha1.UpgradeStateValidating, "install Job 생성", 20*time.Second)
	}
	if err != nil {
		return false, 0, fmt.Errorf("install Job 조회 실패: %w", err)
	}

	// 잔여 Job 존재(이전 사이클 산물). 목표와 불일치면 삭제 후 재생성(requeue → NotFound 경로).
	if !jobTargetsInstall(&job, desiredImage, desiredVersion) {
		logger.Info("이전 사이클 install Job 목표 불일치 — 삭제 후 재생성",
			"job", jobName,
			"currentImage", jobContainerImage(&job), "desiredImage", desiredImage,
			"currentVersion", jobDriverVersion(&job), "desiredVersion", desiredVersion)
		if err := m.deleteInstallJob(ctx, &job); client.IgnoreNotFound(err) != nil {
			return false, 0, fmt.Errorf("잔여 install Job 삭제 실패: %w", err)
		}
		return true, 5 * time.Second, nil
	}

	// 같은 목표라도 실패한 Job 은 지우고 다시 만든다. 재사용하면 새 사이클이 cordon·drain 뒤 곧바로 같은 실패로
	// 끝난다(handleRollbackJob 이 실패한 rollback Job 에 하는 처리와 같다). 이 Upgrading 진입 전에 끝난 Job(지난
	// 사이클·재부팅 전, finishedBeforeState)도 다시 만든다 — 재사용하면 설치 없이 검증으로 가 시한 뒤 Failed 가 된다.
	if jobFailed(&job) || finishedBeforeState(&job, state) {
		logger.Info("같은 목표의 install Job 이 실패했거나 이 상태 진입 전에 끝남 — 삭제 후 재생성", "job", jobName)
		if err := m.deleteInstallJob(ctx, &job); client.IgnoreNotFound(err) != nil {
			return false, 0, fmt.Errorf("잔여 install Job 삭제 실패: %w", err)
		}
		return true, installJobRecheckDelay, nil
	}

	// 이 Upgrading 에서 만든 같은 목표 Job(진행 중이거나 진입 뒤 완료 — 상태 저장 실패·operator 재시작 뒤 재진입)이다.
	return m.transitionTo(state, v1alpha1.UpgradeStateValidating, "install Job 재사용", 20*time.Second)
}

// ─────────────────────────────────────────────
// Validating (job): Job 성공 종료 + NDR 일치 확인
// ─────────────────────────────────────────────

// handleValidatingJob 은 install Job 의 성공 종료를 확인한 뒤, daemonset 과 동일한
// validator 체인(DriverModule=NDR + DevicePlugin)을 재사용해 최종 검증한다.
func (m *UpgradeStateMachine) handleValidatingJob(
	ctx context.Context,
	state *v1alpha1.DriverUpgradeState,
	policy *v1alpha1.DriverInstallPolicy,
) (bool, time.Duration, error) {
	logger := logf.FromContext(ctx)

	// detector 차단 라벨 제거(daemonset 과 동일 — detector 재spawn→NDR 갱신 가능케).
	if err := m.EnsureUpgradingBlockingLabelRemoved(ctx, state.Spec.NodeName); err != nil {
		logger.Error(err, "Validating(job) 진입 시 blocking 라벨 제거 실패", "node", state.Spec.NodeName)
	}

	// ─── 1. Job 상태 판정 ───
	// 캐시 없이 읽는다(liveReader). Upgrading 이 방금 지우고 다시 만든 Job 의 옛 완료본이 캐시에 남아 보이면 재설치가
	// 끝나기 전에 그 결과로 검증을 통과한다. 이 상태 진입 전에 끝난 Job 은 거르지 않는다 — Upgrading 이 재사용한 Job 이 그렇다.
	jobName := naming.InstallJobName(state.Spec.Vendor, state.Spec.Model, state.Spec.NodeName)
	var job batchv1.Job
	err := m.liveReader().Get(ctx, types.NamespacedName{Name: jobName, Namespace: driverjob.Namespace}, &job)
	jobFound := err == nil
	if err != nil && !apierrors.IsNotFound(err) {
		return false, 0, fmt.Errorf("install Job 조회 실패: %w", err)
	}

	// install Job 이 아직 끝나지 않았으면 검증 예산을 쓰지 않는다. Job 에는 자기 시한
	// (activeDeadlineSeconds, 기본 30m)이 있고 초과하면 Failed 로 끝나 handleUnfinishedInstallJob 이
	// 받는다. 여기서 별도 시계를 돌리면 정상 진행 중인 설치를 실패로 단정해, 그 롤백이 없는 이미지를
	// 집어 노드가 굳는 결과로 이어진다.
	if jobFound {
		if !jobComplete(&job) {
			return m.handleUnfinishedInstallJob(ctx, state, policy, &job)
		}
		m.clearInstallRetryNote(state)
	}

	// ─── 2. 검증 예산 가드 — Job 이 끝난 뒤(또는 사라진 뒤)부터 잰다 ───
	validationTimeout := parseDuration("", 15*time.Minute)
	if policy.Spec.UpgradePolicy != nil && policy.Spec.UpgradePolicy.ValidationTimeout != "" {
		validationTimeout = parseDuration(policy.Spec.UpgradePolicy.ValidationTimeout, 15*time.Minute)
	}
	since := state.Status.LastTransitionTime.Time
	if jobFound && job.Status.CompletionTime != nil && job.Status.CompletionTime.After(since) {
		since = job.Status.CompletionTime.Time
	}
	if !since.IsZero() && time.Since(since) > validationTimeout {
		if hasRollbackTarget(state) && policy.Spec.UpgradePolicy != nil && policy.Spec.UpgradePolicy.RollbackOnFailure {
			return m.transitionTo(state, v1alpha1.UpgradeStateRollback, "검증 타임아웃(job): 롤백 시작", 0)
		}
		// 롤백 없이 Failed 로 가는 경로의 지표와 경고는 여기서 남긴다. 롤백 대상이 없는 첫 설치는 롤백 단계를
		// 거치지 않으므로 그 단계가 남기던 기록이 없다.
		msg := validationTimeoutFailedMessage(state)
		metrics.RecordUpgradeComplete(state.Spec.Vendor, "failure")
		m.Recorder.Eventf(state, corev1.EventTypeWarning, "ValidationTimeout", "%s", msg)
		return m.jobTransitionToFailed(ctx, state, msg)
	}

	if !jobFound {
		// Job 미발견(아직 미생성 / 완료 후 TTL GC). 검증 예산 안에서 재확인 대기.
		logger.Info("install Job 미발견 — 재확인 대기", "job", jobName)
		return true, 10 * time.Second, nil
	}

	// device-plugin 재스캔 레이스 방지: drain 으로 재생성된 device-plugin Pod 가
	// install Job 완료(모듈 재로드→/dev 재생성) '전'에 기동했다면, 기동 1회 스캔에서
	// 디바이스를 못 봐 0개를 광고한 채 굳는다(allocatable=0). Job 완료 시각 이전에 뜬
	// plugin 을 1회 바운스해 디바이스 존재 상태에서 재스캔시킨다(자기제한적: 재기동 Pod 는
	// 완료 이후 시각이라 재삭제되지 않음).
	if job.Status.CompletionTime != nil {
		restarted, rerr := m.restartStaleDevicePluginPods(ctx, state.Spec.NodeName, *job.Status.CompletionTime)
		if rerr != nil {
			return false, 0, fmt.Errorf("stale device-plugin 재시작 실패: %w", rerr)
		}
		if restarted > 0 {
			return true, 10 * time.Second, nil // 재스캔 Pod Ready 대기 후 validator 진입
		}
	}

	// ─── 3. Job Complete → validator 체인 순차 실행(완전 재사용) ───
	desiredVersion := state.Status.DesiredVersion
	for _, v := range validatorsFor(policy) {
		m.Recorder.Eventf(state, corev1.EventTypeNormal,
			fmt.Sprintf("UpgradeValidator-%s-Started", v.Name()),
			"validator 실행(job): %s (node=%s)", v.Name(), state.Spec.NodeName)

		res, err := v.Run(ctx, m.Client, state.Spec.NodeName, state.Spec.Vendor, desiredVersion)
		if err != nil {
			return false, 0, fmt.Errorf("validator %s 실행 실패: %w", v.Name(), err)
		}
		if !res.Passed {
			m.Recorder.Eventf(state, corev1.EventTypeNormal,
				fmt.Sprintf("UpgradeValidator-%s-Failed", v.Name()),
				"validator %s 미통과(재시도 대기): %s", v.Name(), res.Message)
			return true, 10 * time.Second, nil
		}
		m.Recorder.Eventf(state, corev1.EventTypeNormal,
			fmt.Sprintf("UpgradeValidator-%s-Passed", v.Name()),
			"validator %s 통과: %s", v.Name(), res.Message)
	}

	// ─── 4. 모든 validator 통과 → 검증 성공 ───
	state.Status.CurrentVersion = state.Status.DesiredVersion
	// 이 노드가 이 버전을 설치한 이미지를 남긴다 — 다음 사이클의 롤백 대상 이미지(previousImageFor)가 쓴다. 기록을 쓰지
	// 않는 정책은 이미지를 비운다: 설치기를 바꾼 뒤(apt → ngc) 다른 설치기의 이미지로 롤백하지 않게 한다.
	state.Status.LastInstalledImage = ""
	if recordedImagePolicy(policy) {
		state.Status.LastInstalledImage = jobContainerImage(&job)
	}
	state.Status.LastInstalledVersion = state.Status.DesiredVersion
	m.Recorder.Eventf(state, corev1.EventTypeNormal, "UpgradeValidated",
		"노드 %s 드라이버 검증 성공(job): %s", state.Spec.NodeName, state.Status.DesiredVersion)
	return m.transitionTo(state, v1alpha1.UpgradeStateUncordoning, "검증 성공(job)", 0)
}

// handleUnfinishedInstallJob 은 끝나지 않은 install Job 을 본다. Failed 조건이면(backoffLimit 소진·
// activeDeadlineSeconds 초과) 실패로 마무리한다. 설치기가 계약 종료 코드(contractExitCause: hold 충돌, 저장소에 요청 버전
// 없음)로 끝냈거나 설치 이미지를 installPullGrace 넘게 받지 못하면 OnFailure 재시작·Job 시한을 기다리지 않고 Job 을 지운
// 뒤 실패로 마무리한다 — 기다려도 같은 결과다. rollback Job 이 이미지를 받지 못하면 다시 롤백하지 않고 Failed 다. 그 밖에는
// 직전 시도의 실패 사유를 남기고 완료를 기다린다. 끝난 Job 은 파드를 조회하지 않으므로 여기로 오지 않는다.
func (m *UpgradeStateMachine) handleUnfinishedInstallJob(
	ctx context.Context,
	state *v1alpha1.DriverUpgradeState,
	policy *v1alpha1.DriverInstallPolicy,
	job *batchv1.Job,
) (bool, time.Duration, error) {
	term, err := m.jobTermination(ctx, job, driverjob.InstallContainerName)
	if err != nil {
		return false, 0, fmt.Errorf("install Job 파드 조회 실패: %w", err)
	}
	switch {
	case jobFailed(job):
		return m.installJobFailed(ctx, state, policy, term, installFailureCause(state, policy, job, term))
	// 계약 밖 정책의 같은 종료 코드(ngc 의 3 등)는 아래 일반 실패로 다룬다.
	case term.found && contractExitCause(policy, term.exitCode) != "":
		return m.stopInstallJob(ctx, state, policy, job, term, installFailureCause(state, policy, job, term))
	}
	pull, err := m.installImageNotPulled(ctx, job)
	if err != nil {
		return false, 0, fmt.Errorf("install Job 파드 조회 실패: %w", err)
	}
	switch {
	case pull == "":
		m.noteInstallRetry(state, term)
		logf.FromContext(ctx).Info("install Job 진행 중 — 완료 대기", "job", job.Name)
		return true, 10 * time.Second, nil
	case state.Status.RollbackAttempts > 0:
		// 이 사이클에 rollback Job 을 만들었다 — 지금 Job 은 되돌린 버전을 설치하는 Job 이다. 다시 롤백해도 같은 이미지를
		// 받으므로 롤백하지 않는다. 롤백 원인은 롤백 소진과 같이 직전 상태(롤백 시작 메시지)로 잇는다.
		if err := m.deleteInstallJob(ctx, job); client.IgnoreNotFound(err) != nil {
			return false, 0, fmt.Errorf("rollback Job 삭제 실패: %w", err)
		}
		msg := withCause(withCause("rollback Job 실패: 수동 조치 필요", pull), lastStatusCause(state))
		metrics.RecordUpgradeComplete(state.Spec.Vendor, "failure")
		m.Recorder.Eventf(state, corev1.EventTypeWarning, "RollbackFailed", "%s (node=%s)", msg, state.Spec.NodeName)
		return m.jobTransitionToFailed(ctx, state, msg)
	}
	return m.stopInstallJob(ctx, state, policy, job, term, pull)
}

// stopInstallJob 은 끝나지 않은 install Job 을 지우고 cause 로 실패를 마무리한다(installJobFailed). 지운 Job 이 캐시에
// 남아 있으면 롤백이 그것을 진행 중인 롤백 Job 으로 읽으므로, 롤백으로 가면 캐시가 따라올 시간을 준다.
func (m *UpgradeStateMachine) stopInstallJob(
	ctx context.Context,
	state *v1alpha1.DriverUpgradeState,
	policy *v1alpha1.DriverInstallPolicy,
	job *batchv1.Job,
	term containerTermination,
	cause string,
) (bool, time.Duration, error) {
	if err := m.deleteInstallJob(ctx, job); client.IgnoreNotFound(err) != nil {
		return false, 0, fmt.Errorf("install Job 삭제 실패: %w", err)
	}
	requeue, after, err := m.installJobFailed(ctx, state, policy, term, cause)
	if err == nil && state.Status.State == v1alpha1.UpgradeStateRollback {
		after = installJobRecheckDelay
	}
	return requeue, after, err
}

// installImageNotPulled 는 install 컨테이너가 설치 이미지를 받지 못한 채 Job 시작(없으면 생성) 뒤 installPullGrace 가
// 지났으면 실패 원인 문구를, 아니면 빈 값을 돌려준다. 시작 시각을 모르면 Job 시한까지 기다린다(종전 동작).
func (m *UpgradeStateMachine) installImageNotPulled(ctx context.Context, job *batchv1.Job) (string, error) {
	if started := jobStartedAt(job); started.IsZero() || time.Since(started) <= installPullGrace {
		return "", nil
	}
	reason, detail, err := m.jobPodWaiting(ctx, job, driverjob.InstallContainerName)
	if err != nil || !imagePullFailure(reason) {
		return "", err
	}
	return fmt.Sprintf("설치 이미지를 받지 못함(%s): %s", reason, detail), nil
}

// restartStaleDevicePluginPods 는 since(=install Job 완료 시각) 이전에 기동한 노드의
// device-plugin Pod 를 삭제해 재스캔을 유도한다. 반환값은 삭제 건수.
// device-plugin 은 벤더별로 다른 네임스페이스(kube-system / kcloud)에 있으므로 전 네임스페이스를
// 조회하고 nodeName + device-plugin 이름/라벨로 필터한다(deleteDevicePluginPods 와 동일 규칙).
func (m *UpgradeStateMachine) restartStaleDevicePluginPods(ctx context.Context, nodeName string, since metav1.Time) (int, error) {
	var podList corev1.PodList
	if err := m.List(ctx, &podList); err != nil {
		return 0, err
	}
	logger := logf.FromContext(ctx)
	deleted := 0
	for i := range podList.Items {
		pod := &podList.Items[i]
		if pod.Spec.NodeName != nodeName || pod.DeletionTimestamp != nil {
			continue
		}
		isDP := false
		for key, val := range pod.Labels {
			if key == "app.kubernetes.io/name" && strings.Contains(val, "device-plugin") {
				isDP = true
				break
			}
		}
		if !isDP && strings.Contains(pod.Name, "device-plugin") {
			isDP = true
		}
		if !isDP {
			continue
		}
		// Job 완료 이후(=디바이스 존재 후) 기동한 Pod 는 최신 스캔 — 유지.
		if pod.Status.StartTime == nil || !pod.Status.StartTime.Before(&since) {
			continue
		}
		logger.Info("stale device-plugin Pod 재시작(재스캔)", "pod", pod.Name, "node", nodeName)
		if err := m.Delete(ctx, pod); client.IgnoreNotFound(err) != nil {
			return deleted, err
		}
		deleted++
	}
	return deleted, nil
}

// ─────────────────────────────────────────────
// Rollback (job): 이전 버전 install Job 재실행
// ─────────────────────────────────────────────

// handleRollbackJob 은 이전 버전 이미지로 install Job 을 재실행한다. 1차 범위는 "재-Job 실행"
// 으로 한정하며 DS 이미지 복원 시맨틱은 없다. 이전 이미지(캡처본 또는 variant 재구성) 부재 시
// Failed(안전)로 전이한다.
//
// 카운팅 규칙: RollbackAttempts 는 rollback Job 을 실제로 새로 생성하는 시점(아래 "absent →
// create")에만 1회 증가한다. 잔여 Job 삭제→requeue 단계는 카운트하지 않아 이중 증가를 막는다.
func (m *UpgradeStateMachine) handleRollbackJob(
	ctx context.Context,
	state *v1alpha1.DriverUpgradeState,
	policy *v1alpha1.DriverInstallPolicy,
) (bool, time.Duration, error) {
	logger := logf.FromContext(ctx)

	maxRollbacks := int32(3)
	if policy.Spec.UpgradePolicy != nil && policy.Spec.UpgradePolicy.MaxRollbackAttempts > 0 {
		maxRollbacks = policy.Spec.UpgradePolicy.MaxRollbackAttempts
	}

	prevVersion := state.Status.PreviousVersion
	if !hasRollbackTarget(state) {
		metrics.RecordUpgradeComplete(state.Spec.Vendor, "failure")
		m.Recorder.Eventf(state, corev1.EventTypeWarning, "RollbackFailed",
			"롤백할 이전 버전 없음(job): 수동 조치 필요 (node=%s)", state.Spec.NodeName)
		state.Status.RollbackRefusal = rollbackRefusal(state, refusalNoPreviousVersion)
		return m.jobTransitionToFailed(ctx, state, "이전 버전 없음(job): 수동 조치 필요")
	}
	markRolledBack(state, policy)

	// rollback 대상 이미지: 캡처된 PreviousImage 우선, 없으면 previousImageFor(ngc·baked 는 설치 기록,
	// 그 밖에는 DIP variant 재구성). kernelImages 정책도 재구성은 policy.Spec.Driver.Image(DKMS 이미지)에서
	// 해 커널 토큰이 입력에 없다(결과 …:<prev>-vN 는 이전 버전 DKMS 태그). 사전 컴파일 기록은 previousImageFor 가 거른다.
	prevImage := state.Status.PreviousImage
	if prevImage == "" {
		prevImage = previousImageFor(state, policy, prevVersion)
	}
	if prevImage == "" {
		metrics.RecordUpgradeComplete(state.Spec.Vendor, "failure")
		m.Recorder.Eventf(state, corev1.EventTypeWarning, "RollbackRefused",
			"이전 이미지 미보유 + variant 재구성 실패(job): 수동 조치 필요 (node=%s)", state.Spec.NodeName)
		state.Status.RollbackRefusal = rollbackRefusal(state,
			fmt.Sprintf("이전 버전 %s 의 설치 이미지를 고르지 못함(설치 기록 없음·태그 재구성 실패)", prevVersion))
		return m.jobTransitionToFailed(ctx, state, "rollback 대상 이미지 재구성 실패(job): 수동 조치 필요")
	}

	jobName := naming.InstallJobName(state.Spec.Vendor, state.Spec.Model, state.Spec.NodeName)
	var job batchv1.Job
	getErr := m.liveReader().Get(ctx, types.NamespacedName{Name: jobName, Namespace: driverjob.Namespace}, &job)
	jobExists := getErr == nil
	if getErr != nil && !apierrors.IsNotFound(getErr) {
		return false, 0, fmt.Errorf("rollback: install Job 조회 실패: %w", getErr)
	}

	if jobExists && jobTargetsInstall(&job, prevImage, prevVersion) {
		// 이미 rollback 대상 Job 이 존재.
		if jobFailed(&job) || finishedBeforeState(&job, state) {
			// rollback Job 도 실패했거나 이 Rollback 진입 전에 끝난 Job(지난 롤백 시도·관리자 요청 전의 롤백) →
			// 삭제해 다음 사이클에서 재시도(재생성 시 카운트). 끝난 Job 을 재사용하면 롤백 설치 없이 검증으로 간다.
			logger.Info("rollback Job 실패 또는 이 상태 진입 전에 끝남 — 삭제 후 재시도", "job", jobName)
			if err := m.deleteInstallJob(ctx, &job); client.IgnoreNotFound(err) != nil {
				return false, 0, fmt.Errorf("실패한 rollback Job 삭제 실패: %w", err)
			}
			return true, 5 * time.Second, nil
		}
		// 진행 중/완료 → Validating 이 관찰. (카운트 없음) 롤백 원인은 아래 롤백 시작과 같이 잇는다.
		state.Status.DesiredVersion = prevVersion
		return m.transitionTo(state, v1alpha1.UpgradeStateValidating,
			withCause(fmt.Sprintf("rollback Job 진행(job): %s", prevVersion), state.Status.Message), 20*time.Second)
	}

	if jobExists {
		// 대상과 다른(실패한 desired 이미지) 잔여 Job → 삭제 후 재생성. (카운트 없음)
		logger.Info("rollback: 잔여 install Job 삭제 후 재생성",
			"job", jobName, "current", jobContainerImage(&job), "rollbackTo", prevImage)
		if err := m.deleteInstallJob(ctx, &job); client.IgnoreNotFound(err) != nil {
			return false, 0, fmt.Errorf("rollback: 잔여 install Job 삭제 실패: %w", err)
		}
		return true, 5 * time.Second, nil
	}

	// Job 부재 → rollback Job 을 새로 생성 = 1회 attempt.
	state.Status.RollbackAttempts++
	if state.Status.RollbackAttempts > maxRollbacks {
		msg := withCause(fmt.Sprintf("롤백 %d회 초과: 수동 조치 필요", maxRollbacks), lastStatusCause(state))
		metrics.RecordUpgradeComplete(state.Spec.Vendor, "failure")
		m.Recorder.Eventf(state, corev1.EventTypeWarning, "RollbackExhausted", "%s (node=%s)", msg, state.Spec.NodeName)
		return m.jobTransitionToFailed(ctx, state, msg)
	}

	metrics.RecordRollback(state.Spec.Vendor)
	// RenderInstallJob 이 아니라 RenderRollbackJob 이다 — 롤백 Job 은 다운그레이드를 허용받아야
	// 하고 정책 선언 버전이 아니라 지시받은 이전 버전을 설치해야 한다. 일반 설치 Job 으로 렌더링하면
	// installer 자신의 다운그레이드 가드가 거부해 롤백이 무동작이 된다.
	state.Status.RollbackRefusal = ""
	desired := driverjob.RenderRollbackJob(policy, state.Spec.NodeName, prevImage, prevVersion)
	if err := m.Create(ctx, desired); err != nil && !apierrors.IsAlreadyExists(err) {
		return false, 0, fmt.Errorf("rollback install Job 생성 실패: %w", err)
	}
	state.Status.DesiredVersion = prevVersion
	m.Recorder.Eventf(state, corev1.EventTypeWarning, "RollbackStarted",
		"노드 %s 롤백 시작(job): → %s (image=%s)", state.Spec.NodeName, prevVersion, prevImage)
	metrics.RecordUpgradeComplete(state.Spec.Vendor, "rollback")
	// 롤백 원인(Rollback 으로 전이한 메시지)을 잇는다 — rollback Job 이 이미지를 받지 못해 Failed 로 가면 이 메시지가 직전
	// 상태로 남는다(handleUnfinishedInstallJob).
	return m.transitionTo(state, v1alpha1.UpgradeStateValidating,
		withCause(fmt.Sprintf("롤백 시작(job): %s", prevVersion), state.Status.Message), 20*time.Second)
}

// ─────────────────────────────────────────────
// job 헬퍼
// ─────────────────────────────────────────────

// jobTransitionToFailed 는 Job 모드 Failed 전이 시 quiesce 복구 + 라벨 정리 후 Failed 로 전이한다
// (daemonset 의 Failed 전이 정리 순서와 동일).
func (m *UpgradeStateMachine) jobTransitionToFailed(
	ctx context.Context,
	state *v1alpha1.DriverUpgradeState,
	msg string,
) (bool, time.Duration, error) {
	logger := logf.FromContext(ctx)
	if err := m.RestoreQuiescedDeployments(ctx, state); err != nil {
		logger.Error(err, "Failed 전이 중 quiesce 복구 실패 (수동 조치 필요)", "node", state.Spec.NodeName)
	}
	if err := m.clearUpgradingLabel(ctx, state.Spec.NodeName, state); err != nil {
		logger.Error(err, "Failed 전이 중 라벨 제거 실패 (수동 조치 필요)", "node", state.Spec.NodeName)
		m.Recorder.Eventf(state, corev1.EventTypeWarning, "UpgradeLabelCleanupFailed",
			"Failed 전이 중 라벨 제거 실패 (수동 조치 필요): node=%s err=%v", state.Spec.NodeName, err)
	}
	return m.transitionTo(state, v1alpha1.UpgradeStateFailed, msg, 0)
}

// deleteInstallJob 은 install Job 을 background propagation 으로 삭제한다(파드 cascade 삭제).
func (m *UpgradeStateMachine) deleteInstallJob(ctx context.Context, job *batchv1.Job) error {
	return m.Delete(ctx, job, client.PropagationPolicy(metav1.DeletePropagationBackground))
}

// installRetryPrefix 는 install Job 재시도 중 상태 메시지의 앞부분이다. 파드가 지워진 Failed 에서
// 이 접두로 시작하는 상태 메시지를 마지막 실패의 원인으로 읽는다.
const installRetryPrefix = "install Job 재시도 중"

const (
	// installJobDoneMessage 는 install Job 이 끝난 뒤 재시도 중 문구를 대신하는 상태 메시지다.
	installJobDoneMessage = "install Job 완료 — 검증 중"
	// holdConflictDefaultCause 는 종료 코드 3(hold 충돌)인데 종료 메시지가 비었을 때의 원인 문구다.
	holdConflictDefaultCause = "hold 된 호스트 패키지가 드라이버 설치를 막는다(종료 메시지 없음)"
	// versionUnavailableDefaultCause 는 종료 코드 4(저장소에 요청 버전 없음)인데 종료 메시지가 비었을 때의 원인 문구다.
	versionUnavailableDefaultCause = "설치기 저장소에 요청한 드라이버 버전이 없다(종료 메시지 없음)"
	// installJobRecheckDelay 는 install Job 을 지운 뒤 다시 보기까지의 간격이다.
	installJobRecheckDelay = 5 * time.Second
	// installPullGrace 는 install·rollback Job 이 설치 이미지를 받지 못해도 기다리는 시간이다 — kubelet 의 pull 재시도
	// 간격이 상한(5분)에 닿는 한 주기다. 넘기면 Job 시한(기본 30분)까지 cordon 한 채 기다리지 않는다. 설치 전 점검의
	// 유예(preflightPullGrace)도 이 값이다.
	installPullGrace = 5 * time.Minute
)

// clearInstallRetryNote 는 install Job 이 끝났는데 상태 메시지가 아직 재시도 중이면 검증 중으로 바꾼다.
// 남겨 두면 검증을 기다리는 동안과 검증 시한 Failed 메시지의 "마지막 검증" 꼬리에서 설치 실패처럼 읽힌다.
func (m *UpgradeStateMachine) clearInstallRetryNote(state *v1alpha1.DriverUpgradeState) {
	if strings.HasPrefix(state.Status.Message, installRetryPrefix) {
		m.noteWait(state, corev1.EventTypeNormal, "InstallJobCompleted", installJobDoneMessage)
	}
}

// noteInstallRetry 는 재시도 중인 install Job 의 직전 시도가 실패했으면 그 사유를 상태 메시지와
// 이벤트에 남긴다. Job 컨트롤러는 backoffLimit 에 닿으면 파드를 지우므로, 이 메시지가 Failed 전이
// 때 읽을 수 있는 마지막 실패 기록이다. 메시지가 바뀔 때만 이벤트가 난다(noteWait).
func (m *UpgradeStateMachine) noteInstallRetry(state *v1alpha1.DriverUpgradeState, term containerTermination) {
	if !term.found || term.exitCode == 0 {
		return
	}
	m.noteWait(state, corev1.EventTypeWarning, "InstallAttemptFailed",
		withCause(fmt.Sprintf("%s(exit=%d)", installRetryPrefix, term.exitCode), term.message))
}

// installJobFailed 는 install Job 실패를 마무리한다. 되돌릴 이전 버전이 없으면(첫 설치, 이전 버전을 모르는
// 복구 사이클) 롤백을 거치지 않는다 — 롤백은 "이전 버전 없음" 으로 끝나며 설치 원인을 덮는다. 원인(cause, 대개
// installFailureCause)은 상태 메시지와 이벤트에 싣는다.
func (m *UpgradeStateMachine) installJobFailed(
	ctx context.Context,
	state *v1alpha1.DriverUpgradeState,
	policy *v1alpha1.DriverInstallPolicy,
	term containerTermination,
	cause string,
) (bool, time.Duration, error) {
	exit := "파드 종료 기록 없음"
	if term.found {
		exit = fmt.Sprintf("exit=%d", term.exitCode)
	}
	m.Recorder.Eventf(state, corev1.EventTypeWarning, "InstallJobFailed",
		"노드 %s install Job 실패(%s): %s", state.Spec.NodeName, exit, withCause("", cause))
	if !hasRollbackTarget(state) {
		metrics.RecordUpgradeComplete(state.Spec.Vendor, "failure")
		return m.jobTransitionToFailed(ctx, state, noRollbackTargetFailedMessage(state, cause))
	}
	if policy.Spec.UpgradePolicy != nil && policy.Spec.UpgradePolicy.RollbackOnFailure {
		return m.transitionTo(state, v1alpha1.UpgradeStateRollback, withCause("install Job 실패: 롤백 시작", cause), 0)
	}
	metrics.RecordUpgradeComplete(state.Spec.Vendor, "failure")
	return m.jobTransitionToFailed(ctx, state, withCause("install Job 실패: 수동 조치 필요", cause))
}

// installFailureCause 는 install Job 실패의 원인 문구다. 설치 컨테이너 종료 메시지가 먼저다. 계약 종료 코드인데 메시지가
// 비면 그 코드의 기본 사유(contractExitCause)를 쓴다. Job 컨트롤러는 backoffLimit·시한에 닿으면 실행 중 파드를 지워 종료
// 기록이 없으므로, 그때는 Job 의 Failed 조건 사유를 앞에 두고 재시도 중에 상태 메시지에 남긴 마지막 실패를 뒤에 잇는다.
// 재시도가 있었어도 시한 초과 같은 Job 쪽 사유가 가려지지 않는다.
func installFailureCause(
	state *v1alpha1.DriverUpgradeState,
	policy *v1alpha1.DriverInstallPolicy,
	job *batchv1.Job,
	term containerTermination,
) string {
	if term.found {
		if term.message != "" {
			return term.message
		}
		if c := contractExitCause(policy, term.exitCode); c != "" {
			return c
		}
	}
	cause := jobFailedReason(job)
	if strings.HasPrefix(state.Status.Message, installRetryPrefix) {
		cause = withCause(cause, state.Status.Message)
	}
	return cause
}

// contractExitCause 는 설치기 계약 종료 코드의 기본 원인 문구이고, 계약 밖이면 빈 값이다. 3(hold 충돌)은 NVIDIA apt
// 설치기(preflightApplicable), 4(저장소에 요청 버전 없음)는 NVIDIA·Furiosa apt 설치기만의 계약이다 — 그 밖의 설치기
// (ngc, Tenstorrent 의 script 등)는 같은 코드를 다른 뜻으로 낼 수 있다. 계약 코드는 재시작해도 같은 결과다.
func contractExitCause(policy *v1alpha1.DriverInstallPolicy, exitCode int32) string {
	switch {
	case exitCode == driverjob.ExitCodeHostPackageConflict && preflightApplicable(policy):
		return holdConflictDefaultCause
	case exitCode == driverjob.ExitCodeVersionUnavailable && policy.Spec.Driver.Installer == v1alpha1.DriverInstallerAPT &&
		(strings.EqualFold(policy.Spec.Vendor, "nvidia") || strings.EqualFold(policy.Spec.Vendor, "furiosa")):
		return versionUnavailableDefaultCause
	}
	return ""
}

// hasRollbackTarget 은 되돌릴 이전 버전이 있는지다. 사이클을 열 때 currentVersion 을 옮겨 두므로
// 첫 설치와 이전 버전을 모르는 복구 사이클은 빈 값이다. Validating 과 handleRollbackJob 이 이 판정 하나를 쓴다.
func hasRollbackTarget(state *v1alpha1.DriverUpgradeState) bool {
	return state.Status.PreviousVersion != ""
}

// noRollbackTargetFailedMessage 는 되돌릴 이전 버전이 없는 설치 실패(첫 설치, 이전 버전을 모르는 복구
// 사이클)의 상태 메시지다. Failed 는 정책을 다시 읽지 않으므로 재시도 방법을 끝에 둔다.
func noRollbackTargetFailedMessage(state *v1alpha1.DriverUpgradeState, cause string) string {
	return withCause("설치 실패(job): 되돌릴 이전 버전이 없어 롤백하지 않는다", cause) +
		fmt.Sprintf(" — 원인을 조치한 뒤 kubectl delete dus %s 로 다시 시도한다", state.Name)
}

// withCause 는 msg 뒤에 설치 컨테이너가 남긴 원인을 붙인다. 원인이 없으면 msg 그대로다.
func withCause(msg, cause string) string {
	switch {
	case cause == "":
		return msg
	case msg == "":
		return cause
	}
	return msg + " — " + cause
}

// lastStatusCause 는 롤백 소진·rollback Job pull 실패 메시지에 이어 붙일 직전 상태 메시지다(롤백 전이에 실린 설치 원인, rollback
// Job 의 Validating 이면 그 원인을 이은 롤백 시작 메시지). 비면 빈 값.
func lastStatusCause(state *v1alpha1.DriverUpgradeState) string {
	if state.Status.Message == "" {
		return ""
	}
	return "직전 상태: " + state.Status.Message
}

// installTargetOf 는 install Job 이 기본으로 설치할 이미지·버전이다. 설치와 설치 전 점검이 같은
// 대상을 보도록 한 곳에서 고른다.
func installTargetOf(state *v1alpha1.DriverUpgradeState, policy *v1alpha1.DriverInstallPolicy) (image, version string) {
	image = state.Status.ResolvedImage
	if image == "" {
		image = policy.Spec.Driver.Image
	}
	version = state.Status.DesiredVersion
	if version == "" {
		version = policy.Spec.Driver.Version
	}
	return image, version
}

// captureJobPreviousImage 는 업그레이드 착수 시 rollback 대상 이미지(previousImageFor)를 DUS status 에 캡처한다.
// 이미 캡처됐거나 PreviousVersion 이 없으면 no-op. 고를 이미지가 없으면(재구성 실패) 비워 둔다.
func captureJobPreviousImage(state *v1alpha1.DriverUpgradeState, policy *v1alpha1.DriverInstallPolicy) {
	if state.Status.PreviousImage != "" || state.Status.PreviousVersion == "" {
		return
	}
	if candidate := previousImageFor(state, policy, state.Status.PreviousVersion); candidate != "" {
		state.Status.PreviousImage = candidate
	}
}

// previousImageFor 는 되돌릴 버전 prevVersion 을 설치할 이미지다. ngc·imageVersionBaked 정책(recordedImagePolicy)은
// 이 노드가 그 버전을 검증까지 마친 이미지(lastInstalledImage)를 쓴다 — 새 정책 이미지의 빌드 개정으로 재구성하면 없는
// 태그(…:2.11.0-v2)가 나오고, 규칙 밖 태그는 재구성하지 못한다. 사전 컴파일 커널 이미지 기록(그 커널 전용)과 저장소가
// 정책 이미지와 다른 기록(옮기기 전 레지스트리일 수 있음)은 쓰지 않는다. 그 밖에는 종전대로 reconstructPrevImage 다(입력은
// policy.Spec.Driver.Image).
func previousImageFor(state *v1alpha1.DriverUpgradeState, policy *v1alpha1.DriverInstallPolicy, prevVersion string) string {
	d := policy.Spec.Driver
	rec := state.Status.LastInstalledImage
	if recordedImagePolicy(policy) && prevVersion != "" && state.Status.LastInstalledVersion == prevVersion &&
		rec != "" && !isPrecompiledKernelImage(rec) && imageRepository(rec) == imageRepository(d.Image) {
		return rec
	}
	return reconstructPrevImage(d.Image, d.Installer, prevVersion, d.ImageVersionBaked)
}

// imageRepository 는 이미지 참조에서 태그·digest 를 뺀 이름이다. 레지스트리 포트의 ':' 는 태그로 보지 않는다.
func imageRepository(ref string) string {
	if i := strings.Index(ref, "@"); i >= 0 {
		ref = ref[:i]
	}
	if i := strings.LastIndex(ref, ":"); i > strings.LastIndex(ref, "/") {
		ref = ref[:i]
	}
	return ref
}

// recordedImagePolicy 는 이미지가 드라이버 버전을 담는 정책(ngc 또는 imageVersionBaked)인지다 — 롤백 대상 이미지를
// 설치 기록에서 고른다(previousImageFor).
func recordedImagePolicy(policy *v1alpha1.DriverInstallPolicy) bool {
	return policy.Spec.Driver.Installer == v1alpha1.DriverInstallerNGC || policy.Spec.Driver.ImageVersionBaked
}

// reconstructPrevImage 는 DIP 이미지의 variant 접미사(-vN)와 prevVersion 을 결합해 이전 버전
// 이미지를 재구성한다. variant 미검출/검증 실패 시 빈 문자열을 돌려준다.
// dipImage 는 반드시 policy.Spec.Driver.Image 여야 한다 — status.resolvedImage 를 주면 조립·맵으로
// 고른 커널 이미지의 빌드 개정이 결과 태그에 붙는데, 그 개정은 일반 설치 이미지의 개정과 다른 수라
// (kernelImageBuildRevision 이 별도 필드인 이유) 그렇게 만든 태그는 거의 항상 레지스트리에 없어
// 고착으로 이어진다. spec.driver.image 는 사이트가 적은 발행된 참조라 그 개정은 항상 실재한다.
func reconstructPrevImage(dipImage, installer, prevVersion string, versionBaked bool) string {
	if dipImage == "" || prevVersion == "" {
		return ""
	}
	// apt/script 인스톨러는 보통 이미지가 버전을 담지 않는다 — 드라이버 버전은 DRIVER_VERSION 환경
	// 변수로 들어간다. 그런데도 태그를 버전으로 갈아 끼우면 레지스트리에 없는 이미지가 만들어지고,
	// rollback Job 이 ImagePullBackOff 로 앉아 노드가 cordon 상태로 고착된다.
	// 되돌릴 대상은 같은 이미지 + 이전 버전이다. 단 DIP 가 imageVersionBaked 를 선언한 이미지는
	// 태그가 곧 설치 버전이라(tenstorrent-driver-ds:2.8.0-v1) 같은 이미지로는 이전 버전을 설치할
	// 수 없다 — ngc 와 같이 이전 버전 태그를 재구성한다.
	if installer != v1alpha1.DriverInstallerNGC && !versionBaked {
		// 예외: 사전 컴파일 커널 이미지(태그 <version>-k<kernel>-vN)는 apt 라도 태그에 박힌
		// 버전의 모듈만 담아 DRIVER_VERSION 으로 다른 버전을 설치하지 못한다. 되돌릴 버전이 그
		// 박힌 버전과 다르면 설치기 정합성 가드가 동봉 모듈≠DRIVER_VERSION 으로 거부해(노드가
		// CrashLoopBackOff 가 된다) 재구성 불가로 돌려 호출부가 버전 비종속 기본 이미지로
		// 되돌아가게 한다. 박힌 버전이 같으면 그대로 쓴다.
		if isPrecompiledKernelImage(dipImage) && extractKernelImageVersion(dipImage) != prevVersion {
			return ""
		}
		return dipImage
	}
	variant := extractImageVariantSuffix(dipImage)
	if variant == "" {
		return ""
	}
	idx := strings.LastIndex(dipImage, ":")
	if idx < 0 {
		return ""
	}
	candidate := dipImage[:idx+1] + prevVersion + variant
	if !isVerifiedBuildTag(candidate) {
		return ""
	}
	return candidate
}

// jobContainerImage 는 Job pod template 의 첫 컨테이너 이미지를 반환한다.
func jobContainerImage(job *batchv1.Job) string {
	cs := job.Spec.Template.Spec.Containers
	if len(cs) > 0 {
		return cs[0].Image
	}
	return ""
}

// jobTargetsInstall 은 잔여 Job 이 지금 하려는 설치(이미지 + 목표 버전)와 같은 것인지 반환한다.
// 이미지만으로는 판정할 수 없다. apt/script 인스톨러는 같은 이미지가 모든 드라이버 버전을 설치하고
// 목표 버전은 DRIVER_VERSION env 로만 들어간다 — 그래서 지난 사이클이 남긴 완료된 Job 과 이번
// 사이클의 Job 이 이미지 상으로는 구별되지 않고, 판정을 이미지에만 맡기면 새 사이클이 그 Job 을
// 재사용해 실제 설치 없이 앞 Job 의 결과로 검증이 끝난다. DRIVER_VERSION 이 없는 Job(구 operator
// 산물)은 불일치로 본다 — 삭제 후 재생성이 안전한 쪽이다.
func jobTargetsInstall(job *batchv1.Job, image, version string) bool {
	return jobContainerImage(job) == image && jobDriverVersion(job) == version
}

// jobDriverVersion 은 Job pod template 첫 컨테이너의 DRIVER_VERSION env 값이다(없으면 "").
func jobDriverVersion(job *batchv1.Job) string {
	cs := job.Spec.Template.Spec.Containers
	if len(cs) == 0 {
		return ""
	}
	for _, e := range cs[0].Env {
		if e.Name == "DRIVER_VERSION" {
			return e.Value
		}
	}
	return ""
}

// jobComplete 는 Job 이 성공 종료했는지(Complete condition 또는 Succeeded>0) 반환한다.
func jobComplete(job *batchv1.Job) bool {
	for _, c := range job.Status.Conditions {
		if c.Type == batchv1.JobComplete && c.Status == corev1.ConditionTrue {
			return true
		}
	}
	return job.Status.Succeeded > 0
}

// finishedBeforeState 는 Job 이 DUS 가 지금 상태에 들어오기 전에 끝났는지다(완료·실패) — 지난 사이클·단계가 남긴
// Job 이다. install·rollback·설치 전 점검·reboot Job 은 노드 이름으로 이름이 정해지고 끝난 뒤 TTL 동안 남는다. 같은 상태
// 안의 재진입은 Job 이 상태 진입 뒤에 만들어져(끝난 시각도 그 뒤) 걸리지 않는다. 끝난 시각을 모르면 판단하지 않는다.
func finishedBeforeState(job *batchv1.Job, state *v1alpha1.DriverUpgradeState) bool {
	at := jobFinishedAt(job)
	return !at.IsZero() && at.Before(state.Status.LastTransitionTime.Time)
}

// jobFinishedAt 은 Job 이 끝난 시각이다 — 완료면 status.completionTime, 실패면 Failed 조건의 전이 시각이고 끝나지
// 않았거나 시각을 모르면 zero 다.
func jobFinishedAt(job *batchv1.Job) time.Time {
	if jobComplete(job) {
		if job.Status.CompletionTime == nil {
			return time.Time{}
		}
		return job.Status.CompletionTime.Time
	}
	for _, c := range job.Status.Conditions {
		if c.Type == batchv1.JobFailed && c.Status == corev1.ConditionTrue {
			return c.LastTransitionTime.Time
		}
	}
	return time.Time{}
}

// jobFailed 는 Job 이 hard failure(Failed condition, backoffLimit 소진 등)인지 반환한다.
func jobFailed(job *batchv1.Job) bool {
	for _, c := range job.Status.Conditions {
		if c.Type == batchv1.JobFailed && c.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

// containerTermination 은 Job 파드 컨테이너가 남긴 마지막 종료 기록이다.
type containerTermination struct {
	found    bool
	exitCode int32
	reason   string
	message  string
}

// jobPods 는 job 이 소유한 파드다. job-name 라벨로 고르고, job 에 UID 가 있으면 그 Job 이 controller 인
// 파드만 남긴다. 같은 이름 Job 을 지우고 다시 만든 직후에는 지워지는 중인 옛 파드가 같은 라벨로 남기 때문이다.
// UID 가 비어 있으면 소유 관계를 알 수 없어 라벨만 본다.
func (m *UpgradeStateMachine) jobPods(ctx context.Context, job *batchv1.Job) ([]corev1.Pod, error) {
	var pods corev1.PodList
	if err := m.List(ctx, &pods, client.InNamespace(job.Namespace),
		client.MatchingLabels{batchv1.JobNameLabel: job.Name}); err != nil {
		return nil, err
	}
	out := make([]corev1.Pod, 0, len(pods.Items))
	for i := range pods.Items {
		if job.UID != "" && !metav1.IsControlledBy(&pods.Items[i], job) {
			continue
		}
		out = append(out, pods.Items[i])
	}
	return out, nil
}

// jobPodWaiting 은 job 파드에서 container 가 기다리는 사유와 메시지다. 기다리는 컨테이너가 없으면 빈 값이다.
// 메시지는 여러 줄일 수 있어(pull 오류 문구 등) 이벤트용 한 줄로 접는다.
func (m *UpgradeStateMachine) jobPodWaiting(
	ctx context.Context, job *batchv1.Job, container string,
) (string, string, error) {
	pods, err := m.jobPods(ctx, job)
	if err != nil {
		return "", "", err
	}
	for i := range pods {
		for _, cs := range pods[i].Status.ContainerStatuses {
			if cs.Name == container && cs.State.Waiting != nil {
				return cs.State.Waiting.Reason, strings.Join(strings.Fields(cs.State.Waiting.Message), " "), nil
			}
		}
	}
	return "", "", nil
}

// jobTermination 은 job 파드들에서 container 이름의 가장 최근 종료 기록을 고른다. 현재 상태와
// 직전 상태(OnFailure 재시작 전)를 함께 본다. 파드가 없으면(TTL 정리 등) found=false 다.
func (m *UpgradeStateMachine) jobTermination(
	ctx context.Context, job *batchv1.Job, container string,
) (containerTermination, error) {
	pods, err := m.jobPods(ctx, job)
	if err != nil {
		return containerTermination{}, err
	}
	var best containerTermination
	var bestAt time.Time
	for i := range pods {
		for _, cs := range pods[i].Status.ContainerStatuses {
			if cs.Name != container {
				continue
			}
			for _, t := range []*corev1.ContainerStateTerminated{cs.State.Terminated, cs.LastTerminationState.Terminated} {
				if t == nil || (best.found && !t.FinishedAt.After(bestAt)) {
					continue
				}
				// 종료 메시지는 여러 줄일 수 있어(점검 Job 의 로그 꼬리 등) 상태 메시지·이벤트용 한 줄로 접는다.
				best = containerTermination{found: true, exitCode: t.ExitCode, reason: t.Reason,
					message: strings.Join(strings.Fields(t.Message), " ")}
				bestAt = t.FinishedAt.Time
			}
		}
	}
	return best, nil
}

// validationTimeoutFailedMessage 는 검증 예산이 끝나 Failed 로 갈 때의 메시지다. 상태 전이는
// cordon 을 그대로 두므로(벤더 광고가 0 일 때만 해제) 사람이 무엇을 해야 하는지를 적는다 —
// 설치된 버전이 목표와 달라 검증이 안 끝나는 경우(계열 최신이 깔린 첫 설치)가 대표 사례다.
// Failed 는 정책 변경을 다시 읽지 않으므로 재생성 단계를 적는다.
func validationTimeoutFailedMessage(state *v1alpha1.DriverUpgradeState) string {
	msg := fmt.Sprintf("검증 타임아웃(job): 수동 조치 필요 — 노드 드라이버가 목표 %s 와 다르면 "+
		"kubectl uncordon %s 뒤 DriverInstallPolicy spec.driver.version 을 설치된 버전으로 맞추거나 "+
		"allowDowngrade=true 로 두고, kubectl delete dus %s 로 DriverUpgradeState 를 재생성한다(Failed 상태는 정책을 "+
		"다시 읽지 않는다)", state.Status.DesiredVersion, state.Spec.NodeName, state.Name)
	if state.Status.Message != "" {
		msg += ". 마지막 검증: " + state.Status.Message
	}
	return msg
}
