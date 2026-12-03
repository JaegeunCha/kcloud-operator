// ============================================================
// state_machine_job.go: driver Job 모드 상태 핸들러 (Mode=job)
// 상세: state_machine.go 의 handleUpgrading/handleValidating/handleRollback 이 Mode=job 일 때
//       진입하는 대체 경로. "DS 이미지 patch + pod 삭제" 를 "install Job 생성/재생성" 으로,
//       "DS pod Ready 관찰" 을 "Job 성공 종료 + NDR 일치" 로 재정의한다.
//       install Job 의 신원은 이미지 + DRIVER_VERSION 두 값이다(jobTargetsInstall).
// 생성일: 2026-07-16 | 수정일: 2026-12-03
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
// 삭제 등)이 캐시에 남아 보이면 그 Job 을 재사용하거나 그 Job 의 결과로 검증·재부팅을 판정한다.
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

// loadedHostVersion 은 NDR 에서 이 DUS 의 vendor·model 과 맞고 모듈이 로드된 첫 장치의 드라이버 버전이다. 맞는
// 로드 장치나 NDR 이 없으면 빈 문자열이다. 로드되지 않은 장치는 보지 않는다 — 그 노드는 self-heal 재설치가 맡는다.
func (m *UpgradeStateMachine) loadedHostVersion(ctx context.Context, state *v1alpha1.DriverUpgradeState) (string, error) {
	var ndr v1alpha1.NodeDeviceReport
	if err := m.Get(ctx, types.NamespacedName{Name: state.Spec.NodeName}, &ndr); err != nil {
		return "", client.IgnoreNotFound(err)
	}
	for _, d := range ndr.Status.Devices {
		if strings.EqualFold(d.Vendor, state.Spec.Vendor) && DeviceModelMatches(d.Model, state.Spec.Model) &&
			d.DriverLoaded && d.DriverVersion != "" {
			return d.DriverVersion, nil
		}
	}
	return "", nil
}

// hostAheadJudged 는 정책이 HostAhead 판정 대상인지다 — 정책 버전이 있고 다운그레이드가 막혀 있다. 이 라인의 상태 기계는
// versionSource=Host 로 목표를 바꾸지 않으므로 그 값과 무관하다. handleHostAhead 가 관측이 빈 동안 머물지 정할 때도 쓴다.
func hostAheadJudged(policy *v1alpha1.DriverInstallPolicy) bool {
	return !policy.Spec.Driver.AllowDowngrade && policy.Spec.Driver.Version != ""
}

// hostDriverAhead 는 로드된 호스트 드라이버가 정책 버전보다 높고 다운그레이드가 막혀 있는지다. 버전을 파싱할 수 없으면
// (계열만 쓴 정책 등) 판정하지 않는다(종전 동작). 비교는 점으로 나뉜 숫자 기준이고 Debian revision 은 보지 않는다.
// 설치기의 다운그레이드 가드는 dpkg --compare-versions 라 revision 만 높은 호스트(정책 1.9.9-2, 호스트 1.9.9-3)는
// 여기서 멈추지 않고 사이클을 연다.
func (m *UpgradeStateMachine) hostDriverAhead(ctx context.Context, state *v1alpha1.DriverUpgradeState,
	policy *v1alpha1.DriverInstallPolicy) (string, bool, error) {
	if !hostAheadJudged(policy) {
		return "", false, nil
	}
	host, err := m.loadedHostVersion(ctx, state)
	if err != nil || !hostVersionAhead(host, policy.Spec.Driver.Version) {
		return "", false, err
	}
	return host, true, nil
}

// hostVersionAhead 는 호스트 버전 host 가 정책 버전 policyVersion 보다 높은지다(hostDriverAhead 의 비교). 어느 쪽이든 빈
// 값이거나 파싱할 수 없으면 거짓이다.
func hostVersionAhead(host, policyVersion string) bool {
	want, err := utilversion.ParseGeneric(policyVersion)
	if err != nil {
		return false
	}
	got, err := utilversion.ParseGeneric(host)
	return err == nil && got.GreaterThan(want)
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

	desiredImage := policy.Spec.Driver.Image
	desiredVersion := state.Status.DesiredVersion
	if desiredVersion == "" {
		desiredVersion = policy.Spec.Driver.Version
	}

	// Q2: 업그레이드 착수 시점에 rollback 대상(이전 버전 이미지)을 캡처한다. Job 모드는 상주
	// DS 가 없어 이전 이미지를 읽을 소스가 없으므로, previousImageFor 로 고른다(ngc 는 이 노드의 설치 기록,
	// 그 밖에는 DIP image 의 variant 접미사 + PreviousVersion 재구성). 고르지 못하면 빈 값 유지 → rollback 은
	// Failed(안전). handleRollbackJob 과 같은 함수를 써야 두 자리가 갈리지 않는다.
	captureJobPreviousImage(state, policy)

	// 롤백 보류 중 복구 사이클과 롤백 사이클의 재부팅 뒤 재진입은 보류 목표가 아니라 되돌린 버전을
	// 설치한다. 정책 이미지는 태그에 정책 목표 버전을 담을 수 있어(ngc) 롤백과 같은 이전 이미지를 쓴다.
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

	// 이 Upgrading 진입 전에 끝난 같은 목표 Job(지난 사이클·재부팅 전, finishedBeforeState)은 지우고 다시 만든다 —
	// 재사용하면 설치 없이 검증으로 가 검증 시한 뒤 실패한다.
	if finishedBeforeState(&job, state) {
		logger.Info("같은 목표의 install Job 이 이 상태 진입 전에 끝남 — 삭제 후 재생성", "job", jobName)
		if err := m.deleteInstallJob(ctx, &job); client.IgnoreNotFound(err) != nil {
			return false, 0, fmt.Errorf("잔여 install Job 삭제 실패: %w", err)
		}
		return true, 5 * time.Second, nil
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

	// hard failure: backoffLimit 소진(Failed condition) → CrashLoop 과 동일 취급.
	// activeDeadlineSeconds 초과도 여기로 들어온다(DeadlineExceeded).
	if jobFound && jobFailed(&job) {
		if policy.Spec.UpgradePolicy != nil && policy.Spec.UpgradePolicy.RollbackOnFailure {
			return m.transitionTo(state, v1alpha1.UpgradeStateRollback, "install Job 실패: 롤백 시작", 0)
		}
		return m.jobTransitionToFailed(ctx, state, "install Job 실패(backoffLimit 소진): 수동 조치 필요")
	}

	// install Job 이 아직 돌고 있으면 검증 예산을 쓰지 않는다. Job 에는 자기 시한
	// (activeDeadlineSeconds, 기본 30m)이 있고 초과하면 위 실패 분기가 받는다. 여기서 별도
	// 시계를 돌리면 정상 진행 중인 설치를 실패로 단정한다 — 라이브에서 관측한 사례: apt 로 313MB 를
	// 받는 도중 검증 예산 10분이 끝나면 롤백으로 밀려나고, 그 롤백이 없는 이미지를 집으면 노드가 굳는다.
	// 기다려도 같은 결과인 경우만 handleUnfinishedInstallJob 이 먼저 끝낸다.
	if jobFound && !jobComplete(&job) {
		return m.handleUnfinishedInstallJob(ctx, state, policy, &job)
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
		if policy.Spec.UpgradePolicy != nil && policy.Spec.UpgradePolicy.RollbackOnFailure {
			return m.transitionTo(state, v1alpha1.UpgradeStateRollback, "검증 타임아웃(job): 롤백 시작", 0)
		}
		return m.jobTransitionToFailed(ctx, state, "검증 타임아웃(job): 수동 조치 필요")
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
	for _, v := range defaultValidators {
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

// handleUnfinishedInstallJob 은 끝나지 않은 install Job 을 본다. 설치기가 계약 종료 코드(contractExitCause: hold 충돌,
// 저장소에 요청 버전 없음)로 끝냈거나 설치 이미지를 installPullGrace 넘게 받지 못하면 OnFailure 재시작·Job 시한을 기다리지 않고
// Job 을 지운 뒤 실패로 마무리한다 — 기다려도 같은 결과다. rollback Job 이 이미지를 받지 못하면 다시 롤백하지 않고
// Failed 다. 그 밖에는 완료를 기다린다.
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
	// 계약 밖 정책의 같은 종료 코드(ngc 의 4 등)는 종전대로 재시작·Job 시한을 기다린다.
	if c := contractExitCause(policy, term); c != "" {
		return m.stopInstallJob(ctx, state, policy, job, c)
	}
	pull, err := m.installImageNotPulled(ctx, job)
	if err != nil {
		return false, 0, fmt.Errorf("install Job 파드 조회 실패: %w", err)
	}
	switch {
	case pull == "":
		logf.FromContext(ctx).Info("install Job 진행 중 — 완료 대기", "job", job.Name)
		return true, 10 * time.Second, nil
	case state.Status.RollbackAttempts > 0:
		// 이 사이클에 rollback Job 을 만들었다 — 지금 Job 은 되돌린 버전을 설치하는 Job 이다. 다시 롤백해도 같은 이미지를
		// 받으므로 롤백하지 않는다. 롤백 원인은 직전 상태(롤백 시작 메시지)로 잇는다.
		if err := m.deleteInstallJob(ctx, job); client.IgnoreNotFound(err) != nil {
			return false, 0, fmt.Errorf("rollback Job 삭제 실패: %w", err)
		}
		msg := withCause(withCause("rollback Job 실패: 수동 조치 필요", pull), lastStatusCause(state))
		metrics.RecordUpgradeComplete(state.Spec.Vendor, "failure")
		m.Recorder.Eventf(state, corev1.EventTypeWarning, "RollbackFailed", "%s (node=%s)", msg, state.Spec.NodeName)
		return m.jobTransitionToFailed(ctx, state, msg)
	}
	return m.stopInstallJob(ctx, state, policy, job, pull)
}

// stopInstallJob 은 끝나지 않은 install Job 을 지우고 cause 로 실패를 마무리한다. 되돌릴 이전 버전이 있고
// rollbackOnFailure 면 롤백, 아니면 Failed 다 — 첫 설치를 롤백 단계로 보내면 "이전 버전 없음" 으로 끝나 원인을 덮는다.
// 지운 Job 이 캐시에 남아 있으면 롤백이 그것을 진행 중인 롤백 Job 으로 읽으므로, 롤백으로 가면 다시 보기까지 간격을 둔다.
func (m *UpgradeStateMachine) stopInstallJob(
	ctx context.Context,
	state *v1alpha1.DriverUpgradeState,
	policy *v1alpha1.DriverInstallPolicy,
	job *batchv1.Job,
	cause string,
) (bool, time.Duration, error) {
	if err := m.deleteInstallJob(ctx, job); client.IgnoreNotFound(err) != nil {
		return false, 0, fmt.Errorf("install Job 삭제 실패: %w", err)
	}
	m.Recorder.Eventf(state, corev1.EventTypeWarning, "InstallJobFailed",
		"노드 %s install Job 실패: %s", state.Spec.NodeName, cause)
	if state.Status.PreviousVersion != "" && policy.Spec.UpgradePolicy != nil && policy.Spec.UpgradePolicy.RollbackOnFailure {
		return m.transitionTo(state, v1alpha1.UpgradeStateRollback, withCause("install Job 실패: 롤백 시작", cause),
			installJobRecheckDelay)
	}
	metrics.RecordUpgradeComplete(state.Spec.Vendor, "failure")
	return m.jobTransitionToFailed(ctx, state, withCause("install Job 실패: 수동 조치 필요", cause))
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

// contractExitCause 는 install 컨테이너가 설치기 계약 종료 코드로 끝났을 때의 원인 문구(종료 메시지, 비면 그 코드의 기본
// 사유)이고, 종료 기록이 없거나 계약 밖이면 빈 값이다. 3(hold 충돌)은 NVIDIA apt 설치기, 4(저장소에 요청 버전 없음)는
// NVIDIA·Furiosa apt 설치기만의 계약이다 — 그 밖의 설치기(ngc, Tenstorrent 의 script 등)는 같은 코드를 다른 뜻으로 낼 수
// 있다. 이 라인에는 설치 전 점검 Job 이 없어 hold 충돌은 cordon·drain 뒤 install Job 에서 드러난다.
func contractExitCause(policy *v1alpha1.DriverInstallPolicy, term containerTermination) string {
	if !term.found || policy.Spec.Driver.Installer != v1alpha1.DriverInstallerAPT {
		return ""
	}
	nvidia := strings.EqualFold(policy.Spec.Vendor, "nvidia")
	cause := ""
	switch {
	case term.exitCode == driverjob.ExitCodeHostPackageConflict && nvidia:
		cause = holdConflictDefaultCause
	case term.exitCode == driverjob.ExitCodeVersionUnavailable && (nvidia || strings.EqualFold(policy.Spec.Vendor, "furiosa")):
		cause = versionUnavailableDefaultCause
	default:
		return ""
	}
	if term.message != "" {
		return term.message
	}
	return cause
}

// containerTermination 은 Job 파드 컨테이너가 남긴 마지막 종료 기록이다.
type containerTermination struct {
	found    bool
	exitCode int32
	message  string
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
				// 종료 메시지는 여러 줄일 수 있어 상태 메시지·이벤트용 한 줄로 접는다.
				best = containerTermination{found: true, exitCode: t.ExitCode,
					message: strings.Join(strings.Fields(t.Message), " ")}
				bestAt = t.FinishedAt.Time
			}
		}
	}
	return best, nil
}

const (
	// holdConflictDefaultCause 는 종료 코드 3(hold 충돌)인데 종료 메시지가 비었을 때의 원인 문구다.
	holdConflictDefaultCause = "hold 된 호스트 패키지가 드라이버 설치를 막는다(종료 메시지 없음)"
	// versionUnavailableDefaultCause 는 종료 코드 4(저장소에 요청 버전 없음)인데 종료 메시지가 비었을 때의 원인 문구다.
	versionUnavailableDefaultCause = "설치기 저장소에 요청한 드라이버 버전이 없다(종료 메시지 없음)"
	// installJobRecheckDelay 는 install Job 을 지운 뒤 다시 보기까지의 간격이다.
	installJobRecheckDelay = 5 * time.Second
	// installPullGrace 는 install·rollback Job 이 설치 이미지를 받지 못해도 기다리는 시간이다 — kubelet 의 pull 재시도
	// 간격이 상한(5분)에 닿는 한 주기다. 넘기면 Job 시한(기본 30분)까지 cordon 한 채 기다리지 않는다.
	installPullGrace = 5 * time.Minute
)

// withCause 는 msg 뒤에 원인을 붙인다. 원인이 없으면 msg 그대로다.
func withCause(msg, cause string) string {
	switch {
	case cause == "":
		return msg
	case msg == "":
		return cause
	}
	return msg + " — " + cause
}

// lastStatusCause 는 롤백 소진·rollback Job pull 실패 메시지에 이어 붙일 직전 상태 메시지다(롤백 전이에 실린 설치 원인,
// rollback Job 의 Validating 이면 그 원인을 이은 롤백 시작 메시지). 비면 빈 값.
func lastStatusCause(state *v1alpha1.DriverUpgradeState) string {
	if state.Status.Message == "" {
		return ""
	}
	return "직전 상태: " + state.Status.Message
}

// imagePullFailure 는 kubelet 이 컨테이너 이미지를 받지 못해 기다리는 사유인지다.
func imagePullFailure(reason string) bool {
	switch reason {
	case "ErrImagePull", "ImagePullBackOff", "InvalidImageName", "ErrImageNeverPull":
		return true
	}
	return false
}

// jobStartedAt 은 Job 이 시작된 시각이다(install·rollback Job 의 pull 유예 기준). Status.StartTime 이 없으면 생성
// 시각이고, 둘 다 없으면 영(zero) 시각이다.
func jobStartedAt(job *batchv1.Job) time.Time {
	if job.Status.StartTime != nil {
		return job.Status.StartTime.Time
	}
	return job.CreationTimestamp.Time
}

// jobPods 는 job 이 소유한 파드다. job-name 라벨로 고르고(1.26 의 Job 컨트롤러는 batch.kubernetes.io/job-name 을 붙이지
// 않아 옛 라벨을 쓴다), job 에 UID 가 있으면 그 Job 이 controller 인 파드만 남긴다. 같은 이름 Job 을 지우고 다시 만든
// 직후에는 지워지는 중인 옛 파드가 같은 라벨로 남기 때문이다. UID 가 비어 있으면 소유 관계를 알 수 없어 라벨만 본다.
func (m *UpgradeStateMachine) jobPods(ctx context.Context, job *batchv1.Job) ([]corev1.Pod, error) {
	var pods corev1.PodList
	if err := m.List(ctx, &pods, client.InNamespace(job.Namespace),
		client.MatchingLabels{"job-name": job.Name}); err != nil {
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
	if prevVersion == "" {
		metrics.RecordUpgradeComplete(state.Spec.Vendor, "failure")
		m.Recorder.Eventf(state, corev1.EventTypeWarning, "RollbackFailed",
			"롤백할 이전 버전 없음(job): 수동 조치 필요 (node=%s)", state.Spec.NodeName)
		return m.jobTransitionToFailed(ctx, state, "이전 버전 없음(job): 수동 조치 필요")
	}
	markRolledBack(state, policy)

	// rollback 대상 이미지: 캡처된 PreviousImage 우선, 없으면 previousImageFor(ngc 는 설치 기록, 그 밖에는 DIP
	// variant 재구성).
	prevImage := state.Status.PreviousImage
	if prevImage == "" {
		prevImage = previousImageFor(state, policy, prevVersion)
	}
	if prevImage == "" {
		metrics.RecordUpgradeComplete(state.Spec.Vendor, "failure")
		m.Recorder.Eventf(state, corev1.EventTypeWarning, "RollbackRefused",
			"이전 이미지 미보유 + variant 재구성 실패(job): 수동 조치 필요 (node=%s)", state.Spec.NodeName)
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
			// rollback Job 도 실패했거나 이 Rollback 진입 전에 끝난 Job(지난 롤백 시도) → 삭제해 다음 사이클에서
			// 재시도(재생성 시 카운트). 끝난 Job 을 재사용하면 롤백 설치 없이 검증으로 간다.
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
	// installer 자신의 다운그레이드 가드가 거부해 롤백이 무동작이 된다(라이브 관측).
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

// captureJobPreviousImage 는 Q2 에 따라 rollback 대상 이미지(previousImageFor)를 DUS status 에 캡처한다.
// 이미 캡처됐거나 PreviousVersion 이 없으면 no-op. 고를 이미지가 없으면(재구성 실패) 비워 둔다.
func captureJobPreviousImage(state *v1alpha1.DriverUpgradeState, policy *v1alpha1.DriverInstallPolicy) {
	if state.Status.PreviousImage != "" || state.Status.PreviousVersion == "" {
		return
	}
	if candidate := previousImageFor(state, policy, state.Status.PreviousVersion); candidate != "" {
		state.Status.PreviousImage = candidate
	}
}

// previousImageFor 는 되돌릴 버전 prevVersion 을 설치할 이미지다. ngc 정책(recordedImagePolicy)은 이 노드가 그 버전을
// 검증까지 마친 이미지(lastInstalledImage)를 쓴다 — 새 정책 이미지의 빌드 개정으로 재구성하면 없는 태그(…:2.11.0-v2)가
// 나오고, 규칙 밖 태그는 재구성하지 못한다. 저장소가 정책 이미지와 다른 기록(옮기기 전 레지스트리일 수 있음)은 쓰지
// 않는다. 그 밖에는 종전대로 reconstructPrevImage 다(입력은 policy.Spec.Driver.Image).
func previousImageFor(state *v1alpha1.DriverUpgradeState, policy *v1alpha1.DriverInstallPolicy, prevVersion string) string {
	d := policy.Spec.Driver
	rec := state.Status.LastInstalledImage
	if recordedImagePolicy(policy) && prevVersion != "" && state.Status.LastInstalledVersion == prevVersion &&
		rec != "" && imageRepository(rec) == imageRepository(d.Image) {
		return rec
	}
	return reconstructPrevImage(d.Image, d.Installer, prevVersion)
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

// recordedImagePolicy 는 이미지가 드라이버 버전을 담는 정책(ngc)인지다 — 롤백 대상 이미지를 설치 기록에서
// 고른다(previousImageFor).
func recordedImagePolicy(policy *v1alpha1.DriverInstallPolicy) bool {
	return policy.Spec.Driver.Installer == v1alpha1.DriverInstallerNGC
}

// reconstructPrevImage 는 desired 이미지의 variant 접미사(-vN)와 prevVersion 을 결합해
// 이전 버전 이미지를 재구성한다. variant 미검출/검증 실패 시 빈 문자열.
func reconstructPrevImage(dipImage, installer, prevVersion string) string {
	if dipImage == "" || prevVersion == "" {
		return ""
	}
	// apt/script 인스톨러는 이미지가 버전을 담지 않는다 — 드라이버 버전은 DRIVER_VERSION 환경
	// 변수로 들어간다. 그런데도 태그를 버전으로 갈아 끼우면 레지스트리에 없는 이미지가 만들어지고,
	// rollback Job 이 ImagePullBackOff 로 앉아 노드가 cordon 상태로 고착된다(라이브 실측).
	// 되돌릴 대상은 같은 이미지 + 이전 버전이다.
	if installer != v1alpha1.DriverInstallerNGC {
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

// jobTargetsInstall 은 잔여 Job 이 지금 하려는 설치(이미지 + 목표 버전)와 같은 것인지 반환한다. 이미지만으로는
// 판정할 수 없다 — apt/script 인스톨러는 같은 이미지가 모든 드라이버 버전을 설치하고 목표 버전은 DRIVER_VERSION
// env 로만 들어가므로, 지난 사이클이 남긴 완료된 Job 과 이번 사이클의 Job 이 이미지 상으로는 구별되지 않는다.
// 라이브 클러스터에서 관측한 순서: 595.84 사이클 종료 12초 뒤 시작한 580.173.02 사이클이 앞 사이클의 완료된 Job
// 을 재사용해, 580 설치를 한 번도 만들지 않은 채 validator 가 앞 Job 의 결과를 10분간 채점한다. DRIVER_VERSION
// 이 없는 Job(구 operator 산물)은 불일치로 본다 — 삭제 후 재생성이 안전한 쪽이다.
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
// Job 이다. install·rollback·reboot Job 은 노드 이름으로 이름이 정해지고 끝난 뒤 TTL 동안 남는다. 같은 상태 안의 재진입은
// Job 이 상태 진입 뒤에 만들어져(끝난 시각도 그 뒤) 걸리지 않는다. 끝난 시각을 모르면 판단하지 않는다.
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
