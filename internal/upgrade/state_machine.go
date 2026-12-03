// ============================================================
// state_machine.go: Driver Upgrade 상태 머신
// 상세: NVIDIA GPU Operator 참조, 노드별 드라이버 업그레이드 상태 전이를 관리
//       Idle → UpgradeRequired → PreFlight → Cordoning → Draining →
//       Upgrading → Validating → Uncordoning → Idle (실패 시 Rollback)
//       Rollback 도 maxRollbackAttempts 초과 시 터미널 Failed 로 전이 (자동 복구 중단).
// 생성일: 2026-04-13 | 수정일: 2026-12-03
// ============================================================

package upgrade

import (
	"context"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"

	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	v1alpha1 "kcloud-operator/api/v1alpha1"
	"kcloud-operator/internal/driverjob"
	"kcloud-operator/internal/intent"
	"kcloud-operator/internal/metrics"
	"kcloud-operator/internal/naming"
	"kcloud-operator/internal/validator"
)

const driverUpgradingLabelKey = "npu.ai/driver-upgrading"

// driverUpgradingBlockingLabelKey 는 detector / device-plugin 등 driver pod 의 rmmod 와
// 충돌할 수 있는 워크로드의 spawn 을 차단하는 좁은 lifecycle 의 라벨이다.
// driver-upgrading 라벨이 사이클 전체 (Cordoning ~ Uncordoning) 에 걸친 추적용이라면,
// 이 라벨은 Cordoning 진입 시 추가되고 Validating 진입 시점에 제거된다.
// Validating 부터 detector 가 다시 spawn 가능 → NDR 갱신 → DriverModuleValidator
// 통과 → Validating 데드락 차단.
const driverUpgradingBlockingLabelKey = "npu.ai/driver-upgrading-blocking"

// DriverUpgradingLabelKey 는 외부 패키지(controller 의 stuck-label sweep / defer cleanup)가
// 동일한 라벨을 가리키도록 노출하는 상수다. 절대 다른 키와 혼용 금지.
const DriverUpgradingLabelKey = driverUpgradingLabelKey

// DriverUpgradingBlockingLabelKey 는 좁은 lifecycle 의 detector 차단 라벨을 외부 패키지에
// 노출한다. detector DS nodeAffinity / sweep / defer cleanup 가 이 키를 참조한다.
const DriverUpgradingBlockingLabelKey = driverUpgradingBlockingLabelKey

// quiesceOnDriverUpgradeLabelKey 는 driver upgrade cycle 동안 자동으로 scale=0 으로 quiesce
// 하고 cycle 종료 시 원래 replicas 로 복구할 Deployment 를 식별하는 opt-in 라벨 키이다.
// gpu-stress 같은 NodeAffinity reject 로 Failed Pod 가 누적되는 테스트/내부 워크로드만 라벨을
// 붙이고 production critical workload 는 PDB + drain 표준 흐름을 따른다.
const quiesceOnDriverUpgradeLabelKey = "npu.ai/quiesce-on-driver-upgrade"

// QuiesceOnDriverUpgradeLabelKey 는 외부 패키지(test/manifest)가 동일한 라벨을 가리키도록
// 노출하는 상수다.
const QuiesceOnDriverUpgradeLabelKey = quiesceOnDriverUpgradeLabelKey

// QuiesceReplicasBackupAnnotation 은 quiesce 시 Deployment 의 원래 replicas 값을 dual-write
// 하는 annotation 키다. DUS.Status.QuiescedDeployments 백업과 함께
// 저장되어 operator restart 후 status 손실 시 fallback 복구 경로로 활용된다.
// 값은 base-10 정수 문자열 (예: "3").
const QuiesceReplicasBackupAnnotation = "npu.ai/replicas-backup"

// cordonOwnerAnnotationKey 는 이 상태머신이 직접 노드를 unschedulable 로 뒤집었을 때만 노드에
// 남기는 소유권 표식이며 값은 그 cordon 을 건 DUS 이름이다.
// 왜 라벨이 아니라 별도 annotation 인가: driver-upgrading 라벨은 Failed 전이 시점에
// clearUpgradingLabel 이 지운다(device-plugin 재스케줄 목적). 그래서 Failed 에 도달한 뒤에는
// 라벨로 "이 cordon 이 우리 것인가" 를 물을 수 없다. 표식의 수명이 cordon 의 수명과 같아야 한다.
const cordonOwnerAnnotationKey = "npu.ai/cordoned-by-driver-upgrade"

// failedCordonRecheckInterval 은 Failed 에서 cordon 해제를 보류했을 때(벤더 광고가 아직 0 이
// 아님) 광고를 다시 볼 주기다. 보류에는 재진입이 없으면 의미가 없다 — 광고는 device-plugin 이
// 뒤늦게 재시작하며 떨어질 수 있다.
const failedCordonRecheckInterval = 60 * time.Second

// hostnameLabelKey 는 deploymentTargetsNode 가 nodeSelector / nodeAffinity 매칭에 사용하는
// Kubernetes 표준 노드 hostname 라벨 키다.
const hostnameLabelKey = "kubernetes.io/hostname"

// labelValueTrue 는 boolean 라벨/어노테이션 값으로 사용하는 "true" 문자열이다.
const labelValueTrue = "true"

// defaultIdleCooldown 은 UpgradePolicy.IdleCooldownSeconds 가 nil 일 때 적용되는 기본값이다.
// Idle 진입 후 이 시간 동안은 신규 upgrade trigger 를 거부 (requeue) 하여
// rolling-update 테스트에서 연속 trigger 가 mid-state 로 오인되는 것을 막는다.
// IdleCooldownSeconds 를 0 또는 음수로 두면 cooldown 비활성화.
const defaultIdleCooldown = 10 * time.Second

// UpgradeStateMachine은 노드별 드라이버 업그레이드 상태 전이를 담당합니다.
type UpgradeStateMachine struct {
	client.Client
	// APIReader 는 캐시 없는 읽기 경로다. install·rollback·reboot Job 의 재사용 판단, Validating 의 install Job 조회, 재부팅
	// 시도를 세기 전의 DUS 신선도 확인(staleCopy)이 이것으로 읽는다(liveReader, nil 이면 캐시 Client).
	APIReader client.Reader
	Recorder  record.EventRecorder
}

// TransitionState는 현재 DriverUpgradeState를 읽어 다음 상태로 전이합니다.
// 반환값: requeue 여부, requeueAfter 시간, 에러
func (m *UpgradeStateMachine) TransitionState(
	ctx context.Context,
	state *v1alpha1.DriverUpgradeState,
	policy *v1alpha1.DriverInstallPolicy,
) (requeue bool, requeueAfter time.Duration, err error) {
	logger := logf.FromContext(ctx).WithValues(
		"node", state.Spec.NodeName,
		"vendor", state.Spec.Vendor,
		"state", state.Status.State,
	)
	logger.Info("TransitionState 호출")

	// reconcile 진입 시 broken PreviousImage 를 안전하게 정리한다.
	// operator restart / 이전 버전 배포로 인해 plain tag (예: ":580.142") 가
	// PreviousImage 에 잔류하는 경우 rollback 시 broken Pod 으로 회귀하는 것을 방지.
	if brokenPreviousImage(state, policy) {
		logger.Info("Broken PreviousImage cleared for safety", "previousImage", state.Status.PreviousImage)
		state.Status.PreviousImage = ""
		if err := m.Status().Update(ctx, state); err != nil {
			return false, 0, err
		}
	}

	// 현재 상태를 Prometheus 메트릭에 기록
	metrics.SetUpgradeState(state.Spec.NodeName, state.Spec.Vendor, state.Status.State)

	// 판정 전후 상태가 모두 사이클을 닫은 상태면 판정 뒤에 이 DUS 가 건 cordon 을 푼다(releaseClosedStateCordon).
	// 판정이 사이클을 열면 cordon 은 그 사이클로 이어진다.
	defer m.releaseClosedStateCordon(ctx, state, state.Status.State, &err)

	switch state.Status.State {
	case "", v1alpha1.UpgradeStateIdle:
		return m.handleIdle(ctx, state, policy)
	case v1alpha1.UpgradeStateRequired:
		return m.handleUpgradeRequired(ctx, state, policy)
	case v1alpha1.UpgradeStatePreFlight:
		return m.handlePreFlight(ctx, state, policy)
	case v1alpha1.UpgradeStateCordoning:
		return m.handleCordoning(ctx, state)
	case v1alpha1.UpgradeStateDraining:
		return m.handleDraining(ctx, state, policy)
	case v1alpha1.UpgradeStateUpgrading:
		return m.handleUpgrading(ctx, state, policy)
	case v1alpha1.UpgradeStateValidating:
		// install 성공 후 cross-major 로 커널 모듈 교체에 재부팅이 필요하면(NDR.needsReboot),
		// validator 체인 앞에서 RebootRequired 로 분기(재부팅 전엔 validator 가 구 버전을 보고 실패).
		// 마커가 없으면 이 분기를 절대 타지 않는다 — 근거 없는 재부팅은 고착보다 나쁘다.

		// 마커가 있을 때 남는 문제는 그 관측을 믿어도 되는가다: 재부팅 후 install Job 이 host
		// 마커를 소거해도 NDR 반영은 detector 스캔주기(30s)만큼 지연되어, stale-true 를 읽으면
		// "재부팅이 안 먹혔다"로 오판→MaxReboots 초과→Failed 가 된다(실측 25~30s > requeue 20s).
		// 그래서 rebootMarkerIsFresh 가 "이번 install Job 완료보다 나중 관측인가"로 가른다.
		if need, nerr := m.nodeNeedsReboot(ctx, state.Spec.NodeName, state.Spec.Vendor, state.Spec.Model); nerr == nil &&
			need && m.rebootMarkerIsFresh(ctx, state) {
			return m.transitionTo(state, v1alpha1.UpgradeStateRebootRequired,
				"cross-major: 커널 모듈 교체 위해 노드 재부팅 필요", 0)
		}
		return m.handleValidating(ctx, state, policy)
	case v1alpha1.UpgradeStateRebootRequired:
		return m.handleRebootRequired(ctx, state, policy)
	case v1alpha1.UpgradeStateRebooting:
		return m.handleRebooting(ctx, state, policy)
	case v1alpha1.UpgradeStateUncordoning:
		return m.handleUncordoning(ctx, state)
	case v1alpha1.UpgradeStateRollback:
		return m.handleRollback(ctx, state, policy)
	case v1alpha1.UpgradeStateFailed:
		return m.handleFailed(ctx, state)
	case v1alpha1.UpgradeStateUnverifiedVersion:
		// terminal: verifiedVersions 화이트리스트에 없는 버전 — DS image patch 없이 대기.
		// 이 상태는 스스로 나오지 않는다. DIP.spec.verifiedVersions 를 고친 뒤 DUS 를 삭제하면 다시 판정한다.
		logger.Info("UnverifiedVersion 터미널 상태 — DIP.spec.verifiedVersions 수정 뒤 DUS 삭제로 다시 판정 (수동 조치)",
			"node", state.Spec.NodeName, "desiredVersion", state.Status.DesiredVersion)
		return true, 60 * time.Second, nil
	case v1alpha1.UpgradeStateHostAhead:
		return m.handleHostAhead(ctx, state, policy)
	case v1alpha1.UpgradeStateKernelNotAllowed, v1alpha1.UpgradeStatePassthroughReserved:
		return m.handleStoppedBeforeCycle(ctx, state, policy)
	default:
		logger.Info("알 수 없는 상태, Idle로 리셋", "state", state.Status.State)
		return m.transitionTo(state, v1alpha1.UpgradeStateIdle, "알 수 없는 상태 리셋", 60*time.Second)
	}
}

// ─────────────────────────────────────────────
// 상태 핸들러
// ─────────────────────────────────────────────

// markRolledBack 은 이 사이클의 목표를 롤백한 버전으로 기록한다. 같은 목표를 이미 기록했으면
// (잔여 Job 정리 등으로 Rollback 에 다시 들어온 경우) 롤백을 시작할 때의 generation 을 지키고,
// 같은 사이클의 두 번째 롤백은 DesiredVersion 이 이미 이전 버전이라 덮지 않는다.
func markRolledBack(state *v1alpha1.DriverUpgradeState, policy *v1alpha1.DriverInstallPolicy) {
	if state.Status.DesiredVersion == "" || state.Status.DesiredVersion == state.Status.PreviousVersion ||
		state.Status.RolledBackVersion == state.Status.DesiredVersion {
		return
	}
	state.Status.RolledBackVersion = state.Status.DesiredVersion
	state.Status.RolledBackGeneration = policy.Generation
}

// releaseRollbackHold 는 보류가 더는 맞지 않으면 기록을 지운다. 목표나 정책 generation 이 바뀐
// 경우와, 노드 버전(currentVersion, 컨트롤러가 NDR 로 동기화)이 보류 목표와 같아진 경우(호스트에서
// 직접 설치 등)다. 두 경우가 겹치면 도달 문구를 남긴다.
func releaseRollbackHold(state *v1alpha1.DriverUpgradeState, policy *v1alpha1.DriverInstallPolicy, desired string) {
	held := state.Status.RolledBackVersion
	switch {
	case held == "":
		return
	case state.Status.CurrentVersion == held:
		state.Status.Message = fmt.Sprintf("롤백 보류 해제(노드가 보류 목표 %s 에 도달)", held)
	case held != desired || state.Status.RolledBackGeneration != policy.Generation:
		state.Status.Message = fmt.Sprintf("롤백 보류 해제(목표 또는 정책 generation 변경): 이전 보류 목표 %s", held)
	default:
		return
	}
	state.Status.RolledBackVersion = ""
	state.Status.RolledBackGeneration = 0
}

// holdAfterRollback 은 같은 정책에서 이미 롤백한 목표면 true 를 반환해 사이클을 열지 않게 한다.
// 열면 같은 실패와 롤백이 cooldown 간격으로 반복된다. 정책 spec 을 바꾸거나 DUS 를 지우면 다시 시도한다.
// 경고 이벤트는 메시지가 바뀔 때 한 번만 낸다.
func (m *UpgradeStateMachine) holdAfterRollback(
	state *v1alpha1.DriverUpgradeState,
	policy *v1alpha1.DriverInstallPolicy,
	desiredVersion, currentVersion string,
) bool {
	if state.Status.RolledBackVersion == "" || state.Status.RolledBackVersion != desiredVersion ||
		state.Status.RolledBackGeneration != policy.Generation {
		return false
	}
	msg := fmt.Sprintf("목표 %s 는 롤백한 버전 — 정책 spec 변경 또는 DUS 삭제 전까지 재시도 보류(현재 %s)",
		desiredVersion, currentVersion)
	if state.Status.Message != msg {
		state.Status.Message = msg
		m.Recorder.Eventf(state, corev1.EventTypeWarning, "UpgradeHeldAfterRollback", "%s", msg)
	}
	return true
}

// heldRestoreVersion 은 롤백 보류 중 자가 복구가 다시 설치할 버전이다 — 롤백이 복원하고 검증까지 마친 버전
// (lastInstalledVersion), 그 기록이 없거나 보류 목표 자체면(롤백이 끝나지 못해 기록이 롤백 전 설치의 버전으로 남음)
// 롤백 대상이던 previousVersion 이다. NDR 에서 동기화한 currentVersion 은 쓰지 않는다: 커널이 바뀌어 모듈이 내려간
// 노드에서 detector 가 오래된 dpkg 값을 보고하면 없는 이미지를 설치하게 된다.
// 보류가 없거나 복원 버전을 모르면 빈 값이고, 호출부는 정책 목표를 설치한다.
func heldRestoreVersion(state *v1alpha1.DriverUpgradeState) string {
	if state.Status.RolledBackVersion == "" {
		return ""
	}
	if v := state.Status.LastInstalledVersion; v != "" && v != state.Status.RolledBackVersion {
		return v
	}
	return state.Status.PreviousVersion
}

// startHeldRestore 는 롤백 보류 중 드라이버가 내려간 노드의 복구 사이클을 연다. 실패한 보류 목표가
// 아니라 롤백이 복원한 버전(restored)을 다시 설치한다. 보류 기록과 previousVersion 은 남긴다 —
// 재설치가 실패하면 같은 버전으로 롤백하고, 끝나면 보류가 그대로 이어진다.
// 허용 목록(verifiedVersions)은 보지 않는다. 노드가 쓰던 버전이라 새 목표가 아니다. 사이클 앞 게이트(beforeCycleGate)는 다른
// 사이클 진입점과 같이 먼저 본다.
func (m *UpgradeStateMachine) startHeldRestore(ctx context.Context, state *v1alpha1.DriverUpgradeState,
	policy *v1alpha1.DriverInstallPolicy, restored string) (bool, time.Duration, error) {
	if wait, after, err := m.beforeCycleGate(ctx, state, policy); err != nil || wait {
		return wait, after, err
	}
	held := state.Status.RolledBackVersion
	state.Status.DesiredVersion = restored
	state.Status.PreviousVersion = restored
	state.Status.PreviousImage = ""
	state.Status.RollbackAttempts = 0
	resetRebootTracking(&state.Status) // 새 사이클: 재부팅 카운터·마커 초기화
	m.Recorder.Eventf(state, corev1.EventTypeNormal, "InstallRequired",
		"Job 모드 복구 필요(driverLoaded=false): 롤백 보류 중이라 보류 목표 %s 대신 복원 버전 %s 재설치", held, restored)
	return m.transitionTo(state, v1alpha1.UpgradeStateRequired,
		fmt.Sprintf("Job 모드 복구(롤백 보류 중): %s 재설치", restored), 0)
}

// kernelNotAllowedMessage 는 커널이 허용 목록 밖일 때의 사유 문구이고, 허용이거나 목록이 비거나 커널이 아직 보고되지
// 않았으면(kernelPending) 빈 문자열이다.
func kernelNotAllowedMessage(kernelVersion string, allowlist []string) string {
	if len(allowlist) == 0 || kernelVersion == "" || matchesKernelAllowlist(kernelVersion, allowlist) {
		return ""
	}
	return fmt.Sprintf("노드 커널(%s)이 spec.kernelAllowlist %v 에 없어 설치 Job·cordon 없이 멈춘다 — "+
		"허용된 커널로 부팅하거나 kernelAllowlist 에 이 커널을 넣을 것", kernelVersion, allowlist)
}

// vfioPCIBinding 은 detector 가 passthrough 바인딩으로 보고하는 NDR driverBinding 값이다.
const vfioPCIBinding = "vfio-pci"

// passthroughReservedMessage 는 노드의 가속기 전부가 passthrough 예약(status.passthroughReserved)이거나 이
// 벤더·모델 장치가 모두 vfio-pci 에 바인딩됐으면 사유 문구를, 아니면 빈 문자열을 돌려준다. 맞는 장치가 없으면
// 예약으로 보지 않는다. driverBinding 은 detector 가 그 벤더 PCI 장치 전부를 모은 대표값이다(일부만이면 mixed).
func passthroughReservedMessage(ndr *v1alpha1.NodeDeviceReport, vendor, model string) string {
	const tail = " — 드라이버를 설치하지 않는다(설치 Job·cordon 없음). 호스트에서 vfio-pci 바인딩을 풀거나 " +
		"정책 skipOnPassthrough=false 로 설치를 허용하면 Idle 로 돌아간다"
	if ndr.Status.PassthroughReserved {
		return "노드의 가속기 전부가 vfio-pci 에 바인딩돼 passthrough 로 예약됨(status.passthroughReserved)" + tail
	}
	matched := false
	for _, d := range ndr.Status.Devices {
		if !strings.EqualFold(d.Vendor, vendor) || !DeviceModelMatches(d.Model, model) {
			continue
		}
		if d.DriverBinding != vfioPCIBinding {
			return ""
		}
		matched = true
	}
	if !matched {
		return ""
	}
	return fmt.Sprintf("%s 장치 전부가 vfio-pci 에 바인딩돼 passthrough 로 예약됨(driverBinding)", vendor) + tail
}

// beforeCycleStop 은 사이클을 열기 직전에 멈춰야 할 보고 전용 종점과 사유 문구를 돌려준다. 장치가 passthrough
// 로 예약됐으면 PassthroughReserved(정책 skipOnPassthrough=true 일 때만 — false 는 vfio 노드에도 설치하라는
// 뜻이다), 노드 커널이 spec.kernelAllowlist 밖이면 KernelNotAllowed 다. 앞쪽이 우선이고, 멈출 이유가 없거나
// NDR·노드가 없거나 커널이 아직 보고되지 않았으면(판정할 수 없음) 빈 값이다. Idle 게이트·PreFlight 안전망
// (stopBeforeCycle)과 종점 탈출(handleStoppedBeforeCycle)이 쓴다.
func (m *UpgradeStateMachine) beforeCycleStop(ctx context.Context, state *v1alpha1.DriverUpgradeState,
	policy *v1alpha1.DriverInstallPolicy) (string, string, error) {
	if policy.Spec.Driver.SkipOnPassthrough {
		var ndr v1alpha1.NodeDeviceReport
		if err := m.Get(ctx, types.NamespacedName{Name: state.Spec.NodeName}, &ndr); client.IgnoreNotFound(err) != nil {
			return "", "", err
		}
		if msg := passthroughReservedMessage(&ndr, state.Spec.Vendor, state.Spec.Model); msg != "" {
			return v1alpha1.UpgradeStatePassthroughReserved, msg, nil
		}
	}
	if len(policy.Spec.KernelAllowlist) == 0 {
		return "", "", nil
	}
	var node corev1.Node
	if err := m.Get(ctx, types.NamespacedName{Name: state.Spec.NodeName}, &node); err != nil {
		return "", "", client.IgnoreNotFound(err)
	}
	if msg := kernelNotAllowedMessage(node.Status.NodeInfo.KernelVersion, policy.Spec.KernelAllowlist); msg != "" {
		return v1alpha1.UpgradeStateKernelNotAllowed, msg, nil
	}
	return "", "", nil
}

// stopBeforeCycle 은 beforeCycleStop 이 종점을 고르면 이벤트와 함께 그 상태로 전이하고 true 를 돌려준다(이벤트
// 이유는 상태 이름, passthrough 예약은 운영자가 정한 구성이라 Normal, 나머지는 Warning). handleIdle 이 사이클을
// 열기 전(beforeCycleGate)과 PreFlight 안전망이 부른다 — install Job·cordon 전이라 되돌릴 것이 없다. 목표 버전은
// 정책 값으로 남긴다(handleStoppedBeforeCycle 이 이 값과 비교해 목표가 바뀌면 Idle 로 돌아간다).
func (m *UpgradeStateMachine) stopBeforeCycle(ctx context.Context, state *v1alpha1.DriverUpgradeState,
	policy *v1alpha1.DriverInstallPolicy) (bool, error) {
	next, msg, err := m.beforeCycleStop(ctx, state, policy)
	if err != nil || next == "" {
		return false, err
	}
	eventType := corev1.EventTypeWarning
	if next == v1alpha1.UpgradeStatePassthroughReserved {
		eventType = corev1.EventTypeNormal
	}
	m.Recorder.Eventf(state, eventType, next, "%s", msg)
	state.Status.DesiredVersion = policy.Spec.Driver.Version
	_, _, _ = m.transitionTo(state, next, msg, 0)
	return true, nil
}

// kernelPendingRecheck 는 노드 커널 보고를 기다리며 Idle 에 머물 때 다시 볼 간격이다.
const kernelPendingRecheck = 30 * time.Second

// kernelPending 은 kernelAllowlist 가 있는데 노드 커널이 아직 보고되지 않았는지다(kubelet 이 nodeInfo 를 올리기 전).
// 그동안 커널 판정을 미룬다 — 빈 값을 목록 밖으로 읽으면 KernelNotAllowed 로 잘못 멈추고, 판정 없이 사이클을 열면
// 허용 목록을 건너뛴다. Idle 은 사이클을 열지 않고(beforeCycleGate), PreFlight 는 노드 Ready 처럼 기다린다.
func kernelPending(policy *v1alpha1.DriverInstallPolicy, kernelVersion string) bool {
	return len(policy.Spec.KernelAllowlist) > 0 && kernelVersion == ""
}

// beforeCycleGate 는 handleIdle 이 사이클을 열기 전(설치·self-heal·복원 재설치·버전 변경 경로)에 부르는 사이클 앞 게이트다.
// passthrough 예약이거나 노드 커널이 허용 목록 밖이면 그 종점으로 멈추고(stopBeforeCycle), 커널이 아직 보고되지
// 않았으면(kernelPending) 대기 사유를 message 에 남기고 Idle 에서 기다린다 — 업그레이드 슬롯·cordon 을 쓰지 않는다.
// 멈추거나 기다리면 true 와 다시 볼 간격을 돌려준다.
func (m *UpgradeStateMachine) beforeCycleGate(ctx context.Context, state *v1alpha1.DriverUpgradeState,
	policy *v1alpha1.DriverInstallPolicy) (bool, time.Duration, error) {
	if stopped, err := m.stopBeforeCycle(ctx, state, policy); err != nil || stopped {
		return stopped, 0, err
	}
	if len(policy.Spec.KernelAllowlist) == 0 {
		return false, 0, nil
	}
	var node corev1.Node
	if err := m.Get(ctx, types.NamespacedName{Name: state.Spec.NodeName}, &node); err != nil {
		return false, 0, client.IgnoreNotFound(err)
	}
	if !kernelPending(policy, node.Status.NodeInfo.KernelVersion) {
		return false, 0, nil
	}
	const msg = "노드 커널 버전이 아직 보고되지 않아 kernelAllowlist 판정을 미룬다 — 보고되면 자동 진행" +
		"(그때까지 업그레이드 슬롯·cordon 미점유)"
	if state.Status.Message != msg {
		m.Recorder.Eventf(state, corev1.EventTypeNormal, "KernelVersionPending", "%s", msg)
	}
	// 새 DUS 는 생성 때 status 가 버려져 상태가 빈 값이다. 기다리는 동안 `kubectl get dus` 와 상태 지표가 Idle 을
	// 보이도록 한 번 맞춘다.
	if state.Status.State == "" {
		_, _, _ = m.transitionTo(state, v1alpha1.UpgradeStateIdle, msg, 0)
	}
	state.Status.Message = msg
	return true, kernelPendingRecheck, nil
}

// handleStoppedBeforeCycle 은 사이클 앞 게이트(beforeCycleStop)가 세운 종점(KernelNotAllowed·PassthroughReserved)이다.
// 다시 판정해 같은 종점이 아니면(vfio-pci 바인딩 해제·skipOnPassthrough=false, 커널·허용 목록이 맞게 바뀜) Idle 로
// 돌아간다. 목표 버전이 바뀌거나 사이클이 더는 필요 없어도(목표가 이미 로드됨, cycleNeeded) Idle 로 돌아가 다른
// 게이트와 함께 다시 판정받는다. 머무는 동안 사유 문구를 지금 값으로 맞춘다.
func (m *UpgradeStateMachine) handleStoppedBeforeCycle(
	ctx context.Context,
	state *v1alpha1.DriverUpgradeState,
	policy *v1alpha1.DriverInstallPolicy,
) (bool, time.Duration, error) {
	next, msg, err := m.beforeCycleStop(ctx, state, policy)
	if err != nil {
		return false, 0, err
	}
	needed, err := m.cycleNeeded(ctx, state, policy)
	if err != nil {
		return false, 0, err
	}
	if desired := policy.Spec.Driver.Version; next != state.Status.State || desired != state.Status.DesiredVersion || !needed {
		return m.transitionTo(state, v1alpha1.UpgradeStateIdle,
			fmt.Sprintf("%s 해제(사유 해소, 목표 변경 또는 사이클 불필요 — 목표 %s) — Idle 에서 다시 판정",
				state.Status.State, desired), 0)
	}
	state.Status.Message = msg
	return true, 60 * time.Second, nil
}

// hostAheadMessage 는 HostAhead 종점의 사유 문구다(진입 이벤트와 종점의 message 가 같은 문구를 쓴다). versionSource=Host 인
// 설치형 정책은 allowDowngrade 를 켜도 설치기가 호스트 버전을 채택해 설치를 건너뛰고 검증은 정책 버전을 기다리다 실패하므로
// 정책 버전을 올리라는 안내만 적는다.
func hostAheadMessage(host string, policy *v1alpha1.DriverInstallPolicy) string {
	action := fmt.Sprintf("정책 버전을 %s 이상으로 올리거나 allowDowngrade=true 로 다운그레이드를 허용할 것", host)
	if strings.EqualFold(policy.Spec.Driver.VersionSource, "Host") {
		action = fmt.Sprintf("정책 버전을 %s 이상으로 올릴 것", host)
	}
	return fmt.Sprintf("호스트 드라이버 %s 가 정책 버전 %s 보다 높고 allowDowngrade=false 라 설치 Job·cordon 없이 멈춘다 — %s",
		host, policy.Spec.Driver.Version, action)
}

// stopHostAhead 는 handleIdle 의 HostAhead 판정이다. 호스트가 정책보다 높고 다운그레이드가 막혀 있으면 경고 이벤트와
// 함께 HostAhead 로 전이한다. 사이클을 열면 노드를 cordon·drain 한 뒤 설치기는 다운그레이드를 거부해 설치를 건너뛰고,
// 검증은 정책 버전을 기다리다 시한을 넘겨 롤백한다. 전이했거나 판정이 오류면 handled 가 참이고 나머지 값을 그대로
// handleIdle 이 돌려준다.
func (m *UpgradeStateMachine) stopHostAhead(ctx context.Context, state *v1alpha1.DriverUpgradeState,
	policy *v1alpha1.DriverInstallPolicy) (handled, requeue bool, after time.Duration, err error) {
	host, ahead, err := m.hostDriverAhead(ctx, state, policy)
	if err != nil || !ahead {
		return err != nil, false, 0, err
	}
	msg := hostAheadMessage(host, policy)
	m.Recorder.Eventf(state, corev1.EventTypeWarning, "HostDriverAhead", "%s", msg)
	state.Status.DesiredVersion = policy.Spec.Driver.Version
	requeue, after, err = m.transitionTo(state, v1alpha1.UpgradeStateHostAhead, msg, 0)
	return true, requeue, after, err
}

// hostUnobservedMessage 는 HostAhead 에 머무는 동안 호스트 드라이버 관측이 빈(NDR 없음, 모듈 미로드) 때의 사유 문구다. 마지막
// 관측 호스트 버전은 컨트롤러가 마지막으로 동기화한 status.currentVersion 이다.
func hostUnobservedMessage(state *v1alpha1.DriverUpgradeState, policyVersion string) string {
	last, floor := "기록 없음", "호스트 버전"
	if v := state.Status.CurrentVersion; v != "" {
		last, floor = v, v
	}
	return fmt.Sprintf("호스트 드라이버 버전이 관측되지 않는다(NDR 없음 또는 모듈 미로드, 마지막 관측 호스트 버전 %s). 정책 버전 %s 가 "+
		"호스트보다 낮다고 판정한 채 설치 Job·cordon 없이 머문다 — 모듈을 적재하거나 정책 버전을 %s 이상으로 올릴 것. 호스트 "+
		"드라이버를 지운 것이면 kubectl delete dus %s 로 다시 판정받을 것", last, policyVersion, floor, state.Name)
}

// handleHostAhead 는 HostAhead 종점이다. 호스트가 더는 정책보다 높지 않으면(정책 상향·allowDowngrade 켬·호스트 하향) Idle 로
// 돌아가 다시 판정받는다. 머무는 동안 목표 버전과 사유를 지금 정책·호스트 값으로 맞춘다(컨트롤러는 Idle 에서만 맞춘다).
// 호스트 관측이 비면(NDR 없음, 모듈 미로드) 정책이 마지막 판정 때(DesiredVersion)와 같거나 마지막으로 동기화한 호스트 버전
// (currentVersion)보다 낮은 동안 머문다 — Idle 로 나가면 열리는 사이클을 설치기가 남은 패키지 버전으로 거부한다. 사이클 앞
// 종점(beforeCycleStop: passthrough 예약, 허용 목록 밖 커널)이 서면 Idle 을 거쳐 그 종점으로 간다(vfio-pci 바인딩도 장치를
// 모듈 미로드로 보고하게 한다).
func (m *UpgradeStateMachine) handleHostAhead(
	ctx context.Context,
	state *v1alpha1.DriverUpgradeState,
	policy *v1alpha1.DriverInstallPolicy,
) (bool, time.Duration, error) {
	host, ahead, err := m.hostDriverAhead(ctx, state, policy)
	if err != nil {
		return false, 0, err
	}
	desired := policy.Spec.Driver.Version
	if ahead {
		state.Status.DesiredVersion = desired
		state.Status.Message = hostAheadMessage(host, policy)
		return true, 60 * time.Second, nil
	}
	if hostAheadJudged(policy) &&
		(desired == state.Status.DesiredVersion || hostVersionAhead(state.Status.CurrentVersion, desired)) {
		loaded, err := m.loadedHostVersion(ctx, state)
		if err != nil {
			return false, 0, err
		}
		if loaded == "" {
			stop, _, err := m.beforeCycleStop(ctx, state, policy)
			if err != nil {
				return false, 0, err
			}
			if stop == "" {
				state.Status.DesiredVersion = desired
				state.Status.Message = hostUnobservedMessage(state, desired)
				return true, 60 * time.Second, nil
			}
		}
	}
	return m.transitionTo(state, v1alpha1.UpgradeStateIdle,
		"호스트 드라이버가 더는 정책보다 높지 않거나, 정책이 바뀌었거나, 사이클 앞 종점 사유가 있어 Idle 에서 다시 판정", 0)
}

// selfHealNeeded 는 Job 모드에서 버전과 무관하게 설치가 필요한지다 — 현재 버전이 없거나(첫 설치) NDR 이 이
// 벤더·모델 장치를 driverLoaded=false 로 보고하면(모듈 언로드·crash) 참이다. handleIdle 의 self-heal 과
// 종점 탈출 판정(cycleNeeded)이 같이 쓴다.
func (m *UpgradeStateMachine) selfHealNeeded(ctx context.Context, state *v1alpha1.DriverUpgradeState, current string) (bool, error) {
	if current == "" {
		return true, nil
	}
	return m.driverNotLoaded(ctx, state.Spec.NodeName, state.Spec.Vendor, state.Spec.Model)
}

// cycleNeeded 는 handleIdle 이 정책 목표로 사이클을 열 입력인지다 — 목표가 있고 현재 버전(컨트롤러가 NDR 로 동기화)과
// 다르거나, Job 모드에서 self-heal 이 필요하면 참이다. Job 모드의 빈 현재 버전은 handleIdle(adoptLoadedVersion)처럼
// 로드된 호스트 버전으로 본다. 종점 탈출이 이 판정을 쓴다 — handleIdle 과 다르게 판정하면 둘 사이를 오가며 경고가
// 반복된다.
func (m *UpgradeStateMachine) cycleNeeded(ctx context.Context, state *v1alpha1.DriverUpgradeState,
	policy *v1alpha1.DriverInstallPolicy) (bool, error) {
	desired := policy.Spec.Driver.Version
	if desired == "" {
		return false, nil
	}
	current := state.Status.CurrentVersion
	if !isJobMode(policy) {
		return desired != current, nil
	}
	if current == "" {
		loaded, err := m.loadedHostVersion(ctx, state)
		if err != nil {
			return false, err
		}
		current = loaded
	}
	if desired != current {
		return true, nil
	}
	return m.selfHealNeeded(ctx, state, current)
}

// adoptLoadedVersion 은 새로 만든 DUS 의 currentVersion 이 비어 있고 노드에 드라이버가 로드돼 있으면
// (loaded) 그 버전을 현재 버전으로 기록한다. 빈 현재 버전 때문에 정상 노드에서 복구 사이클(cordon·drain)이
// 열리는 것을 막는 처리이고, 사이클을 열지 않는다는 보장은 아니다. 기록한 뒤에도 버전이 다르면 업그레이드
// 게이트를, 일부 장치가 로드되지 않았으면 복구 판정을 기존대로 거친다. 돌려주는 값은 호출 뒤의
// currentVersion 이다. 기록된 값이 있으면 덮어쓰지 않는다. Job 모드 블록에서만 호출한다(데몬셋·TrackOnly·HostAhead 판정 뒤).
func (m *UpgradeStateMachine) adoptLoadedVersion(state *v1alpha1.DriverUpgradeState, loaded string) string {
	if state.Status.CurrentVersion == "" && loaded != "" {
		state.Status.CurrentVersion = loaded
		m.Recorder.Eventf(state, corev1.EventTypeNormal, "CurrentVersionAdopted",
			"노드 %s 에 로드된 드라이버 %s 를 현재 버전으로 기록(새 DriverUpgradeState)", state.Spec.NodeName, loaded)
	}
	return state.Status.CurrentVersion
}

// handleIdle: 버전 불일치 감지 시 UpgradeRequired로 전이
func (m *UpgradeStateMachine) handleIdle(
	ctx context.Context,
	state *v1alpha1.DriverUpgradeState,
	policy *v1alpha1.DriverInstallPolicy,
) (bool, time.Duration, error) {
	desiredVersion := policy.Spec.Driver.Version
	currentVersion := state.Status.CurrentVersion
	releaseRollbackHold(state, policy, desiredVersion)

	// TrackOnly 정책: 설치/업그레이드 경로를 절대 트리거하지 않는다(버전 관측 전용).
	// 아래 Job 모드 self-heal(driverLoaded=false) 트리거보다 먼저 차단하여, installer 미비
	// 벤더(예: Tenstorrent — 실제 설치는 DKMS 2차)의 self-heal 엣지에서도 install Job 이
	// 생성되지 않게 한다(DriverSpec.TrackOnly 계약: "install Job 을 생성하지 않습니다").
	// DUS 는 driver_upgrade_controller 의 ensureTrackOnlyState 가 Idle 로 동기화하며, 여기서는
	// state=="" 만 1회 Idle 로 정규화해 메트릭/`kubectl get dus` 가 Idle 을 보고하도록 한다.
	if policy.Spec.Driver.TrackOnly {
		if state.Status.State == "" {
			return m.transitionTo(state, v1alpha1.UpgradeStateIdle,
				"TrackOnly: 버전 관측 전용(설치 경로 없음)", 60*time.Second)
		}
		return true, 60 * time.Second, nil
	}

	// 호스트가 정책보다 높고 다운그레이드가 막혀 있으면 사이클을 열지 않는다(stopHostAhead). self-heal·verifiedVersions·
	// autoUpgrade·사이클 앞 게이트(커널 허용 목록·passthrough 예약)보다 먼저 본다.
	if handled, requeue, after, err := m.stopHostAhead(ctx, state, policy); handled {
		return requeue, after, err
	}

	// Job 모드는 상주 DS 가 없어 driverLoaded=false(초기 미설치 / 재부팅·수동 rmmod
	// 로 모듈 언로드 / 드라이버 crash) 상태를 스스로 복구할 수 없다. 따라서 desired 버전이 지정돼
	// 있고 (a) 아직 아무 버전도 없고 로드된 드라이버도 없거나 (b) NDR 이 driverLoaded=false 를 보고하면,
	// 버전 일치 여부와 무관하게 install Job 을 트리거한다. autoUpgrade 무관(설치/복구는 기대된
	// 동작) — daemonset 의 DS pod 가 항상 modprobe 로 재로딩하는 것과 동등성을 맞춘다.
	// 버전 변경 업그레이드(driver 는 로드됐고 desired 만 상이)는 아래 autoUpgrade 게이트를 존중한다.
	if isJobMode(policy) && desiredVersion != "" {
		loaded, err := m.loadedHostVersion(ctx, state)
		if err != nil {
			return false, 0, err
		}
		currentVersion = m.adoptLoadedVersion(state, loaded)
		needInstall, err := m.selfHealNeeded(ctx, state, currentVersion)
		if err != nil {
			return false, 0, err
		}
		if needInstall {
			if restored := heldRestoreVersion(state); restored != "" {
				return m.startHeldRestore(ctx, state, policy, restored)
			}
			// verifiedVersions 화이트리스트는 설치/복구에도 적용(안전).
			if len(policy.Spec.VerifiedVersions) > 0 && !containsString(policy.Spec.VerifiedVersions, desiredVersion) {
				msg := fmt.Sprintf("Driver version %s 가 verifiedVersions 화이트리스트에 없음: %v",
					desiredVersion, policy.Spec.VerifiedVersions)
				m.Recorder.Eventf(state, corev1.EventTypeWarning, "UnverifiedVersion", "%s", msg)
				state.Status.DesiredVersion = desiredVersion
				return m.transitionTo(state, v1alpha1.UpgradeStateUnverifiedVersion, msg, 0)
			}
			if wait, after, err := m.beforeCycleGate(ctx, state, policy); err != nil || wait {
				return wait, after, err
			}
			state.Status.DesiredVersion = desiredVersion
			state.Status.PreviousVersion = ""
			state.Status.PreviousImage = ""
			state.Status.RollbackAttempts = 0
			state.Status.RolledBackVersion = ""
			state.Status.RolledBackGeneration = 0
			resetRebootTracking(&state.Status) // 새 사이클: 재부팅 카운터·마커 초기화
			m.Recorder.Eventf(state, corev1.EventTypeNormal, "InstallRequired",
				"Job 모드 설치/복구 필요(driverLoaded=false): 목표 버전 %s (autoUpgrade 무관)", desiredVersion)
			return m.transitionTo(state, v1alpha1.UpgradeStateRequired,
				fmt.Sprintf("Job 모드 설치/복구: %s", desiredVersion), 0)
		}
	}

	if desiredVersion == "" || desiredVersion == currentVersion {
		// 버전 일치: Idle 유지, 60s 후 재확인.
		// 신규 DUS(state="")는 호스트 드라이버가 이미 목표 버전이면 업그레이드 사이클을
		// 거치지 않으므로 status.state 가 빈 문자열로 남는다. 여기서 1회 Idle 로 정규화하여
		// `kubectl get dus` STATE 와 메트릭이 Idle 을 명확히 보고하도록 한다.
		// 이미 Idle 이면 재기록하지 않아 LastTransitionTime/IdleCooldown churn 을 피한다.
		return m.settleIdle(state, desiredVersion, "초기 상태 정규화 (버전 일치)")
	}

	// autoUpgrade가 false이면 이벤트만 발행하고 Idle 유지
	if policy.Spec.UpgradePolicy == nil || !policy.Spec.UpgradePolicy.AutoUpgrade {
		m.Recorder.Eventf(state, corev1.EventTypeWarning, "UpgradeAvailable",
			"드라이버 버전 불일치: current=%s desired=%s (autoUpgrade 비활성화)", currentVersion, desiredVersion)
		return m.settleIdle(state, desiredVersion, "초기 상태 정규화 (autoUpgrade 비활성화)")
	}

	if m.holdAfterRollback(state, policy, desiredVersion, currentVersion) {
		return true, 60 * time.Second, nil
	}

	// IdleCooldown 가드 — Idle 진입 직후 (default 10s) 연속 trigger 거부.
	// rolling-update 테스트에서 사용자가 trigger 를 빠르게 두 번 던지면 첫 사이클의
	// Uncordoning→Idle 직후 다시 Cordoning 으로 진입하여 05_verify 가 mid-state 를
	// PASS 로 오인하는 결함을 차단한다.
	// IdleCooldownSeconds 가 nil 이면 default, 0/음수면 비활성화.
	cooldown := defaultIdleCooldown
	if policy.Spec.UpgradePolicy != nil && policy.Spec.UpgradePolicy.IdleCooldownSeconds != nil {
		s := *policy.Spec.UpgradePolicy.IdleCooldownSeconds
		if s <= 0 {
			cooldown = 0
		} else {
			cooldown = time.Duration(s) * time.Second
		}
	}
	if cooldown > 0 && !state.Status.LastTransitionTime.IsZero() {
		elapsed := time.Since(state.Status.LastTransitionTime.Time)
		if elapsed < cooldown {
			remaining := cooldown - elapsed
			logger := logf.FromContext(ctx)
			logger.Info("Idle cooldown 미충족, 트리거 연기",
				"elapsed", elapsed.Round(time.Second),
				"cooldown", cooldown,
				"remaining", remaining.Round(time.Second),
				"node", state.Spec.NodeName)
			if m.Recorder != nil {
				m.Recorder.Eventf(state, corev1.EventTypeNormal, "IdleCooldownDeferred",
					"Idle 진입 후 %s 미만 (cooldown=%s) — %s 후 재시도",
					elapsed.Round(time.Second), cooldown, remaining.Round(time.Second))
			}
			// state 변경 없이 잔여 시간 후 재시도 (transitionTo 미호출 → LastTransitionTime 보존)
			return true, remaining, nil
		}
	}

	// verifiedVersions 화이트리스트 검사 (non-empty 시에만 검사, backward compat 유지).
	// DIP.spec.verifiedVersions 가 설정되어 있고 desiredVersion 이 목록에 없으면
	// 업그레이드를 거부하고 UnverifiedVersion 터미널 상태로 전이한다.
	// DS image patch 를 수행하지 않으므로 실제 드라이버 변경 없음.
	if len(policy.Spec.VerifiedVersions) > 0 && !containsString(policy.Spec.VerifiedVersions, desiredVersion) {
		msg := fmt.Sprintf("Driver version %s 가 verifiedVersions 화이트리스트에 없음: %v",
			desiredVersion, policy.Spec.VerifiedVersions)
		logger := logf.FromContext(ctx)
		logger.Info("verifiedVersions 검증 실패 — 업그레이드 거부",
			"node", state.Spec.NodeName,
			"desiredVersion", desiredVersion,
			"verifiedVersions", policy.Spec.VerifiedVersions)
		m.Recorder.Eventf(state, corev1.EventTypeWarning, "UnverifiedVersion", "%s", msg)
		state.Status.DesiredVersion = desiredVersion
		return m.transitionTo(state, v1alpha1.UpgradeStateUnverifiedVersion, msg, 0)
	}
	if wait, after, err := m.beforeCycleGate(ctx, state, policy); err != nil || wait {
		return wait, after, err
	}

	// 버전 불일치 + autoUpgrade: UpgradeRequired로 전이
	// PreviousImage는 이번 사이클에서 handleUpgrading이 DS로부터 다시 수집하도록 비움.
	// 이전 업그레이드 값이 남아있으면 잘못된 이미지로 롤백될 수 있음.
	// RollbackAttempts는 새 사이클이므로 0으로 초기화 (무한 루프 방지).
	state.Status.DesiredVersion = desiredVersion
	state.Status.PreviousVersion = currentVersion
	state.Status.PreviousImage = ""
	state.Status.RollbackAttempts = 0
	state.Status.RolledBackVersion = ""
	state.Status.RolledBackGeneration = 0
	resetRebootTracking(&state.Status) // 새 사이클: 재부팅 카운터·마커 초기화
	return m.transitionTo(state, v1alpha1.UpgradeStateRequired,
		fmt.Sprintf("버전 불일치 감지: %s → %s", currentVersion, desiredVersion), 0)
}

// handleUpgradeRequired: MaxParallelUpgrades 슬롯 확인 후 PreFlight로 전이
func (m *UpgradeStateMachine) handleUpgradeRequired(
	ctx context.Context,
	state *v1alpha1.DriverUpgradeState,
	policy *v1alpha1.DriverInstallPolicy,
) (bool, time.Duration, error) {
	maxParallel := int32(1)
	if policy.Spec.UpgradePolicy != nil && policy.Spec.UpgradePolicy.MaxParallelUpgrades > 0 {
		maxParallel = policy.Spec.UpgradePolicy.MaxParallelUpgrades
	} else if policy.Spec.UpgradePolicy != nil && policy.Spec.UpgradePolicy.MaxUnavailable > 0 {
		maxParallel = policy.Spec.UpgradePolicy.MaxUnavailable
	}

	active, err := m.countActiveUpgrades(ctx)
	if err != nil {
		return false, 0, fmt.Errorf("활성 업그레이드 수 조회 실패: %w", err)
	}

	if int32(active) >= maxParallel {
		// 슬롯 없음: 대기
		return true, 30 * time.Second, nil
	}

	// 슬롯 확보: PreFlight로 전이
	return m.transitionTo(state, v1alpha1.UpgradeStatePreFlight, "업그레이드 슬롯 확보", 0)
}

// handlePreFlight: 커널 버전 allowlist 검사 후 Cordoning으로 전이
func (m *UpgradeStateMachine) handlePreFlight(
	ctx context.Context,
	state *v1alpha1.DriverUpgradeState,
	policy *v1alpha1.DriverInstallPolicy,
) (bool, time.Duration, error) {
	var node corev1.Node
	if err := m.Get(ctx, types.NamespacedName{Name: state.Spec.NodeName}, &node); err != nil {
		return false, 0, fmt.Errorf("노드 조회 실패: %w", err)
	}

	// 사이클 앞 게이트(passthrough 예약·커널 허용 목록)는 handleIdle 이 사이클을 열기 전에 먼저 본다(stopBeforeCycle).
	// 여기는 그 뒤(슬롯 대기 중)에 바인딩·커널·목록이 바뀐 경우의 안전망이다. cordon 전이라 되돌릴 것이 없어 롤백하지
	// 않고 같은 종점으로 간다(슬롯도 풀린다).
	if stopped, err := m.stopBeforeCycle(ctx, state, policy); err != nil || stopped {
		return stopped, 0, err
	}

	// 노드 Ready 와 커널 보고를 기다린다(커널 판정은 보고된 뒤에 한다 — kernelPending).
	if !isNodeReady(&node) || kernelPending(policy, node.Status.NodeInfo.KernelVersion) {
		return true, 10 * time.Second, nil
	}

	return m.transitionTo(state, v1alpha1.UpgradeStateCordoning, "PreFlight 검사 통과", 0)
}

// handleCordoning: 노드를 Unschedulable로 설정 후 Draining으로 전이
func (m *UpgradeStateMachine) handleCordoning(
	ctx context.Context,
	state *v1alpha1.DriverUpgradeState,
) (bool, time.Duration, error) {
	if err := m.cordonNode(ctx, state.Spec.NodeName, state); err != nil {
		return false, 0, fmt.Errorf("노드 cordon 실패: %w", err)
	}

	m.Recorder.Eventf(state, corev1.EventTypeNormal, "NodeCordoned",
		"업그레이드를 위해 노드 %s cordon 완료", state.Spec.NodeName)

	// opt-in 라벨이 붙은 Deployment 를 노드별로 quiesce(scale=0)한다.
	// gpu-stress 등 NodeAffinity reject 로 Failed Pod 가 누적되는 결함을 차단한다.
	// 실패 시 사이클은 계속 진행 (best-effort) — backup 이 비어 있으면 restore 도 no-op.
	if err := m.QuiesceLabeledDeployments(ctx, state); err != nil {
		logf.FromContext(ctx).Error(err, "quiesceLabeledDeployments 실패 (사이클은 계속 진행)",
			"node", state.Spec.NodeName)
	}

	return m.transitionTo(state, v1alpha1.UpgradeStateDraining, "노드 cordon 완료", 0)
}

// handleDraining: GPU/NPU 워크로드 Pod 삭제 후 Upgrading으로 전이
func (m *UpgradeStateMachine) handleDraining(
	ctx context.Context,
	state *v1alpha1.DriverUpgradeState,
	policy *v1alpha1.DriverInstallPolicy,
) (bool, time.Duration, error) {
	// drainEnabled가 false면 즉시 Upgrading으로
	if policy.Spec.UpgradePolicy == nil || !policy.Spec.UpgradePolicy.DrainEnabled {
		return m.transitionTo(state, v1alpha1.UpgradeStateUpgrading, "drain 비활성화, 즉시 업그레이드", 0)
	}

	// drain timeout 체크
	drainTimeout := parseDuration(policy.Spec.UpgradePolicy.DrainTimeout, 5*time.Minute)
	if !state.Status.LastTransitionTime.IsZero() &&
		time.Since(state.Status.LastTransitionTime.Time) > drainTimeout {
		if policy.Spec.UpgradePolicy.RollbackOnFailure {
			return m.transitionTo(state, v1alpha1.UpgradeStateRollback, "drain 타임아웃: 롤백 시작", 0)
		}
		if err := m.RestoreQuiescedDeployments(ctx, state); err != nil {
			logf.FromContext(ctx).Error(err, "Failed 전이 중 quiesce 복구 실패 (수동 조치 필요)", "node", state.Spec.NodeName)
		}
		if err := m.clearUpgradingLabel(ctx, state.Spec.NodeName, state); err != nil {
			logf.FromContext(ctx).Error(err, "Failed 전이 중 라벨 제거 실패 (수동 조치 필요)", "node", state.Spec.NodeName)
			m.Recorder.Eventf(state, corev1.EventTypeWarning, "UpgradeLabelCleanupFailed",
				"Failed 전이 중 라벨 제거 실패 (수동 조치 필요): node=%s err=%v", state.Spec.NodeName, err)
		}
		return m.transitionTo(state, v1alpha1.UpgradeStateFailed, "drain 타임아웃: 수동 조치 필요", 0)
	}

	// nvidia-persistenced 종료 요청 (실제 중지는 driver-manager initContainer에서 수행)
	if strings.EqualFold(state.Spec.Vendor, "nvidia") {
		m.logPersistencedStop(ctx, state.Spec.NodeName)
	}

	// device-plugin Pod 삭제 (커널 모듈 참조 해제를 위해)
	logger := logf.FromContext(ctx)
	if err := m.deleteDevicePluginPods(ctx, state.Spec.NodeName); err != nil {
		logger.Error(err, "device-plugin Pod 삭제 실패")
		// 비치명적: 계속 진행
	}

	// 디바이스 워크로드 확인
	hasWorkloads, err := m.hasDeviceWorkloads(ctx, state.Spec.NodeName)
	if err != nil {
		return false, 0, fmt.Errorf("디바이스 워크로드 확인 실패: %w", err)
	}

	if hasWorkloads {
		// 워크로드 Pod 삭제 시도: PDB를 존중하는 Eviction API 사용.
		// ForceUpgrade=true일 때만 PDB 위반 시 직접 Delete로 폴백 (kubectl drain --force 동등).
		force := policy.Spec.UpgradePolicy != nil && policy.Spec.UpgradePolicy.ForceUpgrade
		if err := m.evictDevicePods(ctx, state, force); err != nil {
			return false, 0, fmt.Errorf("디바이스 Pod eviction 실패: %w", err)
		}
		return true, 15 * time.Second, nil
	}

	m.Recorder.Eventf(state, corev1.EventTypeNormal, "NodeDrained",
		"노드 %s drain 완료", state.Spec.NodeName)
	return m.transitionTo(state, v1alpha1.UpgradeStateUpgrading, "drain 완료", 0)
}

// handleUpgrading: DaemonSet 이미지 업데이트 후 Validating으로 전이 (requeue 20s)
func (m *UpgradeStateMachine) handleUpgrading(
	ctx context.Context,
	state *v1alpha1.DriverUpgradeState,
	policy *v1alpha1.DriverInstallPolicy,
) (bool, time.Duration, error) {
	// Job 모드는 install Job 생성/재생성 경로로 분기(daemonset 본문 무변경).
	if isJobMode(policy) {
		return m.handleUpgradingJob(ctx, state, policy)
	}

	// DaemonSet 이름 결정 (driver_daemonset_controller.go line 98 패턴과 일치)
	dsName := naming.DriverDSName(state.Spec.Vendor, state.Spec.Model)

	var ds appsv1.DaemonSet
	if err := m.Get(ctx, types.NamespacedName{Name: dsName, Namespace: naming.OperatorNamespace()}, &ds); err != nil {
		if apierrors.IsNotFound(err) {
			return true, 20 * time.Second, nil
		}
		return false, 0, fmt.Errorf("DaemonSet 조회 실패: %w", err)
	}

	desiredImage := policy.Spec.Driver.Image
	// 이미지 업데이트
	base := ds.DeepCopy()
	updated := false
	prevImage := ""
	for i := range ds.Spec.Template.Spec.Containers {
		if ds.Spec.Template.Spec.Containers[i].Name == fmt.Sprintf("%s-driver", state.Spec.Vendor) ||
			i == 0 {
			prevImage = ds.Spec.Template.Spec.Containers[i].Image
			if prevImage != desiredImage {
				ds.Spec.Template.Spec.Containers[i].Image = desiredImage
				updated = true
			}
			break
		}
	}

	if updated {
		// 롤백 시 빌드 접미사 포함 원본 이미지를 복구하기 위해 패치 직전에 기록.
		// defense-in-depth: broken plain tag (예: ":580.126.09") 이
		// PreviousImage 로 캡처되어 rollback 시 broken Pod 으로 회귀하는 것을 차단.
		// isVerifiedBuildTag 가 true 인 (-v<N> 접미사 또는 검증된) 태그만 저장.
		if state.Status.PreviousImage == "" && prevImage != "" && prevImage != desiredImage {
			if isVerifiedBuildTag(prevImage) {
				state.Status.PreviousImage = prevImage
			} else {
				logger := logf.FromContext(ctx)
				logger.Info("plain tag 감지 — PreviousImage 저장 skip (broken image rollback 차단)",
					"prevImage", prevImage, "node", state.Spec.NodeName)
				m.Recorder.Eventf(state, corev1.EventTypeWarning, "PreviousImagePlainTagSkipped",
					"plain tag (%s) 감지: PreviousImage 저장을 skip 했습니다 (rollback 시 broken image 회귀 방지). "+
						"DIP.spec.driver.image 를 -v<N> 접미사 빌드 태그로 변경하세요.", prevImage)
			}
		}
		if err := m.Patch(ctx, &ds, client.MergeFrom(base)); err != nil {
			return false, 0, fmt.Errorf("DaemonSet 이미지 업데이트 실패: %w", err)
		}
	}

	// 해당 노드의 기존 드라이버 Pod 삭제 (OnDelete 전략 트리거)
	if err := m.deleteDriverPodOnNode(ctx, dsName, state.Spec.NodeName); err != nil {
		return false, 0, fmt.Errorf("드라이버 Pod 삭제 실패: %w", err)
	}

	m.Recorder.Eventf(state, corev1.EventTypeNormal, "UpgradeStarted",
		"노드 %s 드라이버 업그레이드 시작: %s", state.Spec.NodeName, state.Status.DesiredVersion)

	return m.transitionTo(state, v1alpha1.UpgradeStateValidating, "DaemonSet 이미지 업데이트 완료", 20*time.Second)
}

// validators 는 handleValidating 이 순차 실행할 Validator 체인이다. 검증을 단계별 책임으로 나눈다 —
// DriverModule(노드의 드라이버 커널 모듈 로드, NDR.driverVersion 매칭), DevicePlugin(kube-system 의
// device-plugin Pod ContainersReady), Workload(sample 워크로드 ResourceAllocated, skeleton — 아직 꺼 둔다).
// 변수로 두어 테스트에서 주입할 수 있다(현재 stub 은 쓰지 않는다).
var defaultValidators = []validator.Validator{
	&validator.DriverModuleValidator{},
	&validator.DevicePluginValidator{},
	// &validator.WorkloadValidator{}, // 후속 PR 에서 활성
}

// handleValidating 은 validator 체인을 순차 실행해 새 드라이버가 정상 동작하는지 검증한다. validator 의
// Run 이 Passed=true 면 다음 validator 로 진행하고, Passed=false 면 caller wall-clock budget 안에서 재시도
// (requeueAfter 10s)하며, error 는 controller-runtime 으로 전파한다(재시도 가능 API 오류). 추가 안전장치:
// 전체 ValidationTimeout 초과 → Rollback(정책에 따라) / Failed, 드라이버 Pod CrashLoopBackOff 즉시 감지 →
// Rollback / Failed(재시도 무의미).
func (m *UpgradeStateMachine) handleValidating(
	ctx context.Context,
	state *v1alpha1.DriverUpgradeState,
	policy *v1alpha1.DriverInstallPolicy,
) (bool, time.Duration, error) {
	// Job 모드는 "Job 성공 종료 + NDR 일치" 검증 경로로 분기(daemonset 본문 무변경).
	if isJobMode(policy) {
		return m.handleValidatingJob(ctx, state, policy)
	}

	logger := logf.FromContext(ctx)

	// Validating 진입 시점에 detector 차단 라벨만 제거한다.
	// driver-upgrading 라벨은 사이클 추적용으로 보존 (Uncordoning 에서 함께 제거).
	// detector 재spawn → NDR 갱신 → DriverModuleValidator 통과를 가능케 함.
	if err := m.EnsureUpgradingBlockingLabelRemoved(ctx, state.Spec.NodeName); err != nil {
		logger.Error(err, "Validating 진입 시 blocking 라벨 제거 실패", "node", state.Spec.NodeName)
	} else {
		m.Recorder.Eventf(state, corev1.EventTypeNormal, "NodeBlockingLabelRemoved",
			"노드 %s 의 driver-upgrading-blocking 라벨 제거 (Validating 진입)", state.Spec.NodeName)
	}

	// ─── 1. 전체 validation timeout 체크 ─────────────────────
	validationTimeout := parseDuration("", 15*time.Minute)
	if policy.Spec.UpgradePolicy != nil && policy.Spec.UpgradePolicy.ValidationTimeout != "" {
		validationTimeout = parseDuration(policy.Spec.UpgradePolicy.ValidationTimeout, 15*time.Minute)
	}
	if !state.Status.LastTransitionTime.IsZero() &&
		time.Since(state.Status.LastTransitionTime.Time) > validationTimeout {
		if policy.Spec.UpgradePolicy != nil && policy.Spec.UpgradePolicy.RollbackOnFailure {
			return m.transitionTo(state, v1alpha1.UpgradeStateRollback, "검증 타임아웃: 롤백 시작", 0)
		}
		if err := m.RestoreQuiescedDeployments(ctx, state); err != nil {
			logger.Error(err, "Failed 전이 중 quiesce 복구 실패 (수동 조치 필요)", "node", state.Spec.NodeName)
		}
		if err := m.clearUpgradingLabel(ctx, state.Spec.NodeName, state); err != nil {
			logger.Error(err, "Failed 전이 중 라벨 제거 실패 (수동 조치 필요)", "node", state.Spec.NodeName)
			m.Recorder.Eventf(state, corev1.EventTypeWarning, "UpgradeLabelCleanupFailed",
				"Failed 전이 중 라벨 제거 실패 (수동 조치 필요): node=%s err=%v", state.Spec.NodeName, err)
		}
		return m.transitionTo(state, v1alpha1.UpgradeStateFailed, "검증 타임아웃: 수동 조치 필요", 0)
	}

	// ─── 2. CrashLoop 즉시 감지 (재시도 무의미한 hard failure) ───
	// driver-installer Pod 가 CrashLoopBackOff 라면 어떤 validator 도 통과 못 하므로
	// 빠르게 Rollback / Failed 로 전이한다 (legacy 동작 보존).
	dsName := naming.DriverDSName(state.Spec.Vendor, state.Spec.Model)
	desiredImage := policy.Spec.Driver.Image
	ready, crashLoop, err := m.isDriverPodReadyOnNode(ctx, dsName, state.Spec.NodeName, desiredImage)
	if err != nil {
		return false, 0, fmt.Errorf("드라이버 Pod 상태 확인 실패: %w", err)
	}
	if crashLoop {
		if policy.Spec.UpgradePolicy != nil && policy.Spec.UpgradePolicy.RollbackOnFailure {
			return m.transitionTo(state, v1alpha1.UpgradeStateRollback, "드라이버 Pod CrashLoopBackOff: 롤백 시작", 0)
		}
		if err := m.RestoreQuiescedDeployments(ctx, state); err != nil {
			logger.Error(err, "Failed 전이 중 quiesce 복구 실패 (수동 조치 필요)", "node", state.Spec.NodeName)
		}
		if err := m.clearUpgradingLabel(ctx, state.Spec.NodeName, state); err != nil {
			logger.Error(err, "Failed 전이 중 라벨 제거 실패 (수동 조치 필요)", "node", state.Spec.NodeName)
			m.Recorder.Eventf(state, corev1.EventTypeWarning, "UpgradeLabelCleanupFailed",
				"Failed 전이 중 라벨 제거 실패 (수동 조치 필요): node=%s err=%v", state.Spec.NodeName, err)
		}
		return m.transitionTo(state, v1alpha1.UpgradeStateFailed, "드라이버 Pod CrashLoopBackOff: 수동 조치 필요", 0)
	}

	// 새 Pod 이 아직 준비되지 않은 경우 (wrong-image 캐시 / NotReady 등) 단순 requeue.
	// ValidationTimeout 안에 안정되지 않으면 timeout 가드가 Rollback / Failed 로 전이한다.
	if !ready {
		logger.Info("Validating: 새 Pod 미준비 (이미지 불일치 또는 NotReady)",
			"node", state.Spec.NodeName)
		return true, 10 * time.Second, nil
	}

	// ─── 3. validator 체인 순차 실행 ─────────────────────────
	desiredVersion := state.Status.DesiredVersion
	for _, v := range defaultValidators {
		// validator 시작 Event (재시도마다 발행되지 않도록 "처음" 진입 시점만 emit 하기 어렵기에
		// per-attempt event 로 발행 — 운영자에 진행 상황 가시성 우선).
		m.Recorder.Eventf(state, corev1.EventTypeNormal,
			fmt.Sprintf("UpgradeValidator-%s-Started", v.Name()),
			"validator 실행: %s (timeout=%s, node=%s)", v.Name(), v.Timeout(), state.Spec.NodeName)

		res, err := v.Run(ctx, m.Client, state.Spec.NodeName, state.Spec.Vendor, desiredVersion)
		if err != nil {
			// 재시도 가능한 API 오류 — controller-runtime 으로 전파.
			return false, 0, fmt.Errorf("validator %s 실행 실패: %w", v.Name(), err)
		}
		if !res.Passed {
			// 검증 미통과 — 상위 ValidationTimeout 안에서 재시도.
			m.Recorder.Eventf(state, corev1.EventTypeNormal,
				fmt.Sprintf("UpgradeValidator-%s-Failed", v.Name()),
				"validator %s 미통과 (재시도 대기): %s", v.Name(), res.Message)
			return true, 10 * time.Second, nil
		}
		m.Recorder.Eventf(state, corev1.EventTypeNormal,
			fmt.Sprintf("UpgradeValidator-%s-Passed", v.Name()),
			"validator %s 통과: %s", v.Name(), res.Message)
	}

	// ─── 4. 모든 validator 통과 → 검증 성공 ──────────────────
	state.Status.CurrentVersion = state.Status.DesiredVersion
	m.Recorder.Eventf(state, corev1.EventTypeNormal, "UpgradeValidated",
		"노드 %s 드라이버 검증 성공: %s", state.Spec.NodeName, state.Status.DesiredVersion)
	return m.transitionTo(state, v1alpha1.UpgradeStateUncordoning, "검증 성공", 0)
}

// handleUncordoning: 노드를 Schedulable로 복구 후 Idle로 전이
func (m *UpgradeStateMachine) handleUncordoning(
	ctx context.Context,
	state *v1alpha1.DriverUpgradeState,
) (bool, time.Duration, error) {
	if err := m.uncordonNode(ctx, state.Spec.NodeName, state); err != nil {
		return false, 0, fmt.Errorf("노드 uncordon 실패: %w", err)
	}

	// 사이클 정상 종료 시 quiesce 된 Deployment 를 복구한다.
	// uncordon 후 Idle 진입 직전이 가장 안전한 시점 (노드 schedulable + 새 driver 준비 완료).
	if err := m.RestoreQuiescedDeployments(ctx, state); err != nil {
		logf.FromContext(ctx).Error(err, "restoreQuiescedDeployments 실패 (수동 조치 필요)",
			"node", state.Spec.NodeName)
	}

	if v := state.Status.RolledBackVersion; v != "" {
		// 보류 중 복구 사이클(startHeldRestore)은 롤백 Job 을 만들지 않아 rollbackAttempts 가 0 이다.
		if state.Status.RollbackAttempts == 0 {
			msg := fmt.Sprintf("자체 복구 완료(롤백 보류 유지): 보류 목표 %s 대신 %s 재설치", v, state.Status.DesiredVersion)
			m.Recorder.Eventf(state, corev1.EventTypeNormal, "SelfHealCompleted", "노드 %s %s", state.Spec.NodeName, msg)
			return m.transitionTo(state, v1alpha1.UpgradeStateIdle, msg, 0)
		}
		msg := fmt.Sprintf("롤백 완료: %s 대신 %s 로 복원", v, state.Status.DesiredVersion)
		m.Recorder.Eventf(state, corev1.EventTypeWarning, "RollbackCompleted", "노드 %s %s", state.Spec.NodeName, msg)
		return m.transitionTo(state, v1alpha1.UpgradeStateIdle, msg, 0)
	}
	m.Recorder.Eventf(state, corev1.EventTypeNormal, "NodeUncordoned",
		"노드 %s uncordon 완료, 업그레이드 성공", state.Spec.NodeName)
	metrics.RecordUpgradeComplete(state.Spec.Vendor, "success")
	return m.transitionTo(state, v1alpha1.UpgradeStateIdle, "업그레이드 완료", 0)
}

// handleFailed 는 터미널 Failed 상태를 처리한다. 자동 복구(상태 전이 / DS image patch /
// install Job 재생성)는 여전히 하지 않는다 — rollback 무한 루프 방지는 그대로다. 예외는 노드가 이미
// 목표를 만족할 때의 Idle 탈출(failedStateRecovered)이다. 그 밖에 하는 일은 **이 사이클이 걸어 둔
// cordon 을 조건이 맞으면 푸는 것**이고, 상태는 Failed 로 남아 사람의 수동 조치가 여전히 필요하다.
// cordon 을 푸는 이유와 무조건 풀지 않는 이유는 본문의 해제 조건 주석에 있다.
func (m *UpgradeStateMachine) handleFailed(
	ctx context.Context,
	state *v1alpha1.DriverUpgradeState,
) (bool, time.Duration, error) {
	logger := logf.FromContext(ctx).WithValues("node", state.Spec.NodeName, "vendor", state.Spec.Vendor)

	// 탈출: 노드가 이미 목표를 만족하고 있으면 Failed 로 붙잡아 둘 이유가 없다. 라이브 클러스터에서
	// Tenstorrent 노드가 current=desired=2.8.0 에 드라이버도 로드된 채로 사흘째 Failed 에 머무는 것이
	// 관측된다 — 실패를 만든 조건은 이미 사라졌는데 상태에 나가는 길이 없어서다. 사람이 손댈 것이 없는
	// 상태에서 "수동 조치 필요" 를 말하는 것은 상태를 잘못 표현하는 것이고, 그 노드는 운영자의 확인
	// 목록에 영원히 남는다.

	// 왜 이 조건에서만 여는가: 여기서 Idle 로 보내면 handleIdle 이 다시 판정한다. 버전이 같고
	// 드라이버가 로드돼 있으면 handleIdle 은 아무것도 하지 않는다(Job 모드 self-heal 은
	// driverLoaded=false 로만 발동하고, 버전 일치 분기는 Idle 을 유지한다). 그래서 왕복이
	// 생기지 않는다. 조건을 넓히면 — 예컨대 버전만 보고 열면 — Idle 이 설치를 다시 걸고 같은
	// 이유로 실패해 Failed 로 돌아오는 왕복이 생기고, 그 왕복은 고착보다 나쁘다(노드를 계속
	// 건드린다).
	if recovered, err := m.failedStateRecovered(ctx, state); err != nil {
		return false, 0, err
	} else if recovered {
		m.Recorder.Eventf(state, corev1.EventTypeNormal, "FailedStateRecovered",
			"노드가 목표 버전 %s 를 이미 만족하고 드라이버도 로드됨 — Failed 해제 후 Idle 복귀",
			state.Status.DesiredVersion)
		// 지난 사이클의 재시도 카운터를 물려주지 않는다. 남겨 두면 다음 실패가 첫 시도부터
		// 한도에 걸린다.
		state.Status.RollbackAttempts = 0
		resetRebootTracking(&state.Status)

		// 실패 사이클이 남긴 cordon 을 푼다. 이 탈출은 Uncordoning 경로를 거치지 않아 여기서 풀지 않으면 드라이버가
		// 정상인데 노드가 cordon 된 채 남는다. ACPP quiesce(internal/partition/quiesce.go Cordon)와 운영자의 수동
		// cordon 은 표식을 남기지 않으므로 소유 표식이 이 DUS 일 때만 푼다(releaseOwnCordon).
		if err := m.releaseOwnCordon(ctx, state); err != nil {
			return false, 0, fmt.Errorf("복구 탈출 중 노드 uncordon 실패: %w", err)
		}
		return m.transitionTo(state, v1alpha1.UpgradeStateIdle,
			fmt.Sprintf("복구 확인(%s): 목표 버전 도달·드라이버 로드", state.Status.DesiredVersion),
			60*time.Second)
	}

	var node corev1.Node
	if err := m.Get(ctx, types.NamespacedName{Name: state.Spec.NodeName}, &node); err != nil {
		if apierrors.IsNotFound(err) {
			// 노드가 없으면 풀 cordon 도 없다(노드 삭제 등) — 터미널 그대로 정지.
			return false, 0, nil
		}
		return false, 0, err
	}

	// 사람이 먼저 uncordon 해 표식만 남았으면 지운다. Failed 에 머무는 동안 표식이 남으면 사람이 정비용으로
	// 다시 cordon 한 노드를 복구 탈출이나 새 DUS 의 Idle 판정이 이 DUS 의 cordon 으로 알고 푼다.
	if err := m.reapStaleCordonClaim(ctx, &node, state); err != nil {
		return false, 0, fmt.Errorf("stale cordon claim 정리 실패: %w", err)
	}

	// 왜 푸는가: Furiosa 드라이버가 사라진 혼재 노드에서 DUS 는 Draining("노드 cordon 완료") →
	// Failed("롤백할 이전 버전 없음(job)") 로 착지하고 cordon 이 남는다. cordon 된 노드는 BuildSnapshot 이
	// 후보에서 통째로 빼므로, 같은 노드에서 멀쩡히 돌던 NVIDIA GPU 2장까지 배치 불가가 되고 NVIDIA 워크로드가
	// NoCandidateNodes 로 거절된다(라이브 관측). cordon 은 노드 단위 도구라 "이 벤더만 못 쓴다" 를 표현하지
	// 못해 한 벤더의 드라이버 소실이 그 노드의 모든 벤더를 막는다. 실패한 벤더의 배제는 광고(extended
	// resource)가 이미 담당한다.

	// 해제 조건 (a) cordon 이 실제로 남아 있고 (b) 그 cordon 의 주인이 이 DUS 여야 한다.
	// 주인 판정은 cordonNode 가 노드를 직접 false→true 로 뒤집었을 때만 남긴 annotation 으로
	// 한다. ACPP quiesce(internal/partition/quiesce.go Cordon)도 운영자의 수동 cordon 도
	// 아무 표식을 남기지 않으므로, 표식이 없거나 남의 이름이면 그 cordon 은 우리 것이 아니다.
	// 남의 cordon 을 우리가 풀면 그 주체의 의도(파티션 적용 중 / 정비 중)를 지우게 된다.
	if !node.Spec.Unschedulable || node.Annotations[cordonOwnerAnnotationKey] != state.Name {
		logger.Info("Failed 터미널 상태 — 해제할 cordon 없음(미소유 또는 이미 해제), 추가 transition 없이 즉시 반환")
		return false, 0, nil
	}

	// 해제 조건 (c) 그 벤더의 광고가 실제 0. 무조건 풀지 않는 이유: 위 관측에서 device-plugin 이 드라이버
	// 소실과 함께 광고를 0 으로 내렸지만 그것은 **관측 하나이지 보장이 아니다**. 드라이버 없이도 광고를
	// 유지하는 플러그인이 있다면 cordon 을 푸는 순간 드라이버 없는 장치 위로 워크로드가 떨어진다. 그래서
	// 해제 직전에 그 벤더의 광고가 실제 0 인지 확인하고, 확인하지 못하면 cordon 을 유지한다. 가드가 해제
	// 자체보다 중요하다.
	stillAdvertised, decidable := vendorStillAdvertised(&node, state.Spec.Vendor)
	if !decidable || stillAdvertised != "" {
		// 유지. 보류이지 포기가 아니므로 다시 볼 기회를 남긴다 — 광고는 device-plugin 이
		// 뒤늦게 재시작하며 떨어질 수 있다. 여기서 반환하는 requeue 는 상태 전이도 DS 패치도
		// Job 생성도 하지 않으므로 무한 롤백 방지와 충돌하지 않는다(같은 switch 의
		// UnverifiedVersion 이 이미 같은 방식으로 터미널 상태를 재확인한다).
		logger.Info("Failed 터미널 상태 — cordon 유지(벤더 광고 0 미확인)",
			"advertisedResource", stillAdvertised, "vendorKnown", decidable)
		return true, failedCordonRecheckInterval, nil
	}

	// 해제 조건 (d) 같은 노드의 다른 DUS 가 슬롯을 쥔 사이클 중이 아니다. 그 사이클도 이 cordon 에 기대고 있다(releaseOwnCordon).
	if busy, err := m.otherUpgradeActiveOnNode(ctx, state); err != nil {
		return false, 0, err
	} else if busy {
		logger.Info("Failed 터미널 상태 — cordon 유지(같은 노드의 다른 DUS 사이클 중)")
		return true, failedCordonRecheckInterval, nil
	}

	// 해제. 소유권 표식도 같은 patch 로 지운다 — 표식이 남으면 사람이 다시 cordon 했을 때
	// 우리가 또 푼다.
	base := node.DeepCopy()
	node.Spec.Unschedulable = false
	delete(node.Annotations, cordonOwnerAnnotationKey)
	if err := m.Patch(ctx, &node, client.MergeFrom(base)); err != nil {
		return false, 0, fmt.Errorf("터미널 Failed 상태의 cordon 해제 실패: %w", err)
	}

	// 관측 가능성: 왜 풀렸는지를 event 와 status message 양쪽에 남긴다. 원래 실패 사유를
	// 덮지 않고 덧붙인다 — 사람이 봐야 하는 것은 "왜 실패했고 왜 cordon 은 풀렸나" 둘 다다.
	// 이 경로는 소유권 표식을 지우며 딱 한 번만 지나므로 message 가 중복 누적되지 않는다.
	m.Recorder.Eventf(state, corev1.EventTypeWarning, "FailedCordonReleased",
		"드라이버 복구 실패(수동 조치 필요)가 지속되나 벤더 %s 의 장치 광고가 0 이므로 노드 %s cordon 해제 — "+
			"같은 노드의 다른 벤더 장치 배치를 복구한다", state.Spec.Vendor, state.Spec.NodeName)
	state.Status.Message = fmt.Sprintf("%s / cordon 해제됨(%s 광고 0, 다른 벤더 배치 복구)",
		state.Status.Message, state.Spec.Vendor)
	logger.Info("Failed 터미널 상태 — cordon 해제 완료(벤더 광고 0)")
	return false, 0, nil
}

// failedStateRecovered 는 Failed 로 남은 DUS 의 노드가 이미 정책을 만족하는지 본다. 만족의 정의는 둘 다여야
// 한다: (a) 목표 버전이 지정돼 있고 현재 버전과 같다, (b) 그 벤더 장치의 드라이버가 실제로 로드돼 있다.
// (b) 를 함께 보는 이유: 버전 문자열은 마지막 관측의 잔상일 수 있다. 모듈이 빠진 노드를 버전만 보고 "만족"
// 으로 읽으면 Idle 로 보냈다가 self-heal 이 설치를 걸고, 그 설치가 원래 실패하던 이유로 다시 실패해 Failed 로
// 돌아온다. 근거를 하나 더 요구해 그 왕복을 막는다. NDR 이 없으면 (b) 를 확인할 수 없으므로 false 다 —
// 확인하지 못한 것을 만족으로 읽지 않는다.
func (m *UpgradeStateMachine) failedStateRecovered(
	ctx context.Context,
	state *v1alpha1.DriverUpgradeState,
) (bool, error) {
	desired := state.Status.DesiredVersion
	if desired == "" || desired != state.Status.CurrentVersion {
		return false, nil
	}
	var ndr v1alpha1.NodeDeviceReport
	if err := m.Get(ctx, types.NamespacedName{Name: state.Spec.NodeName}, &ndr); err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, err
	}
	notLoaded, err := m.driverNotLoaded(ctx, state.Spec.NodeName, state.Spec.Vendor, state.Spec.Model)
	if err != nil {
		return false, err
	}
	return !notLoaded, nil
}

// vendorStillAdvertised 는 노드가 그 벤더의 extended resource 를 아직 광고 중인지 본다.
// 반환값은 (0 이 아닌 리소스명, 판정 가능 여부)이며 ("", true) 만이 "광고가 0 임을 확인했다"
// 는 뜻이다. 카탈로그(internal/intent)가 모르는 벤더는 어떤 리소스명을 봐야 하는지 알 수 없으므로
// decidable=false 를 돌린다 — 찾은 게 없는 것을 0 으로 읽으면 안 된다.
func vendorStillAdvertised(node *corev1.Node, vendor string) (string, bool) {
	if !intent.KnownVendor(vendor) {
		return "", false
	}
	// 카탈로그의 고정 이름과 대조하지 않고 allocatable 을 훑어 VendorForResource 로 되짚는다. NVIDIA
	// mixed MIG 는 프로파일마다 nvidia.com/mig-<profile> 이라는 동적 리소스명으로 광고해서 nvidia.com/gpu
	// 하나만 보면 MIG 장치가 살아 있는데도 0 으로 읽힌다. furiosa 처럼 한 벤더 아래 제품이 둘(rngd/warboy)인
	// 경우도 이 방식이면 product 를 몰라도 둘 다 걸린다 — cordon 은 벤더 단위 DUS 가 걸었으므로 해제도 그
	// 벤더 전체가 0 일 때만 해야 한다.
	for name, q := range node.Status.Allocatable {
		if !strings.EqualFold(intent.VendorForResource(string(name)), vendor) {
			continue
		}
		if !q.IsZero() {
			return string(name), true
		}
	}
	return "", true
}

// handleRollback: 이전 버전으로 DaemonSet 복구 후 Upgrading으로 전이
func (m *UpgradeStateMachine) handleRollback(
	ctx context.Context,
	state *v1alpha1.DriverUpgradeState,
	policy *v1alpha1.DriverInstallPolicy,
) (bool, time.Duration, error) {
	// Job 모드는 "이전 버전 install Job 재실행" 경로로 분기(daemonset 본문 무변경).
	if isJobMode(policy) {
		return m.handleRollbackJob(ctx, state, policy)
	}

	// 롤백 시도 횟수 제한. 반복 실패 시 무한 루프 방지.
	maxRollbacks := int32(3)
	if policy.Spec.UpgradePolicy != nil && policy.Spec.UpgradePolicy.MaxRollbackAttempts > 0 {
		maxRollbacks = policy.Spec.UpgradePolicy.MaxRollbackAttempts
	}
	state.Status.RollbackAttempts++
	if state.Status.RollbackAttempts > maxRollbacks {
		metrics.RecordUpgradeComplete(state.Spec.Vendor, "failure")
		m.Recorder.Eventf(state, corev1.EventTypeWarning, "RollbackExhausted",
			"롤백 %d회 초과 (max=%d): 수동 조치 필요 (node=%s)",
			state.Status.RollbackAttempts-1, maxRollbacks, state.Spec.NodeName)
		if err := m.RestoreQuiescedDeployments(ctx, state); err != nil {
			logf.FromContext(ctx).Error(err, "Failed 전이 중 quiesce 복구 실패 (수동 조치 필요)", "node", state.Spec.NodeName)
		}
		if err := m.clearUpgradingLabel(ctx, state.Spec.NodeName, state); err != nil {
			logf.FromContext(ctx).Error(err, "Failed 전이 중 라벨 제거 실패 (수동 조치 필요)", "node", state.Spec.NodeName)
			m.Recorder.Eventf(state, corev1.EventTypeWarning, "UpgradeLabelCleanupFailed",
				"Failed 전이 중 라벨 제거 실패: node=%s err=%v", state.Spec.NodeName, err)
		}
		return m.transitionTo(state, v1alpha1.UpgradeStateFailed,
			fmt.Sprintf("롤백 %d회 초과: 수동 조치 필요", maxRollbacks), 0)
	}

	prevVersion := state.Status.PreviousVersion
	if prevVersion == "" {
		// 이전 버전 없음: Failed 처리
		metrics.RecordUpgradeComplete(state.Spec.Vendor, "failure")
		m.Recorder.Eventf(state, corev1.EventTypeWarning, "RollbackFailed",
			"롤백할 이전 버전 없음: 수동 조치 필요")
		if err := m.RestoreQuiescedDeployments(ctx, state); err != nil {
			logf.FromContext(ctx).Error(err, "Failed 전이 중 quiesce 복구 실패 (수동 조치 필요)", "node", state.Spec.NodeName)
		}
		if err := m.clearUpgradingLabel(ctx, state.Spec.NodeName, state); err != nil {
			logf.FromContext(ctx).Error(err, "Failed 전이 중 라벨 제거 실패 (수동 조치 필요)", "node", state.Spec.NodeName)
			m.Recorder.Eventf(state, corev1.EventTypeWarning, "UpgradeLabelCleanupFailed",
				"Failed 전이 중 라벨 제거 실패 (수동 조치 필요): node=%s err=%v", state.Spec.NodeName, err)
		}
		return m.transitionTo(state, v1alpha1.UpgradeStateFailed, "이전 버전 없음: 수동 조치 필요", 0)
	}
	markRolledBack(state, policy)

	dsName := naming.DriverDSName(state.Spec.Vendor, state.Spec.Model)

	var ds appsv1.DaemonSet
	if err := m.Get(ctx, types.NamespacedName{Name: dsName, Namespace: naming.OperatorNamespace()}, &ds); err != nil {
		return false, 0, fmt.Errorf("DaemonSet 조회 실패: %w", err)
	}

	// 이미지를 이전 버전으로 복구
	// PreviousImage가 저장되어 있으면 전체 이미지 레퍼런스를 그대로 복구 (빌드 접미사 보존).
	// 저장되지 않았다면 RollbackTarget 정책에 따라 처리:
	//   previousValidated : 검증된 image 가 없으므로 Failed 로 전이 (안전).
	//   spec / "" (기본)  : 하위 호환 — 태그만 치환 (legacy, broken image 가능).
	prevImage := state.Status.PreviousImage
	if prevImage == "" {
		safeRollback := ""
		if policy.Spec.UpgradePolicy != nil {
			safeRollback = policy.Spec.UpgradePolicy.RollbackTarget
		}
		if safeRollback == "previousValidated" {
			metrics.RecordUpgradeComplete(state.Spec.Vendor, "failure")
			m.Recorder.Eventf(state, corev1.EventTypeWarning, "RollbackRefused",
				"RollbackTarget=previousValidated 인데 PreviousImage 미보유: 수동 조치 필요 (node=%s)", state.Spec.NodeName)
			if err := m.RestoreQuiescedDeployments(ctx, state); err != nil {
				logf.FromContext(ctx).Error(err, "Failed 전이 중 quiesce 복구 실패 (수동 조치 필요)", "node", state.Spec.NodeName)
			}
			if err := m.clearUpgradingLabel(ctx, state.Spec.NodeName, state); err != nil {
				logf.FromContext(ctx).Error(err, "Failed 전이 중 라벨 제거 실패 (수동 조치 필요)", "node", state.Spec.NodeName)
				m.Recorder.Eventf(state, corev1.EventTypeWarning, "UpgradeLabelCleanupFailed",
					"Failed 전이 중 라벨 제거 실패: node=%s err=%v", state.Spec.NodeName, err)
			}
			return m.transitionTo(state, v1alpha1.UpgradeStateFailed,
				"RollbackTarget=previousValidated: PreviousImage 미보유로 안전 롤백 불가", 0)
		}
		// PreviousImage 미보유 + RollbackTarget != previousValidated:
		// DIP.spec.driver.image 의 variant 접미사를 추출해 prevVersion 과 결합한 정상 image 를 구성한다.
		// 이렇게 하면 legacy plain-tag 폴백 (예: ":580.142") 으로 ImagePullBackOff 가 발생하는 것을 방지.
		if dipImage := policy.Spec.Driver.Image; dipImage != "" {
			if variant := extractImageVariantSuffix(dipImage); variant != "" {
				if idx := strings.LastIndex(dipImage, ":"); idx >= 0 {
					prevImage = dipImage[:idx+1] + prevVersion + variant
					logf.FromContext(ctx).Info("PreviousImage 미보유 — DIP image variant 로 폴백 구성",
						"previousImage", prevImage, "variant", variant, "dipImage", dipImage)
				}
			}
		}
	}
	base := ds.DeepCopy()
	if len(ds.Spec.Template.Spec.Containers) > 0 {
		i := 0
		if prevImage != "" {
			ds.Spec.Template.Spec.Containers[i].Image = prevImage
		} else {
			img := ds.Spec.Template.Spec.Containers[i].Image
			ds.Spec.Template.Spec.Containers[i].Image = replaceImageTag(img, prevVersion)
		}
	}

	if err := m.Patch(ctx, &ds, client.MergeFrom(base)); err != nil {
		return false, 0, fmt.Errorf("DaemonSet 롤백 이미지 패치 실패: %w", err)
	}

	// 해당 노드 Pod 삭제 (이전 버전 Pod 재생성 트리거)
	if err := m.deleteDriverPodOnNode(ctx, dsName, state.Spec.NodeName); err != nil {
		return false, 0, fmt.Errorf("드라이버 Pod 삭제 실패: %w", err)
	}

	// DesiredVersion을 이전 버전으로 재설정 후 Upgrading(검증)으로
	state.Status.DesiredVersion = prevVersion
	m.Recorder.Eventf(state, corev1.EventTypeWarning, "RollbackStarted",
		"노드 %s 롤백 시작: → %s", state.Spec.NodeName, prevVersion)

	// 롤백 메트릭 기록
	metrics.RecordRollback(state.Spec.Vendor)
	metrics.RecordUpgradeComplete(state.Spec.Vendor, "rollback")

	return m.transitionTo(state, v1alpha1.UpgradeStateValidating, fmt.Sprintf("롤백 시작: %s", prevVersion), 20*time.Second)
}

// logPersistencedStop은 nvidia-persistenced 종료가 필요함을 로깅합니다.
// 실제 중지는 driver-manager initContainer에서 nsenter를 통해 수행됩니다.
func (m *UpgradeStateMachine) logPersistencedStop(ctx context.Context, nodeName string) {
	logger := logf.FromContext(ctx)
	logger.Info("nvidia-persistenced 중지 예정 (driver-manager initContainer에서 처리)", "node", nodeName)
}

// ─────────────────────────────────────────────
// 헬퍼 함수
// ─────────────────────────────────────────────

// transitionTo는 상태를 변경하고 requeue 정보를 반환합니다.
// requeueAfter=0이면 즉시 requeue (Requeue=true).
// 상태 전이 시 Prometheus 메트릭을 기록합니다.
func (m *UpgradeStateMachine) transitionTo(
	state *v1alpha1.DriverUpgradeState,
	nextState string,
	message string,
	requeueAfter time.Duration,
) (bool, time.Duration, error) {
	prevState := state.Status.State
	vendor := state.Spec.Vendor
	nodeName := state.Spec.NodeName

	// 이전 상태의 소요 시간 기록
	if !state.Status.LastTransitionTime.IsZero() {
		elapsed := time.Since(state.Status.LastTransitionTime.Time)
		phase := stateToPhase(prevState)
		if phase != "" {
			metrics.RecordPhaseDuration(vendor, phase, elapsed)
		}
	}

	state.Status.State = nextState
	state.Status.LastTransitionTime = metav1.Now()
	state.Status.Message = message

	// 새 상태 게이지 업데이트
	metrics.SetUpgradeState(nodeName, vendor, nextState)

	return true, requeueAfter, nil
}

// stateToPhase는 UpgradeState 상수를 메트릭 phase 레이블로 변환합니다.
// ─────────────────────────────────────────────
// cross-major reboot 자동화 (RebootRequired / Rebooting)
// ─────────────────────────────────────────────

// nodeNeedsReboot 는 NDR.status.devices[vendor/model].needsReboot 를 읽는다(driverNotLoaded 와 동일 패턴).
// detector(node-agent)가 마커/버전불일치로 산출하며, operator 는 읽기만 한다(트리거/오케스트레이션 분리).
func (m *UpgradeStateMachine) nodeNeedsReboot(ctx context.Context, nodeName, vendor, model string) (bool, error) {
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
		if d.NeedsReboot {
			return true, nil
		}
	}
	return false, nil
}

// rebootMarkerIsFresh 는 needsReboot 관측을 이번 사이클의 재부팅 근거로 써도 되는지 판정한다. 기준은 "관측이
// 이번 install Job 완료보다 나중인가" 다. install Job 이 끝난 뒤에 남은 마커는 그 Job 이 방금 쓴 것이므로 진짜이고,
// 완료 이전 관측은 소거 전 상태를 보고 있는 stale 이다. 근거를 확보하지 못하면(NDR 에 observedAt 없음 / Job 없음 /
// 완료시각 없음 — daemonset 모드가 여기 해당) 시도 횟수 규율(RebootAttempts==0)로 후퇴한다. 재부팅 예산 자체는
// 여기서 정하지 않는다 — handleRebootRequired 의 MaxReboots 한 곳이 갖는다.
func (m *UpgradeStateMachine) rebootMarkerIsFresh(ctx context.Context, state *v1alpha1.DriverUpgradeState) bool {
	// 시도 횟수만으로 가르지 않는 이유: RebootAttempts==0 규율로는 "재부팅 후에 다시 돈 install Job 이 새로 남긴
	// 마커" 를 표현할 방법이 없다. 라이브 클러스터에서 관측한 순서: 05:43 에 시작한 580.173.02 install Job 이 05:49
	// 에 마커를 남기고 정상 종료해도, 앞선 재부팅이 예산을 이미 써 버려 상태기계가 Validating 에서 나가지 못하고
	// 사람이 노드를 재부팅할 때까지 9분을 멈춘다 — 나가는 길이 없는 상태다. 그래서 이 규율은 근거가 없을 때의
	// 후퇴 경로로만 쓴다.
	firstReboot := state.Status.RebootAttempts == 0

	var ndr v1alpha1.NodeDeviceReport
	if err := m.Get(ctx, types.NamespacedName{Name: state.Spec.NodeName}, &ndr); err != nil || ndr.Status.ObservedAt == nil {
		return firstReboot
	}
	jobName := naming.InstallJobName(state.Spec.Vendor, state.Spec.Model, state.Spec.NodeName)
	var job batchv1.Job
	// 캐시 없이 읽는다 — 재부팅 뒤 지운 재부팅 전 Job 이 캐시에 남으면 그 완료 시각으로 마커를 fresh 로 읽는다.
	if err := m.liveReader().Get(ctx, types.NamespacedName{Name: jobName, Namespace: driverjob.Namespace}, &job); err != nil ||
		job.Status.CompletionTime == nil {
		return firstReboot
	}
	// 첫 재부팅은 기존 동작을 그대로 둔다(회귀 0). 관측이 설치 완료보다 나중이면 그 뒤로도 연다.
	return firstReboot || ndr.Status.ObservedAt.After(job.Status.CompletionTime.Time)
}

// maxReboots 는 정책의 MaxReboots(기본 1)를 반환한다.
func maxReboots(policy *v1alpha1.DriverInstallPolicy) int32 {
	if policy.Spec.UpgradePolicy != nil && policy.Spec.UpgradePolicy.MaxReboots > 0 {
		return policy.Spec.UpgradePolicy.MaxReboots
	}
	return 1
}

// clearFinishedRebootJob 은 이 RebootRequired 진입 전에 끝난 reboot Job 을 지우고 true 를 돌려준다(캐시 없는 읽기).
// reboot Job 이름은 노드 단위로 같고 끝난 뒤 TTL 300초 동안 남는다 — 남겨 두면 같은 사이클의 다음 재부팅(MaxReboots>1)
// 생성이 AlreadyExists 로 성공처럼 지나가 재부팅 없이 Rebooting 으로 가고, bootID 가 그대로라 시한 뒤 Failed 가 된다.
// 없거나 이 상태에서 만든 Job(상태 저장 실패 뒤 재진입)이면 false 다.
func (m *UpgradeStateMachine) clearFinishedRebootJob(ctx context.Context, state *v1alpha1.DriverUpgradeState) (bool, error) {
	var job batchv1.Job
	key := types.NamespacedName{Name: naming.RebootJobName(state.Spec.NodeName), Namespace: driverjob.Namespace}
	if err := m.liveReader().Get(ctx, key, &job); err != nil {
		return false, client.IgnoreNotFound(err)
	}
	if !finishedBeforeState(&job, state) {
		return false, nil
	}
	if err := m.Delete(ctx, &job, client.PropagationPolicy(metav1.DeletePropagationBackground)); client.IgnoreNotFound(err) != nil {
		return false, fmt.Errorf("지난 reboot Job 삭제 실패: %w", err)
	}
	return true, nil
}

// staleCopy 는 state 가 API 서버의 지금 DUS 보다 낡은 사본인지다(캐시 없는 읽기로 resourceVersion 비교). 시도 횟수를 센 뒤
// 중간에 영속하고 부수 효과를 내는 handleRebootRequired 가 세기 전에 본다 — 그 pass 의 마지막 저장보다 먼저 중간 사본을
// 캐시가 돌려주면 같은 시도를 한 번 더 세어 한도 초과 경고와 Failed 를 낸다(저장은 충돌로 버려진다).
func (m *UpgradeStateMachine) staleCopy(ctx context.Context, state *v1alpha1.DriverUpgradeState) (bool, error) {
	var live v1alpha1.DriverUpgradeState
	if err := m.liveReader().Get(ctx, client.ObjectKeyFromObject(state), &live); err != nil {
		return false, fmt.Errorf("DriverUpgradeState 조회 실패: %w", err)
	}
	return live.ResourceVersion != state.ResourceVersion, nil
}

// handleRebootRequired 는 안전 게이트 통과 후 재부팅을 트리거하고 Rebooting 으로 전이한다.
// cordon/drain 은 이미 선행 완료(멱등). 무한 재부팅은 MaxReboots 로 차단.
func (m *UpgradeStateMachine) handleRebootRequired(ctx context.Context, state *v1alpha1.DriverUpgradeState, policy *v1alpha1.DriverInstallPolicy) (bool, time.Duration, error) {
	logger := logf.FromContext(ctx)

	// 게이트: needsReboot 재확인(NDR stale 로 인한 불필요 재부팅 차단).
	need, err := m.nodeNeedsReboot(ctx, state.Spec.NodeName, state.Spec.Vendor, state.Spec.Model)
	if err != nil {
		return false, 0, err
	}
	if !need {
		return m.transitionTo(state, v1alpha1.UpgradeStateValidating, "needsReboot 해소 — 검증으로 복귀", 0)
	}

	// kured executor 는 1차 미구현(수요 시). 기본 Job 만 실행.
	if policy.Spec.RebootExecutor == "kured" {
		m.Recorder.Eventf(state, corev1.EventTypeWarning, "RebootExecutorUnsupported",
			"kured executor 는 1차 미구현(후속 과제) — DIP.driver.rebootExecutor=Job 사용")
		return true, 60 * time.Second, nil
	}

	// 지난 재부팅 시도가 남긴 reboot Job 은 지우고 다음 pass 에 다시 만든다(clearFinishedRebootJob). 시도 횟수를 세기
	// 전에 본다 — 지우는 pass 는 세지 않는다.
	if cleared, err := m.clearFinishedRebootJob(ctx, state); err != nil || cleared {
		return true, 5 * time.Second, err
	}

	// 직전 pass 가 중간에 영속한 낡은 사본이면 세지 않는다(staleCopy) — 같은 재부팅을 다시 세면 한도를 넘는다.
	if stale, err := m.staleCopy(ctx, state); err != nil || stale {
		return true, 0, err
	}

	// 무한 재부팅 방지: 증가 후 초과 시 Failed.
	state.Status.RebootAttempts++
	state.Status.RebootRequestedTime = metav1.Now()
	if state.Status.RebootAttempts > maxReboots(policy) {
		m.Recorder.Eventf(state, corev1.EventTypeWarning, "RebootLimitExceeded",
			"재부팅 %d회 후에도 needsReboot 지속 — Failed(수동 조치)", state.Status.RebootAttempts-1)
		return m.transitionTo(state, v1alpha1.UpgradeStateFailed, "재부팅 한도 초과: 수동 조치 필요", 0)
	}

	// premature-Ready 가드: reboot Job 생성 **이전에** 현재 node.status.nodeInfo.bootID 를
	// DUS status 에 persist 한다(persist-then-Job). 재부팅으로 bootID 가 바뀌므로 handleRebooting 은
	// 이 값과의 차이로 "실제 재부팅 완료"를 판정한다(kubelet 이 재부팅 직전 잠깐 Ready 를 유지하는 레이스 차단).
	// 캡처 실패 시 빈 값을 저장 → handleRebooting 이 기존 isNodeReady 로 보수 전진(교착 방지 fallback).
	var rbNode corev1.Node
	if err := m.Get(ctx, types.NamespacedName{Name: state.Spec.NodeName}, &rbNode); err == nil {
		state.Status.RebootBootID = rbNode.Status.NodeInfo.BootID
	} else {
		logger.Error(err, "bootID 캡처 실패 — 빈 값 fallback(isNodeReady 보수 전진)", "node", state.Spec.NodeName)
		state.Status.RebootBootID = ""
	}
	// persist-then-Job: Job 이 노드를 재부팅하기 전에 bootID 를 반드시 영구 저장.
	// 실패 시 Job 을 만들지 않고 에러 반환 → outer Reconcile 재시도(RebootAttempts 증가분도 미persist 되어 재진입 시 재보정).
	if err := m.Status().Update(ctx, state); err != nil {
		return false, 0, fmt.Errorf("bootID persist 실패(재부팅 전 필수): %w", err)
	}

	// reboot Job 생성(결정론적 이름=de-facto lease, 중복 무해).
	reboot := driverjob.RenderRebootJob(policy, state.Spec.NodeName, policy.Spec.Driver.Image)
	if err := m.Create(ctx, reboot); err != nil && !apierrors.IsAlreadyExists(err) {
		return false, 0, fmt.Errorf("reboot Job 생성 실패: %w", err)
	}
	m.Recorder.Eventf(state, corev1.EventTypeNormal, "RebootTriggered",
		"노드 %s 재부팅 트리거 (attempt %d/%d)", state.Spec.NodeName, state.Status.RebootAttempts, maxReboots(policy))
	logger.Info("노드 재부팅 트리거", "node", state.Spec.NodeName, "attempt", state.Status.RebootAttempts)
	return m.transitionTo(state, v1alpha1.UpgradeStateRebooting, "재부팅 트리거 완료", 30*time.Second)
}

// handleRebooting 은 재부팅 후 노드 Ready 복귀를 관측해 Upgrading 으로 재진입한다(재설치로 모듈 재로드·
// host needs-reboot 마커 소거 → 이후 Validating 재수렴). rebootTimeout 초과 시 Failed.
// 성공 판정은 Job 결과가 아니라 노드 상태(재부팅이 pod 을 죽이므로).
func (m *UpgradeStateMachine) handleRebooting(ctx context.Context, state *v1alpha1.DriverUpgradeState, policy *v1alpha1.DriverInstallPolicy) (bool, time.Duration, error) {
	logger := logf.FromContext(ctx)

	timeout := parseDuration("", 15*time.Minute)
	if policy.Spec.UpgradePolicy != nil && policy.Spec.UpgradePolicy.RebootTimeout != "" {
		timeout = parseDuration(policy.Spec.UpgradePolicy.RebootTimeout, 15*time.Minute)
	}
	if !state.Status.RebootRequestedTime.IsZero() && time.Since(state.Status.RebootRequestedTime.Time) > timeout {
		m.Recorder.Eventf(state, corev1.EventTypeWarning, "RebootTimeout",
			"재부팅 후 %s 내 Ready+모듈교체 미완 — Failed", timeout)
		return m.transitionTo(state, v1alpha1.UpgradeStateFailed, "재부팅 타임아웃: 수동 조치 필요", 0)
	}

	var node corev1.Node
	if err := m.Get(ctx, types.NamespacedName{Name: state.Spec.NodeName}, &node); err != nil {
		return true, 30 * time.Second, nil // 재부팅 중 API 접근 불가 가능 → 재시도
	}
	if !isNodeReady(&node) {
		return true, 15 * time.Second, nil // 재부팅 중(NotReady) → 대기
	}
	// premature-Ready 가드: bootID 가 재부팅 직전 캡처값과 아직 같으면 실제 재부팅 전(kubelet 이
	// 잠깐 Ready 를 유지하는 레이스) → 전진 보류. bootID 캡처 실패(빈 값)면 기존 isNodeReady 로 보수 전진.
	if state.Status.RebootBootID != "" && node.Status.NodeInfo.BootID == state.Status.RebootBootID {
		logger.Info("노드 Ready 이나 bootID 미변경 — 재부팅 미완료로 판단, 대기",
			"node", state.Spec.NodeName, "bootID", state.Status.RebootBootID)
		return true, 15 * time.Second, nil
	}
	// Ready 복귀 — 재부팅으로 신 모듈이 로드된 상태다. 구 install Job 을 삭제해 재실행을 강제하고 Upgrading 재진입:
	// 재실행 install Job(entrypoint)이 (a) 모듈 재로드 확인 (b) major 일치 시 host needs-reboot 마커 소거
	// 를 수행한다 → 이후 Validating 이 needsReboot=false 로 정상 검증. (재부팅만으로는 host 마커를 지울 주체가
	// install Job 재실행뿐이므로 Validating 직행 시 needsReboot 잔존→RebootRequired 재진입→MaxReboots→Failed 가 된다.)
	jobName := naming.InstallJobName(state.Spec.Vendor, state.Spec.Model, state.Spec.NodeName)
	oldJob := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: jobName, Namespace: driverjob.Namespace}}
	if err := client.IgnoreNotFound(m.Delete(ctx, oldJob, client.PropagationPolicy(metav1.DeletePropagationBackground))); err != nil {
		logger.Error(err, "구 install Job 삭제 실패(재실행 강제) — 계속", "job", jobName)
	}
	m.Recorder.Eventf(state, corev1.EventTypeNormal, "RebootSucceeded",
		"노드 %s 재부팅 후 Ready — 드라이버 재설치로 모듈 재로드·마커 소거", state.Spec.NodeName)
	logger.Info("재부팅 완료 — Upgrading 재진입(재설치로 마커 소거·재수렴)", "node", state.Spec.NodeName)
	return m.transitionTo(state, v1alpha1.UpgradeStateUpgrading, "재부팅 후 Ready — 재설치로 재수렴", 0)
}

func stateToPhase(state string) string {
	switch state {
	case v1alpha1.UpgradeStatePreFlight:
		return "preflight"
	case v1alpha1.UpgradeStateCordoning:
		return "cordoning"
	case v1alpha1.UpgradeStateDraining:
		return "draining"
	case v1alpha1.UpgradeStateUpgrading:
		return "upgrading"
	case v1alpha1.UpgradeStateValidating:
		return "validating"
	case v1alpha1.UpgradeStateRebootRequired:
		return "rebootrequired"
	case v1alpha1.UpgradeStateRebooting:
		return "rebooting"
	case v1alpha1.UpgradeStateUncordoning:
		return "uncordoning"
	default:
		return ""
	}
}

// countActiveUpgrades는 Idle/Failed 이외의 상태인 DriverUpgradeState 수를 반환합니다.
func (m *UpgradeStateMachine) countActiveUpgrades(ctx context.Context) (int, error) {
	var list v1alpha1.DriverUpgradeStateList
	if err := m.List(ctx, &list); err != nil {
		return 0, err
	}
	count := 0
	for _, s := range list.Items {
		if isActiveState(s.Status.State) {
			count++
		}
	}
	return count, nil
}

// isActiveState는 업그레이드가 진행 중인 상태(슬롯 점유)인지 반환합니다.
func isActiveState(state string) bool {
	switch state {
	case v1alpha1.UpgradeStatePreFlight,
		v1alpha1.UpgradeStateCordoning,
		v1alpha1.UpgradeStateDraining,
		v1alpha1.UpgradeStateUpgrading,
		v1alpha1.UpgradeStateValidating,
		v1alpha1.UpgradeStateRebootRequired,
		v1alpha1.UpgradeStateRebooting,
		v1alpha1.UpgradeStateUncordoning,
		v1alpha1.UpgradeStateRollback:
		return true
	}
	return false
}

// cordonNode는 노드를 Unschedulable로 설정하고 driver-upgrading 라벨을 추가합니다.
func (m *UpgradeStateMachine) cordonNode(ctx context.Context, nodeName string, state *v1alpha1.DriverUpgradeState) error {
	var node corev1.Node
	if err := m.Get(ctx, types.NamespacedName{Name: nodeName}, &node); err != nil {
		return err
	}
	base := node.DeepCopy()
	changed := false
	if !node.Spec.Unschedulable {
		node.Spec.Unschedulable = true
		changed = true
		// 소유권 표식은 우리가 직접 false→true 로 뒤집었을 때만 남긴다. 이미 unschedulable 인
		// 노드는 주인이 따로 있고(ACPP quiesce / 운영자 수동), 거기에 우리 이름을 달면
		// handleFailed 가 나중에 남의 cordon 을 우리 것으로 알고 풀어 버린다.
		if node.Annotations == nil {
			node.Annotations = map[string]string{}
		}
		node.Annotations[cordonOwnerAnnotationKey] = state.Name
	}
	if node.Labels == nil {
		node.Labels = map[string]string{}
	}
	if node.Labels[driverUpgradingLabelKey] != labelValueTrue {
		node.Labels[driverUpgradingLabelKey] = labelValueTrue
		changed = true
	}
	// 좁은 lifecycle 의 차단 라벨도 같이 추가. Validating 진입 시점에 제거되어
	// detector 가 다시 spawn 가능하게 된다.
	if node.Labels[driverUpgradingBlockingLabelKey] != labelValueTrue {
		node.Labels[driverUpgradingBlockingLabelKey] = labelValueTrue
		changed = true
	}
	if !changed {
		return nil
	}
	if err := m.Patch(ctx, &node, client.MergeFrom(base)); err != nil {
		return err
	}
	m.Recorder.Eventf(state, corev1.EventTypeNormal, "NodeUpgradeLabelApplied",
		"노드 %s에 npu.ai/driver-upgrading 및 driver-upgrading-blocking 라벨 추가 (device-plugin 스케줄 차단)", nodeName)
	return nil
}

// uncordonNode는 노드를 Schedulable로 복구하고 driver-upgrading 라벨을 제거합니다.
func (m *UpgradeStateMachine) uncordonNode(ctx context.Context, nodeName string, state *v1alpha1.DriverUpgradeState) error {
	var node corev1.Node
	if err := m.Get(ctx, types.NamespacedName{Name: nodeName}, &node); err != nil {
		return err
	}
	base := node.DeepCopy()
	changed := false
	// 다른 DUS 의 표식이 달린 cordon 은 그 DUS 가 푼다. 혼재 노드에서 이 사이클이 그 cordon 위에서 시작하면
	// 이 사이클의 cordonNode 는 표식을 남기지 않는다. 라벨은 이 사이클의 것이라 지운다.
	if owner := node.Annotations[cordonOwnerAnnotationKey]; node.Spec.Unschedulable && (owner == "" || owner == state.Name) {
		node.Spec.Unschedulable = false
		changed = true
	}
	if _, ok := node.Labels[driverUpgradingLabelKey]; ok {
		delete(node.Labels, driverUpgradingLabelKey)
		changed = true
	}
	if _, ok := node.Labels[driverUpgradingBlockingLabelKey]; ok {
		delete(node.Labels, driverUpgradingBlockingLabelKey)
		changed = true
	}
	// 우리 소유권 표식도 함께 회수한다. 정상 종료로 cordon 이 풀렸는데 표식이 남으면
	// handleFailed 가 나중에 남의(또는 다음 사이클의) cordon 을 우리 것으로 오인한다.
	if node.Annotations[cordonOwnerAnnotationKey] == state.Name {
		delete(node.Annotations, cordonOwnerAnnotationKey)
		changed = true
	}
	if !changed {
		return nil
	}
	if err := m.Patch(ctx, &node, client.MergeFrom(base)); err != nil {
		return err
	}
	m.Recorder.Eventf(state, corev1.EventTypeNormal, "NodeUpgradeLabelRemoved",
		"노드 %s에서 npu.ai/driver-upgrading + driver-upgrading-blocking 라벨 모두 제거 (device-plugin 재스케줄 허용)", nodeName)
	return nil
}

// settleIdle 은 사이클을 열지 않고 Idle 에 머무는 경로의 공통 마무리다. state=="" 인 새 DUS 는 목표 버전을 채워
// Idle 로 1회 정규화한다. 이미 Idle 이면 재기록하지 않아 LastTransitionTime/IdleCooldown churn 을 피한다.
// 직전 사이클이 남긴 자기 cordon 은 TransitionState 가 판정 뒤에 푼다(releaseClosedStateCordon).
func (m *UpgradeStateMachine) settleIdle(state *v1alpha1.DriverUpgradeState, desiredVersion, reason string) (bool, time.Duration, error) {
	if state.Status.State == "" {
		state.Status.DesiredVersion = desiredVersion
		return m.transitionTo(state, v1alpha1.UpgradeStateIdle, reason, 60*time.Second)
	}
	return true, 60 * time.Second, nil
}

// releaseClosedStateCordon 은 판정 전(before)과 판정 뒤 상태가 모두 사이클을 닫은 상태(UpgradeCycleClosed, Failed 제외)면
// 이 DUS 가 건 cordon 을 푼다. 그 상태는 cordon 을 쥘 이유가 없다. TransitionState 가 상태별 분기 뒤에 defer 로 부르므로
// 정착·롤백 보류·보고 전용 종점·사이클 앞 게이트처럼 사이클을 열지 않는 분기도 모두 여기를 지나고,
// 다른 DUS 사이클 때문에 미룬 해제도 그 사이클이 끝난 뒤 첫 판정에서 풀린다. 판정이 사이클을 열면(Failed 로 남은 DUS 를
// 지우고 다시 만든 DUS 의 self-heal 포함) 풀지 않는다. 그 cordon 은 새 사이클로 이어지고 그 사이클의 Uncordoning 이
// 푼다. Failed 는 광고 0 을 확인한 뒤에만 푼다(handleFailed). 판정이 오류로 끝나면 풀지 않고 다음 판정에 맡긴다.
func (m *UpgradeStateMachine) releaseClosedStateCordon(ctx context.Context, state *v1alpha1.DriverUpgradeState,
	before string, errp *error) {
	closed := func(st string) bool { return v1alpha1.UpgradeCycleClosed(st) && st != v1alpha1.UpgradeStateFailed }
	if *errp != nil || !closed(before) || !closed(state.Status.State) {
		return
	}
	if err := m.releaseOwnCordon(ctx, state); err != nil {
		*errp = fmt.Errorf("사이클 밖 상태의 자기 cordon 해제 실패: %w", err)
	}
}

// releaseOwnCordon 은 이 DUS 가 건 cordon 이 노드에 남아 있으면 푼다(releaseClosedStateCordon 과 handleFailed 복구
// 탈출이 부른다). 소유 표식이 없거나 남의 이름이면 노드 조회만 하고 그 cordon 은 남겨 둔다. 노드가 없으면 할 일이
// 없다. 사람이 먼저 uncordon 해 표식만 남았으면 표식을 지운다(reapStaleCordonClaim).
// 같은 노드의 다른 DUS 가 슬롯을 쥔 사이클 중이면 그 사이클도 이 cordon 과 라벨에 기대고 있다(그 DUS 의 cordonNode 는
// 이미 unschedulable 인 노드에 표식을 남기지 않는다). 그때는 표식을 남긴 채 미루고, 판정 전후가 모두 사이클을 닫은 상태인
// 다음 판정이 판정 뒤에 푼다. 그 사이 이 DUS 가 사이클을 열면 그 사이클의 Uncordoning 이 푼다.
func (m *UpgradeStateMachine) releaseOwnCordon(ctx context.Context, state *v1alpha1.DriverUpgradeState) error {
	var node corev1.Node
	if err := m.Get(ctx, types.NamespacedName{Name: state.Spec.NodeName}, &node); err != nil {
		return client.IgnoreNotFound(err)
	}
	if err := m.reapStaleCordonClaim(ctx, &node, state); err != nil {
		return fmt.Errorf("stale cordon claim 정리 실패: %w", err)
	}
	if node.Spec.Unschedulable && node.Annotations[cordonOwnerAnnotationKey] == state.Name {
		if busy, err := m.otherUpgradeActiveOnNode(ctx, state); err != nil || busy {
			return err
		}
		return m.uncordonNode(ctx, state.Spec.NodeName, state)
	}
	return nil
}

// OtherCycleOnNode 는 같은 노드의 다른 DUS 가 사이클 중(UpgradeCycleClosed 가 아님)인지다. 컨트롤러의 라벨
// 정리(defer)가 쓴다. 슬롯을 기다리는 UpgradeRequired 도 사이클 중으로 본다.
func (m *UpgradeStateMachine) OtherCycleOnNode(ctx context.Context, state *v1alpha1.DriverUpgradeState) (bool, error) {
	return m.otherDUSOnNode(ctx, state, func(s string) bool { return !v1alpha1.UpgradeCycleClosed(s) })
}

// otherUpgradeActiveOnNode 는 같은 노드의 다른 DUS 가 슬롯을 쥔 상태(isActiveState: PreFlight~Rollback)인지다.
// 자기 cordon 해제를 미루는 판정(releaseOwnCordon, handleFailed 조건 d)이 쓴다. 슬롯을 기다리는 UpgradeRequired 는
// 아직 cordon·라벨을 걸기 전이라 이 cordon 에 기대지 않는다. 그때 미루면 슬롯이 날 때까지 노드가 배치 불가로 남는다.
func (m *UpgradeStateMachine) otherUpgradeActiveOnNode(ctx context.Context, state *v1alpha1.DriverUpgradeState) (bool, error) {
	return m.otherDUSOnNode(ctx, state, isActiveState)
}

// otherDUSOnNode 는 같은 노드의 다른 DUS 중 상태가 match 를 만족하는 것이 있는지다. 자기 자신은 캐시 사본이
// 이번 pass 의 전이보다 늦을 수 있어 이름으로 뺀다.
func (m *UpgradeStateMachine) otherDUSOnNode(ctx context.Context, state *v1alpha1.DriverUpgradeState,
	match func(string) bool) (bool, error) {
	var list v1alpha1.DriverUpgradeStateList
	if err := m.List(ctx, &list); err != nil {
		return false, err
	}
	for _, d := range list.Items {
		if d.Name != state.Name && d.Spec.NodeName == state.Spec.NodeName && match(d.Status.State) {
			return true, nil
		}
	}
	return false, nil
}

// reapStaleCordonClaim 은 노드가 schedulable 인데 이 DUS 의 소유 표식이 남아 있으면 표식을 지운다. 사람이
// uncordon 한 뒤 표식이 남으면 나중에 다른 주체가 건 cordon 을 이 DUS 의 것으로 알고 푼다(표식의 수명은
// cordon 의 수명과 같아야 한다).
func (m *UpgradeStateMachine) reapStaleCordonClaim(ctx context.Context, node *corev1.Node, state *v1alpha1.DriverUpgradeState) error {
	if node.Spec.Unschedulable || node.Annotations[cordonOwnerAnnotationKey] != state.Name {
		return nil
	}
	patch := client.MergeFrom(node.DeepCopy())
	delete(node.Annotations, cordonOwnerAnnotationKey)
	return m.Patch(ctx, node, patch)
}

// clearUpgradingLabel은 Failed 전이 시 device-plugin 재스케줄이 가능하도록
// driver-upgrading 라벨과 driver-upgrading-blocking 라벨을 모두 제거한다.
// unschedulable은 수동 조치를 위해 보존.
func (m *UpgradeStateMachine) clearUpgradingLabel(ctx context.Context, nodeName string, state *v1alpha1.DriverUpgradeState) error {
	var node corev1.Node
	if err := m.Get(ctx, types.NamespacedName{Name: nodeName}, &node); err != nil {
		return err
	}
	_, hasMain := node.Labels[driverUpgradingLabelKey]
	_, hasBlocking := node.Labels[driverUpgradingBlockingLabelKey]
	if !hasMain && !hasBlocking {
		return nil
	}
	base := node.DeepCopy()
	if hasMain {
		delete(node.Labels, driverUpgradingLabelKey)
	}
	if hasBlocking {
		delete(node.Labels, driverUpgradingBlockingLabelKey)
	}
	if err := m.Patch(ctx, &node, client.MergeFrom(base)); err != nil {
		return err
	}
	m.Recorder.Eventf(state, corev1.EventTypeNormal, "NodeUpgradeLabelRemoved",
		"노드 %s에서 driver-upgrading + driver-upgrading-blocking 라벨 제거 (device-plugin 재스케줄 허용)", nodeName)
	return nil
}

// hasDeviceWorkloads는 노드에 GPU/NPU 장치를 쥔 Pod가 남아 있는지 확인합니다.
// 판정은 podUsesDevice 하나에 모아 둔다 — eviction 대상 선정(evictDevicePods)과 같은
// 집합을 봐야 하기 때문이다. 양쪽이 갈리면 drain 이 끝나지 않는다.
func (m *UpgradeStateMachine) hasDeviceWorkloads(ctx context.Context, nodeName string) (bool, error) {
	var podList corev1.PodList
	if err := m.List(ctx, &podList); err != nil {
		return false, err
	}
	for i := range podList.Items {
		pod := &podList.Items[i]
		if pod.Spec.NodeName != nodeName || !podPhaseDrainable(pod) {
			continue
		}
		if podUsesDevice(pod) {
			return true, nil
		}
	}
	return false, nil
}

// evictDevicePods는 노드에서 GPU/NPU 리소스를 사용하는 Pod를 PDB를 존중하며 축출합니다.
// policy/v1 Eviction API를 사용하므로 API server가 PodDisruptionBudget을 자동 검사합니다. 에러 처리:
//   - 429 TooManyRequests: PDB 위반. force=false면 이벤트만 발행하고 다음 주기에 재시도.
//     force=true면 직접 Delete로 폴백 (kubectl drain --force 동등).
//   - 404 NotFound: 이미 삭제된 Pod, 성공 처리.
//   - 기타 에러: 상위로 전파.
func (m *UpgradeStateMachine) evictDevicePods(ctx context.Context, state *v1alpha1.DriverUpgradeState, force bool) error {
	logger := logf.FromContext(ctx)
	var podList corev1.PodList
	if err := m.List(ctx, &podList); err != nil {
		return err
	}
	for i := range podList.Items {
		pod := &podList.Items[i]
		if pod.Spec.NodeName != state.Spec.NodeName || !podPhaseDrainable(pod) {
			continue
		}
		if !podUsesDevice(pod) {
			continue
		}

		eviction := &policyv1.Eviction{
			ObjectMeta: metav1.ObjectMeta{
				Name:      pod.Name,
				Namespace: pod.Namespace,
			},
		}
		err := m.SubResource("eviction").Create(ctx, pod, eviction)
		if err == nil || apierrors.IsNotFound(err) {
			// 성공 또는 이미 삭제됨
			continue
		}
		if apierrors.IsTooManyRequests(err) {
			// PDB 위반. force면 Delete로 폴백, 아니면 다음 주기에 재시도.
			m.Recorder.Eventf(state, corev1.EventTypeWarning, "EvictionBlocked",
				"PDB로 인해 Pod %s/%s eviction 차단 (force=%v)", pod.Namespace, pod.Name, force)
			if !force {
				logger.Info("PDB 위반으로 eviction 지연, 재시도 예정",
					"pod", pod.Name, "namespace", pod.Namespace)
				continue
			}
			logger.Info("ForceUpgrade=true, PDB 무시하고 Delete 폴백",
				"pod", pod.Name, "namespace", pod.Namespace)
			if delErr := m.Delete(ctx, pod); client.IgnoreNotFound(delErr) != nil {
				return fmt.Errorf("force delete 실패 (pod=%s/%s): %w", pod.Namespace, pod.Name, delErr)
			}
			continue
		}
		// 기타 에러는 상위로 전파
		return fmt.Errorf("eviction 실패 (pod=%s/%s): %w", pod.Namespace, pod.Name, err)
	}
	return nil
}

// acceleratorDomains 는 유도된 도메인 접두 집합을 한 번만 받아 둔다. 호출마다 유도하면
// map 생성·slice 증가·sort 를 리소스명마다 다시 돈다 — hasDeviceWorkloads·evictDevicePods
// 가 클러스터 전체 Pod 를 받아 Go 에서 걸러내므로 재조정 한 번이 (Pod × 컨테이너 × limits)
// 만큼 이 함수를 돈다. internal/uninstall/gate.go 가 같은 모양이다.
var acceleratorDomains = intent.AcceleratorResourceDomains()

// hasAcceleratorResourceName 은 리소스명이 등록된 벤더의 가속기 extended resource
// 도메인 밑에 있는지를 본다. intent.AcceleratorResourceDomains 를 그대로 써서 uninstall
// 게이트(internal/uninstall/gate.go)와 같은 fail-closed 판정을 공유한다 — hasDeviceWorkloads·
// podUsesDevice 가 이 판정을 각자 문자열 목록으로 적으면 목록에서 빠진 도메인(예: rebellions.ai/)의
// 파드가 드라이버 업그레이드 drain 에서 PDB 를 존중하는 eviction 대상으로 인식되지 않는다(과거 결함
// 재발 지점).
func hasAcceleratorResourceName(rn string) bool {
	for _, domain := range acceleratorDomains {
		if strings.Contains(rn, domain) {
			return true
		}
	}
	return false
}

// podPhaseDrainable 은 drain 판정이 세는 단계인지다 — 종료 단계(Succeeded/Failed)만 제외한다.
// Pending 을 빼면 스케줄만 된 장치 요청 Pod 가 커널 모듈 교체 도중에 시작된다.
// hasDeviceWorkloads 와 evictDevicePods 가 이 함수를 함께 써서 같은 집합을 본다.
func podPhaseDrainable(pod *corev1.Pod) bool {
	return pod.Status.Phase != corev1.PodSucceeded && pod.Status.Phase != corev1.PodFailed
}

// podUsesDevice는 Pod가 GPU/NPU 장치를 쥐고 있는지 반환합니다 — extended resource limits 를
// containers 와 initContainers 양쪽에서 봅니다. initContainer 가 장치를 쥐는 동안에도 커널 모듈은
// 사용 중이다. containers 만 보면 장치를 init 단계에서만 쓰는 Pod 가 "아무것도 안 쥔 Pod" 으로 보여
// drain 대상에서 빠지고, 그 위에서 커널 모듈이 교체된다. 이 라인에는 resource.k8s.io 가 없으므로 DRA
// 경로(pod.spec.resourceClaims)는 보지 않는다.
func podUsesDevice(pod *corev1.Pod) bool {
	for _, ctrs := range [][]corev1.Container{pod.Spec.Containers, pod.Spec.InitContainers} {
		for _, c := range ctrs {
			for resName := range c.Resources.Limits {
				if hasAcceleratorResourceName(string(resName)) {
					return true
				}
			}
		}
	}
	return false
}

// deleteDevicePluginPods는 해당 노드의 device-plugin Pod를 삭제합니다.
// device-plugin은 GPU 리소스를 요청하지 않지만 /dev/nvidia*를 직접 마운트하여
// 커널 모듈 참조를 잡으므로, drain 시 삭제해야 rmmod가 가능합니다.
func (m *UpgradeStateMachine) deleteDevicePluginPods(ctx context.Context, nodeName string) error {
	// device-plugin 은 벤더별로 다른 네임스페이스에 상주한다(3rd-party=kube-system,
	// TT=kcloud). 하드코딩 대신 전 네임스페이스 조회 후 nodeName+이름/라벨로 필터.
	var podList corev1.PodList
	if err := m.List(ctx, &podList); err != nil {
		return err
	}
	logger := logf.FromContext(ctx)
	for i := range podList.Items {
		pod := &podList.Items[i]
		if pod.Spec.NodeName != nodeName {
			continue
		}
		isDevicePlugin := false
		for key, val := range pod.Labels {
			if key == "app.kubernetes.io/name" && strings.Contains(val, "device-plugin") {
				isDevicePlugin = true
				break
			}
		}
		if !isDevicePlugin && strings.Contains(pod.Name, "device-plugin") {
			isDevicePlugin = true
		}
		if isDevicePlugin {
			logger.Info("device-plugin Pod 삭제", "pod", pod.Name, "node", nodeName)
			if err := m.Delete(ctx, pod); client.IgnoreNotFound(err) != nil {
				return err
			}
		}
	}
	return nil
}

// deleteDriverPodOnNode는 해당 노드의 드라이버 DaemonSet Pod를 삭제합니다 (OnDelete 전략 트리거).
func (m *UpgradeStateMachine) deleteDriverPodOnNode(ctx context.Context, dsName string, nodeName string) error {
	var podList corev1.PodList
	if err := m.List(ctx, &podList, client.InNamespace(naming.OperatorNamespace())); err != nil {
		return err
	}
	for i := range podList.Items {
		pod := &podList.Items[i]
		if pod.Spec.NodeName != nodeName {
			continue
		}
		// DaemonSet 소유자 확인
		for _, ref := range pod.OwnerReferences {
			if ref.Kind == "DaemonSet" && ref.Name == dsName {
				if err := m.Delete(ctx, pod); client.IgnoreNotFound(err) != nil {
					return err
				}
				break
			}
		}
	}
	return nil
}

// isDriverPodReadyOnNode는 해당 노드의 드라이버 Pod가 ContainersReady인지 확인합니다.
// desiredImage가 지정된 경우 Pod의 컨테이너 이미지가 일치하는지도 검증합니다.
// 이전 버전 Pod의 Ready 상태를 새 버전으로 오판하는 것을 방지합니다.
// 반환값: (ready bool, crashLoop bool, err error)
func (m *UpgradeStateMachine) isDriverPodReadyOnNode(ctx context.Context, dsName string, nodeName string, desiredImage ...string) (bool, bool, error) {
	var podList corev1.PodList
	if err := m.List(ctx, &podList, client.InNamespace(naming.OperatorNamespace())); err != nil {
		return false, false, err
	}
	logger := logf.FromContext(ctx)
	for _, pod := range podList.Items {
		if pod.Spec.NodeName != nodeName {
			continue
		}
		// Terminating Pod 스킵: 이전 Pod와 새 Pod 공존 구간에서 오판 방지
		if pod.DeletionTimestamp != nil {
			continue
		}
		isDSPod := false
		for _, ref := range pod.OwnerReferences {
			if ref.Kind == "DaemonSet" && ref.Name == dsName {
				isDSPod = true
				break
			}
		}
		if !isDSPod {
			continue
		}

		// 이미지 검증: desiredImage가 지정된 경우 Pod 이미지가 일치하는지 확인
		if len(desiredImage) > 0 && desiredImage[0] != "" {
			podImage := ""
			if len(pod.Spec.Containers) > 0 {
				podImage = pod.Spec.Containers[0].Image
			}
			if podImage != desiredImage[0] {
				logger.Info("이전 버전 Pod 감지, 새 Pod 대기 중",
					"pod", pod.Name, "podImage", podImage, "desiredImage", desiredImage[0])
				return false, false, nil
			}
		}

		// CrashLoopBackOff 확인
		for _, cs := range pod.Status.ContainerStatuses {
			if cs.State.Waiting != nil && cs.State.Waiting.Reason == "CrashLoopBackOff" {
				return false, true, nil
			}
		}

		// ContainersReady 확인
		for _, cond := range pod.Status.Conditions {
			if cond.Type == corev1.ContainersReady && cond.Status == corev1.ConditionTrue {
				return true, false, nil
			}
		}
		return false, false, nil
	}
	return false, false, nil
}

// isNodeReady는 노드가 Ready 상태인지 확인합니다.
func isNodeReady(node *corev1.Node) bool {
	for _, cond := range node.Status.Conditions {
		if cond.Type == corev1.NodeReady {
			return cond.Status == corev1.ConditionTrue
		}
	}
	return false
}

// matchesKernelAllowlist는 커널 버전이 allowlist 패턴 중 하나와 일치하는지 확인합니다.
// 패턴에서 "*"는 정규식 ".*"로 변환됩니다.
func matchesKernelAllowlist(kernelVersion string, allowlist []string) bool {
	for _, pattern := range allowlist {
		// glob 스타일 → 정규식
		regexStr := "^" + regexp.QuoteMeta(pattern) + "$"
		regexStr = strings.ReplaceAll(regexStr, `\*`, `.*`)
		if matched, err := regexp.MatchString(regexStr, kernelVersion); err == nil && matched {
			return true
		}
	}
	return false
}

// parseDuration은 문자열을 time.Duration으로 파싱합니다. 실패 시 defaultDur 반환.
func parseDuration(s string, defaultDur time.Duration) time.Duration {
	if s == "" {
		return defaultDur
	}
	d, err := time.ParseDuration(s)
	if err != nil {
		return defaultDur
	}
	return d
}

// replaceImageTag는 이미지 문자열의 태그를 newTag로 교체합니다.
// 예: "registry/img:oldTag" → "registry/img:newTag"
// imageVariantSuffixRe 는 verified build tag 의 variant 접미사를 매치한다.
// 예: "580.142-v172" → "-v172", "1.7.8-v2" → "-v2".
var imageVariantSuffixRe = regexp.MustCompile(`-v[0-9]+(\.[0-9]+)?$`)

// extractImageVariantSuffix 는 image reference 의 tag 부분에서 variant 접미사를 추출한다.
// 매치되지 않으면 빈 문자열 반환.
func extractImageVariantSuffix(image string) string {
	idx := strings.LastIndex(image, ":")
	if idx == -1 {
		return ""
	}
	return imageVariantSuffixRe.FindString(image[idx+1:])
}

// replaceImageTag 는 image reference 의 tag 만 newTag 로 치환한다.
// newTag 가 plain (variant 없음) 이고 기존 tag 에 variant 가 있으면, variant 를 보존하여
// rollback 시 broken plain tag (예: ":580.142") 가 생성되는 것을 차단한다.
func replaceImageTag(image string, newTag string) string {
	idx := strings.LastIndex(image, ":")
	if idx == -1 {
		return image + ":" + newTag
	}
	// newTag 가 이미 variant 포함 (예: "580.142-v172") 이면 그대로 사용
	if !strings.Contains(newTag, "-v") {
		if v := imageVariantSuffixRe.FindString(image[idx+1:]); v != "" {
			newTag = newTag + v
		}
	}
	return image[:idx+1] + newTag
}

// verifiedBuildTagRegexp 는 검증된 빌드 태그 패턴을 정의한다. rollback 시 broken plain tag 가 PreviousImage 로
// 저장되어 rollback 발동 시 broken Pod 으로 회귀하는 결함을 defense-in-depth 로 차단한다.
//   - 허용 "vN"         : v1, v16
//   - 허용 ".+-vN"      : 1.9.8-3-v2, 580.126.09-v16, 1.7.8-v3
//   - 허용 "latest"     : latest 태그 (개발 환경)
//   - 거부 plain semver : 580.126.09, 1.9.8-3, 590.48.01 — broken plain tag
var verifiedBuildTagRegexp = regexp.MustCompile(`:(v[0-9]+|.+-v[0-9]+|latest)$`)

// brokenPreviousImage 는 PreviousImage 가 검증 태그가 아니어서 정리할 값인지다. Job 모드 ngc 정책은 제외한다 — 그 값은
// 검증 태그로 재구성했거나 이 노드가 설치를 마친 이미지(lastInstalledImage)라 규칙 밖 태그여도 맞다.
func brokenPreviousImage(state *v1alpha1.DriverUpgradeState, policy *v1alpha1.DriverInstallPolicy) bool {
	if state.Status.PreviousImage == "" || isVerifiedBuildTag(state.Status.PreviousImage) {
		return false
	}
	return !isJobMode(policy) || !recordedImagePolicy(policy)
}

// isVerifiedBuildTag 는 image reference 의 태그가 검증된 빌드 태그인지 확인한다.
// "<registry>/<repo>:<tag>" 형태의 image reference 에서 tag 부분을 추출해 검사.
// tag 가 없는 reference (e.g., "alpine") 는 false 반환.
func isVerifiedBuildTag(image string) bool {
	idx := strings.LastIndex(image, ":")
	if idx == -1 {
		return false
	}
	return verifiedBuildTagRegexp.MatchString(image[idx:])
}

// EnsureUpgradingLabelRemoved 는 노드에서 npu.ai/driver-upgrading 라벨을 idempotent 하게 제거한다.
// controller 의 defer cleanup / stuck-label sweep 가 호출하기 위한 외부 진입점. 동작:
//   - 라벨 없으면 no-op (라벨 patch 호출 없음 → API 부하 0)
//   - 라벨 있으면 MergeFrom patch 로 제거. Conflict 발생 시 최대 3회 재시도.
//   - reconcile context cancel 와 무관하게 cleanup 이 진행되도록 호출자가 별도 ctx 를 주입할 책임.
func (m *UpgradeStateMachine) EnsureUpgradingLabelRemoved(ctx context.Context, nodeName string) error {
	return m.ensureLabelRemoved(ctx, nodeName, driverUpgradingLabelKey)
}

// EnsureUpgradingBlockingLabelRemoved 는 노드에서 driver-upgrading-blocking 라벨을 idempotent
// 하게 제거한다. controller 의 stuck-label sweep 가 좁은 lifecycle 의 라벨을 빨리 정리하기 위해 호출.
func (m *UpgradeStateMachine) EnsureUpgradingBlockingLabelRemoved(ctx context.Context, nodeName string) error {
	return m.ensureLabelRemoved(ctx, nodeName, driverUpgradingBlockingLabelKey)
}

// ensureLabelRemoved 는 지정한 키의 라벨을 idempotent 하게 제거한다.
// Conflict 시 최대 3회 재시도. 라벨 미존재 시 no-op (API patch 호출 0).
func (m *UpgradeStateMachine) ensureLabelRemoved(ctx context.Context, nodeName, labelKey string) error {
	const maxRetries = 3
	var lastErr error
	for attempt := 0; attempt < maxRetries; attempt++ {
		var node corev1.Node
		if err := m.Get(ctx, types.NamespacedName{Name: nodeName}, &node); err != nil {
			if apierrors.IsNotFound(err) {
				return nil
			}
			return err
		}
		if _, ok := node.Labels[labelKey]; !ok {
			return nil
		}
		base := node.DeepCopy()
		delete(node.Labels, labelKey)
		if err := m.Patch(ctx, &node, client.MergeFrom(base)); err != nil {
			if apierrors.IsConflict(err) {
				lastErr = err
				continue
			}
			return err
		}
		return nil
	}
	return fmt.Errorf("%d회 conflict 재시도 후 라벨 %s 제거 실패: %w", maxRetries, labelKey, lastErr)
}

// ─────────────────────────────────────────────
// Quiesce-on-Driver-Upgrade (opt-in label)
// ─────────────────────────────────────────────

// QuiesceLabeledDeployments 는 cordon 직후 호출되어 노드별로 quiesce-on-driver-upgrade 라벨이
// 붙은 Deployment 를 spec.replicas=0 으로 patch 하고, 원래 replicas 를
// state.Status.QuiescedDeployments backup 에 기록한다. 매칭 기준(deploymentTargetsNode)은 PodTemplate 의
// nodeSelector["kubernetes.io/hostname"] == 노드명 또는 nodeAffinity required term 의 hostname In 매칭이고, 다른
// 라벨 기반 selector(예: app=workload + nodeAffinity 가 GPU 라벨)는 대상이 아니다(hostname 기반만 매칭).
// quiesce 실패는 best-effort 로 사이클 진행을 막지 않는다.
func (m *UpgradeStateMachine) QuiesceLabeledDeployments(
	ctx context.Context,
	state *v1alpha1.DriverUpgradeState,
) error {
	logger := logf.FromContext(ctx)

	var deploys appsv1.DeploymentList
	if err := m.List(ctx, &deploys, client.MatchingLabels{
		quiesceOnDriverUpgradeLabelKey: labelValueTrue,
	}); err != nil {
		return fmt.Errorf("quiesce 후보 Deployment list 실패: %w", err)
	}

	quiesced := make([]v1alpha1.QuiescedDeployment, 0, len(deploys.Items))
	for i := range deploys.Items {
		d := &deploys.Items[i]
		if !deploymentTargetsNode(d, state.Spec.NodeName) {
			continue
		}
		if d.Spec.Replicas == nil || *d.Spec.Replicas == 0 {
			// 이미 0 (다른 controller 가 scale 한 상태) — 복구 대상 아님.
			continue
		}
		original := *d.Spec.Replicas
		base := d.DeepCopy()
		// dual-write: annotation 으로도 backup 저장 →
		// DUS.Status 손실 시 (operator restart 등) annotation 으로 fallback 복구 가능.
		if d.Annotations == nil {
			d.Annotations = make(map[string]string)
		}
		d.Annotations[QuiesceReplicasBackupAnnotation] = strconv.Itoa(int(original))
		zero := int32(0)
		d.Spec.Replicas = &zero
		if err := m.Patch(ctx, d, client.MergeFrom(base)); err != nil {
			logger.Error(err, "Deployment quiesce 실패",
				"deploy", d.Name, "namespace", d.Namespace, "node", state.Spec.NodeName)
			continue
		}
		quiesced = append(quiesced, v1alpha1.QuiescedDeployment{
			Namespace:        d.Namespace,
			Name:             d.Name,
			OriginalReplicas: original,
		})
		logger.Info("Deployment quiesced for driver upgrade",
			"deploy", d.Name, "namespace", d.Namespace, "from", original, "to", 0,
			"node", state.Spec.NodeName)
		if m.Recorder != nil {
			m.Recorder.Eventf(state, corev1.EventTypeNormal, "DeploymentQuiesced",
				"Deployment %s/%s scaled %d → 0 for driver upgrade (node=%s)",
				d.Namespace, d.Name, original, state.Spec.NodeName)
		}
	}
	state.Status.QuiescedDeployments = quiesced

	// status backup 을 즉시 영구 저장 — handleCordoning 이 transitionTo
	// 로 다음 상태(Draining)로 넘어가기 전에 commit 해야 operator restart resilience 가 보장됨.
	// 외부 Reconcile 의 최종 Status.Update 가 bumped ResourceVersion 을 받아도 conflict 시
	// requeue 로 처리되므로 race 안전.
	if err := m.Status().Update(ctx, state); err != nil {
		logger.Error(err, "quiesce status backup 영구 저장 실패",
			"node", state.Spec.NodeName, "count", len(quiesced))
		return fmt.Errorf("failed to persist quiesce status backup: %w", err)
	}
	return nil
}

// RestoreQuiescedDeployments 는 cycle 종료(Idle/Failed) 시 호출되어 backup 의 OriginalReplicas
// 로 Deployment.spec.replicas 를 복구하고 backup 을 비운다. 안전성:
//   - backup 이 비어 있으면 annotation fallback 으로 복구 시도 (operator restart 시 status 손실에 대한 방어).
//   - Deployment NotFound (이미 삭제됨) 는 graceful skip — 이벤트만 발행.
//   - 개별 patch 실패는 로그/이벤트로 보고하지만 다른 entry 처리는 계속.
//   - 모든 entry 처리 후 backup 을 nil 로 비워 다음 cycle 에 누수되지 않게 한다.
func (m *UpgradeStateMachine) RestoreQuiescedDeployments(
	ctx context.Context,
	state *v1alpha1.DriverUpgradeState,
) error {
	logger := logf.FromContext(ctx)
	if len(state.Status.QuiescedDeployments) == 0 {
		// status 손실 시 annotation 기반 fallback 복구 시도.
		// 정상 흐름에서는 backup 이 채워져 있으므로 no-op 으로 끝남.
		return m.restoreFromAnnotationFallback(ctx, state)
	}
	for _, q := range state.Status.QuiescedDeployments {
		var d appsv1.Deployment
		if err := m.Get(ctx, types.NamespacedName{Namespace: q.Namespace, Name: q.Name}, &d); err != nil {
			if apierrors.IsNotFound(err) {
				logger.Info("restore: deployment 미발견 (이미 삭제됨)",
					"deploy", q.Name, "namespace", q.Namespace)
				if m.Recorder != nil {
					m.Recorder.Eventf(state, corev1.EventTypeWarning, "DeploymentRestoreSkipped",
						"Deployment %s/%s 미발견 (이미 삭제됨) — restore skip",
						q.Namespace, q.Name)
				}
				continue
			}
			logger.Error(err, "restore: deployment Get 실패",
				"deploy", q.Name, "namespace", q.Namespace)
			continue
		}
		base := d.DeepCopy()
		original := q.OriginalReplicas
		d.Spec.Replicas = &original
		// dual-write annotation cleanup: restore 와 동시에 backup
		// annotation 을 제거하여 다음 cycle 의 fallback 이 stale 값을 사용하지 않게 한다.
		if d.Annotations != nil {
			delete(d.Annotations, QuiesceReplicasBackupAnnotation)
		}
		if err := m.Patch(ctx, &d, client.MergeFrom(base)); err != nil {
			logger.Error(err, "restore patch 실패",
				"deploy", q.Name, "namespace", q.Namespace)
			if m.Recorder != nil {
				m.Recorder.Eventf(state, corev1.EventTypeWarning, "DeploymentRestoreFailed",
					"Deployment %s/%s 복구 실패 (수동 조치 필요): %v",
					q.Namespace, q.Name, err)
			}
			continue
		}
		logger.Info("Deployment restored after driver upgrade",
			"deploy", q.Name, "namespace", q.Namespace, "replicas", original)
		if m.Recorder != nil {
			m.Recorder.Eventf(state, corev1.EventTypeNormal, "DeploymentRestored",
				"Deployment %s/%s scaled 0 → %d after driver upgrade",
				q.Namespace, q.Name, original)
		}
	}
	state.Status.QuiescedDeployments = nil
	return nil
}

// restoreFromAnnotationFallback 은 DUS.Status.QuiescedDeployments 가 비어있는 상황 (operator
// restart 후 status 손실 등) 에서 Deployment annotation (npu.ai/replicas-backup) 으로부터
// replicas 를 복구하는 fallback 경로다.
//
// 매칭: quiesce 라벨 + node hostname 매칭 + annotation 존재. 동작은 idempotent —
// annotation 이 없거나 값이 invalid 한 Deployment 는 graceful skip.
func (m *UpgradeStateMachine) restoreFromAnnotationFallback(
	ctx context.Context,
	state *v1alpha1.DriverUpgradeState,
) error {
	logger := logf.FromContext(ctx)

	var deploys appsv1.DeploymentList
	if err := m.List(ctx, &deploys, client.MatchingLabels{
		quiesceOnDriverUpgradeLabelKey: labelValueTrue,
	}); err != nil {
		return fmt.Errorf("annotation fallback: deployment list 실패: %w", err)
	}

	for i := range deploys.Items {
		d := &deploys.Items[i]
		if !deploymentTargetsNode(d, state.Spec.NodeName) {
			continue
		}
		backupVal, ok := d.Annotations[QuiesceReplicasBackupAnnotation]
		if !ok {
			continue
		}
		n, err := strconv.Atoi(backupVal)
		if err != nil || n < 0 {
			logger.Info("annotation fallback: invalid backup value — skip",
				"deploy", d.Name, "namespace", d.Namespace, "value", backupVal)
			continue
		}
		original := int32(n)
		base := d.DeepCopy()
		d.Spec.Replicas = &original
		delete(d.Annotations, QuiesceReplicasBackupAnnotation)
		if err := m.Patch(ctx, d, client.MergeFrom(base)); err != nil {
			logger.Error(err, "annotation fallback patch 실패",
				"deploy", d.Name, "namespace", d.Namespace)
			continue
		}
		logger.Info("Deployment restored via annotation fallback",
			"deploy", d.Name, "namespace", d.Namespace, "replicas", original,
			"node", state.Spec.NodeName)
		if m.Recorder != nil {
			m.Recorder.Eventf(state, corev1.EventTypeNormal, "DeploymentRestoredFromAnnotation",
				"Deployment %s/%s scaled 0 → %d via annotation backup (status was lost)",
				d.Namespace, d.Name, original)
		}
	}
	return nil
}

// deploymentTargetsNode 는 Deployment 의 PodTemplate 이 특정 노드를 대상으로 함을 표시하는지 확인한다.
// hostname 기반만 매칭하고 preferredDuringScheduling / 다른 라벨 기반은 false 를 돌린다 — 잘못된 quiesce
// 위험을 피하는 보수적 false negative 다. 매칭 규칙:
//  1. spec.template.spec.nodeSelector["kubernetes.io/hostname"] == nodeName
//  2. spec.template.spec.affinity.nodeAffinity.requiredDuringSchedulingIgnoredDuringExecution
//     의 NodeSelectorTerms 중 하나의 MatchExpressions 가 hostname In [...nodeName...]
func deploymentTargetsNode(d *appsv1.Deployment, nodeName string) bool {
	if d == nil || nodeName == "" {
		return false
	}
	podSpec := d.Spec.Template.Spec
	// 1. nodeSelector hostname 직접 매칭
	if v, ok := podSpec.NodeSelector[hostnameLabelKey]; ok && v == nodeName {
		return true
	}
	// 2. nodeAffinity required term 의 hostname In 매칭
	if podSpec.Affinity == nil || podSpec.Affinity.NodeAffinity == nil ||
		podSpec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution == nil {
		return false
	}
	for _, term := range podSpec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms {
		for _, expr := range term.MatchExpressions {
			if expr.Key != hostnameLabelKey || expr.Operator != corev1.NodeSelectorOpIn {
				continue
			}
			for _, val := range expr.Values {
				if val == nodeName {
					return true
				}
			}
		}
	}
	return false
}

// containsString 는 slice 에 s 가 포함되어 있으면 true 를 반환한다.
// resetRebootTracking 은 새 업그레이드 사이클에 들어갈 때 이전 사이클의 재부팅 흔적을 지운다.
// 카운터만 지우고 마커(RebootRequestedTime/RebootBootID)를 남기면, cross-major 재부팅 게이트가
// 낡은 bootID 를 현재 부팅으로 착각한다.
func resetRebootTracking(s *v1alpha1.DriverUpgradeStateStatus) {
	s.RebootAttempts = 0
	s.RebootRequestedTime = metav1.Time{}
	s.RebootBootID = ""
}

func containsString(slice []string, s string) bool {
	for _, v := range slice {
		if v == s {
			return true
		}
	}
	return false
}

// DeviceModelMatches 는 정책·상태에 적힌 모델 이름(specModel)이 NodeDeviceReport 의 장치
// 모델(deviceModel)과 같은 대상을 가리키는지 판정한다. 모델 매칭 규칙의 정본이다 —
// DriverUpgradeState 소비자 둘(state_machine.go·state_machine_job.go)과 정책 선택
// (findPolicy, controller/driver_upgrade_controller.go)이 모두 이 함수만 부른다.
// 규칙을 복제하면 다음에 또 한 곳만 고친다(findPolicy 가 그렇게 빠진 적이 있다).
func DeviceModelMatches(deviceModel, specModel string) bool {
	// "generic" 은 이름이 아니라 **모른다는 표시**다 — detector 가 제품을 판정하지 못했을 때
	// 남기는 값이라 어느 쪽에 있든 와일드카드로 봐야 한다.
	if specModel == "" || strings.EqualFold(specModel, "generic") {
		return true
	}
	if strings.EqualFold(deviceModel, "generic") {
		return true
	}
	if strings.EqualFold(deviceModel, specModel) {
		return true
	}
	// 구체명이 붙는 방향도 같은 문제다. detector 가 표준 PCI DB 계층을 붙이면 장치 이름이 `a100` 이 아니라
	// `a100-pcie-40gb`(실측 10de:20f1), GTX 970 은 `geforce-gtx-970` 이 된다. 사용자가 쓰는 `spec.model: a100` 은
	// 제품군 이름이라 문자열 비교로는 영영 안 걸리고, 양쪽 다 "generic" 이 아니어서 와일드카드도 안 걸린다 —
	// findPolicy 가 nil 을 돌려주고 증상은 "아무 일도 안 일어남" 이다. 그래서 한쪽이 다른 쪽의 `-` 경계 접두어면
	// 같은 대상으로 본다. 경계를 요구하므로 `a30` 은 `a100-pcie-40gb` 에 안 걸린다(과잉 매칭 방어).

	// 양방향인 이유: spec.model 은 만들어질 때 한 번 기록된 값이라 detector 가 갱신되면 장치
	// 쪽만 구체화되고, detector 를 되돌리거나 `update-pciids` 로 표기가 바뀌면 반대 방향으로
	// 같은 일이 생긴다. 한 방향만 보면 그때 모든 장치가 걸러져 재부팅 게이트와 자가복구
	// 게이트가 조용히 죽는다.
	return modelFamilyPrefix(specModel, deviceModel) || modelFamilyPrefix(deviceModel, specModel)
}

// modelFamilyPrefix 는 short 가 long 의 제품군 접두어인지 본다 — `-` 경계까지 요구해
// `a1` 이 `a100-pcie-40gb` 에 걸리지 않게 한다.
func modelFamilyPrefix(short, long string) bool {
	return len(long) > len(short) && long[len(short)] == '-' &&
		strings.EqualFold(long[:len(short)], short)
}
