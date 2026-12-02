// state_machine_gates_test.go: idle cooldown defer + 사이클 앞 게이트(passthrough·kernel allowlist) 단위 테스트
// 상세: 실제 트리거(cordon/drain/driver 변경) 없이 순수 state-machine 분기를 fake client 로 검증한다(IdleCooldown·
// PassthroughReserved·KernelNotAllowed 진입·탈출·PreFlight 안전망·Idle 게이트 순서·WorkloadProbe 예산 경고·
// 차트 Warboy 기본 허용 커널).
// 생성일: 2026-07-21 | 수정일: 2026-12-02
package upgrade

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	v1alpha1 "kcloud-operator/api/v1alpha1"
	"kcloud-operator/internal/driverjob"
)

// drainEvents 는 FakeRecorder 채널에 쌓인 이벤트 문자열을 전부 비워 반환한다("Normal Reason msg" 형식).
func drainEvents(sm *UpgradeStateMachine) []string {
	rec := sm.Recorder.(*record.FakeRecorder)
	var out []string
	for {
		select {
		case e := <-rec.Events:
			out = append(out, e)
		default:
			return out
		}
	}
}

func hasEvent(events []string, reason string) bool {
	for _, e := range events {
		if strings.Contains(e, reason) {
			return true
		}
	}
	return false
}

// makeDaemonsetDIP 는 mode 미지정(daemonset) DIP 를 반환한다 — job self-heal 분기를 우회해
// handleIdle 의 버전 불일치+cooldown 경로를 직접 태우기 위함.
func makeDaemonsetDIP(version string, autoUpgrade bool) *v1alpha1.DriverInstallPolicy {
	return &v1alpha1.DriverInstallPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: jVendor},
		Spec: v1alpha1.DriverInstallPolicySpec{
			Vendor: jVendor, Model: jModel,
			Driver:        v1alpha1.DriverSpec{Version: version}, // Mode="" = daemonset
			UpgradePolicy: &v1alpha1.UpgradePolicy{AutoUpgrade: autoUpgrade},
		},
	}
}

// ── 항목1: Idle cooldown defer ──────────────────────────────────────
// Idle 진입(LastTransitionTime=now) 직후 버전 불일치 트리거는 default 10s cooldown 미충족으로
// 연기된다: IdleCooldownDeferred 이벤트 + 잔여시간 requeue + 상태 불변(Idle 유지, cordon 시작 안 함).
func TestHandleIdle_CooldownNotElapsed_Deferred(t *testing.T) {
	dus := makeJobDUS(v1alpha1.UpgradeStateIdle, verOld, verOld) // LastTransitionTime=now
	dip := makeDaemonsetDIP(verNew, true)                        // desired=verNew ≠ current=verOld
	sm := newUpgradeSMWithRecorder(dus, dip)

	_, requeue, err := sm.handleIdle(context.Background(), dus, dip)
	if err != nil {
		t.Fatalf("handleIdle 실패: %v", err)
	}
	if dus.Status.State != v1alpha1.UpgradeStateIdle {
		t.Errorf("state=%q, want Idle (cooldown 중 전이 금지)", dus.Status.State)
	}
	if requeue <= 0 || requeue > 10*time.Second {
		t.Errorf("requeue=%v, want (0, 10s] 잔여 cooldown", requeue)
	}
	if !hasEvent(drainEvents(sm), "IdleCooldownDeferred") {
		t.Error("IdleCooldownDeferred 이벤트 미발행")
	}
}

// cooldown 비활성화(IdleCooldownSeconds=0)면 즉시 트리거되어 Required(업그레이드 슬롯 확보)로 전이.
func TestHandleIdle_CooldownDisabled_TriggersImmediately(t *testing.T) {
	dus := makeJobDUS(v1alpha1.UpgradeStateIdle, verOld, verOld)
	dip := makeDaemonsetDIP(verNew, true)
	zero := int32(0)
	dip.Spec.UpgradePolicy.IdleCooldownSeconds = &zero
	sm := newUpgradeSMWithRecorder(dus, dip)

	if _, _, err := sm.handleIdle(context.Background(), dus, dip); err != nil {
		t.Fatalf("handleIdle 실패: %v", err)
	}
	if dus.Status.State == v1alpha1.UpgradeStateIdle {
		t.Error("cooldown=0 인데 Idle 유지됨 (즉시 트리거 실패)")
	}
}

// ── 항목2a: Kernel allowlist 게이트 ───────────────────────────────
// kernel515 는 아래 시험들의 노드 커널이다. 허용 목록 [6.8.*] 밖이다.
const kernel515 = "5.15.0-181-generic"

// kernel515Node 는 Ready 이고 커널이 kernel515 인 노드다.
func kernel515Node() *corev1.Node {
	return &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: jNode},
		Status: corev1.NodeStatus{
			NodeInfo:   corev1.NodeSystemInfo{KernelVersion: kernel515},
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}
}

// installJobCount 는 운영자 네임스페이스의 Job 수다(설치·롤백·설치 전 점검 모두).
func installJobCount(t *testing.T, sm *UpgradeStateMachine) int {
	t.Helper()
	var jobs batchv1.JobList
	if err := sm.List(context.Background(), &jobs, client.InNamespace(driverjob.Namespace)); err != nil {
		t.Fatal(err)
	}
	return len(jobs.Items)
}

// assertKernelNotAllowed 는 DUS 가 KernelNotAllowed 로 멈췄고 사유(커널·허용 목록)가 message 와 경고 이벤트에
// 있으며 Job·cordon 이 없는지 본다.
func assertKernelNotAllowed(t *testing.T, sm *UpgradeStateMachine, dus *v1alpha1.DriverUpgradeState) {
	t.Helper()
	if dus.Status.State != v1alpha1.UpgradeStateKernelNotAllowed {
		t.Fatalf("state=%q, want KernelNotAllowed (message %q)", dus.Status.State, dus.Status.Message)
	}
	for _, want := range []string{kernel515, "kernelAllowlist", "6.8.*"} {
		if !strings.Contains(dus.Status.Message, want) {
			t.Errorf("message 에 %q 없음: %q", want, dus.Status.Message)
		}
	}
	if !hasEvent(drainEvents(sm), "Warning KernelNotAllowed") {
		t.Error("KernelNotAllowed 경고 이벤트 미발행")
	}
	if n := installJobCount(t, sm); n != 0 {
		t.Errorf("Job %d개 — 커널 거부는 Job 을 만들지 않는다", n)
	}
	var node corev1.Node
	if err := sm.Get(context.Background(), client.ObjectKey{Name: jNode}, &node); err != nil {
		t.Fatal(err)
	}
	if node.Spec.Unschedulable {
		t.Error("노드가 cordon 됨")
	}
}

// 첫 설치(Job 모드 self-heal 경로)는 커널이 허용 목록 밖이면 사이클을 열지 않고 KernelNotAllowed 로 멈춘다 —
// PreFlight 까지 가면 롤백 경로로 빠져, 되돌릴 버전이 없는 첫 설치는 Failed 가 되고 원인이 이벤트에만 남는다.
func TestHandleIdle_KernelNotInAllowlist_StopsBeforeCycle(t *testing.T) {
	dus := makeJobDUS(v1alpha1.UpgradeStateIdle, "", "")
	dip := makeJobDIP(verNew, imgNew, true, true)
	dip.Spec.KernelAllowlist = []string{"6.8.*"}
	sm := newUpgradeSMWithRecorder(dus, dip, kernel515Node())

	if _, _, err := sm.handleIdle(context.Background(), dus, dip); err != nil {
		t.Fatalf("handleIdle: %v", err)
	}
	assertKernelNotAllowed(t, sm, dus)
	if dus.Status.DesiredVersion != verNew {
		t.Errorf("desiredVersion=%q, want %q(정책 목표)", dus.Status.DesiredVersion, verNew)
	}
	if isActiveState(dus.Status.State) || !v1alpha1.UpgradeCycleClosed(dus.Status.State) {
		t.Errorf("%s 는 슬롯을 쥐지 않고 사이클이 닫힌 상태여야 한다", dus.Status.State)
	}
}

// 롤백 보류 중 드라이버가 내려간 노드의 복원 재설치도 같은 게이트를 지난다. 복원 경로만 빠지면 PreFlight
// 안전망이 KernelNotAllowed 로 보내고 목표 비교로 Idle 에 돌아와 다시 복원 사이클을 여는 반복이 된다.
func TestHandleIdle_KernelNotInAllowlist_HeldRestoreAlsoStops(t *testing.T) {
	dus := makeJobDUS(v1alpha1.UpgradeStateIdle, verOld, verNew)
	dus.Status.LastTransitionTime = metav1.NewTime(time.Now().Add(-time.Hour))
	dip := makeJobDIP(verNew, imgNew, true, true)
	dip.Generation = 3
	dus.Status.RolledBackVersion, dus.Status.RolledBackGeneration = verNew, 3
	dip.Spec.KernelAllowlist = []string{"6.8.*"}
	sm := newUpgradeSMWithRecorder(dus, dip, kernel515Node(), makeNDRWithDriver(false, verOld))

	if _, _, err := sm.handleIdle(context.Background(), dus, dip); err != nil {
		t.Fatalf("handleIdle: %v", err)
	}
	assertKernelNotAllowed(t, sm, dus)
	if dus.Status.DesiredVersion != verNew {
		t.Errorf("desiredVersion=%q, want %q — 종점의 목표는 복원 버전이 아니라 정책 목표다", dus.Status.DesiredVersion, verNew)
	}
}

// 허용 목록 검사(verifiedVersions)는 커널 게이트보다 앞이다 — 둘 다 걸리면 목록 밖 버전을 먼저 드러낸다.
func TestHandleIdle_UnverifiedBeforeKernelGate(t *testing.T) {
	dus := makeJobDUS(v1alpha1.UpgradeStateIdle, "", "")
	dip := makeJobDIP(verNew, imgNew, true, true)
	dip.Spec.VerifiedVersions = []string{verOld}
	dip.Spec.KernelAllowlist = []string{"6.8.*"}
	sm := newUpgradeSMWithRecorder(dus, dip, kernel515Node())

	if _, _, err := sm.handleIdle(context.Background(), dus, dip); err != nil {
		t.Fatalf("handleIdle: %v", err)
	}
	if dus.Status.State != v1alpha1.UpgradeStateUnverifiedVersion {
		t.Fatalf("state=%q, want UnverifiedVersion (verifiedVersions 게이트가 먼저)", dus.Status.State)
	}
}

// KernelNotAllowed 에서 나가는 길: 허용 목록에 커널이 들어오면 Idle, 목표 버전이 바뀌어도 Idle(다시 판정).
// 그대로면 머물며 사유 문구를 지금 값으로 되살린다(컨트롤러의 NDR 동기화가 message 를 덮을 수 있다).
func TestHandleStoppedBeforeCycle_KernelNotAllowedExits(t *testing.T) {
	cases := []struct {
		name      string
		allowlist []string
		policy    string
		wantState string
	}{
		{"커널 그대로면 머묾", []string{"6.8.*"}, verNew, v1alpha1.UpgradeStateKernelNotAllowed},
		{"허용 목록에 들어오면 Idle", []string{"6.8.*", "5.15.*"}, verNew, v1alpha1.UpgradeStateIdle},
		{"목표가 바뀌면 Idle", []string{"6.8.*"}, verOld, v1alpha1.UpgradeStateIdle},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			dus := makeJobDUS(v1alpha1.UpgradeStateKernelNotAllowed, "", verNew)
			dus.Status.Message = "NDR 버전 동기화: " + verOld
			dip := makeJobDIP(c.policy, imgNew, true, true)
			dip.Spec.KernelAllowlist = c.allowlist
			sm := newUpgradeSMWithRecorder(dus, dip, kernel515Node())

			if _, _, err := sm.TransitionState(context.Background(), dus, dip); err != nil {
				t.Fatalf("TransitionState: %v", err)
			}
			if dus.Status.State != c.wantState {
				t.Fatalf("state=%q, want %q (message %q)", dus.Status.State, c.wantState, dus.Status.Message)
			}
			if c.wantState == v1alpha1.UpgradeStateKernelNotAllowed && !strings.Contains(dus.Status.Message, kernel515) {
				t.Errorf("머무는 동안 사유 문구가 되살아나지 않음: %q", dus.Status.Message)
			}
		})
	}
}

// 사이클이 더 필요 없으면(목표 버전이 이미 로드됨) 커널이 여전히 목록 밖이어도 종점에서 Idle 로 돌아간다 — 같은
// 입력의 Idle 은 사이클을 열지 않으므로 종점에 남기면 CURRENT=DESIRED 인 노드가 KernelNotAllowed 로 보이고 드리프트
// 경고·롤백 요청이 꺼진다. 판정은 handleIdle 과 같다: Job 모드는 현재 버전 일치 + 로드되지 않은 장치 없음,
// daemonset 모드는 버전 일치. 장치 하나라도 로드되지 않았으면 self-heal 이 필요해 머문다(Idle 과 오가지 않는다).
func TestHandleStoppedBeforeCycle_ExitsWhenCycleNotNeeded(t *testing.T) {
	partial := makeNDRWithDriver(true, verNew)
	partial.Status.Devices = append(partial.Status.Devices, v1alpha1.DeviceEntry{Vendor: jVendor, Model: jModel})
	for _, c := range []struct {
		name      string
		jobMode   bool
		ndr       *v1alpha1.NodeDeviceReport
		wantState string
	}{
		{"Job 모드 목표 로드됨", true, makeNDRWithDriver(true, verNew), v1alpha1.UpgradeStateIdle},
		{"daemonset 모드 버전 일치", false, makeNDRWithDriver(true, verNew), v1alpha1.UpgradeStateIdle},
		{"Job 모드 장치 일부 미로드", true, partial, v1alpha1.UpgradeStateKernelNotAllowed},
	} {
		t.Run(c.name, func(t *testing.T) {
			for _, start := range []string{v1alpha1.UpgradeStateKernelNotAllowed, v1alpha1.UpgradeStateIdle} {
				dus := makeJobDUS(start, verNew, verNew)
				dip := makeJobDIP(verNew, imgNew, true, true)
				if !c.jobMode {
					dip.Spec.Driver.Mode = ""
				}
				dip.Spec.KernelAllowlist = []string{"6.8.*"}
				sm := newUpgradeSMWithRecorder(dus, dip, kernel515Node(), c.ndr)
				for pass := 0; pass < 2; pass++ { // 두 번째 pass 는 왕복이 없는지 본다
					if _, _, err := sm.TransitionState(context.Background(), dus, dip); err != nil {
						t.Fatalf("TransitionState: %v", err)
					}
				}
				if dus.Status.State != c.wantState {
					t.Errorf("시작 %s: state=%q, want %q (message %q)", start, dus.Status.State, c.wantState, dus.Status.Message)
				}
				if events := drainEvents(sm); c.wantState == v1alpha1.UpgradeStateIdle && hasEvent(events, "Warning KernelNotAllowed") {
					t.Errorf("시작 %s: 사이클이 필요 없는데 KernelNotAllowed 경고: %v", start, events)
				}
			}
		})
	}
}

// 노드 커널이 아직 보고되지 않았으면(kubelet 이 nodeInfo 를 올리기 전) 커널 판정을 미룬다 — 빈 값을 목록 밖으로
// 읽어 KernelNotAllowed 로 멈추지 않고, 판정 없이 사이클을 열지도 않는다. Idle 은 슬롯 없이 기다리고 PreFlight 는
// 노드 Ready 처럼 기다린다. 커널이 보고되면 Idle 이 사이클을 연다.
func TestKernelVersionPending_DefersKernelDecision(t *testing.T) {
	pendingNode := func() *corev1.Node {
		n := kernel515Node()
		n.Status.NodeInfo.KernelVersion = ""
		return n
	}
	dus := makeJobDUS("", "", "")
	dip := makeJobDIP(verNew, imgNew, true, true)
	dip.Spec.KernelAllowlist = []string{"5.15.*"}
	sm := newUpgradeSMWithRecorder(dus, dip, pendingNode())

	if _, _, err := sm.TransitionState(context.Background(), dus, dip); err != nil {
		t.Fatalf("TransitionState: %v", err)
	}
	if dus.Status.State != v1alpha1.UpgradeStateIdle || !strings.Contains(dus.Status.Message, "커널 버전이 아직 보고되지 않아") {
		t.Fatalf("state=%q message=%q, Idle 대기 기대", dus.Status.State, dus.Status.Message)
	}
	if events := drainEvents(sm); hasEvent(events, "KernelNotAllowed") || !hasEvent(events, "KernelVersionPending") {
		t.Errorf("이벤트 %v — KernelVersionPending 만 기대", events)
	}

	preflight := makeJobDUS(v1alpha1.UpgradeStatePreFlight, "", verNew)
	psm := newUpgradeSMWithRecorder(preflight, dip, pendingNode())
	if _, _, err := psm.handlePreFlight(context.Background(), preflight, dip); err != nil {
		t.Fatalf("handlePreFlight: %v", err)
	}
	if preflight.Status.State != v1alpha1.UpgradeStatePreFlight {
		t.Errorf("PreFlight 가 커널 미보고인데 %s 로 갔다", preflight.Status.State)
	}

	var node corev1.Node
	if err := sm.Get(context.Background(), client.ObjectKey{Name: jNode}, &node); err != nil {
		t.Fatal(err)
	}
	node.Status.NodeInfo.KernelVersion = kernel515
	if err := sm.Status().Update(context.Background(), &node); err != nil {
		t.Fatal(err)
	}
	if _, _, err := sm.TransitionState(context.Background(), dus, dip); err != nil {
		t.Fatalf("TransitionState: %v", err)
	}
	if dus.Status.State != v1alpha1.UpgradeStateRequired {
		t.Errorf("커널이 보고된 뒤 state=%q, UpgradeRequired 기대(message %q)", dus.Status.State, dus.Status.Message)
	}
}

// PreFlight 의 허용 목록 검사는 안전망이다 — Idle 뒤에 커널이나 목록이 바뀌어 여기서 걸려도 cordon 전이라
// 되돌릴 것이 없으므로 Rollback(롤백 Job) 대신 KernelNotAllowed 로 간다.
func TestHandlePreFlight_KernelNotInAllowlist_KernelNotAllowed(t *testing.T) {
	dus := makeJobDUS(v1alpha1.UpgradeStatePreFlight, verOld, verNew)
	dus.Status.PreviousVersion = verOld
	dip := makeJobDIP(verNew, imgNew, true, true)
	dip.Spec.KernelAllowlist = []string{"6.8.*"} // glob — 5.15 불포함
	sm := newUpgradeSMWithRecorder(dus, dip, kernel515Node())

	if _, _, err := sm.handlePreFlight(context.Background(), dus, dip); err != nil {
		t.Fatalf("handlePreFlight 실패: %v", err)
	}
	assertKernelNotAllowed(t, sm, dus)
	if _, _, err := sm.TransitionState(context.Background(), dus, dip); err != nil {
		t.Fatalf("TransitionState: %v", err)
	}
	if dus.Status.State != v1alpha1.UpgradeStateKernelNotAllowed || installJobCount(t, sm) != 0 {
		t.Errorf("다음 pass: state=%q, Job %d개 — 롤백 Job 없이 머물러야 한다", dus.Status.State, installJobCount(t, sm))
	}
}

// 커널이 allowlist 와 일치하면 PreFlight 통과 → Cordoning 전이.
func TestHandlePreFlight_KernelInAllowlist_Cordoning(t *testing.T) {
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: jNode},
		Status: corev1.NodeStatus{
			NodeInfo:   corev1.NodeSystemInfo{KernelVersion: "5.15.0-181-generic"},
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}
	dus := makeJobDUS(v1alpha1.UpgradeStatePreFlight, verOld, verNew)
	dip := makeJobDIP(verNew, imgNew, true, true)
	dip.Spec.KernelAllowlist = []string{"5.15.*"} // glob — 일치
	sm := newUpgradeSMWithRecorder(dus, dip, node)

	if _, _, err := sm.handlePreFlight(context.Background(), dus, dip); err != nil {
		t.Fatalf("handlePreFlight 실패: %v", err)
	}
	if dus.Status.State != v1alpha1.UpgradeStateCordoning {
		t.Errorf("state=%q, want Cordoning (커널 일치 통과)", dus.Status.State)
	}
}

// 차트 기본 Warboy 허용 목록은 드라이버 설치를 확인한 커널만 받는다. 항목은 uname -r 전체와 비교되므로
// 접미사까지 맞아야 한다 — "5.15.0-171" 로 적으면 확인한 커널도 KernelNotAllowed 로 멈춘다.
func TestChartWarboyKernelAllowlist(t *testing.T) {
	raw, err := os.ReadFile("../../deploy/helm/values.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var v struct {
		DriverInstallPolicies struct {
			Furiosa struct {
				KernelAllowlist []string `json:"kernelAllowlist"`
			} `json:"furiosa"`
		} `json:"driverInstallPolicies"`
	}
	if err := yaml.Unmarshal(raw, &v); err != nil {
		t.Fatalf("values.yaml 파싱 실패: %v", err)
	}
	allow := v.DriverInstallPolicies.Furiosa.KernelAllowlist
	for kernel, want := range map[string]bool{
		"5.15.0-171-generic": true, "6.8.0-106-generic": true, "6.8.0-149-generic": true,
		"5.15.0-179-generic": false, "5.15.0-198-generic": false, "5.15.0-204-generic": false,
	} {
		if got := matchesKernelAllowlist(kernel, allow); got != want {
			t.Errorf("Warboy 기본 허용 목록 %v 에서 %s 허용=%v, want %v", allow, kernel, got, want)
		}
	}
}

// ── 항목2b: passthrough 예약 게이트 ─────────────────────────────────
// passthroughNDR 은 그 벤더 장치 하나가 바인딩 binding 으로 보고된 NDR 이다(모듈 미로드 — vfio 노드의 보고 형태).
// nodeReserved 는 노드 단위 status.passthroughReserved 다.
func passthroughNDR(binding string, nodeReserved bool) *v1alpha1.NodeDeviceReport {
	ndr := makeNDRWithDriver(false, "")
	ndr.Status.Devices[0].DriverBinding = binding
	ndr.Status.PassthroughReserved = nodeReserved
	return ndr
}

// 장치가 전부 vfio-pci 에 바인딩된 노드의 첫 설치는 사이클을 열지 않는다 — 열면 설치기가 SKIP_ON_PASSTHROUGH 로
// 건너뛰고 검증이 시한까지 기다려 Rollback·Failed 로 끝난다. 장치 단위(driverBinding)·노드 단위 표시 모두 같다.
func TestHandleIdle_PassthroughReserved_StopsBeforeCycle(t *testing.T) {
	for name, ndr := range map[string]*v1alpha1.NodeDeviceReport{
		"driverBinding":       passthroughNDR(vfioPCIBinding, false),
		"passthroughReserved": passthroughNDR("", true),
	} {
		t.Run(name, func(t *testing.T) {
			dus := makeJobDUS(v1alpha1.UpgradeStateIdle, "", "")
			dip := makeJobDIP(verNew, imgNew, true, true)
			dip.Spec.Driver.SkipOnPassthrough = true // 차트 기본값
			sm := newUpgradeSMWithRecorder(dus, dip, ndr, kernel515Node())

			if _, _, err := sm.handleIdle(context.Background(), dus, dip); err != nil {
				t.Fatalf("handleIdle: %v", err)
			}
			if dus.Status.State != v1alpha1.UpgradeStatePassthroughReserved {
				t.Fatalf("state=%q, want PassthroughReserved (message %q)", dus.Status.State, dus.Status.Message)
			}
			if !strings.Contains(dus.Status.Message, "vfio-pci") || !strings.Contains(dus.Status.Message, "설치하지 않는다") {
				t.Errorf("message 가 passthrough 예약과 미설치를 말하지 않음: %q", dus.Status.Message)
			}
			if !hasEvent(drainEvents(sm), "Normal PassthroughReserved") {
				t.Error("PassthroughReserved 이벤트 미발행")
			}
			if n := installJobCount(t, sm); n != 0 || dus.Status.DesiredVersion != verNew {
				t.Errorf("Job %d개, desiredVersion=%q — Job 없이 정책 목표만 남겨야 한다", n, dus.Status.DesiredVersion)
			}
		})
	}
}

// 일부만 vfio-pci(mixed)이거나 바인딩이 자기 드라이버면 예약이 아니다 — 종전대로 사이클을 연다. 정책이
// skipOnPassthrough=false 면 vfio 노드에도 설치하라는 뜻이라 전량 vfio-pci 여도 사이클을 연다.
func TestHandleIdle_PassthroughNotReservedOpensCycle(t *testing.T) {
	for _, c := range []struct {
		binding string
		skip    bool
	}{{"mixed", true}, {"nvidia", true}, {"none", true}, {vfioPCIBinding, false}} {
		dus := makeJobDUS(v1alpha1.UpgradeStateIdle, "", "")
		dip := makeJobDIP(verNew, imgNew, true, true)
		dip.Spec.Driver.SkipOnPassthrough = c.skip
		sm := newUpgradeSMWithRecorder(dus, dip, passthroughNDR(c.binding, false))

		if _, _, err := sm.handleIdle(context.Background(), dus, dip); err != nil {
			t.Fatalf("handleIdle: %v", err)
		}
		if dus.Status.State != v1alpha1.UpgradeStateRequired {
			t.Errorf("binding=%s skipOnPassthrough=%v: state=%q, want UpgradeRequired", c.binding, c.skip, dus.Status.State)
		}
	}
}

// passthrough 판정은 이 DUS 의 벤더·모델 장치만 본다 — 다중 벤더 노드에서 다른 벤더 장치의 바인딩이 판정을
// 흔들면 안 된다. 이 벤더 장치가 전부 vfio-pci 면 다른 벤더가 자기 드라이버여도 예약이고, 이 벤더 장치가 없으면
// 다른 벤더가 vfio-pci 여도 예약이 아니다(맞는 장치가 없으면 예약으로 보지 않는다).
func TestHandleIdle_PassthroughDecisionIsVendorScoped(t *testing.T) {
	thisVfio := passthroughNDR(vfioPCIBinding, false)
	thisVfio.Status.Devices = append(thisVfio.Status.Devices,
		v1alpha1.DeviceEntry{Vendor: "furiosa", Model: "warboy", DriverLoaded: true, DriverBinding: "furiosa"})
	otherOnly := passthroughNDR("", false)
	otherOnly.Status.Devices = []v1alpha1.DeviceEntry{{Vendor: "furiosa", Model: "warboy", DriverBinding: vfioPCIBinding}}
	for _, c := range []struct {
		name     string
		ndr      *v1alpha1.NodeDeviceReport
		reserved bool
	}{
		{"이 벤더 vfio-pci, 다른 벤더 자기 드라이버", thisVfio, true},
		{"이 벤더 장치 없음, 다른 벤더 vfio-pci", otherOnly, false},
	} {
		dus := makeJobDUS(v1alpha1.UpgradeStateIdle, "", "")
		dip := makeJobDIP(verNew, imgNew, true, true)
		dip.Spec.Driver.SkipOnPassthrough = true
		sm := newUpgradeSMWithRecorder(dus, dip, c.ndr)

		if _, _, err := sm.handleIdle(context.Background(), dus, dip); err != nil {
			t.Fatalf("%s: handleIdle: %v", c.name, err)
		}
		if got := dus.Status.State == v1alpha1.UpgradeStatePassthroughReserved; got != c.reserved {
			t.Errorf("%s: state=%q, PassthroughReserved=%v 기대", c.name, dus.Status.State, c.reserved)
		}
	}
}

// PreFlight 안전망도 passthrough 게이트를 본다 — 슬롯을 기다리는 동안(UpgradeRequired, 슬롯은 벤더 구분 없이 기본
// 1개) 장치가 vfio-pci 로 바뀌면 cordon 전에 PassthroughReserved 로 멈추고 Job 을 만들지 않는다.
func TestHandlePreFlight_PassthroughReserved(t *testing.T) {
	dus := makeJobDUS(v1alpha1.UpgradeStatePreFlight, "", verNew)
	dip := makeJobDIP(verNew, imgNew, true, true)
	dip.Spec.Driver.SkipOnPassthrough = true
	sm := newUpgradeSMWithRecorder(dus, dip, passthroughNDR(vfioPCIBinding, false), kernel515Node())

	if _, _, err := sm.handlePreFlight(context.Background(), dus, dip); err != nil {
		t.Fatalf("handlePreFlight: %v", err)
	}
	if dus.Status.State != v1alpha1.UpgradeStatePassthroughReserved {
		t.Fatalf("state=%q, want PassthroughReserved (message %q)", dus.Status.State, dus.Status.Message)
	}
	if !hasEvent(drainEvents(sm), "Normal PassthroughReserved") || installJobCount(t, sm) != 0 || isActiveState(dus.Status.State) {
		t.Errorf("PassthroughReserved 이벤트·Job 0개·슬롯 해제를 기대했다(Job %d개)", installJobCount(t, sm))
	}
}

// PassthroughReserved 는 바인딩이 풀리면 Idle 로 돌아가고, 그대로면 머문다.
func TestHandleStoppedBeforeCycle_PassthroughClears(t *testing.T) {
	for _, c := range []struct {
		binding   string
		wantState string
	}{
		{vfioPCIBinding, v1alpha1.UpgradeStatePassthroughReserved},
		{"none", v1alpha1.UpgradeStateIdle},
	} {
		dus := makeJobDUS(v1alpha1.UpgradeStatePassthroughReserved, "", verNew)
		dip := makeJobDIP(verNew, imgNew, true, true)
		dip.Spec.Driver.SkipOnPassthrough = true
		sm := newUpgradeSMWithRecorder(dus, dip, passthroughNDR(c.binding, false))

		if _, _, err := sm.TransitionState(context.Background(), dus, dip); err != nil {
			t.Fatalf("TransitionState: %v", err)
		}
		if dus.Status.State != c.wantState {
			t.Errorf("binding=%s: state=%q, want %q", c.binding, dus.Status.State, c.wantState)
		}
	}
}

// ── 항목3: Idle 게이트 순서(verifiedVersions vs autoUpgrade) ─────────
// autoUpgrade 가 꺼져 있어도 허용 목록 밖 버전은 UnverifiedVersion 으로 드러난다 — autoUpgrade
// 게이트가 먼저 오면 UpgradeAvailable 경고만 내고 Idle 에 머물러 진짜 이유(목록 밖)가 가려진다.
func TestHandleIdle_AutoUpgradeOffAndUnverified_Transitions(t *testing.T) {
	dip := makeDaemonsetDIP("580.178.04", false)
	dip.Spec.VerifiedVersions = []string{"580.159.03"}
	dus := makeJobDUS(v1alpha1.UpgradeStateIdle, "580.159.03", "580.178.04")
	sm := newUpgradeSMWithRecorder(dus, dip)

	_, _, err := sm.handleIdle(context.Background(), dus, dip)
	if err != nil {
		t.Fatalf("handleIdle: %v", err)
	}
	if dus.Status.State != v1alpha1.UpgradeStateUnverifiedVersion {
		t.Fatalf("state=%q (UnverifiedVersion 기대) — autoUpgrade 게이트가 허용 목록 검사를 가린다", dus.Status.State)
	}
	if !hasEvent(drainEvents(sm), "UnverifiedVersion") {
		t.Fatal("UnverifiedVersion 이벤트가 없다")
	}
}

// autoUpgrade 가 꺼져 있고 버전이 허용 목록 안이면 종전대로 Idle 에 머문다.
func TestHandleIdle_AutoUpgradeOffAndVerified_StaysIdle(t *testing.T) {
	dip := makeDaemonsetDIP("580.159.03", false)
	dip.Spec.VerifiedVersions = []string{"580.159.03", "580.178.04"}
	dus := makeJobDUS(v1alpha1.UpgradeStateIdle, "535.288.01", "580.159.03")
	sm := newUpgradeSMWithRecorder(dus, dip)

	_, _, err := sm.handleIdle(context.Background(), dus, dip)
	if err != nil {
		t.Fatalf("handleIdle: %v", err)
	}
	if dus.Status.State != v1alpha1.UpgradeStateIdle {
		t.Fatalf("state=%q (Idle 기대) — 허용 목록 안 버전인데 Idle 에 머물지 않는다", dus.Status.State)
	}
	if !hasEvent(drainEvents(sm), "UpgradeAvailable") {
		t.Fatal("UpgradeAvailable 경고가 없다")
	}
}

// 허용 목록 검사는 IdleCooldown 가드보다 앞이다 — 쿨다운 창 안이어도 목록 밖 버전은 바로
// UnverifiedVersion 으로 간다. 이 전이는 Job 도 cordon 도 만들지 않아 쿨다운이 막으려던
// 되풀이와 무관하다.
func TestHandleIdle_UnverifiedTransitionsInsideCooldown(t *testing.T) {
	dip := makeDaemonsetDIP("580.178.04", true)
	dip.Spec.VerifiedVersions = []string{"580.159.03"}
	dus := makeJobDUS(v1alpha1.UpgradeStateIdle, "580.159.03", "580.178.04")
	dus.Status.LastTransitionTime = metav1.Now() // 쿨다운 창 안
	sm := newUpgradeSMWithRecorder(dus, dip)

	if _, _, err := sm.handleIdle(context.Background(), dus, dip); err != nil {
		t.Fatalf("handleIdle: %v", err)
	}
	if dus.Status.State != v1alpha1.UpgradeStateUnverifiedVersion {
		t.Fatalf("state=%q (UnverifiedVersion 기대) — 쿨다운이 허용 목록 거부를 가린다", dus.Status.State)
	}
}

// ── 항목4: WorkloadProbe 제한시간 vs 검증 예산 PreFlight 경고 ──────────
// probe 제한시간이 검증 예산보다 길면 PreFlight 가 경고를 낸다 — 그 조합에서는 바깥 예산이
// 먼저 만료해 probe 결과가 쓰이지 않고, 파드는 kubelet 제한시간까지 남는다.
func TestHandlePreFlight_ProbeTimeoutExceedsBudget_Warns(t *testing.T) {
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: jNode},
		Status:     corev1.NodeStatus{NodeInfo: corev1.NodeSystemInfo{KernelVersion: "5.15.0-181-generic"}},
	}
	dip := makeDaemonsetDIP("580.159.03", true)
	dip.Spec.UpgradePolicy.ValidationTimeout = "1m"
	dip.Spec.WorkloadProbe = &v1alpha1.WorkloadProbeSpec{
		Enabled: true, Image: "probe:v1", ResourceName: "nvidia.com/gpu", TimeoutSeconds: 300,
	}
	dus := makeJobDUS(v1alpha1.UpgradeStatePreFlight, "535.288.01", "580.159.03")
	sm := newUpgradeSMWithRecorder(dus, dip, node)

	if _, _, err := sm.handlePreFlight(context.Background(), dus, dip); err != nil {
		t.Fatalf("handlePreFlight: %v", err)
	}
	if !hasEvent(drainEvents(sm), "WorkloadProbeTimeoutExceedsBudget") {
		t.Fatal("경고 이벤트가 없다 — 설정 모순이 보이지 않는다")
	}
}

// 합당한 조합(probe 제한시간 < 검증 예산)에서는 경고가 없다.
func TestHandlePreFlight_ProbeTimeoutWithinBudget_NoWarn(t *testing.T) {
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: jNode},
		Status:     corev1.NodeStatus{NodeInfo: corev1.NodeSystemInfo{KernelVersion: "5.15.0-181-generic"}},
	}
	dip := makeDaemonsetDIP("580.159.03", true)
	dip.Spec.UpgradePolicy.ValidationTimeout = "15m"
	dip.Spec.WorkloadProbe = &v1alpha1.WorkloadProbeSpec{
		Enabled: true, Image: "probe:v1", ResourceName: "nvidia.com/gpu", TimeoutSeconds: 120,
	}
	dus := makeJobDUS(v1alpha1.UpgradeStatePreFlight, "535.288.01", "580.159.03")
	sm := newUpgradeSMWithRecorder(dus, dip, node)

	if _, _, err := sm.handlePreFlight(context.Background(), dus, dip); err != nil {
		t.Fatalf("handlePreFlight: %v", err)
	}
	if hasEvent(drainEvents(sm), "WorkloadProbeTimeoutExceedsBudget") {
		t.Fatal("합당한 조합인데 경고가 떴다")
	}
}

// timeoutSeconds 를 비우면 기본 120s 가 쓰인다 — 그 값이 검증 예산(1m)보다 길면 경고해야 하고,
// 그 값이 정책에 적힌 것처럼 보이면 안 된다.
func TestHandlePreFlight_ProbeTimeoutDefaultExceedsBudget(t *testing.T) {
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: jNode},
		Status:     corev1.NodeStatus{NodeInfo: corev1.NodeSystemInfo{KernelVersion: "5.15.0-181-generic"}},
	}
	dip := makeDaemonsetDIP("580.159.03", true)
	dip.Spec.UpgradePolicy.ValidationTimeout = "1m"
	dip.Spec.WorkloadProbe = &v1alpha1.WorkloadProbeSpec{
		Enabled: true, Image: "probe:v1", ResourceName: "nvidia.com/gpu", // TimeoutSeconds=0 → 120s
	}
	dus := makeJobDUS(v1alpha1.UpgradeStatePreFlight, "535.288.01", "580.159.03")
	sm := newUpgradeSMWithRecorder(dus, dip, node)

	if _, _, err := sm.handlePreFlight(context.Background(), dus, dip); err != nil {
		t.Fatalf("handlePreFlight: %v", err)
	}
	events := drainEvents(sm)
	if !hasEvent(events, "WorkloadProbeTimeoutExceedsBudget") {
		t.Fatal("기본 probe 제한시간(120s) > 예산(1m) 인데 경고가 없다")
	}
	if !hasEvent(events, "timeoutSeconds 미설정 기본값") {
		t.Errorf("경고가 기본값을 정책값처럼 보인다 — 출처 표기가 없다: %v", events)
	}
}

// validationTimeout 이 비면 경고는 parseDuration 기본값으로 비교하되, 그 값을 정책이 쓴 것처럼
// 보이면 안 된다 — 운영자가 DIP 를 열면 그 필드가 없어 메시지를 대조할 수 없다.
func TestHandlePreFlight_ProbeTimeoutExceedsDefaultBudget_MarksDefault(t *testing.T) {
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: jNode},
		Status:     corev1.NodeStatus{NodeInfo: corev1.NodeSystemInfo{KernelVersion: "5.15.0-181-generic"}},
	}
	dip := makeDaemonsetDIP("580.159.03", true)
	dip.Spec.UpgradePolicy.ValidationTimeout = "" // 미설정 — 기본값 15분이 적용된다
	dip.Spec.WorkloadProbe = &v1alpha1.WorkloadProbeSpec{
		Enabled: true, Image: "probe:v1", ResourceName: "nvidia.com/gpu", TimeoutSeconds: 1200,
	}
	dus := makeJobDUS(v1alpha1.UpgradeStatePreFlight, "535.288.01", "580.159.03")
	sm := newUpgradeSMWithRecorder(dus, dip, node)

	if _, _, err := sm.handlePreFlight(context.Background(), dus, dip); err != nil {
		t.Fatalf("handlePreFlight: %v", err)
	}
	events := drainEvents(sm)
	if !hasEvent(events, "WorkloadProbeTimeoutExceedsBudget") {
		t.Fatal("기본 예산을 넘겼는데 경고가 없다")
	}
	if !hasEvent(events, "미설정") {
		t.Errorf("경고가 기본값을 정책값처럼 보인다 — 출처 표기가 없다: %v", events)
	}
}

// upgradePolicy 자체가 없으면 기본 예산(15분)과 비교한다 — 그 분기가 패닉 없이 돌아야 한다.
func TestHandlePreFlight_NoUpgradePolicy_UsesDefaultBudget(t *testing.T) {
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: jNode},
		Status:     corev1.NodeStatus{NodeInfo: corev1.NodeSystemInfo{KernelVersion: "5.15.0-181-generic"}},
	}
	dip := makeDaemonsetDIP("580.159.03", true)
	dip.Spec.UpgradePolicy = nil
	dip.Spec.WorkloadProbe = &v1alpha1.WorkloadProbeSpec{
		Enabled: true, Image: "probe:v1", ResourceName: "nvidia.com/gpu", TimeoutSeconds: 1200,
	}
	dus := makeJobDUS(v1alpha1.UpgradeStatePreFlight, "535.288.01", "580.159.03")
	sm := newUpgradeSMWithRecorder(dus, dip, node)

	if _, _, err := sm.handlePreFlight(context.Background(), dus, dip); err != nil {
		t.Fatalf("handlePreFlight: %v", err)
	}
	if !hasEvent(drainEvents(sm), "WorkloadProbeTimeoutExceedsBudget") {
		t.Fatal("20분 probe 가 기본 15분 예산을 넘는데 경고가 없다")
	}
}

// 두 시간이 같으면 경고하지 않는다 — 가드가 초과만 본다.
func TestHandlePreFlight_ProbeTimeoutEqualsBudget_NoWarn(t *testing.T) {
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: jNode},
		Status:     corev1.NodeStatus{NodeInfo: corev1.NodeSystemInfo{KernelVersion: "5.15.0-181-generic"}},
	}
	dip := makeDaemonsetDIP("580.159.03", true)
	dip.Spec.UpgradePolicy.ValidationTimeout = "2m"
	dip.Spec.WorkloadProbe = &v1alpha1.WorkloadProbeSpec{
		Enabled: true, Image: "probe:v1", ResourceName: "nvidia.com/gpu", TimeoutSeconds: 120,
	}
	dus := makeJobDUS(v1alpha1.UpgradeStatePreFlight, "535.288.01", "580.159.03")
	sm := newUpgradeSMWithRecorder(dus, dip, node)

	if _, _, err := sm.handlePreFlight(context.Background(), dus, dip); err != nil {
		t.Fatalf("handlePreFlight: %v", err)
	}
	if hasEvent(drainEvents(sm), "WorkloadProbeTimeoutExceedsBudget") {
		t.Fatal("같은 값인데 경고가 떴다")
	}
}
