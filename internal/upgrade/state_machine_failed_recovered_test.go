// ============================================================
// state_machine_failed_recovered_test.go: 노드가 이미 정책을 만족하는데 Failed 로 남은 상태의 탈출 경로 단위 테스트
// 상세: current 와 desired 가 같고 드라이버도 로드돼 있어도 Failed 가 cordon 해제 말고는 아무것도 하지 않는 절대
// 터미널이면 DUS 가 나갈 길 없이 남는다(라이브에서 사흘째 Failed 로 남은 사례). 할 일이 없는 상태에서 사람의
// 손을 기다리는 것은 상태를 잘못 표현하는 것이다. Idle 로 나갈 때 이 DUS 가 건 cordon 만 풀고 남의 cordon 은 둔다.
// 생성일: 2026-08-07 | 수정일: 2026-12-03
// ============================================================

package upgrade

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1alpha1 "kcloud-operator/api/v1alpha1"
)

// makeFailedDUSWithVersions 는 버전 축을 채운 Failed DUS 를 반환한다.
func makeFailedDUSWithVersions(current, desired string) *v1alpha1.DriverUpgradeState {
	dus := makeFailedDUS(jVendor)
	dus.Status.CurrentVersion = current
	dus.Status.DesiredVersion = desired
	dus.Status.RollbackAttempts = 4
	return dus
}

// makeNDRWithDriver 는 그 벤더 장치 하나를 담은 NDR 을 반환한다.
func makeNDRWithDriver(loaded bool, version string) *v1alpha1.NodeDeviceReport {
	return &v1alpha1.NodeDeviceReport{
		ObjectMeta: metav1.ObjectMeta{Name: jNode},
		Status: v1alpha1.NodeDeviceReportStatus{
			Devices: []v1alpha1.DeviceEntry{{
				Vendor:        jVendor,
				Model:         jModel,
				DriverVersion: version,
				DriverLoaded:  loaded,
			}},
		},
	}
}

// makeUncordonedNode 는 cordon 되지 않은 노드를 반환한다. 탈출 판정이 cordon 과 무관함을
// 드러내기 위해 이 파일의 기본 노드로 쓴다.
func makeUncordonedNode() *corev1.Node {
	return &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: jNode},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{"nvidia.com/gpu": qty(2)},
		},
	}
}

// ── 시험 1: 이미 정책을 만족 → Idle 로 탈출 ─────────────────────────────
// 라이브에서 실제로 막혀 있던 조합이다. 목표 버전이 이미 깔려 있고 드라이버도 로드돼 있으니
// 이 상태기계가 할 일은 없다. 할 일이 없으면 Idle 이다.
func TestHandleFailed_AlreadySatisfiesPolicy_ReturnsToIdle(t *testing.T) {
	dus := makeFailedDUSWithVersions(verNew, verNew)
	dip := makeCordonTestDIP()
	sm := newUpgradeSMWithRecorder(dus, dip, makeUncordonedNode(), makeNDRWithDriver(true, verNew))

	if _, _, err := sm.TransitionState(context.Background(), dus, dip); err != nil {
		t.Fatalf("TransitionState 실패: %v", err)
	}
	if dus.Status.State != v1alpha1.UpgradeStateIdle {
		t.Errorf("state=%q, want Idle — 목표 버전이 이미 깔려 있고 드라이버도 로드된 상태에서 "+
			"Failed 로 남으면 사람이 손을 댈 것이 없는데도 손을 기다리게 된다", dus.Status.State)
	}
	if dus.Status.RollbackAttempts != 0 {
		t.Errorf("rollbackAttempts=%d, want 0 — 다음 사이클이 지난 실패의 카운터를 물려받으면 "+
			"첫 시도부터 한도에 가까워진다", dus.Status.RollbackAttempts)
	}
}

// ── 시험 2: 탈출하지 않아야 하는 조합 ───────────────────────────────────
// 안전 쪽 절반이다. 탈출은 "노드가 이미 정책을 만족한다" 가 확인될 때만이고, 버전이 다르거나 드라이버가
// 빠져 있으면 Failed 로 남는다. 여기서 탈출시키면 Idle 이 설치를 다시 걸고, 같은 이유로 실패해 Failed 로
// 돌아온다. 그 왕복은 지금의 고착보다 나쁘다 — 노드를 계속 건드리기 때문이다.
func TestHandleFailed_NotSatisfied_StaysFailed(t *testing.T) {
	cases := []struct {
		name    string
		current string
		desired string
		loaded  bool
		why     string
	}{
		{
			name: "버전 불일치(다운그레이드 요구)", current: verNew, desired: verOld, loaded: true,
			why: "정책이 더 낮은 버전을 요구한다 — 설치를 다시 걸어도 같은 이유로 실패한다",
		},
		{
			name: "버전 불일치(업그레이드 미완)", current: verOld, desired: verNew, loaded: true,
			why: "아직 목표에 도달하지 않았다",
		},
		{
			name: "버전은 같으나 드라이버 미로드", current: verNew, desired: verNew, loaded: false,
			why: "버전 문자열만 같고 모듈이 빠져 있다 — 정책을 만족한 것이 아니다",
		},
		{
			name: "목표 버전 미지정", current: verNew, desired: "", loaded: true,
			why: "비교할 목표가 없으면 만족 여부를 판정할 수 없다",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dus := makeFailedDUSWithVersions(tc.current, tc.desired)
			dip := makeCordonTestDIP()
			sm := newUpgradeSMWithRecorder(dus, dip, makeUncordonedNode(),
				makeNDRWithDriver(tc.loaded, tc.current))

			if _, _, err := sm.TransitionState(context.Background(), dus, dip); err != nil {
				t.Fatalf("TransitionState 실패: %v", err)
			}
			if dus.Status.State != v1alpha1.UpgradeStateFailed {
				t.Errorf("state=%q, want Failed — %s", dus.Status.State, tc.why)
			}
		})
	}
}

// ── 시험 3: NDR 이 없으면 탈출하지 않는다 ────────────────────────────────
// 드라이버 로드 여부를 확인할 근거가 없다. 근거가 없는 것을 만족으로 읽으면 안 된다.
func TestHandleFailed_NoDeviceReport_StaysFailed(t *testing.T) {
	dus := makeFailedDUSWithVersions(verNew, verNew)
	dip := makeCordonTestDIP()
	sm := newUpgradeSMWithRecorder(dus, dip, makeUncordonedNode()) // NDR 없음

	if _, _, err := sm.TransitionState(context.Background(), dus, dip); err != nil {
		t.Fatalf("TransitionState 실패: %v", err)
	}
	if dus.Status.State != v1alpha1.UpgradeStateFailed {
		t.Errorf("state=%q, want Failed — NDR 이 없으면 드라이버 로드 여부를 확인할 수 없다",
			dus.Status.State)
	}
}

// ── 시험 4: Failed→Idle 탈출이 이 DUS 가 건 cordon 을 푼다 ───────────────
// 복구 탈출은 Uncordoning 경로를 거치지 않는다. 여기서 풀지 않으면 설치기 이미지 pull 실패처럼 설치와 롤백이
// 모두 실패한 뒤 목표 버전이 로드된 노드가 드라이버는 정상인데 cordon 된 채 남는다.
func TestFailedStateRecovered_ReleasesCordon(t *testing.T) {
	dus := makeFailedDUSWithVersions(verNew, verNew)
	dip := makeCordonTestDIP()
	sm := newUpgradeSMWithRecorder(dus, dip, makeCordonedNode(dus.Name, nil), makeNDRWithDriver(true, verNew))

	if _, _, err := sm.TransitionState(context.Background(), dus, dip); err != nil {
		t.Fatalf("TransitionState 실패: %v", err)
	}
	if dus.Status.State != v1alpha1.UpgradeStateIdle {
		t.Fatalf("state=%q, want Idle", dus.Status.State)
	}
	n := getNode(t, sm)
	if n.Spec.Unschedulable {
		t.Error("Idle 로 탈출했는데 노드가 여전히 cordon 상태다 — 드라이버는 정상인데 스케줄이 막힌다")
	}
	if _, ok := n.Annotations[cordonOwnerAnnotationKey]; ok {
		t.Error("cordon 을 풀었는데 소유 표식이 남았다")
	}
}

// ── 시험 5: Failed→Idle 탈출이 남의 cordon 을 건드리지 않는다 ──────────────
// ACPP quiesce 와 운영자 수동 cordon 은 소유 표식을 남기지 않는다. 그 cordon 을 우리가 풀면
// 파티션 적용 중이거나 정비 중인 노드에 파드가 다시 들어간다.
func TestFailedStateRecovered_LeavesForeignCordon(t *testing.T) {
	dus := makeFailedDUSWithVersions(verNew, verNew)
	dip := makeCordonTestDIP()
	sm := newUpgradeSMWithRecorder(dus, dip, makeCordonedNode("", nil), makeNDRWithDriver(true, verNew))

	if _, _, err := sm.TransitionState(context.Background(), dus, dip); err != nil {
		t.Fatalf("TransitionState 실패: %v", err)
	}
	if dus.Status.State != v1alpha1.UpgradeStateIdle {
		t.Fatalf("state=%q, want Idle", dus.Status.State)
	}
	if !getNode(t, sm).Spec.Unschedulable {
		t.Error("Idle 로 탈출했는데 남의 cordon 이 풀렸다 — 파티션 적용 중이거나 정비 중인 노드에 파드가 들어간다")
	}
}

// ── 시험 6: 같은 노드의 다른 DUS 가 건 cordon 은 풀지 않는다 ──────────────────
// 혼재 노드에서 다른 벤더 DUS 가 남긴 표식은 이 DUS 의 이름이 아니다. 표식이 있다는 사실만으로 풀면 다른 벤더 사이클의
// cordon 과 라벨을 푼다.
func TestFailedStateRecovered_LeavesOtherDUSCordon(t *testing.T) {
	dus := makeFailedDUSWithVersions(verNew, verNew)
	dip := makeCordonTestDIP()
	other := jNode + "-furiosa"
	node := makeCordonedNode(other, nil)
	node.Labels = map[string]string{driverUpgradingLabelKey: labelValueTrue}
	sm := newUpgradeSMWithRecorder(dus, dip, node, makeNDRWithDriver(true, verNew))

	if _, _, err := sm.TransitionState(context.Background(), dus, dip); err != nil {
		t.Fatalf("TransitionState 실패: %v", err)
	}
	if dus.Status.State != v1alpha1.UpgradeStateIdle {
		t.Fatalf("state=%q, want Idle", dus.Status.State)
	}
	n := getNode(t, sm)
	if !n.Spec.Unschedulable || n.Annotations[cordonOwnerAnnotationKey] != other || n.Labels[driverUpgradingLabelKey] != labelValueTrue {
		t.Errorf("Unschedulable=%v 표식=%q labels=%v, want cordon·표식 %q·라벨 그대로", n.Spec.Unschedulable,
			n.Annotations[cordonOwnerAnnotationKey], n.Labels, other)
	}
}

// ── 시험 7: 운영자 uncordon → 정비 cordon → 복구 탈출에서 정비 cordon 이 풀리지 않는다 ──
// Failed 에 머무는 동안 사람이 uncordon 하면 표식이 남는다. 표식을 지우지 않으면 사람이 정비용으로 다시 건 cordon 을
// 드라이버가 정상화돼 복구 탈출이 열릴 때 이 DUS 의 cordon 으로 알고 푼다.
func TestFailedStateRecovered_HumanUncordonThenMaintenanceCordon_Kept(t *testing.T) {
	dus := makeFailedDUSWithVersions(verNew, verNew)
	dip := makeCordonTestDIP()
	ndr := makeNDRWithDriver(false, verNew) // 드라이버 언로드: 아직 복구 탈출 아님
	sm := newUpgradeSMWithRecorder(dus, dip, makeCordonedNode(dus.Name, nil), ndr)
	ctx := context.Background()

	// 1. 운영자 uncordon(표식은 남음) 뒤 Failed 판정 한 번.
	n := getNode(t, sm)
	n.Spec.Unschedulable = false
	if err := sm.Update(ctx, n); err != nil {
		t.Fatalf("운영자 uncordon 시뮬 실패: %v", err)
	}
	if _, _, err := sm.TransitionState(ctx, dus, dip); err != nil {
		t.Fatalf("TransitionState 실패: %v", err)
	}
	if dus.Status.State != v1alpha1.UpgradeStateFailed {
		t.Fatalf("state=%q, want Failed(드라이버 미로드)", dus.Status.State)
	}

	// 2. 운영자가 정비용으로 cordon(표식 없음).
	n = getNode(t, sm)
	n.Spec.Unschedulable = true
	if err := sm.Update(ctx, n); err != nil {
		t.Fatalf("정비 cordon 시뮬 실패: %v", err)
	}

	// 3. 드라이버가 복구돼 탈출이 열린다.
	if err := sm.Get(ctx, client.ObjectKey{Name: jNode}, ndr); err != nil {
		t.Fatalf("NDR 조회 실패: %v", err)
	}
	ndr.Status.Devices[0].DriverLoaded = true
	if err := sm.Update(ctx, ndr); err != nil {
		t.Fatalf("NDR 갱신 실패: %v", err)
	}
	if _, _, err := sm.TransitionState(ctx, dus, dip); err != nil {
		t.Fatalf("TransitionState 실패: %v", err)
	}
	if dus.Status.State != v1alpha1.UpgradeStateIdle {
		t.Fatalf("state=%q, want Idle", dus.Status.State)
	}
	if !getNode(t, sm).Spec.Unschedulable {
		t.Error("운영자가 정비용으로 건 cordon 이 복구 탈출에서 풀렸다")
	}
}
