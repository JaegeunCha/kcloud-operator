// ============================================================
// state_machine_failed_cordon_test.go: Failed 터미널 상태의 cordon 해제 단위 테스트
// 상세: 한 벤더의 드라이버 소실로 DUS 가 Failed 로 착지하면 그 사이클이 건 cordon 이 영구히 남아 같은 노드의
//   다른 벤더 장치까지 배치 불가가 된다(k8s 1.34 라이브 검증에서 관측한 결함). 해제되는 쪽과 해제되지 않는 쪽
//   (광고가 아직 살아 있음 / 남이 건 cordon / 진행 중 상태)을 함께 고정한다.
// 생성일: 2026-08-05 | 수정일: 2026-12-03
// ============================================================

package upgrade

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1alpha1 "kcloud-operator/api/v1alpha1"
)

// makeFailedDUS 는 Failed 터미널 상태의 DUS 를 반환한다(vendor 지정 가능).
func makeFailedDUS(vendor string) *v1alpha1.DriverUpgradeState {
	return &v1alpha1.DriverUpgradeState{
		ObjectMeta: metav1.ObjectMeta{Name: jDUSNm},
		Spec: v1alpha1.DriverUpgradeStateSpec{
			NodeName: jNode, Vendor: vendor, Model: jModel,
		},
		Status: v1alpha1.DriverUpgradeStateStatus{
			State:              v1alpha1.UpgradeStateFailed,
			Message:            "롤백할 이전 버전 없음(job): 수동 조치 필요",
			LastTransitionTime: metav1.Now(),
		},
	}
}

// makeCordonTestDIP 는 daemonset 모드 DIP 를 반환한다. 이 파일의 시험은 버전도 autoUpgrade 도
// 보지 않는다 — cordon 해제 판정은 노드 상태와 DUS 소유권만으로 갈린다. DIP 는 상태머신 호출에
// 필요한 인자일 뿐이라 파라미터를 두지 않는다.
func makeCordonTestDIP() *v1alpha1.DriverInstallPolicy {
	return &v1alpha1.DriverInstallPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: jVendor},
		Spec: v1alpha1.DriverInstallPolicySpec{
			Vendor: jVendor, Model: jModel,
			Driver:        v1alpha1.DriverSpec{Version: verNew}, // Mode="" = daemonset
			UpgradePolicy: &v1alpha1.UpgradePolicy{AutoUpgrade: true},
		},
	}
}

// makeCordonedNode 는 cordon 된 노드를 반환한다. owner 가 비어 있지 않으면 소유권 annotation 을
// 그 값으로 단다(빈 값 = 표식 없음 = 우리가 건 cordon 이 아님).
func makeCordonedNode(owner string, allocatable corev1.ResourceList) *corev1.Node {
	n := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: jNode},
		Spec:       corev1.NodeSpec{Unschedulable: true},
		Status:     corev1.NodeStatus{Allocatable: allocatable},
	}
	if owner != "" {
		n.Annotations = map[string]string{cordonOwnerAnnotationKey: owner}
	}
	return n
}

func qty(v int64) resource.Quantity { return *resource.NewQuantity(v, resource.DecimalSI) }

// getNode 는 fake client 에서 노드를 다시 읽는다.
func getNode(t *testing.T, sm *UpgradeStateMachine) *corev1.Node {
	t.Helper()
	var n corev1.Node
	if err := sm.Get(context.Background(), types.NamespacedName{Name: jNode}, &n); err != nil {
		t.Fatalf("노드 조회 실패: %v", err)
	}
	return &n
}

// ── 시험 1: Failed + 그 벤더 광고 0 → cordon 해제 ──────────────────────
// 라이브에서 Furiosa 드라이버가 빠지자 device-plugin 이 광고를 0 으로 내렸다. 그 시점의 cordon
// 은 그 벤더에겐 중복이고 같은 노드의 다른 벤더에겐 순손해다.
func TestHandleFailed_ZeroAdvertisement_ReleasesCordon(t *testing.T) {
	dus := makeFailedDUS("nvidia")
	dip := makeCordonTestDIP()
	node := makeCordonedNode(jDUSNm, corev1.ResourceList{"nvidia.com/gpu": qty(0)})
	sm := newUpgradeSMWithRecorder(dus, dip, node)

	requeue, _, err := sm.TransitionState(context.Background(), dus, dip)
	if err != nil {
		t.Fatalf("TransitionState 실패: %v", err)
	}
	if requeue {
		t.Error("해제 완료 후 requeue=true — 터미널 상태에서 더 볼 것이 없어야 한다")
	}
	got := getNode(t, sm)
	if got.Spec.Unschedulable {
		t.Error("cordon 이 유지됨 — 광고 0 이면 해제돼야 한다")
	}
	if _, ok := got.Annotations[cordonOwnerAnnotationKey]; ok {
		t.Error("소유권 annotation 잔류 — 해제와 함께 지워져야 재해제/재판정이 없다")
	}
	if dus.Status.State != v1alpha1.UpgradeStateFailed {
		t.Errorf("state=%q, want Failed — cordon 해제가 자동 복구를 재개해선 안 된다", dus.Status.State)
	}
}

// ── 시험 2: Failed 이지만 광고가 아직 살아 있음 → cordon 유지 ────────────
// 안전 쪽 절반이다. "드라이버가 없으면 광고가 떨어진다" 는 관측 하나일 뿐 보장이 아니다.
// 광고가 살아 있는데 풀면 드라이버 없는 장치 위로 워크로드가 떨어진다.
func TestHandleFailed_LiveAdvertisement_KeepsCordon(t *testing.T) {
	cases := []struct {
		name        string
		vendor      string
		allocatable corev1.ResourceList
	}{
		{
			name:        "whole-device 광고 잔존",
			vendor:      "nvidia",
			allocatable: corev1.ResourceList{"nvidia.com/gpu": qty(2)},
		},
		{
			// mixed MIG 는 프로파일마다 별도 리소스명으로 광고한다. nvidia.com/gpu 만 보면
			// MIG 장치가 살아 있는데도 0 으로 읽힌다.
			name:        "MIG 프로파일만 광고 중",
			vendor:      "nvidia",
			allocatable: corev1.ResourceList{"nvidia.com/gpu": qty(0), "nvidia.com/mig-1g.6gb": qty(7)},
		},
		{
			// 카탈로그에 없는 벤더는 어떤 리소스명을 봐야 하는지 모른다 — "광고 0" 을 증명할
			// 수 없으므로 해제 근거가 없다.
			name:        "카탈로그가 모르는 벤더",
			vendor:      "acme",
			allocatable: corev1.ResourceList{"acme.com/tpu": qty(4)},
		},
		{
			// furiosa 는 한 벤더 아래 제품이 둘(rngd/warboy)이다. 하나라도 살아 있으면 유지.
			name:        "furiosa 두 제품 중 하나만 살아 있음",
			vendor:      "furiosa",
			allocatable: corev1.ResourceList{"furiosa.ai/rngd": qty(0), "beta.furiosa.ai/npu": qty(1)},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dus := makeFailedDUS(tc.vendor)
			dip := makeCordonTestDIP()
			node := makeCordonedNode(jDUSNm, tc.allocatable)
			sm := newUpgradeSMWithRecorder(dus, dip, node)

			requeue, after, err := sm.TransitionState(context.Background(), dus, dip)
			if err != nil {
				t.Fatalf("TransitionState 실패: %v", err)
			}
			got := getNode(t, sm)
			if !got.Spec.Unschedulable {
				t.Fatal("cordon 이 해제됨 — 광고를 0 으로 확인하지 못했으면 유지해야 한다")
			}
			if got.Annotations[cordonOwnerAnnotationKey] != jDUSNm {
				t.Error("소유권 annotation 이 사라짐 — 다음 회차에 다시 볼 근거를 잃는다")
			}
			// 보류했으면 다시 볼 기회가 있어야 한다(광고는 나중에 떨어질 수 있다).
			if !requeue || after != failedCordonRecheckInterval {
				t.Errorf("requeue=%v after=%v, want true/%v — 보류는 재진입이 있어야 의미가 있다",
					requeue, after, failedCordonRecheckInterval)
			}
		})
	}
}

// ── 시험 3: 다른 주체가 건 cordon 은 풀지 않는다 ────────────────────────
// ACPP quiesce(internal/partition/quiesce.go Cordon)와 운영자 수동 cordon 은 아무 표식도
// 남기지 않는다. 표식이 없거나 남의 것이면 그 cordon 은 우리 것이 아니다.
func TestHandleFailed_ForeignCordon_NotReleased(t *testing.T) {
	cases := []struct {
		name  string
		owner string
	}{
		{name: "표식 없음(ACPP quiesce / 수동 cordon)", owner: ""},
		{name: "다른 DUS 소유", owner: "k8s-worker1-nvidia"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dus := makeFailedDUS("nvidia")
			dip := makeCordonTestDIP()
			// 광고는 0 이다 — 즉 해제 조건 중 (c) 만으로는 풀리면 안 된다는 것을 고정한다.
			node := makeCordonedNode(tc.owner, corev1.ResourceList{"nvidia.com/gpu": qty(0)})
			sm := newUpgradeSMWithRecorder(dus, dip, node)

			if _, _, err := sm.TransitionState(context.Background(), dus, dip); err != nil {
				t.Fatalf("TransitionState 실패: %v", err)
			}
			got := getNode(t, sm)
			if !got.Spec.Unschedulable {
				t.Fatal("남이 건 cordon 을 해제함 — 그 주체의 의도를 지운다")
			}
			if got.Annotations[cordonOwnerAnnotationKey] != tc.owner {
				t.Errorf("owner annotation=%q, want %q — 남의 표식을 건드리면 안 된다",
					got.Annotations[cordonOwnerAnnotationKey], tc.owner)
			}
		})
	}
}

// ── 시험 4: 진행 중 상태에서는 cordon 을 건드리지 않는다 ─────────────────
// 사이클이 도는 중의 cordon 은 목적이 있는 것이다. 해제 경로는 Failed 에서만 열린다.
func TestTransitionState_InProgressStates_LeaveCordonAlone(t *testing.T) {
	for _, state := range []string{
		v1alpha1.UpgradeStateDraining,
		v1alpha1.UpgradeStateUpgrading,
		v1alpha1.UpgradeStateValidating,
	} {
		t.Run(state, func(t *testing.T) {
			dus := makeFailedDUS("nvidia")
			dus.Status.State = state
			dip := makeCordonTestDIP()
			// 광고 0 = Failed 였다면 해제됐을 입력. 상태만으로 갈리는지 본다.
			node := makeCordonedNode(jDUSNm, corev1.ResourceList{"nvidia.com/gpu": qty(0)})
			sm := newUpgradeSMWithRecorder(dus, dip, node)

			if _, _, err := sm.TransitionState(context.Background(), dus, dip); err != nil {
				t.Fatalf("TransitionState 실패: %v", err)
			}
			if !getNode(t, sm).Spec.Unschedulable {
				t.Errorf("%s 에서 cordon 이 해제됨 — 진행 중 사이클의 cordon 은 목적이 있다", state)
			}
		})
	}
}

// ── 시험 5: 해제 사실이 status/event 에 남는다 ──────────────────────────
// "왜 cordon 이 풀렸는가" 를 나중에 되짚을 수 있어야 한다. 실패 사유도 함께 보존한다.
func TestHandleFailed_Release_RecordsEventAndMessage(t *testing.T) {
	dus := makeFailedDUS("nvidia")
	origMsg := dus.Status.Message
	dip := makeCordonTestDIP()
	node := makeCordonedNode(jDUSNm, corev1.ResourceList{"nvidia.com/gpu": qty(0)})
	sm := newUpgradeSMWithRecorder(dus, dip, node)

	if _, _, err := sm.TransitionState(context.Background(), dus, dip); err != nil {
		t.Fatalf("TransitionState 실패: %v", err)
	}
	if !hasEvent(drainEvents(sm), "FailedCordonReleased") {
		t.Error("FailedCordonReleased 이벤트 미발행 — 해제 사실을 되짚을 수 없다")
	}
	if !strings.Contains(dus.Status.Message, origMsg) {
		t.Errorf("Message=%q — 원래 실패 사유가 지워졌다", dus.Status.Message)
	}
	if !strings.Contains(dus.Status.Message, "cordon") {
		t.Errorf("Message=%q — 해제 사실이 남지 않았다", dus.Status.Message)
	}
}

// ── cordonNode 소유권 표식 ─────────────────────────────────────────────
// 해제 판정의 전제다. 우리가 직접 false→true 로 뒤집었을 때만 표식을 남긴다 —
// 이미 cordon 된 노드에 표식을 달면 남의 cordon 을 우리 것으로 착각하게 된다.
func TestCordonNode_MarksOwnerOnlyWhenItFlipsTheNode(t *testing.T) {
	t.Run("우리가 뒤집음", func(t *testing.T) {
		dus := makeFailedDUS("nvidia")
		node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: jNode}}
		sm := newUpgradeSMWithRecorder(dus, node)

		if err := sm.cordonNode(context.Background(), jNode, dus); err != nil {
			t.Fatalf("cordonNode 실패: %v", err)
		}
		got := getNode(t, sm)
		if !got.Spec.Unschedulable {
			t.Fatal("cordon 안 됨")
		}
		if got.Annotations[cordonOwnerAnnotationKey] != jDUSNm {
			t.Errorf("owner annotation=%q, want %q", got.Annotations[cordonOwnerAnnotationKey], jDUSNm)
		}
	})

	t.Run("이미 cordon 된 노드", func(t *testing.T) {
		dus := makeFailedDUS("nvidia")
		node := makeCordonedNode("", nil) // 남이 이미 cordon 함
		sm := newUpgradeSMWithRecorder(dus, node)

		if err := sm.cordonNode(context.Background(), jNode, dus); err != nil {
			t.Fatalf("cordonNode 실패: %v", err)
		}
		if _, ok := getNode(t, sm).Annotations[cordonOwnerAnnotationKey]; ok {
			t.Error("남이 건 cordon 에 우리 소유권 표식을 달았다 — 나중에 남의 cordon 을 푼다")
		}
	})
}

// uncordonNode 는 정상 종료 경로다 — 우리 표식을 남기고 가면 다음 사이클/Failed 판정이 오염된다.
func TestUncordonNode_ClearsOwnerAnnotation(t *testing.T) {
	dus := makeFailedDUS("nvidia")
	node := makeCordonedNode(jDUSNm, nil)
	sm := newUpgradeSMWithRecorder(dus, node)

	if err := sm.uncordonNode(context.Background(), jNode, dus); err != nil {
		t.Fatalf("uncordonNode 실패: %v", err)
	}
	got := getNode(t, sm)
	if got.Spec.Unschedulable {
		t.Fatal("uncordon 안 됨")
	}
	if _, ok := got.Annotations[cordonOwnerAnnotationKey]; ok {
		t.Error("소유권 annotation 잔류")
	}
}

// 참고: failedCordonRecheckInterval 이 0 이면 보류가 tight loop 가 된다.
func TestFailedCordonRecheckInterval_IsPositive(t *testing.T) {
	if failedCordonRecheckInterval <= 0 {
		t.Fatalf("failedCordonRecheckInterval=%v, want > 0", failedCordonRecheckInterval)
	}
	_ = time.Second
}

// ── 시험 6: 사람이 uncordon 한 뒤 남은 stale 소유 표식을 Failed 에 머무는 동안 정리 ──────
// 사람이 kubectl uncordon 하면 Unschedulable=false 가 되지만 소유 표식은 남는다. 표식이 남은 채 다른 주체가 같은
// 노드를 cordon 하면 복구 탈출이나 새 DUS 의 Idle 판정이 그 cordon 을 이 DUS 의 것으로 알고 푼다.
func TestHandleFailed_ReapsStaleClaimOnHumanUncordon(t *testing.T) {
	dus := makeFailedDUS("nvidia")
	dip := makeCordonTestDIP()
	// 1. 이 DUS 의 cordon: Unschedulable=true, 소유 표식=이 DUS.
	sm := newUpgradeSMWithRecorder(dus, dip, makeCordonedNode(jDUSNm, corev1.ResourceList{"nvidia.com/gpu": qty(0)}))

	// 2. 사람 uncordon: Unschedulable=false 로 뒤집되 표식은 그대로 둔다.
	uncordoned := getNode(t, sm)
	uncordoned.Spec.Unschedulable = false
	if err := sm.Update(context.Background(), uncordoned); err != nil {
		t.Fatalf("사람 uncordon 시뮬 실패: %v", err)
	}

	// 3. handleFailed 1회 → 표식을 지워야 한다.
	if _, _, err := sm.TransitionState(context.Background(), dus, dip); err != nil {
		t.Fatalf("TransitionState 실패: %v", err)
	}
	afterReap := getNode(t, sm)
	if afterReap.Spec.Unschedulable {
		t.Fatal("사람이 uncordon 한 노드가 다시 cordon 됨")
	}
	if _, ok := afterReap.Annotations[cordonOwnerAnnotationKey]; ok {
		t.Error("stale 소유 표식 잔류 — Failed 에 머무는 동안 정리되지 않았다")
	}

	// 4. 다른 주체가 같은 노드를 cordon(표식 없음).
	afterReap.Spec.Unschedulable = true
	if err := sm.Update(context.Background(), afterReap); err != nil {
		t.Fatalf("남의 cordon 시뮬 실패: %v", err)
	}

	// 5. handleFailed → 표식이 이미 정리됐으므로 남의 cordon 을 풀지 않는다.
	if _, _, err := sm.TransitionState(context.Background(), dus, dip); err != nil {
		t.Fatalf("TransitionState 실패: %v", err)
	}
	if !getNode(t, sm).Spec.Unschedulable {
		t.Error("남의 cordon 을 오인 해제함 — stale 표식 정리 미작동")
	}
}

// 같은 노드의 다른 DUS(다른 벤더)가 남긴 표식은 schedulable 노드에서도 지우지 않는다.
func TestHandleFailed_KeepsOtherDUSClaimOnSchedulableNode(t *testing.T) {
	dus := makeFailedDUS("nvidia")
	dip := makeCordonTestDIP()
	node := makeCordonedNode(jNode+"-furiosa", nil)
	node.Spec.Unschedulable = false
	sm := newUpgradeSMWithRecorder(dus, dip, node)

	if _, _, err := sm.TransitionState(context.Background(), dus, dip); err != nil {
		t.Fatalf("TransitionState 실패: %v", err)
	}
	if got := getNode(t, sm).Annotations[cordonOwnerAnnotationKey]; got != jNode+"-furiosa" {
		t.Errorf("다른 DUS 의 표식=%q, want %q 그대로", got, jNode+"-furiosa")
	}
}

// ── 시험 7: 혼재 노드에서 다른 벤더 DUS 가 사이클 중이면 자기 cordon 해제를 미룬다 ──────────
// A(이 DUS)가 건 cordon 위에서 같은 노드의 B(다른 벤더 DUS)가 사이클을 시작하면 B 의 cordonNode 는 이미
// unschedulable 이라 표식을 남기지 않는다. 그 사이 A 가 cordon 을 풀면 B 의 사이클 중에 노드가 열리고 B 의
// driver-upgrading·driver-upgrading-blocking 라벨까지 지워진다. 해제는 B 가 끝난 뒤로 미룬다.

// makePeerDUS 는 같은 노드의 다른 벤더 DUS(B)다.
func makePeerDUS(state string) *v1alpha1.DriverUpgradeState {
	return &v1alpha1.DriverUpgradeState{
		ObjectMeta: metav1.ObjectMeta{Name: jNode + "-furiosa"},
		Spec:       v1alpha1.DriverUpgradeStateSpec{NodeName: jNode, Vendor: "furiosa", Model: "warboy"},
		Status:     v1alpha1.DriverUpgradeStateStatus{State: state, LastTransitionTime: metav1.Now()},
	}
}

// makeMixedNode 는 A 표식으로 cordon 되고 B 사이클의 두 라벨이 달린 노드다.
func makeMixedNode(allocatable corev1.ResourceList) *corev1.Node {
	n := makeCordonedNode(jDUSNm, allocatable)
	n.Labels = map[string]string{driverUpgradingLabelKey: labelValueTrue, driverUpgradingBlockingLabelKey: labelValueTrue}
	return n
}

// assertMixedNodeKept 는 노드의 cordon·A 표식·B 라벨이 그대로인지 본다.
func assertMixedNodeKept(t *testing.T, sm *UpgradeStateMachine) {
	t.Helper()
	n := getNode(t, sm)
	if !n.Spec.Unschedulable || n.Annotations[cordonOwnerAnnotationKey] != jDUSNm ||
		n.Labels[driverUpgradingLabelKey] != labelValueTrue || n.Labels[driverUpgradingBlockingLabelKey] != labelValueTrue {
		t.Errorf("Unschedulable=%v 표식=%q labels=%v, want cordon·표식 %q·B 사이클 라벨 그대로",
			n.Spec.Unschedulable, n.Annotations[cordonOwnerAnnotationKey], n.Labels, jDUSNm)
	}
}

func TestMixedNode_PeerCycle_DefersOwnCordonRelease(t *testing.T) {
	ctx := context.Background()
	t.Run("복구 탈출", func(t *testing.T) {
		dus := makeFailedDUSWithVersions(verNew, verNew)
		dip := makeCordonTestDIP()
		sm := newUpgradeSMWithRecorder(dus, dip, makeMixedNode(nil), makeNDRWithDriver(true, verNew),
			makePeerDUS(v1alpha1.UpgradeStateUpgrading))
		if _, _, err := sm.TransitionState(ctx, dus, dip); err != nil {
			t.Fatalf("TransitionState 실패: %v", err)
		}
		if dus.Status.State != v1alpha1.UpgradeStateIdle {
			t.Fatalf("state=%q, want Idle", dus.Status.State)
		}
		assertMixedNodeKept(t, sm)
	})
	t.Run("Idle 정착", func(t *testing.T) {
		dus := makeNewDUS()
		dip := makeJobDIP(verNew, imgNew, false, true)
		sm := newUpgradeSMWithRecorder(dus, dip, makeMixedNode(nil), makeNDRWithDriver(true, verOld),
			makePeerDUS(v1alpha1.UpgradeStateUpgrading))
		if _, _, err := sm.TransitionState(ctx, dus, dip); err != nil {
			t.Fatalf("TransitionState 실패: %v", err)
		}
		assertMixedNodeKept(t, sm)
	})
	t.Run("Failed 광고 0 해제", func(t *testing.T) {
		dus := makeFailedDUS("nvidia")
		dip := makeCordonTestDIP()
		sm := newUpgradeSMWithRecorder(dus, dip, makeMixedNode(corev1.ResourceList{"nvidia.com/gpu": qty(0)}),
			makePeerDUS(v1alpha1.UpgradeStateUpgrading))
		requeue, after, err := sm.TransitionState(ctx, dus, dip)
		if err != nil {
			t.Fatalf("TransitionState 실패: %v", err)
		}
		if !requeue || after != failedCordonRecheckInterval {
			t.Errorf("requeue=%v after=%v, want true·%v — B 가 끝난 뒤 다시 봐야 한다", requeue, after, failedCordonRecheckInterval)
		}
		assertMixedNodeKept(t, sm)
	})
}

// 다른 노드의 사이클은 이 노드의 해제를 막지 않는다.
func TestMixedNode_CycleOnOtherNode_DoesNotDefer(t *testing.T) {
	dus := makeFailedDUSWithVersions(verNew, verNew)
	dip := makeCordonTestDIP()
	peer := makePeerDUS(v1alpha1.UpgradeStateUpgrading)
	peer.Spec.NodeName = "n2"
	sm := newUpgradeSMWithRecorder(dus, dip, makeCordonedNode(jDUSNm, nil), makeNDRWithDriver(true, verNew), peer)
	if _, _, err := sm.TransitionState(context.Background(), dus, dip); err != nil {
		t.Fatalf("TransitionState 실패: %v", err)
	}
	if getNode(t, sm).Spec.Unschedulable {
		t.Error("다른 노드의 사이클 때문에 이 노드의 자기 cordon 을 풀지 않음")
	}
}

// ── 시험 8: B 가 끝나면 A 의 cordon 은 남기고 라벨만 지우며, 그 뒤 A 가 cordon 을 푼다 ──────────
// 두 DUS 가 서로 미루다 cordon 이 남지 않는지 본다. A 는 B 가 사이클 중일 때만 미루고, B 는 사이클 진행에 노드
// 해제가 필요 없으므로 B 가 끝난 다음 A 의 Idle 판정에서 풀린다.
func TestMixedNode_PeerFinishes_ThenOwnerReleases(t *testing.T) {
	ctx := context.Background()
	dus := makeFailedDUSWithVersions(verNew, verNew)
	dip := makeCordonTestDIP()
	peer := makePeerDUS(v1alpha1.UpgradeStateUncordoning)
	sm := newUpgradeSMWithRecorder(dus, dip, makeMixedNode(nil), makeNDRWithDriver(true, verNew), peer)

	// 1. A 복구 탈출: B 가 사이클 중이라 해제를 미룬다.
	if _, _, err := sm.TransitionState(ctx, dus, dip); err != nil {
		t.Fatalf("A 복구 탈출 실패: %v", err)
	}
	assertMixedNodeKept(t, sm)

	// 2. B 가 사이클을 마친다. cordon 은 A 표식이라 남기고 B 사이클의 라벨만 지운다.
	if _, _, err := sm.handleUncordoning(ctx, peer); err != nil {
		t.Fatalf("B uncordoning 실패: %v", err)
	}
	n := getNode(t, sm)
	if !n.Spec.Unschedulable || n.Annotations[cordonOwnerAnnotationKey] != jDUSNm {
		t.Errorf("Unschedulable=%v 표식=%q, want B 가 A 의 cordon·표식을 남김", n.Spec.Unschedulable,
			n.Annotations[cordonOwnerAnnotationKey])
	}
	if _, ok := n.Labels[driverUpgradingLabelKey]; ok {
		t.Errorf("labels=%v, want B 사이클 라벨 제거", n.Labels)
	}
	if peer.Status.State != v1alpha1.UpgradeStateIdle {
		t.Fatalf("B state=%q, want Idle", peer.Status.State)
	}
	if err := sm.Status().Update(ctx, peer); err != nil {
		t.Fatalf("B status 저장 실패: %v", err)
	}

	// 3. A 의 다음 Idle 판정이 cordon 과 표식을 푼다.
	if _, _, err := sm.TransitionState(ctx, dus, dip); err != nil {
		t.Fatalf("A Idle 판정 실패: %v", err)
	}
	n = getNode(t, sm)
	if n.Spec.Unschedulable {
		t.Error("B 가 끝났는데 A 의 cordon 이 남음 — 두 DUS 가 서로 미뤄 cordon 이 풀리지 않는다")
	}
	if _, ok := n.Annotations[cordonOwnerAnnotationKey]; ok {
		t.Error("소유 표식 잔류")
	}
}

// ── 시험 9: 미룬 해제는 사이클을 열지 않는 분기로 가도 B 가 끝난 뒤 첫 판정에서 풀린다 ──────────
// 다음 판정이 settleIdle 에 닿지 않는 분기(롤백 보류·보고 전용 종점)여도 판정 전후가 모두 사이클을 닫은 상태면
// TransitionState 가 판정 뒤에 자기 cordon 을 푼다. 그렇지 않으면 정책 spec 변경이나 DUS 삭제 전까지 노드 전체가 배치 불가로 남는다.

// finishPeer 는 B 의 사이클을 끝내고(Uncordoning → Idle) 저장한다.
func finishPeer(ctx context.Context, t *testing.T, sm *UpgradeStateMachine, peer *v1alpha1.DriverUpgradeState) {
	t.Helper()
	if _, _, err := sm.handleUncordoning(ctx, peer); err != nil {
		t.Fatalf("B uncordoning 실패: %v", err)
	}
	if err := sm.Status().Update(ctx, peer); err != nil {
		t.Fatalf("B status 저장 실패: %v", err)
	}
}

// assertReleased 는 노드의 cordon 과 A 표식이 풀렸는지 본다.
func assertReleased(t *testing.T, sm *UpgradeStateMachine) {
	t.Helper()
	n := getNode(t, sm)
	if n.Spec.Unschedulable {
		t.Error("B 가 끝났는데 A 의 자기 cordon 이 남음")
	}
	if _, ok := n.Annotations[cordonOwnerAnnotationKey]; ok {
		t.Error("소유 표식 잔류")
	}
}

// 롤백 소진으로 Failed 가 된 A(desired=current=이전 버전, 보류 목표=실패 목표)가 B 사이클 중에 복구 탈출한다. 정책은
// 그대로 실패 목표·autoUpgrade=true 라 B 가 끝난 뒤 A 의 Idle 판정은 롤백 보류(holdAfterRollback)에서 돌아간다.
func TestMixedNode_DeferredRelease_RollbackHold(t *testing.T) {
	ctx := context.Background()
	dus := makeFailedDUSWithVersions(verOld, verOld)
	dus.Status.RolledBackVersion = verNew
	dus.Status.RolledBackGeneration = 3
	dip := makeJobDIP(verNew, imgNew, true, true)
	dip.Generation = 3
	peer := makePeerDUS(v1alpha1.UpgradeStateUncordoning)
	sm := newUpgradeSMWithRecorder(dus, dip, makeMixedNode(nil), makeNDRWithDriver(true, verOld), peer)

	if _, _, err := sm.TransitionState(ctx, dus, dip); err != nil {
		t.Fatalf("A 복구 탈출 실패: %v", err)
	}
	if dus.Status.State != v1alpha1.UpgradeStateIdle {
		t.Fatalf("state=%q, want Idle", dus.Status.State)
	}
	assertMixedNodeKept(t, sm)

	finishPeer(ctx, t, sm, peer)
	if _, _, err := sm.TransitionState(ctx, dus, dip); err != nil {
		t.Fatalf("A Idle 판정 실패: %v", err)
	}
	if !strings.Contains(dus.Status.Message, "롤백한 버전") {
		t.Fatalf("message=%q, want 롤백 보류 분기", dus.Status.Message)
	}
	assertReleased(t, sm)
}

// A 가 해제를 미룬 사이 정책 목표가 verifiedVersions 밖으로 바뀌어 UnverifiedVersion 종점으로 간다. 종점은 정책이
// 고쳐질 때까지 머물지만 B 가 끝나면 그 상태 그대로 자기 cordon 을 푼다.
func TestMixedNode_DeferredRelease_UnverifiedVersion(t *testing.T) {
	const unverified = "600.10.01"
	ctx := context.Background()
	dus := makeFailedDUSWithVersions(verNew, verNew)
	dip := makeCordonTestDIP()
	peer := makePeerDUS(v1alpha1.UpgradeStateUncordoning)
	sm := newUpgradeSMWithRecorder(dus, dip, makeMixedNode(nil), makeNDRWithDriver(true, verNew), peer)

	if _, _, err := sm.TransitionState(ctx, dus, dip); err != nil {
		t.Fatalf("A 복구 탈출 실패: %v", err)
	}
	assertMixedNodeKept(t, sm)

	// 이 라인의 Idle 은 verifiedVersions 검사가 IdleCooldown 뒤에 있다. 복구 탈출 직후의 쿨다운을 지난 것으로 둔다.
	dus.Status.LastTransitionTime = metav1.NewTime(time.Now().Add(-time.Hour))
	dip.Spec.Driver.Version = unverified
	dip.Spec.VerifiedVersions = []string{verNew}
	if _, _, err := sm.TransitionState(ctx, dus, dip); err != nil {
		t.Fatalf("A Idle 판정 실패: %v", err)
	}
	if dus.Status.State != v1alpha1.UpgradeStateUnverifiedVersion {
		t.Fatalf("state=%q, want UnverifiedVersion", dus.Status.State)
	}
	assertMixedNodeKept(t, sm)

	finishPeer(ctx, t, sm, peer)
	if _, _, err := sm.TransitionState(ctx, dus, dip); err != nil {
		t.Fatalf("A UnverifiedVersion 판정 실패: %v", err)
	}
	if dus.Status.State != v1alpha1.UpgradeStateUnverifiedVersion {
		t.Fatalf("state=%q, want UnverifiedVersion 유지", dus.Status.State)
	}
	assertReleased(t, sm)
}

// ── 시험 10: B 가 슬롯을 기다리는 UpgradeRequired 이면 미루지 않는다 ──────────
// B 는 아직 cordon·라벨을 걸기 전이라 A 의 cordon 에 기대지 않는다. 미루면 슬롯이 날 때까지 노드가 배치 불가로 남는다.
func TestMixedNode_PeerWaitingForSlot_DoesNotDefer(t *testing.T) {
	ctx := context.Background()
	t.Run("복구 탈출", func(t *testing.T) {
		dus := makeFailedDUSWithVersions(verNew, verNew)
		dip := makeCordonTestDIP()
		sm := newUpgradeSMWithRecorder(dus, dip, makeCordonedNode(jDUSNm, nil), makeNDRWithDriver(true, verNew),
			makePeerDUS(v1alpha1.UpgradeStateRequired))
		if _, _, err := sm.TransitionState(ctx, dus, dip); err != nil {
			t.Fatalf("TransitionState 실패: %v", err)
		}
		assertReleased(t, sm)
	})
	t.Run("Failed 광고 0 해제", func(t *testing.T) {
		dus := makeFailedDUS("nvidia")
		dip := makeCordonTestDIP()
		sm := newUpgradeSMWithRecorder(dus, dip, makeCordonedNode(jDUSNm, corev1.ResourceList{"nvidia.com/gpu": qty(0)}),
			makePeerDUS(v1alpha1.UpgradeStateRequired))
		if _, _, err := sm.TransitionState(ctx, dus, dip); err != nil {
			t.Fatalf("TransitionState 실패: %v", err)
		}
		assertReleased(t, sm)
	})
}

// ── 시험 11: 판정 뒤 해제는 자기 표식이 없거나 Failed 면 노드를 쓰지 않는다 ──────────
// 사이클을 닫은 상태는 매 판정 뒤 해제를 지난다. 자기 표식이 없으면 노드 조회만 하고 노드 쓰기도 같은 노드 DUS
// 목록 조회도 하지 않는다. Failed 는 판정 뒤 해제에서 빠지고 광고가 남아 있으면 handleFailed 가 cordon 을 둔다.
func TestTransitionState_ClosedStateRelease_LeavesNodeAlone(t *testing.T) {
	for _, tc := range []struct {
		name string
		dus  *v1alpha1.DriverUpgradeState
		node *corev1.Node
	}{
		{"표식 없는 schedulable 노드", makeJobDUS(v1alpha1.UpgradeStateIdle, verNew, verNew), makeUncordonedNode()},
		{"표식 없는 cordon", makeJobDUS(v1alpha1.UpgradeStateIdle, verNew, verNew), makeCordonedNode("", nil)},
		{"다른 DUS 표식 cordon", makeJobDUS(v1alpha1.UpgradeStateIdle, verNew, verNew), makeCordonedNode(jNode+"-furiosa", nil)},
		{"Failed 자기 표식·광고 남음", makeFailedDUS("nvidia"),
			makeCordonedNode(jDUSNm, corev1.ResourceList{"nvidia.com/gpu": qty(2)})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			dip := makeCordonTestDIP()
			nodeWrites, dusLists := 0, 0
			c := newFakeClient(&interceptor.Funcs{
				Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch,
					opts ...client.PatchOption) error {
					if _, ok := obj.(*corev1.Node); ok {
						nodeWrites++
					}
					return c.Patch(ctx, obj, patch, opts...)
				},
				Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
					if _, ok := obj.(*corev1.Node); ok {
						nodeWrites++
					}
					return c.Update(ctx, obj, opts...)
				},
				List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
					if _, ok := list.(*v1alpha1.DriverUpgradeStateList); ok {
						dusLists++
					}
					return c.List(ctx, list, opts...)
				},
			}, tc.dus, dip, tc.node)
			sm := &UpgradeStateMachine{Client: c, Recorder: record.NewFakeRecorder(64)}
			want := getNode(t, sm)

			if _, _, err := sm.TransitionState(ctx, tc.dus, dip); err != nil {
				t.Fatalf("TransitionState 실패: %v", err)
			}
			if nodeWrites != 0 || dusLists != 0 {
				t.Errorf("노드 쓰기 %d회·DUS 목록 조회 %d회, want 0·0", nodeWrites, dusLists)
			}
			if got := getNode(t, sm); got.Spec.Unschedulable != want.Spec.Unschedulable ||
				got.Annotations[cordonOwnerAnnotationKey] != want.Annotations[cordonOwnerAnnotationKey] {
				t.Errorf("Unschedulable=%v 표식=%q, want 그대로(%v·%q)", got.Spec.Unschedulable,
					got.Annotations[cordonOwnerAnnotationKey], want.Spec.Unschedulable, want.Annotations[cordonOwnerAnnotationKey])
			}
		})
	}
}

// ── 시험 12: 판정이 사이클을 열면 자기 cordon 은 그 사이클로 이어진다 ──────────
// Failed(광고 남음)로 cordon 을 쥔 DUS 를 지워 다시 만들면 같은 이름의 새 DUS 가 state "" 로 생긴다(운영 문서의 복구
// 절차). 드라이버가 아직 내려가 있으면 그 판정이 self-heal 사이클을 연다. 판정 앞에서 풀면 슬롯을 기다리는 동안 노드가
// 배치 가능해지므로, cordon 과 표식은 남아 있다가 새 사이클의 Uncordoning 이 푼다.
func TestTransitionState_RecreatedDUSOpeningCycle_KeepsCordon(t *testing.T) {
	ctx := context.Background()
	dus := makeNewDUS()
	dip := makeJobDIP(verNew, imgNew, true, true)
	sm := newUpgradeSMWithRecorder(dus, dip, makeCordonedNode(jDUSNm, corev1.ResourceList{"nvidia.com/gpu": qty(2)}),
		makeNDRWithDriver(false, verOld))

	if _, _, err := sm.TransitionState(ctx, dus, dip); err != nil {
		t.Fatalf("TransitionState 실패: %v", err)
	}
	if dus.Status.State != v1alpha1.UpgradeStateRequired {
		t.Fatalf("state=%q, want UpgradeRequired(self-heal 사이클)", dus.Status.State)
	}
	if n := getNode(t, sm); !n.Spec.Unschedulable || n.Annotations[cordonOwnerAnnotationKey] != jDUSNm {
		t.Errorf("Unschedulable=%v 표식=%q, want 새 사이클로 이어지는 cordon·표식 %q", n.Spec.Unschedulable,
			n.Annotations[cordonOwnerAnnotationKey], jDUSNm)
	}

	dus.Status.State = v1alpha1.UpgradeStateUncordoning
	if _, _, err := sm.handleUncordoning(ctx, dus); err != nil {
		t.Fatalf("Uncordoning 실패: %v", err)
	}
	assertReleased(t, sm)
}

// ── 시험 13: B 의 상태마다 A 의 세 해제 경로가 미루는지 ──────────
// A 는 B 가 슬롯을 쥔 상태일 때만 미룬다. 미룸 판정은 슬롯 계산과 같은 isActiveState 를 쓰므로 기대값은 그 함수를
// 부르지 않고 상태 목록으로 적는다. 슬롯 계산 때문에 isActiveState 를 바꾸면 이 시험이 미룸 판정의 변화를 잡는다.
func TestMixedNode_PeerStateMatrix(t *testing.T) {
	ctx := context.Background()
	deferring := map[string]bool{"PreFlight": true, "Cordoning": true, "Draining": true, "Upgrading": true,
		"Validating": true, "RebootRequired": true, "Rebooting": true, "Uncordoning": true, "Rollback": true}
	// 1.28 라인에는 HostAhead 상태가 없어 목록에 없는 값으로 다뤄진다.
	peerStates := []string{"", "Idle", "UpgradeRequired", "PreFlight", "Cordoning", "Draining", "Upgrading",
		"Validating", "RebootRequired", "Rebooting", "Uncordoning", "Rollback", "Failed", "UnverifiedVersion",
		"KernelNotAllowed", "PassthroughReserved", "HostAhead"}
	paths := []struct {
		name string
		make func() (*v1alpha1.DriverUpgradeState, []client.Object)
	}{
		{"Idle 정착", func() (*v1alpha1.DriverUpgradeState, []client.Object) {
			return makeJobDUS(v1alpha1.UpgradeStateIdle, verNew, verNew),
				[]client.Object{makeMixedNode(nil), makeNDRWithDriver(true, verNew)}
		}},
		{"Failed 광고 0 해제", func() (*v1alpha1.DriverUpgradeState, []client.Object) {
			return makeFailedDUS("nvidia"), []client.Object{makeMixedNode(corev1.ResourceList{"nvidia.com/gpu": qty(0)})}
		}},
		{"복구 탈출", func() (*v1alpha1.DriverUpgradeState, []client.Object) {
			return makeFailedDUSWithVersions(verNew, verNew),
				[]client.Object{makeMixedNode(nil), makeNDRWithDriver(true, verNew)}
		}},
	}
	for _, ps := range peerStates {
		for _, p := range paths {
			t.Run("B="+ps+"/"+p.name, func(t *testing.T) {
				dus, objs := p.make()
				dip := makeCordonTestDIP()
				sm := newUpgradeSMWithRecorder(append(objs, dus, dip, makePeerDUS(ps))...)
				if _, _, err := sm.TransitionState(ctx, dus, dip); err != nil {
					t.Fatalf("TransitionState 실패: %v", err)
				}
				if deferring[ps] {
					assertMixedNodeKept(t, sm)
				} else {
					assertReleased(t, sm)
				}
			})
		}
	}
}

// ── 시험 14: 사이클을 닫은 상태의 판정 뒤 해제는 cordon 주인을 가린다 ──────────
// A 의 상태와 cordon 주인(표식 없음, 다른 DUS, A)마다 노드 결과를 본다. 표식 없는 cordon(운영자 kubectl cordon, ACPP
// quiesce)과 다른 DUS 표식 cordon 은 그대로 두고, A 표식 cordon 은 푼다. Failed(광고 남음)는 판정 뒤 해제에서 빠져
// A 표식 cordon 도 남는다. 목표 버전이 verifiedVersions 밖이라 UnverifiedVersion 은 그 상태에 머문다.
func TestTransitionState_ClosedStateRelease_OwnerMatrix(t *testing.T) {
	ctx := context.Background()
	type row struct {
		name    string
		dus     func() *v1alpha1.DriverUpgradeState
		ndr     bool
		keepOwn bool
	}
	states := []string{"", "Idle", "UnverifiedVersion", "KernelNotAllowed", "PassthroughReserved"}
	rows := make([]row, 0, len(states)+1)
	for _, st := range states {
		rows = append(rows, row{"A=" + st, func() *v1alpha1.DriverUpgradeState { return makeJobDUS(st, verNew, verNew) }, true, false})
	}
	rows = append(rows, row{"A=Failed 광고 남음", func() *v1alpha1.DriverUpgradeState { return makeFailedDUS("nvidia") }, false, true})

	for _, r := range rows {
		for _, owner := range []string{"", jNode + "-furiosa", jDUSNm} {
			t.Run(r.name+"/표식="+owner, func(t *testing.T) {
				dus := r.dus()
				dip := makeCordonTestDIP()
				dip.Spec.VerifiedVersions = []string{"0.0.1"}
				objs := []client.Object{dus, dip, makeCordonedNode(owner, corev1.ResourceList{"nvidia.com/gpu": qty(2)})}
				if r.ndr {
					objs = append(objs, makeNDRWithDriver(true, verNew))
				}
				sm := newUpgradeSMWithRecorder(objs...)
				if _, _, err := sm.TransitionState(ctx, dus, dip); err != nil {
					t.Fatalf("TransitionState 실패: %v", err)
				}
				n := getNode(t, sm)
				wantCordon, wantOwner := true, owner
				if owner == jDUSNm && !r.keepOwn {
					wantCordon, wantOwner = false, ""
				}
				if n.Spec.Unschedulable != wantCordon || n.Annotations[cordonOwnerAnnotationKey] != wantOwner {
					t.Errorf("Unschedulable=%v 표식=%q, want %v·%q (state=%q)", n.Spec.Unschedulable,
						n.Annotations[cordonOwnerAnnotationKey], wantCordon, wantOwner, dus.Status.State)
				}
			})
		}
	}
}

// ── 시험 15: 판정이 오류로 끝나면 판정 뒤 해제를 하지 않는다 ──────────
// 다시 만든 DUS(state "")의 판정이 NDR 조회 오류로 사이클을 열기 전에 끝나면 판정 전후 상태가 모두 사이클을 닫은
// 상태여도 cordon 과 표식을 남긴다. 오류가 사라진 다음 판정이 self-heal 사이클을 열고 cordon 은 그 사이클로 이어진다.
func TestTransitionState_JudgmentError_KeepsCordon(t *testing.T) {
	ctx := context.Background()
	dus := makeNewDUS()
	dip := makeJobDIP(verNew, imgNew, true, true)
	failNDR := true
	c := newFakeClient(&interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object,
			opts ...client.GetOption) error {
			if _, ok := obj.(*v1alpha1.NodeDeviceReport); ok && failNDR {
				return errors.New("ndr boom")
			}
			return c.Get(ctx, key, obj, opts...)
		},
	}, dus, dip, makeCordonedNode(jDUSNm, corev1.ResourceList{"nvidia.com/gpu": qty(2)}), makeNDRWithDriver(false, verOld))
	sm := &UpgradeStateMachine{Client: c, Recorder: record.NewFakeRecorder(64)}

	if _, _, err := sm.TransitionState(ctx, dus, dip); err == nil {
		t.Fatalf("TransitionState 오류 없음, want NDR 조회 오류")
	}
	if n := getNode(t, sm); !n.Spec.Unschedulable || n.Annotations[cordonOwnerAnnotationKey] != jDUSNm {
		t.Errorf("Unschedulable=%v 표식=%q, want 판정 오류 때 cordon·표식 %q 유지", n.Spec.Unschedulable,
			n.Annotations[cordonOwnerAnnotationKey], jDUSNm)
	}

	failNDR = false
	if _, _, err := sm.TransitionState(ctx, dus, dip); err != nil {
		t.Fatalf("TransitionState 실패: %v", err)
	}
	if dus.Status.State != v1alpha1.UpgradeStateRequired {
		t.Fatalf("state=%q, want UpgradeRequired(self-heal 사이클)", dus.Status.State)
	}
	if n := getNode(t, sm); !n.Spec.Unschedulable || n.Annotations[cordonOwnerAnnotationKey] != jDUSNm {
		t.Errorf("Unschedulable=%v 표식=%q, want 새 사이클로 이어지는 cordon·표식 %q", n.Spec.Unschedulable,
			n.Annotations[cordonOwnerAnnotationKey], jDUSNm)
	}
}

// ── 시험 16: 판정 뒤 해제가 실패하면 바뀐 상태와 해제 오류를 함께 돌려준다 ──────────
// 다시 만든 DUS 가 목표 버전이 이미 로드된 노드에서 "" 에서 Idle 로 정착하면 판정 뒤 해제가 돈다. 같은 노드 DUS 목록
// 조회가 실패하면 해제 오류를 돌려주고 cordon 은 남는다. 호출자가 status 를 저장한 뒤 다음 판정(Idle 에서 Idle)이 푼다.
func TestTransitionState_ReleaseErrorAfterJudgment_RetriedNextPass(t *testing.T) {
	ctx := context.Background()
	dus := makeNewDUS()
	dip := makeJobDIP(verNew, imgNew, true, true)
	failList := true
	c := newFakeClient(&interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if _, ok := list.(*v1alpha1.DriverUpgradeStateList); ok && failList {
				return errors.New("list boom")
			}
			return c.List(ctx, list, opts...)
		},
	}, dus, dip, makeCordonedNode(jDUSNm, corev1.ResourceList{"nvidia.com/gpu": qty(2)}), makeNDRWithDriver(true, verNew))
	sm := &UpgradeStateMachine{Client: c, Recorder: record.NewFakeRecorder(64)}

	_, _, err := sm.TransitionState(ctx, dus, dip)
	if err == nil || !strings.Contains(err.Error(), "사이클 밖 상태의 자기 cordon 해제 실패") {
		t.Fatalf("err=%v, want 사이클 밖 상태의 자기 cordon 해제 실패", err)
	}
	if dus.Status.State != v1alpha1.UpgradeStateIdle {
		t.Errorf("state=%q, want Idle(판정이 바꾼 상태 유지)", dus.Status.State)
	}
	if n := getNode(t, sm); !n.Spec.Unschedulable || n.Annotations[cordonOwnerAnnotationKey] != jDUSNm {
		t.Errorf("Unschedulable=%v 표식=%q, want 해제 실패 때 cordon·표식 %q 유지", n.Spec.Unschedulable,
			n.Annotations[cordonOwnerAnnotationKey], jDUSNm)
	}

	if err := sm.Status().Update(ctx, dus); err != nil {
		t.Fatalf("status 저장 실패: %v", err)
	}
	failList = false
	if _, _, err := sm.TransitionState(ctx, dus, dip); err != nil {
		t.Fatalf("TransitionState 실패: %v", err)
	}
	assertReleased(t, sm)
}
