// ============================================================
// state_machine_rollback_request_test.go: 관리자 롤백 요청 어노테이션의 수용 시험
// 상세: Idle 에서 어노테이션을 보면 Rollback 으로 전이하며 어노테이션을 지우고, 전이 중 상태는
// 요청을 보류한다. 관리자 요청은 롤백 시도 횟수를 0 부터 다시 센다.
// 거부된 롤백은 사유(rollbackRefusal)가 Idle 복귀 뒤에도 남는다.
// 생성일: 2026-09-30 | 수정일: 2026-11-29
// ============================================================
package upgrade

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"kcloud-operator/api/v1alpha1"
)

// rollbackRequestTestVendor 는 이 파일의 시험들이 공유하는 벤더 리터럴이다(goconst).
const rollbackRequestTestVendor = "nvidia"

func TestTransitionStateHonorsRollbackRequestInIdle(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	state := &v1alpha1.DriverUpgradeState{
		ObjectMeta: metav1.ObjectMeta{Name: "n1-nvidia",
			Annotations: map[string]string{v1alpha1.RollbackRequestedAnnotation: "2026-09-30T00:00:00Z"}},
		Spec:   v1alpha1.DriverUpgradeStateSpec{NodeName: "n1", Vendor: rollbackRequestTestVendor, Model: "a30"},
		Status: v1alpha1.DriverUpgradeStateStatus{State: v1alpha1.UpgradeStateIdle, PreviousVersion: "575.64.03"},
	}
	fc := fake.NewClientBuilder().WithScheme(scheme).WithObjects(state).WithStatusSubresource(state).Build()
	m := &UpgradeStateMachine{Client: fc, Recorder: record.NewFakeRecorder(4)}
	policy := &v1alpha1.DriverInstallPolicy{}
	policy.Spec.Vendor = rollbackRequestTestVendor
	policy.Spec.Driver.Version = verOld
	if _, _, err := m.TransitionState(context.Background(), state, policy); err != nil {
		t.Fatalf("TransitionState: %v", err)
	}
	if state.Status.State != v1alpha1.UpgradeStateRollback {
		t.Fatalf("state = %s, want Rollback", state.Status.State)
	}
	var got v1alpha1.DriverUpgradeState
	if err := fc.Get(context.Background(), types.NamespacedName{Name: "n1-nvidia"}, &got); err != nil {
		t.Fatal(err)
	}
	if _, still := got.Annotations[v1alpha1.RollbackRequestedAnnotation]; still {
		t.Error("요청 어노테이션이 지워지지 않았다")
	}
}

// TestTransitionStateRollbackRequestRetriesAfterStatusPersistFailure 는 상태 전이(Rollback)
// 영속이 실패하면 어노테이션이 지워지지 않고 남아, 다음 reconcile(새 Get 으로 시작)이 같은
// 요청을 다시 전이 시도하는지 본다 — 어노테이션을 먼저 지우고 상태 영속을 나중에 하면, 영속이
// 실패했을 때 요청 신호가 사라진 채 상태만 Idle 로 멈춰 재시도할 방법이 없어진다.
func TestTransitionStateRollbackRequestRetriesAfterStatusPersistFailure(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	seed := &v1alpha1.DriverUpgradeState{
		ObjectMeta: metav1.ObjectMeta{Name: "n1-nvidia",
			Annotations: map[string]string{v1alpha1.RollbackRequestedAnnotation: "2026-09-30T00:00:00Z"}},
		Spec:   v1alpha1.DriverUpgradeStateSpec{NodeName: "n1", Vendor: rollbackRequestTestVendor, Model: "a30"},
		Status: v1alpha1.DriverUpgradeStateStatus{State: v1alpha1.UpgradeStateIdle, PreviousVersion: "575.64.03"},
	}
	var statusUpdateCalls int
	fc := fake.NewClientBuilder().WithScheme(scheme).WithObjects(seed).WithStatusSubresource(seed).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourceUpdate: func(ctx context.Context, cl client.Client, subResourceName string,
				obj client.Object, opts ...client.SubResourceUpdateOption) error {
				if subResourceName == "status" {
					statusUpdateCalls++
					if statusUpdateCalls == 1 {
						return errors.New("simulated status persist failure")
					}
				}
				return cl.SubResource(subResourceName).Update(ctx, obj, opts...)
			},
		}).Build()
	m := &UpgradeStateMachine{Client: fc, Recorder: record.NewFakeRecorder(4)}
	policy := &v1alpha1.DriverInstallPolicy{}
	policy.Spec.Vendor = rollbackRequestTestVendor
	policy.Spec.Driver.Version = verOld
	ctx := context.Background()

	// 1차 reconcile: 상태 영속(Status().Update)이 실패한다.
	var first v1alpha1.DriverUpgradeState
	if err := fc.Get(ctx, types.NamespacedName{Name: "n1-nvidia"}, &first); err != nil {
		t.Fatal(err)
	}
	if _, _, err := m.TransitionState(ctx, &first, policy); err == nil {
		t.Fatal("상태 영속 실패가 TransitionState 에러로 전파되지 않았다")
	}

	var afterFail v1alpha1.DriverUpgradeState
	if err := fc.Get(ctx, types.NamespacedName{Name: "n1-nvidia"}, &afterFail); err != nil {
		t.Fatal(err)
	}
	if afterFail.Status.State != v1alpha1.UpgradeStateIdle {
		t.Fatalf("영속 실패했는데 저장된 state 가 바뀜: got=%s", afterFail.Status.State)
	}
	if _, has := afterFail.Annotations[v1alpha1.RollbackRequestedAnnotation]; !has {
		t.Fatal("상태 영속 실패했는데 요청 어노테이션이 지워졌다 — 재시도 트리거 소실")
	}

	// 2차 reconcile: 새로 Get 한 객체로 다시 시도 — 이번엔 통과한다.
	var second v1alpha1.DriverUpgradeState
	if err := fc.Get(ctx, types.NamespacedName{Name: "n1-nvidia"}, &second); err != nil {
		t.Fatal(err)
	}
	if _, _, err := m.TransitionState(ctx, &second, policy); err != nil {
		t.Fatalf("재시도 TransitionState: %v", err)
	}

	var final v1alpha1.DriverUpgradeState
	if err := fc.Get(ctx, types.NamespacedName{Name: "n1-nvidia"}, &final); err != nil {
		t.Fatal(err)
	}
	if final.Status.State != v1alpha1.UpgradeStateRollback {
		t.Fatalf("재시도 후 state = %s, want Rollback", final.Status.State)
	}
	if _, still := final.Annotations[v1alpha1.RollbackRequestedAnnotation]; still {
		t.Error("재시도가 성공했는데 요청 어노테이션이 남아있다")
	}
}

// TestTransitionStateDefersRollbackRequestDuringTransition 은 전이 중(Idle·Failed 가 아닌)
// 상태에서는 롤백 요청 어노테이션이 있어도 즉시 Rollback 으로 전이하지 않고, 어노테이션도
// 지우지 않은 채 원래 진행 중이던 전이(switch 분기)를 그대로 흘려보내는지 본다. CLI 가 먼저
// 거절하지만, kubectl 로 어노테이션을 직접 붙이는 경로에서는 이 분기가 유일한 방어선이다.
func TestTransitionStateDefersRollbackRequestDuringTransition(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	state := &v1alpha1.DriverUpgradeState{
		ObjectMeta: metav1.ObjectMeta{Name: "n1-nvidia",
			Annotations: map[string]string{v1alpha1.RollbackRequestedAnnotation: "2026-09-30T00:00:00Z"}},
		Spec:   v1alpha1.DriverUpgradeStateSpec{NodeName: "n1", Vendor: rollbackRequestTestVendor, Model: "a30"},
		Status: v1alpha1.DriverUpgradeStateStatus{State: v1alpha1.UpgradeStateDraining},
	}
	fc := fake.NewClientBuilder().WithScheme(scheme).WithObjects(state).WithStatusSubresource(state).Build()
	m := &UpgradeStateMachine{Client: fc, Recorder: record.NewFakeRecorder(4)}
	// UpgradePolicy 가 nil 이면 handleDraining 이 drain 없이 바로 Upgrading 으로 넘어간다 —
	// 이 시험은 어노테이션 분기만 보면 되므로 나머지 경로는 최소 구성으로 둔다.
	policy := &v1alpha1.DriverInstallPolicy{}
	policy.Spec.Vendor = rollbackRequestTestVendor

	if _, _, err := m.TransitionState(context.Background(), state, policy); err != nil {
		t.Fatalf("TransitionState: %v", err)
	}
	if state.Status.State == v1alpha1.UpgradeStateRollback {
		t.Fatal("전이 중인데 롤백 요청이 즉시 Rollback 으로 전이시켰다")
	}
	if state.Status.State != v1alpha1.UpgradeStateUpgrading {
		t.Fatalf("어노테이션 분기가 기존 전이(Draining→Upgrading)를 막았다: got=%s", state.Status.State)
	}

	var got v1alpha1.DriverUpgradeState
	if err := fc.Get(context.Background(), types.NamespacedName{Name: "n1-nvidia"}, &got); err != nil {
		t.Fatal(err)
	}
	if _, has := got.Annotations[v1alpha1.RollbackRequestedAnnotation]; !has {
		t.Error("전이 중인데 요청 어노테이션이 지워졌다")
	}
}

func TestRollbackRequestAcceptedStates(t *testing.T) {
	for state, want := range map[string]bool{
		"": true, v1alpha1.UpgradeStateIdle: true, v1alpha1.UpgradeStateFailed: true,
		v1alpha1.UpgradeStateUpgrading: false, v1alpha1.UpgradeStateDraining: false, v1alpha1.UpgradeStateRollback: false,
	} {
		if got := v1alpha1.RollbackRequestAccepted(state); got != want {
			t.Errorf("RollbackRequestAccepted(%q) = %v, want %v", state, got, want)
		}
	}
}

// 롤백 소진(MaxRollbackAttempts 초과)으로 Failed 가 된 노드에 관리자가 롤백을 요청하면 시도 횟수를 0 부터 다시 센다 —
// 지난 횟수를 물려받으면 rollback Job 을 만들기도 전에 곧바로 "롤백 3회 초과" Failed 로 돌아간다.
func TestRollbackRequestRestartsAttemptCount(t *testing.T) {
	ctx := context.Background()
	dus := makeJobDUS(v1alpha1.UpgradeStateFailed, verOld, verNew)
	dus.Annotations = map[string]string{v1alpha1.RollbackRequestedAnnotation: "2026-11-29T00:00:00Z"}
	dus.Status.PreviousVersion = verOld
	dus.Status.RollbackAttempts = 4 // 기본 상한 3 을 넘겨 소진된 상태
	dip := makeAptJobDIP(verNew)
	sm := newUpgradeSMWithRecorder(dus, dip)

	for i := 0; i < 2; i++ { // 요청 수용 → rollback Job 생성
		if _, _, err := sm.TransitionState(ctx, dus, dip); err != nil {
			t.Fatalf("TransitionState: %v", err)
		}
	}
	if dus.Status.State != v1alpha1.UpgradeStateValidating || dus.Status.RollbackAttempts != 1 {
		t.Errorf("state=%s attempts=%d message=%q — 새 롤백이 시작돼야 한다", dus.Status.State,
			dus.Status.RollbackAttempts, dus.Status.Message)
	}
}

// 관리자 롤백이 거부되면(되돌릴 이미지를 고르지 못함) 사유가 status.rollbackRefusal 에 남는다 — 상태는 Failed 를 거쳐
// Idle 로 돌아오고 message 도 복구 확인으로 바뀌어 그것만으로는 거부를 알 수 없다. 사유 앞에는 거부된 롤백(관리자 요청
// 값, 자동 롤백이면 Rollback 진입 시각)이 붙는다. 롤백이 시작되거나 새 사이클이 열리면 지운다.
func TestRefusedAdminRollbackStaysVisible(t *testing.T) {
	ctx := context.Background()
	const requestedAt = "2026-11-29T00:00:00Z"
	pol := bakedPolicy("reg/tt:" + ttHeld + "-t1-b2") // 규칙 밖 태그: 설치 기록이 없으면 이전 이미지를 고르지 못한다
	pol.Spec.Driver.Version = ttHeld
	dus := makeJobDUS(v1alpha1.UpgradeStateIdle, ttHeld, ttHeld)
	dus.Annotations = map[string]string{v1alpha1.RollbackRequestedAnnotation: requestedAt}
	dus.Status.PreviousVersion = ttRestored
	sm := newUpgradeSMWithRecorder(dus, pol, makeUncordonedNode(), makeNDRWithDriver(true, ttHeld))

	for i := 0; i < 3; i++ { // 요청 수용 → 롤백 거부(Failed) → 복구 확인(Idle)
		if _, _, err := sm.TransitionState(ctx, dus, pol); err != nil {
			t.Fatalf("TransitionState: %v", err)
		}
	}
	if dus.Status.State != v1alpha1.UpgradeStateIdle ||
		!strings.HasPrefix(dus.Status.RollbackRefusal, "관리자 요청 롤백("+requestedAt+") — 이전 버전 "+ttRestored) {
		t.Fatalf("state=%s refusal=%q message=%q, want Idle·요청 값이 붙은 거부 사유", dus.Status.State,
			dus.Status.RollbackRefusal, dus.Status.Message)
	}

	// 설치 기록이 생겨 이미지를 고를 수 있으면 롤백이 시작되고 사유를 지운다.
	dus.Status.State = v1alpha1.UpgradeStateRollback
	dus.Status.LastInstalledImage, dus.Status.LastInstalledVersion = recordedT1Image, ttRestored
	if _, _, err := sm.handleRollbackJob(ctx, dus, pol); err != nil {
		t.Fatalf("handleRollbackJob: %v", err)
	}
	if dus.Status.State != v1alpha1.UpgradeStateValidating || dus.Status.RollbackRefusal != "" {
		t.Errorf("state=%s refusal=%q, want Validating·빈 사유", dus.Status.State, dus.Status.RollbackRefusal)
	}

	// 되돌릴 이전 버전이 없는 거부도 남긴다. 관리자 요청이 아닌 롤백은 Rollback 진입 시각을 붙인다 — 지난 관리자 요청을
	// 받은 적이 있어도(ConsumedRollbackRequest) 상태 메시지가 그 요청의 전이 메시지가 아니면 자동 롤백이다.
	noPrev := makeJobDUS(v1alpha1.UpgradeStateRollback, ttHeld, ttHeld)
	noPrev.Status.ConsumedRollbackRequest = requestedAt
	want := "자동 롤백(" + noPrev.Status.LastTransitionTime.UTC().Format(time.RFC3339) + ") — " + refusalNoPreviousVersion
	if _, _, err := newUpgradeSMWithRecorder(noPrev, pol).handleRollbackJob(ctx, noPrev, pol); err != nil {
		t.Fatalf("handleRollbackJob: %v", err)
	}
	if noPrev.Status.State != v1alpha1.UpgradeStateFailed || noPrev.Status.RollbackRefusal != want {
		t.Errorf("state=%s refusal=%q, want Failed·%q", noPrev.Status.State, noPrev.Status.RollbackRefusal, want)
	}

	// 새 사이클이 열려도 지난 거부 사유를 지운다.
	idle := makeJobDUS(v1alpha1.UpgradeStateIdle, verOld, verNew)
	idle.Status.LastTransitionTime = metav1.NewTime(time.Now().Add(-time.Minute)) // IdleCooldown 밖
	idle.Status.RollbackRefusal = refusalNoPreviousVersion
	dip := makeAptJobDIP(verNew)
	sm2 := newUpgradeSMWithRecorder(idle, dip, makeUncordonedNode(), makeNDRWithDriver(true, verOld))
	if _, _, err := sm2.TransitionState(ctx, idle, dip); err != nil {
		t.Fatalf("TransitionState: %v", err)
	}
	if idle.Status.State != v1alpha1.UpgradeStateRequired || idle.Status.RollbackRefusal != "" {
		t.Errorf("state=%s refusal=%q, want UpgradeRequired·빈 사유", idle.Status.State, idle.Status.RollbackRefusal)
	}
}

// daemonset 모드도 롤백이 시작되지 못한 사유를 남기고, 롤백 이미지를 패치하면 지운다.
func TestHandleRollback_DaemonSetRecordsRefusal(t *testing.T) {
	const vendor, model = "furiosa", "rngd"
	const auto = "자동 롤백(2026-11-29T01:02:03Z) — " // 아래 DUS 의 Rollback 진입 시각
	for _, c := range []struct {
		name, prevVersion, prevImage, target, want string
	}{
		{"이전 버전 없음", "", "", "", auto + refusalNoPreviousVersion},
		{"검증 이미지 없음", "535.288", "", "previousValidated", auto + refusalNoValidatedImage},
		{"롤백 시작", "535.288", rolledBackImage, "", ""},
	} {
		dus := makeRollbackDUS("k8s-worker1-"+vendor, "k8s-worker1", vendor, 0)
		dus.Status.LastTransitionTime = metav1.NewTime(time.Date(2026, 11, 29, 1, 2, 3, 0, time.UTC))
		dus.Spec.Model = model
		dus.Status.PreviousVersion, dus.Status.PreviousImage = c.prevVersion, c.prevImage
		dus.Status.RollbackRefusal = "지난 거부"
		dip := makeRollbackDIP(vendor+"-generic", vendor, 3)
		dip.Spec.UpgradePolicy.RollbackTarget = c.target
		sm := newUpgradeSMWithRecorder(dus, dip, makeDriverDS(vendor, model, "reg/fu:2026.1.0-v1"))
		if _, _, err := sm.handleRollback(context.Background(), dus, dip); err != nil {
			t.Fatalf("%s: handleRollback: %v", c.name, err)
		}
		if dus.Status.RollbackRefusal != c.want {
			t.Errorf("%s: rollbackRefusal=%q, want %q", c.name, dus.Status.RollbackRefusal, c.want)
		}
	}
}
