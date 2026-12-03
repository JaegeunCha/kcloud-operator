// ============================================================
// state_machine_hostahead_test.go: 호스트 상위 버전 판정(HostAhead 종점) 시험(1.28 라인)
// 상세: 정책 버전·allowDowngrade·호스트 로드 버전 조합별로 Idle(일부 행은 HostAhead)부터 진행해 멈춘 상태와 install Job·
//       cordon 유무를 고정한다. K8s 1.28 클러스터 확인 상황, 종점 탈출·목표 갱신, 호스트 관측이 빈 동안 머묾·정책 변경·
//       사이클 앞 종점, 판정 뒤 자기 cordon 해제(혼재 노드·종점 탈출 포함), Failed 복구 탈출 뒤 진입을 따로 본다.
//       `go test ./internal/upgrade -run TestHostAheadDecisionTable -v` 가 판정표를 출력한다.
// 생성일: 2026-12-03 | 수정일: 2026-12-03
// ============================================================

package upgrade

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1alpha1 "kcloud-operator/api/v1alpha1"
)

const (
	vmHost   = "580.178.04" // K8s 1.28 클러스터 확인 때 호스트에 로드된 버전
	vmPolicy = "580.159.03" // 그때의 정책 버전
	k515     = "5.15.0-179-generic"
)

var nvVerified = []string{"580.126.09", "580.142", vmPolicy, vmHost, "590.48.01"}

type hostAheadCase struct {
	id             string
	daemonset      bool // Mode="" (daemonset). 아니면 Job 모드 apt 설치기
	policy         string
	allowDowngrade bool
	autoUpgrade    bool
	trackOnly      bool
	verified       []string
	allowlist      []string
	kernel         string
	host           string // NDR 에 보고된 이 벤더 장치의 드라이버 버전("" 이면 드라이버 없음)
	hostUnloaded   bool   // host 버전이 보고됐지만 모듈이 로드되지 않음
	binding        string // NDR driverBinding("vfio-pci" 면 passthrough 예약)
	otherVendor    string // 이 버전으로 로드된 다른 벤더 장치를 목록 맨 앞에 둔다
	fresh          bool   // 컨트롤러가 막 만든 DUS(상태·현재 버전 빈 값)
	from           string // 시작 상태(빈 값이면 Idle)
	noNDR          bool   // NDR 이 없음
	wantState      string
}

func hostAheadFixtures(c hostAheadCase) (*v1alpha1.DriverUpgradeState, *v1alpha1.DriverInstallPolicy, []client.Object) {
	dip := makeAptJobDIP(c.policy)
	if c.daemonset {
		dip.Spec.Driver.Mode = ""
		dip.Spec.Driver.Installer = ""
	}
	dip.Spec.Driver.AllowDowngrade = c.allowDowngrade
	dip.Spec.Driver.TrackOnly = c.trackOnly
	dip.Spec.Driver.SkipOnPassthrough = true // 차트 기본값
	dip.Spec.VerifiedVersions = c.verified
	dip.Spec.KernelAllowlist = c.allowlist
	dip.Spec.UpgradePolicy.AutoUpgrade = c.autoUpgrade
	dip.Spec.UpgradePolicy.IdleCooldownSeconds = int32Ptr(0)

	// 정책 변경 뒤 컨트롤러가 Idle DUS 에 맞춰 둔 값(현재=호스트, 목표=정책)에서 시작한다.
	dus := makeJobDUS(v1alpha1.UpgradeStateIdle, c.host, c.policy)
	if c.from != "" {
		dus.Status.State = c.from
	}
	if c.fresh {
		dus = makeNewDUS()
	}
	ndr := makeNDRWithDriver(c.host != "" && !c.hostUnloaded, c.host)
	ndr.Status.Devices[0].DriverBinding = c.binding
	if c.otherVendor != "" {
		ndr.Status.Devices = append([]v1alpha1.DeviceEntry{{
			Vendor: "furiosa", Model: jModel, DriverVersion: c.otherVendor, DriverLoaded: true,
		}}, ndr.Status.Devices...)
	}
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: jNode},
		Status: corev1.NodeStatus{
			NodeInfo:   corev1.NodeSystemInfo{KernelVersion: c.kernel},
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}
	objs := []client.Object{dus, dip, node}
	if !c.noNDR {
		objs = append(objs, ndr)
	}
	return dus, dip, objs
}

// hostAheadStops 는 판정표가 진행을 멈추는 상태다. Cordoning 은 cordon 직전이라 사이클이 열린 것으로 본다.
var hostAheadStops = map[string]bool{
	v1alpha1.UpgradeStateHostAhead: true, v1alpha1.UpgradeStateUnverifiedVersion: true,
	v1alpha1.UpgradeStateKernelNotAllowed: true, v1alpha1.UpgradeStatePassthroughReserved: true,
	v1alpha1.UpgradeStateCordoning: true,
}

// runUntilStop 은 TransitionState 를 멈춤 상태나 같은 상태 반복까지 돌리고 거친 상태 경로를 돌려준다.
func runUntilStop(t *testing.T, sm *UpgradeStateMachine, dus *v1alpha1.DriverUpgradeState,
	dip *v1alpha1.DriverInstallPolicy) []string {
	t.Helper()
	trail := []string{orDash(dus.Status.State)}
	for i := 0; i < 12; i++ {
		prev := dus.Status.State
		if _, _, err := sm.TransitionState(context.Background(), dus, dip); err != nil {
			t.Fatalf("TransitionState: %v", err)
		}
		if dus.Status.State != prev {
			trail = append(trail, dus.Status.State)
		}
		if hostAheadStops[dus.Status.State] || (dus.Status.State == prev && i > 0) {
			break
		}
	}
	return trail
}

func TestHostAheadDecisionTable(t *testing.T) {
	allow := []string{"5.15.*", "6.8.*"}
	cases := []hostAheadCase{
		{id: "vm128", policy: vmPolicy, autoUpgrade: true, verified: nvVerified, allowlist: allow, kernel: k515, host: vmHost,
			wantState: v1alpha1.UpgradeStateHostAhead},
		{id: "vm128-allow-downgrade", policy: vmPolicy, allowDowngrade: true, autoUpgrade: true, verified: nvVerified, allowlist: allow, kernel: k515, host: vmHost,
			wantState: v1alpha1.UpgradeStateCordoning},
		{id: "same-version", policy: vmHost, autoUpgrade: true, verified: nvVerified, allowlist: allow, kernel: k515, host: vmHost,
			wantState: v1alpha1.UpgradeStateIdle},
		{id: "policy-above-host", policy: vmHost, autoUpgrade: true, verified: nvVerified, allowlist: allow, kernel: k515, host: vmPolicy,
			wantState: v1alpha1.UpgradeStateCordoning},
		{id: "new-dus", fresh: true, policy: vmPolicy, autoUpgrade: true, verified: nvVerified, allowlist: allow, kernel: k515, host: vmHost,
			wantState: v1alpha1.UpgradeStateHostAhead},
		{id: "daemonset", daemonset: true, policy: vmPolicy, autoUpgrade: true, verified: nvVerified, allowlist: allow, kernel: k515, host: vmHost,
			wantState: v1alpha1.UpgradeStateHostAhead},
		{id: "autoupgrade-off", policy: vmPolicy, verified: nvVerified, allowlist: allow, kernel: k515, host: vmHost,
			wantState: v1alpha1.UpgradeStateHostAhead},
		{id: "unverified-below-host", policy: "570.195.03", autoUpgrade: true, verified: nvVerified, allowlist: allow, kernel: k515, host: vmHost,
			wantState: v1alpha1.UpgradeStateHostAhead},
		{id: "unverified-above-host", policy: "580.200.00", autoUpgrade: true, verified: nvVerified, allowlist: allow, kernel: k515, host: vmHost,
			wantState: v1alpha1.UpgradeStateUnverifiedVersion},
		{id: "kernel-not-allowed", policy: vmPolicy, autoUpgrade: true, verified: nvVerified, allowlist: allow, kernel: "6.11.0-29-generic", host: vmHost,
			wantState: v1alpha1.UpgradeStateHostAhead},
		{id: "passthrough-no-driver", policy: vmPolicy, autoUpgrade: true, verified: nvVerified, allowlist: allow, kernel: k515, binding: "vfio-pci",
			wantState: v1alpha1.UpgradeStatePassthroughReserved},
		// HostAhead 판정 이력이 없는 Idle 은 미로드 장치를 self-heal 사이클로 다룬다(종전과 같음). HostAhead 에 머물던 DUS 는
		// 관측이 비어도(모듈 미로드·NDR 없음) 정책이 그대로면 머문다. 다만 장치가 vfio-pci 에 바인딩되거나(detector 가 모듈
		// 미로드로 보고) 커널이 허용 목록 밖이면 Idle 을 거쳐 그 종점으로 간다.
		{id: "host-unloaded", policy: vmPolicy, autoUpgrade: true, verified: nvVerified, allowlist: allow, kernel: k515, host: vmHost, hostUnloaded: true,
			wantState: v1alpha1.UpgradeStateCordoning},
		{id: "hostahead-host-unloaded", from: v1alpha1.UpgradeStateHostAhead, policy: vmPolicy, autoUpgrade: true, verified: nvVerified, allowlist: allow, kernel: k515, host: vmHost, hostUnloaded: true,
			wantState: v1alpha1.UpgradeStateHostAhead},
		{id: "hostahead-no-ndr", from: v1alpha1.UpgradeStateHostAhead, policy: vmPolicy, autoUpgrade: true, verified: nvVerified, allowlist: allow, kernel: k515, host: vmHost, noNDR: true,
			wantState: v1alpha1.UpgradeStateHostAhead},
		{id: "hostahead-to-passthrough", from: v1alpha1.UpgradeStateHostAhead, policy: vmPolicy, autoUpgrade: true, verified: nvVerified, allowlist: allow, kernel: k515, host: vmHost, hostUnloaded: true, binding: "vfio-pci",
			wantState: v1alpha1.UpgradeStatePassthroughReserved},
		{id: "hostahead-kernel-not-allowed", from: v1alpha1.UpgradeStateHostAhead, policy: vmPolicy, autoUpgrade: true, verified: nvVerified, allowlist: []string{"6.8.*"}, kernel: k515, host: vmHost, hostUnloaded: true,
			wantState: v1alpha1.UpgradeStateKernelNotAllowed},
		{id: "two-part-policy", policy: "580.142", autoUpgrade: true, verified: nvVerified, allowlist: allow, kernel: k515, host: vmPolicy,
			wantState: v1alpha1.UpgradeStateHostAhead},
		{id: "two-part-host", policy: vmPolicy, autoUpgrade: true, verified: nvVerified, allowlist: allow, kernel: k515, host: "580.142",
			wantState: v1alpha1.UpgradeStateCordoning},
		// revision 만 높은 호스트는 판정하지 않는다(설치기는 dpkg 비교라 거부한다 — hostDriverAhead 주석).
		// revision 이 붙은 버전(Furiosa 형식)도 점으로 나뉜 숫자로 비교한다.
		{id: "revision-versions", policy: "1.9.9-3", autoUpgrade: true, allowlist: allow, kernel: k515, host: "1.10.0-1",
			wantState: v1alpha1.UpgradeStateHostAhead},
		{id: "revision-only", policy: "580.159.03-1ubuntu1", autoUpgrade: true, allowlist: allow, kernel: k515, host: "580.159.03-2ubuntu1",
			wantState: v1alpha1.UpgradeStateCordoning},
		{id: "branch-only-policy", policy: "580", autoUpgrade: true, allowlist: allow, kernel: k515, host: vmHost,
			wantState: v1alpha1.UpgradeStateCordoning},
		{id: "unparseable-host", policy: vmPolicy, autoUpgrade: true, allowlist: allow, kernel: k515, host: "weird",
			wantState: v1alpha1.UpgradeStateCordoning},
		{id: "other-vendor-ahead", policy: vmPolicy, autoUpgrade: true, verified: nvVerified, allowlist: allow, kernel: k515, host: "580.126.09", otherVendor: "2026.3.1",
			wantState: v1alpha1.UpgradeStateCordoning},
		{id: "track-only", trackOnly: true, policy: vmPolicy, autoUpgrade: true, verified: nvVerified, allowlist: allow, kernel: k515, host: vmHost,
			wantState: v1alpha1.UpgradeStateIdle},
	}

	table := make([]string, 0, len(cases))
	for _, c := range cases {
		dus, dip, objs := hostAheadFixtures(c)
		sm := newUpgradeSMWithRecorder(objs...)
		trail := runUntilStop(t, sm, dus, dip)
		jobs := installJobCount(t, sm)
		cordoned := getNode(t, sm).Spec.Unschedulable
		events := strings.Join(drainEvents(sm), "\n")
		table = append(table, fmt.Sprintf("| %s | %s | %v | %s | %s | %d | %v | %s |", c.id, c.policy, c.allowDowngrade,
			orDash(c.host), strings.Join(trail, "→"), jobs, cordoned, dus.Status.Message))

		if dus.Status.State != c.wantState {
			t.Errorf("%s: state=%q, 기대 %q (경로 %s, message %q)", c.id, dus.Status.State, c.wantState,
				strings.Join(trail, "→"), dus.Status.Message)
		}
		if jobs != 0 || cordoned {
			t.Errorf("%s: 판정 단계에서 install Job %d개·cordon=%v", c.id, jobs, cordoned)
		}
		if c.wantState != v1alpha1.UpgradeStateHostAhead {
			if strings.Contains(events, "HostDriverAhead") {
				t.Errorf("%s: HostAhead 가 아닌데 HostDriverAhead 이벤트가 나왔다", c.id)
			}
			continue
		}
		if c.from == v1alpha1.UpgradeStateHostAhead {
			// 머무는 판정이다. 진입 이벤트를 다시 내지 않고 사유에 관측 없음, 마지막 관측 호스트 버전, 정책 버전을 적는다.
			if strings.Contains(events, "HostDriverAhead") || !strings.Contains(dus.Status.Message, "관측되지 않는다") ||
				!strings.Contains(dus.Status.Message, c.host) || !strings.Contains(dus.Status.Message, c.policy) ||
				dus.Status.DesiredVersion != c.policy {
				t.Errorf("%s: message=%q desired=%q events=%q, 관측 없음 사유·이벤트 없음 기대",
					c.id, dus.Status.Message, dus.Status.DesiredVersion, events)
			}
			continue
		}
		if !strings.Contains(dus.Status.Message, c.host) || !strings.Contains(dus.Status.Message, c.policy) ||
			!strings.Contains(events, "HostDriverAhead") || dus.Status.DesiredVersion != c.policy {
			t.Errorf("%s: message=%q desired=%q events=%q, 호스트·정책 버전을 담은 사유와 HostDriverAhead 이벤트 기대",
				c.id, dus.Status.Message, dus.Status.DesiredVersion, events)
		}
	}
	t.Log("\n| 사례 | 정책 | allowDowngrade | 호스트 | 경로 | install Job | cordon | DUS message |\n|---|---|---|---|---|---|---|---|\n" +
		strings.Join(table, "\n"))
}

// K8s 1.28 클러스터 확인 상황: 580.178.04 가 로드된 노드에서 정책을 580.159.03(allowDowngrade=false)으로 내리면 전에는
// cordon·drain 뒤 설치기가 다운그레이드를 거부하고 검증 시한 10분 뒤 롤백했다(cordon 약 16분). 이제 컨트롤러가 정책
// 변경을 Idle DUS 에 맞춘 직후(LastTransitionTime=지금, 쿨다운 기본값 안)에도 첫 판정에서 HostAhead 로 멈추고, 이후
// 판정에서도 install Job·cordon 없이 머물며 경고 이벤트는 진입 때 한 번만 낸다.
func TestHostAhead_VM128_StopsBeforeCycle(t *testing.T) {
	dip := makeAptJobDIP(vmPolicy)
	dip.Spec.VerifiedVersions = nvVerified
	dip.Spec.KernelAllowlist = []string{"5.15.*", "6.8.*"}
	dus := makeJobDUS(v1alpha1.UpgradeStateIdle, vmHost, vmPolicy)
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: jNode},
		Status: corev1.NodeStatus{
			NodeInfo:   corev1.NodeSystemInfo{KernelVersion: k515},
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}
	sm := newUpgradeSMWithRecorder(dus, dip, makeNDRWithDriver(true, vmHost), node)
	ctx := context.Background()

	for i := 0; i < 5; i++ {
		_, after, err := sm.TransitionState(ctx, dus, dip)
		if err != nil {
			t.Fatalf("pass %d: %v", i, err)
		}
		if dus.Status.State != v1alpha1.UpgradeStateHostAhead {
			t.Fatalf("pass %d: state=%q, HostAhead 기대", i, dus.Status.State)
		}
		if i > 0 && after != 60*time.Second {
			t.Errorf("pass %d: requeueAfter=%v, 60s 기대", i, after)
		}
	}
	if n := installJobCount(t, sm); n != 0 {
		t.Errorf("install Job %d개, 0 기대", n)
	}
	if getNode(t, sm).Spec.Unschedulable {
		t.Error("노드가 cordon 됐다")
	}
	warned := 0
	for _, e := range drainEvents(sm) {
		if strings.Contains(e, "HostDriverAhead") {
			warned++
		}
	}
	if warned != 1 {
		t.Errorf("HostDriverAhead 이벤트 %d번, 진입 때 1번 기대", warned)
	}
	for _, want := range []string{vmHost, vmPolicy, "allowDowngrade"} {
		if !strings.Contains(dus.Status.Message, want) {
			t.Errorf("message=%q 에 %q 없음", dus.Status.Message, want)
		}
	}
	if dus.Status.CurrentVersion != vmHost || dus.Status.DesiredVersion != vmPolicy || dus.Status.PreviousVersion != "" {
		t.Errorf("current=%q desired=%q previous=%q, 사이클 입력이 바뀌면 안 된다",
			dus.Status.CurrentVersion, dus.Status.DesiredVersion, dus.Status.PreviousVersion)
	}
}

// 종점에 머무는 동안 정책이 바뀌어도 여전히 호스트가 높으면 목표·사유를 새 정책 값으로 맞추고, 정책이 호스트 이상으로
// 오르거나 allowDowngrade 를 켜거나 호스트가 정책 이하로 내려가면 Idle 로 돌아가 다시 판정받는다.
func TestHostAhead_ExitAndRefresh(t *testing.T) {
	ctx := context.Background()
	newSM := func(dip *v1alpha1.DriverInstallPolicy, host string) (*UpgradeStateMachine, *v1alpha1.DriverUpgradeState) {
		dus := makeJobDUS(v1alpha1.UpgradeStateHostAhead, vmHost, vmPolicy)
		return newUpgradeSMWithRecorder(dus, dip, makeNDRWithDriver(true, host)), dus
	}

	t.Run("정책이 바뀌어도 여전히 높음", func(t *testing.T) {
		const lower = "580.173.02"
		dip := makeAptJobDIP(lower)
		sm, dus := newSM(dip, vmHost)
		if _, _, err := sm.TransitionState(ctx, dus, dip); err != nil {
			t.Fatal(err)
		}
		if dus.Status.State != v1alpha1.UpgradeStateHostAhead || dus.Status.DesiredVersion != lower ||
			!strings.Contains(dus.Status.Message, lower) {
			t.Errorf("state=%q desired=%q message=%q, HostAhead·새 목표 %s 기대", dus.Status.State,
				dus.Status.DesiredVersion, dus.Status.Message, lower)
		}
	})
	for _, tc := range []struct {
		name  string
		dip   *v1alpha1.DriverInstallPolicy
		host  string
		after string // Idle 다음 판정의 상태
	}{
		{"정책 상향", makeAptJobDIP(vmHost), vmHost, v1alpha1.UpgradeStateIdle},
		{"allowDowngrade 켬", func() *v1alpha1.DriverInstallPolicy {
			d := makeAptJobDIP(vmPolicy)
			d.Spec.Driver.AllowDowngrade = true
			return d
		}(), vmHost, v1alpha1.UpgradeStateRequired},
		{"호스트 하향", makeAptJobDIP(vmPolicy), "580.126.09", v1alpha1.UpgradeStateRequired},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.dip.Spec.UpgradePolicy.IdleCooldownSeconds = int32Ptr(0)
			sm, dus := newSM(tc.dip, tc.host)
			if _, _, err := sm.TransitionState(ctx, dus, tc.dip); err != nil {
				t.Fatal(err)
			}
			if dus.Status.State != v1alpha1.UpgradeStateIdle {
				t.Fatalf("state=%q, Idle 기대", dus.Status.State)
			}
			dus.Status.CurrentVersion = tc.host // 컨트롤러의 Idle 동기화
			if _, _, err := sm.TransitionState(ctx, dus, tc.dip); err != nil {
				t.Fatal(err)
			}
			if dus.Status.State != tc.after {
				t.Errorf("Idle 다음 판정 state=%q, %q 기대", dus.Status.State, tc.after)
			}
		})
	}
}

// HostAhead 는 사이클을 닫은 상태다. 지난 사이클이 남긴 자기 cordon 은 판정 뒤에 풀고(Idle→HostAhead, HostAhead 유지),
// 같은 노드의 다른 DUS 가 슬롯을 쥔 사이클 중이면 미뤘다가 그 사이클이 끝난 다음 판정에서 푼다. 남의 cordon 은 두고,
// 사이클 중간 상태로 보지 않으므로 컨트롤러 라벨 정리도 막지 않는다(UpgradeCycleClosed).
func TestHostAhead_ReleasesOwnCordonAfterJudgment(t *testing.T) {
	ctx := context.Background()
	t.Run("Idle 에서 진입", func(t *testing.T) {
		dus := makeJobDUS(v1alpha1.UpgradeStateIdle, vmHost, vmPolicy)
		dip := makeAptJobDIP(vmPolicy)
		sm := newUpgradeSMWithRecorder(dus, dip, makeNDRWithDriver(true, vmHost), makeCordonedNode(dus.Name, nil))
		if _, _, err := sm.TransitionState(ctx, dus, dip); err != nil {
			t.Fatal(err)
		}
		if dus.Status.State != v1alpha1.UpgradeStateHostAhead {
			t.Fatalf("state=%q, HostAhead 기대", dus.Status.State)
		}
		assertReleased(t, sm)
	})
	t.Run("종점에서 탈출", func(t *testing.T) {
		dus := makeJobDUS(v1alpha1.UpgradeStateHostAhead, vmHost, vmPolicy)
		dip := makeAptJobDIP(vmHost) // 정책 상향
		sm := newUpgradeSMWithRecorder(dus, dip, makeNDRWithDriver(true, vmHost), makeCordonedNode(dus.Name, nil))
		if _, _, err := sm.TransitionState(ctx, dus, dip); err != nil {
			t.Fatal(err)
		}
		if dus.Status.State != v1alpha1.UpgradeStateIdle {
			t.Fatalf("state=%q, Idle 기대", dus.Status.State)
		}
		assertReleased(t, sm)
	})
	t.Run("남의 cordon", func(t *testing.T) {
		dus := makeJobDUS(v1alpha1.UpgradeStateHostAhead, vmHost, vmPolicy)
		dip := makeAptJobDIP(vmPolicy)
		sm := newUpgradeSMWithRecorder(dus, dip, makeNDRWithDriver(true, vmHost), makeCordonedNode("", nil))
		if _, _, err := sm.TransitionState(ctx, dus, dip); err != nil {
			t.Fatal(err)
		}
		if !getNode(t, sm).Spec.Unschedulable {
			t.Error("표식 없는 cordon 을 풀었다")
		}
	})
	t.Run("혼재 노드", func(t *testing.T) {
		dus := makeJobDUS(v1alpha1.UpgradeStateIdle, vmHost, vmPolicy)
		dip := makeAptJobDIP(vmPolicy)
		peer := makePeerDUS(v1alpha1.UpgradeStateUncordoning)
		sm := newUpgradeSMWithRecorder(dus, dip, makeNDRWithDriver(true, vmHost), makeMixedNode(nil), peer)
		if _, _, err := sm.TransitionState(ctx, dus, dip); err != nil {
			t.Fatal(err)
		}
		if dus.Status.State != v1alpha1.UpgradeStateHostAhead {
			t.Fatalf("state=%q, HostAhead 기대", dus.Status.State)
		}
		assertMixedNodeKept(t, sm)

		finishPeer(ctx, t, sm, peer)
		if _, _, err := sm.TransitionState(ctx, dus, dip); err != nil {
			t.Fatal(err)
		}
		if dus.Status.State != v1alpha1.UpgradeStateHostAhead {
			t.Fatalf("state=%q, HostAhead 유지 기대", dus.Status.State)
		}
		assertReleased(t, sm)
	})
}

// versionSource=Host 인 설치형 정책은 allowDowngrade 를 켜도 설치기가 호스트 버전을 채택해 설치하지 않으므로, 사유는 정책
// 버전을 올리라는 안내만 적는다.
func TestHostAheadMessage_HostSource(t *testing.T) {
	dip := makeAptJobDIP(vmPolicy)
	dip.Spec.Driver.VersionSource = "Host"
	msg := hostAheadMessage(vmHost, dip)
	if !strings.Contains(msg, "정책 버전을 "+vmHost+" 이상으로 올릴 것") || strings.Contains(msg, "allowDowngrade=true") {
		t.Errorf("message=%q, 정책 버전 상향 안내만 기대", msg)
	}
}

// HostAhead 에 머무는 동안 호스트 관측이 비면(모듈 미로드, NDR 없음) 정책이 판정 때와 같은 동안 install Job·cordon 없이
// 머문다. 관측이 돌아와 여전히 높으면 사유를 되살리고, 호스트가 정책 이하가 되면 Idle 로 나가 다시 판정받는다. 관측이 빈
// 동안 정책 버전이 바뀌면 컨트롤러가 마지막으로 동기화한 호스트 버전(currentVersion)과 비교해 여전히 낮으면 목표를 새 정책으로
// 맞춰 머물고, 그 버전 이상이거나 기록이 없거나 allowDowngrade 를 켜면 Idle 에서 다시 판정한다. 머무는 동안 바뀐 정책도
// 호스트가 높다고 판정했으면 그 정책이 기준이다.
func TestHostAhead_UnobservedHost(t *testing.T) {
	ctx := context.Background()
	judge := func(t *testing.T, sm *UpgradeStateMachine, dus *v1alpha1.DriverUpgradeState,
		dip *v1alpha1.DriverInstallPolicy, step, want string) {
		t.Helper()
		if _, _, err := sm.TransitionState(ctx, dus, dip); err != nil {
			t.Fatalf("%s: %v", step, err)
		}
		if dus.Status.State != want {
			t.Fatalf("%s: state=%q, %q 기대 (message %q)", step, dus.Status.State, want, dus.Status.Message)
		}
	}
	setHost := func(t *testing.T, sm *UpgradeStateMachine, loaded bool, host string) {
		t.Helper()
		var ndr v1alpha1.NodeDeviceReport
		if err := sm.Get(ctx, client.ObjectKey{Name: jNode}, &ndr); err != nil {
			t.Fatal(err)
		}
		ndr.Status.Devices[0].DriverLoaded, ndr.Status.Devices[0].DriverVersion = loaded, host
		if err := sm.Update(ctx, &ndr); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("관측이 비었다가 돌아옴", func(t *testing.T) {
		dus := makeJobDUS(v1alpha1.UpgradeStateHostAhead, vmHost, vmPolicy)
		dip := makeAptJobDIP(vmPolicy)
		dip.Spec.UpgradePolicy.IdleCooldownSeconds = int32Ptr(0)
		ndr := makeNDRWithDriver(false, vmHost)
		sm := newUpgradeSMWithRecorder(dus, dip, ndr, makeUncordonedNode())
		for i := 0; i < 3; i++ {
			judge(t, sm, dus, dip, "모듈 미로드", v1alpha1.UpgradeStateHostAhead)
		}
		if !strings.Contains(dus.Status.Message, "관측되지 않는다") || dus.Status.DesiredVersion != vmPolicy {
			t.Errorf("message=%q desired=%q, 관측 없음 사유·목표 유지 기대", dus.Status.Message, dus.Status.DesiredVersion)
		}
		if err := sm.Delete(ctx, ndr); err != nil {
			t.Fatal(err)
		}
		judge(t, sm, dus, dip, "NDR 없음", v1alpha1.UpgradeStateHostAhead)
		if err := sm.Create(ctx, makeNDRWithDriver(true, vmHost)); err != nil {
			t.Fatal(err)
		}
		judge(t, sm, dus, dip, "관측 복귀·여전히 높음", v1alpha1.UpgradeStateHostAhead)
		if !strings.Contains(dus.Status.Message, vmHost) {
			t.Errorf("message=%q, 호스트 버전 사유 복원 기대", dus.Status.Message)
		}
		if n := installJobCount(t, sm); n != 0 || getNode(t, sm).Spec.Unschedulable {
			t.Fatalf("머무는 동안 install Job %d개·cordon=%v", n, getNode(t, sm).Spec.Unschedulable)
		}
		setHost(t, sm, true, "580.126.09")
		judge(t, sm, dus, dip, "관측 복귀·호스트가 정책 이하", v1alpha1.UpgradeStateIdle)
		dus.Status.CurrentVersion = "580.126.09" // 컨트롤러의 Idle 동기화
		judge(t, sm, dus, dip, "Idle 다음 판정", v1alpha1.UpgradeStateRequired)
	})
	for _, tc := range []struct {
		name    string
		dip     *v1alpha1.DriverInstallPolicy
		current string // 컨트롤러가 마지막으로 동기화한 호스트 버전
		want    string
	}{
		{"정책을 내렸지만 마지막 호스트보다 낮음", makeAptJobDIP("580.173.02"), vmHost, v1alpha1.UpgradeStateHostAhead},
		{"정책을 마지막 호스트 버전으로 올림", makeAptJobDIP(vmHost), vmHost, v1alpha1.UpgradeStateIdle},
		{"정책 변경·마지막 호스트 기록 없음", makeAptJobDIP("580.173.02"), "", v1alpha1.UpgradeStateIdle},
		{"allowDowngrade 켬", func() *v1alpha1.DriverInstallPolicy {
			d := makeAptJobDIP(vmPolicy)
			d.Spec.Driver.AllowDowngrade = true
			return d
		}(), vmHost, v1alpha1.UpgradeStateIdle},
	} {
		t.Run("관측 없음·"+tc.name, func(t *testing.T) {
			dus := makeJobDUS(v1alpha1.UpgradeStateHostAhead, tc.current, vmPolicy)
			sm := newUpgradeSMWithRecorder(dus, tc.dip, makeNDRWithDriver(false, ""))
			judge(t, sm, dus, tc.dip, tc.name, tc.want)
			if want := tc.dip.Spec.Driver.Version; tc.want == v1alpha1.UpgradeStateHostAhead &&
				(dus.Status.DesiredVersion != want || !strings.Contains(dus.Status.Message, want) ||
					!strings.Contains(dus.Status.Message, tc.current)) {
				t.Errorf("desired=%q message=%q, 새 목표 %s·마지막 호스트 %s 기대", dus.Status.DesiredVersion,
					dus.Status.Message, want, tc.current)
			}
			if n := installJobCount(t, sm); n != 0 {
				t.Errorf("install Job %d개, 0 기대", n)
			}
		})
	}
	t.Run("머무는 동안 다시 판정한 정책이 기준", func(t *testing.T) {
		const lower = "580.173.02"
		dus := makeJobDUS(v1alpha1.UpgradeStateHostAhead, vmHost, vmPolicy)
		dip := makeAptJobDIP(lower)
		sm := newUpgradeSMWithRecorder(dus, dip, makeNDRWithDriver(true, vmHost))
		judge(t, sm, dus, dip, "정책 변경·여전히 높음", v1alpha1.UpgradeStateHostAhead)
		setHost(t, sm, false, vmHost)
		judge(t, sm, dus, dip, "모듈 미로드", v1alpha1.UpgradeStateHostAhead)
	})
}

// Failed 복구 탈출(목표가 이미 로드됨) 뒤 정책이 호스트보다 낮으면 다음 판정에서 HostAhead 로 멈추고, 복구 탈출 때 자기
// cordon 을 푼다. 지난 빌드 사이클이 남긴 Failed(목표가 정책)는 그대로 두고, 같은 이름으로 다시 만든 새 DUS 는 첫 판정에서
// HostAhead 가 되며 판정 뒤 자기 cordon 을 푼다.
func TestHostAhead_AfterFailedRecovery(t *testing.T) {
	ctx := context.Background()
	t.Run("복구 탈출 뒤 진입", func(t *testing.T) {
		dus := makeFailedDUSWithVersions(vmHost, vmHost)
		dip := makeAptJobDIP(vmPolicy)
		sm := newUpgradeSMWithRecorder(dus, dip, makeNDRWithDriver(true, vmHost), makeCordonedNode(dus.Name, nil))
		if _, _, err := sm.TransitionState(ctx, dus, dip); err != nil {
			t.Fatal(err)
		}
		if dus.Status.State != v1alpha1.UpgradeStateIdle {
			t.Fatalf("1회차 state=%q, Idle 기대", dus.Status.State)
		}
		assertReleased(t, sm)
		if _, _, err := sm.TransitionState(ctx, dus, dip); err != nil {
			t.Fatal(err)
		}
		if dus.Status.State != v1alpha1.UpgradeStateHostAhead || installJobCount(t, sm) != 0 || getNode(t, sm).Spec.Unschedulable {
			t.Fatalf("2회차 state=%q install Job %d개, HostAhead·Job 없음·cordon 없음 기대", dus.Status.State, installJobCount(t, sm))
		}
	})
	t.Run("지난 사이클의 Failed 와 새 DUS", func(t *testing.T) {
		dus := makeFailedDUSWithVersions(vmHost, vmPolicy)
		dip := makeAptJobDIP(vmPolicy)
		sm := newUpgradeSMWithRecorder(dus, dip, makeNDRWithDriver(true, vmHost), makeCordonedNode(dus.Name, nil))
		if _, _, err := sm.TransitionState(ctx, dus, dip); err != nil {
			t.Fatal(err)
		}
		if dus.Status.State != v1alpha1.UpgradeStateFailed {
			t.Fatalf("state=%q, Failed 유지 기대", dus.Status.State)
		}
		fresh := makeNewDUS()
		sm = newUpgradeSMWithRecorder(fresh, dip, makeNDRWithDriver(true, vmHost), makeCordonedNode(fresh.Name, nil))
		if _, _, err := sm.TransitionState(ctx, fresh, dip); err != nil {
			t.Fatal(err)
		}
		if fresh.Status.State != v1alpha1.UpgradeStateHostAhead || installJobCount(t, sm) != 0 {
			t.Fatalf("새 DUS state=%q install Job %d개, HostAhead·Job 없음 기대", fresh.Status.State, installJobCount(t, sm))
		}
		assertReleased(t, sm)
	})
}

func orDash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}
