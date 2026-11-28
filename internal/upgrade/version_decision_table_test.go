// ============================================================
// version_decision_table_test.go: 정책 버전·허용 목록·호스트 버전·커널 조합별 상태 기계 판정표(드라이버 버전 시험 T0)
// 상세: 실제 핸들러로 Idle 부터 진행해 어디서 멈추는지, install Job·cordon 이 생기는지, 원인이 DUS message 에
//       남는지를 사례마다 고정한다. 기대값은 지금 동작이며 결함 수정(목록 밖 버전 안내, 커널 허용 목록 원인 표시,
//       revision 비교 등) 때 해당 행의 기대값을 함께 바꾼다. `go test ./internal/upgrade -run TestVersionDecisionTable -v`
//       가 판정표를 출력한다.
// 생성일: 2026-11-29 | 수정일: 2026-11-29
// ============================================================

package upgrade

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"kcloud-operator/api/v1alpha1"
	"kcloud-operator/internal/driveradapter"
	"kcloud-operator/internal/driverjob"
)

const vendorTenstorrent = "tenstorrent"

var (
	chartNvidiaVerified = []string{"535.288.01", "580.126.09", "580.142", "580.159.03", "580.173.02", "580.178.04", "590.48.01", "595.58.03", "595.84"}
	chartWarboyVerified = []string{"1.7.8", "1.9.8-3", "1.9.9-3"}
	chartRngdVerified   = []string{"2026.1.0", "2026.2.0", "2026.3.0", "2026.3.1"}
	allowGeneric        = []string{"5.15.*", "6.8.*"}
	allowRngd           = []string{"6.3.*", "6.5.*", "6.8.*"}
)

type decisionCase struct {
	id                 string
	vendor, model      string
	installer          string
	policy             string
	verified           []string
	allowlist          []string
	autoUpgrade        bool
	allowDowngrade     bool
	versionSource      string
	host               string // NDR 에 로드된 드라이버 버전("" 이면 드라이버 없음)
	binding            string // NDR driverBinding("vfio-pci" 면 passthrough 예약)
	kernel             string
	noSecret           bool          // Warboy 설치 Secret 을 만들지 않음
	env                []v1alpha1.KV // 정책 spec.driver.env
	forbidEvent        string        // 나오면 안 되는 이벤트 reason
	wantState          string
	wantInstallJob     bool
	wantCauseInMessage bool   // 멈춘 이유(목록·커널·호스트 버전)가 DUS message 에 있음
	cause              string // 원인 판정에 쓰는 낱말
}

func decisionFixtures(c decisionCase) (*v1alpha1.DriverUpgradeState, *v1alpha1.DriverInstallPolicy, []client.Object) {
	image := fmt.Sprintf("reg/%s-driver-ds:v9", c.vendor)
	if c.vendor == vendorTenstorrent {
		image = "reg/tenstorrent-driver-ds:" + c.policy + "-v1"
	}
	dip := &v1alpha1.DriverInstallPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: c.vendor + "-" + c.model},
		Spec: v1alpha1.DriverInstallPolicySpec{
			Vendor: c.vendor, Model: c.model,
			Driver: v1alpha1.DriverSpec{
				Version: c.policy, Image: image, Mode: "job", Installer: c.installer,
				AllowDowngrade: c.allowDowngrade, VersionSource: c.versionSource,
				ImageVersionBaked: c.vendor == vendorTenstorrent, SkipOnPassthrough: true, // 차트 기본값
				Env: c.env,
			},
			VerifiedVersions: c.verified,
			KernelAllowlist:  c.allowlist,
			UpgradePolicy: &v1alpha1.UpgradePolicy{
				AutoUpgrade: c.autoUpgrade, RollbackOnFailure: true, IdleCooldownSeconds: int32Ptr(0),
			},
		},
	}
	dus := &v1alpha1.DriverUpgradeState{
		ObjectMeta: metav1.ObjectMeta{Name: jNode + "-" + c.vendor},
		Spec:       v1alpha1.DriverUpgradeStateSpec{NodeName: jNode, Vendor: c.vendor, Model: c.model},
		Status:     v1alpha1.DriverUpgradeStateStatus{LastTransitionTime: metav1.NewTime(time.Now().Add(-time.Hour))},
	}
	ndr := &v1alpha1.NodeDeviceReport{
		ObjectMeta: metav1.ObjectMeta{Name: jNode},
		Status: v1alpha1.NodeDeviceReportStatus{Devices: []v1alpha1.DeviceEntry{{
			Vendor: c.vendor, Model: c.model, DriverVersion: c.host, DriverLoaded: c.host != "", DriverBinding: c.binding,
		}}},
	}
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: jNode},
		Status: corev1.NodeStatus{
			NodeInfo:   corev1.NodeSystemInfo{KernelVersion: c.kernel},
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}
	objs := []client.Object{dus, dip, ndr, node}
	if c.model == "warboy" && !c.noSecret {
		objs = append(objs, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{
			Name: driveradapter.AptAuthSecretName, Namespace: driverjob.Namespace}})
	}
	return dus, dip, objs
}

// stopStates 는 판정표가 진행을 멈추는 상태다. Cordoning 은 cordon 직전이라 사이클이 열린 것으로 본다.
var stopStates = map[string]bool{
	v1alpha1.UpgradeStateUnverifiedVersion: true, v1alpha1.UpgradeStateHostAhead: true,
	v1alpha1.UpgradeStateKernelNotAllowed: true, v1alpha1.UpgradeStatePassthroughReserved: true,
	v1alpha1.UpgradeStateFailed: true, v1alpha1.UpgradeStateCordoning: true, v1alpha1.UpgradeStateValidating: true,
}

func TestVersionDecisionTable(t *testing.T) {
	const k515, k68, k611 = "5.15.0-179-generic", "6.8.0-149-generic", "6.11.0-29-generic"
	nvList := append([]string{}, chartNvidiaVerified...)
	cases := []decisionCase{
		{id: "nv-default-fresh", vendor: "nvidia", model: "generic", installer: "apt", policy: "580.178.04", verified: nvList, allowlist: allowGeneric, autoUpgrade: true, kernel: k515,
			wantState: v1alpha1.UpgradeStatePreFlight},
		{id: "nv-unverified-fresh", vendor: "nvidia", model: "generic", installer: "apt", policy: "570.195.03", verified: nvList, allowlist: allowGeneric, autoUpgrade: true, kernel: k515,
			wantState: v1alpha1.UpgradeStateUnverifiedVersion, wantCauseInMessage: true, cause: "verifiedVersions"},
		{id: "nv-unverified-below-host", vendor: "nvidia", model: "generic", installer: "apt", policy: "570.195.03", verified: nvList, allowlist: allowGeneric, autoUpgrade: true, host: "580.178.04", kernel: k515,
			wantState: v1alpha1.UpgradeStateHostAhead, wantCauseInMessage: true, cause: "580.178.04"},
		{id: "nv-unverified-above-host", vendor: "nvidia", model: "generic", installer: "apt", policy: "580.200.00", verified: nvList, allowlist: allowGeneric, autoUpgrade: true, host: "580.126.09", kernel: k515,
			wantState: v1alpha1.UpgradeStateUnverifiedVersion, wantCauseInMessage: true, cause: "verifiedVersions"},
		{id: "nv-two-part-fresh", vendor: "nvidia", model: "generic", installer: "apt", policy: "580.142", verified: nvList, allowlist: allowGeneric, autoUpgrade: true, kernel: k515,
			wantState: v1alpha1.UpgradeStatePreFlight},
		{id: "nv-two-part-below-host", vendor: "nvidia", model: "generic", installer: "apt", policy: "580.142", verified: nvList, allowlist: allowGeneric, autoUpgrade: true, host: "580.159.03", kernel: k515,
			wantState: v1alpha1.UpgradeStateHostAhead, wantCauseInMessage: true, cause: "580.159.03"},
		{id: "nv-upgrade-same-branch", vendor: "nvidia", model: "generic", installer: "apt", policy: "580.178.04", verified: nvList, allowlist: allowGeneric, autoUpgrade: true, host: "580.173.02", kernel: k515,
			wantState: v1alpha1.UpgradeStatePreFlight},
		{id: "nv-transitional-590", vendor: "nvidia", model: "generic", installer: "apt", policy: "590.48.01", verified: nvList, allowlist: allowGeneric, autoUpgrade: true, kernel: k515,
			wantState: v1alpha1.UpgradeStatePreFlight},
		{id: "nv-empty-verified", vendor: "nvidia", model: "generic", installer: "apt", policy: "999.1.1", allowlist: allowGeneric, autoUpgrade: true, kernel: k68,
			wantState: v1alpha1.UpgradeStatePreFlight},
		{id: "nv-passthrough-fresh", vendor: "nvidia", model: "generic", installer: "apt", policy: "580.178.04", verified: nvList, allowlist: allowGeneric, autoUpgrade: true, binding: "vfio-pci", kernel: k515,
			wantState: v1alpha1.UpgradeStatePassthroughReserved, wantCauseInMessage: true, cause: "vfio-pci"},
		{id: "wb-default-fresh", vendor: "furiosa", model: "warboy", installer: "apt", policy: "1.9.9-3", verified: chartWarboyVerified, allowlist: allowGeneric, autoUpgrade: true, kernel: k515,
			wantState: v1alpha1.UpgradeStateCordoning},
		{id: "wb-no-revision", vendor: "furiosa", model: "warboy", installer: "apt", policy: "1.9.9", verified: chartWarboyVerified, allowlist: allowGeneric, autoUpgrade: true, kernel: k515,
			wantState: v1alpha1.UpgradeStateUnverifiedVersion, wantCauseInMessage: true, cause: "verifiedVersions"},
		{id: "wb-no-secret", vendor: "furiosa", model: "warboy", installer: "apt", policy: "1.9.9-3", verified: chartWarboyVerified, allowlist: allowGeneric, autoUpgrade: true, kernel: k515, noSecret: true,
			wantState: v1alpha1.UpgradeStateIdle, wantCauseInMessage: true, cause: "Secret"},
		{id: "wb-gar-no-secret", vendor: "furiosa", model: "warboy", installer: "apt", policy: "1.9.9-3", verified: chartWarboyVerified, allowlist: allowGeneric, autoUpgrade: true, kernel: k515, noSecret: true,
			env: []v1alpha1.KV{{Name: driverjob.FuriosaAptRepoEnv, Value: "gar"}}, wantState: v1alpha1.UpgradeStateCordoning, forbidEvent: "InstallSecretMissing"},
		{id: "wb-revision-only-downgrade", vendor: "furiosa", model: "warboy", installer: "apt", policy: "1.9.9-2", verified: append([]string{"1.9.9-2"}, chartWarboyVerified...), allowlist: allowGeneric, autoUpgrade: true, host: "1.9.9-3", kernel: k515,
			wantState: v1alpha1.UpgradeStateCordoning},
		{id: "rg-host-ahead-baked", vendor: "furiosa", model: "rngd", installer: "apt", policy: "2026.3.1", verified: chartRngdVerified, allowlist: allowRngd, autoUpgrade: true, host: "2026.4.0", kernel: k68,
			wantState: v1alpha1.UpgradeStateHostAhead, wantCauseInMessage: true, cause: "2026.4.0"},
		{id: "rg-host-source", vendor: "furiosa", model: "rngd", installer: "apt", policy: "2026.3.1", verified: chartRngdVerified, allowlist: allowRngd, autoUpgrade: true, versionSource: "Host", host: "2026.4.0", kernel: k68,
			wantState: v1alpha1.UpgradeStateIdle},
		{id: "rg-kernel-ok", vendor: "furiosa", model: "rngd", installer: "apt", policy: "2026.3.1", verified: chartRngdVerified, allowlist: allowRngd, autoUpgrade: true, kernel: k68,
			wantState: v1alpha1.UpgradeStateCordoning},
		{id: "rg-kernel-5.15-fresh", vendor: "furiosa", model: "rngd", installer: "apt", policy: "2026.3.1", verified: chartRngdVerified, allowlist: allowRngd, autoUpgrade: true, kernel: k515,
			wantState: v1alpha1.UpgradeStateKernelNotAllowed, wantCauseInMessage: true, cause: "kernelAllowlist"},
		{id: "rg-kernel-6.11-fresh", vendor: "furiosa", model: "rngd", installer: "apt", policy: "2026.3.1", verified: chartRngdVerified, allowlist: allowRngd, autoUpgrade: true, kernel: k611,
			wantState: v1alpha1.UpgradeStateKernelNotAllowed, wantCauseInMessage: true, cause: "kernelAllowlist"},
		{id: "rg-kernel-5.15-upgrade", vendor: "furiosa", model: "rngd", installer: "apt", policy: "2026.3.1", verified: chartRngdVerified, allowlist: allowRngd, autoUpgrade: true, host: "2026.2.0", kernel: k515,
			wantState: v1alpha1.UpgradeStateKernelNotAllowed, wantCauseInMessage: true, cause: "kernelAllowlist"},
		{id: "tt-autoupgrade-off", vendor: vendorTenstorrent, model: "blackhole-p150", installer: "script", policy: "2.12.0", verified: []string{"2.8.0", "2.11.0", "2.12.0"}, allowlist: allowGeneric, host: "2.11.0", kernel: k515,
			wantState: v1alpha1.UpgradeStateIdle},
		{id: "tt-unverified", vendor: vendorTenstorrent, model: "blackhole-p150", installer: "script", policy: "2.12.0", verified: []string{"2.8.0", "2.11.0"}, allowlist: allowGeneric, host: "2.11.0", kernel: k515,
			wantState: v1alpha1.UpgradeStateUnverifiedVersion, wantCauseInMessage: true, cause: "verifiedVersions"},
	}

	table := make([]string, 0, len(cases))
	for _, c := range cases {
		dus, dip, objs := decisionFixtures(c)
		sm := newUpgradeSMWithRecorder(objs...)
		sm.APIReader = sm.Client // 설치 Secret 확인은 APIReader 로 한다(운영에서는 캐시를 거치지 않는 reader)
		ctx := context.Background()
		trail := []string{"(new)"}
		for i := 0; i < 12; i++ {
			prev := dus.Status.State
			if _, _, err := sm.TransitionState(ctx, dus, dip); err != nil {
				t.Fatalf("%s: TransitionState: %v", c.id, err)
			}
			if dus.Status.State != prev {
				trail = append(trail, dus.Status.State)
			}
			if stopStates[dus.Status.State] || (dus.Status.State == prev && i > 0) {
				break
			}
		}
		var jobs batchv1.JobList
		if err := sm.List(ctx, &jobs, client.InNamespace(driverjob.Namespace)); err != nil {
			t.Fatal(err)
		}
		install, preflight := 0, 0
		for _, j := range jobs.Items {
			switch {
			case strings.Contains(j.Name, "-install-"):
				install++
			case strings.Contains(j.Name, "preflight"):
				preflight++
			}
		}
		var node corev1.Node
		if err := sm.Get(ctx, client.ObjectKey{Name: jNode}, &node); err != nil {
			t.Fatal(err)
		}
		events := drainEvents(sm)
		causeInMsg := c.cause != "" && strings.Contains(dus.Status.Message, c.cause)
		causeInEvents := c.cause != "" && strings.Contains(strings.Join(events, "\n"), c.cause)
		table = append(table, fmt.Sprintf("| %s | %s | %s | %s | %s | %d/%d | %v | %v/%v | %s |",
			c.id, c.policy, orDash(c.host), c.kernel, strings.Join(trail, "→"), install, preflight,
			node.Spec.Unschedulable, causeInMsg, causeInEvents, dus.Status.Message))

		if dus.Status.State != c.wantState {
			t.Errorf("%s: state=%q, 지금 동작 기대 %q (경로 %s, message %q)", c.id, dus.Status.State, c.wantState, strings.Join(trail, "→"), dus.Status.Message)
		}
		if (install > 0) != c.wantInstallJob {
			t.Errorf("%s: install Job %d개, 기대 %v", c.id, install, c.wantInstallJob)
		}
		if node.Spec.Unschedulable {
			t.Errorf("%s: 판정표 단계에서 노드가 cordon 됨", c.id)
		}
		if c.forbidEvent != "" && strings.Contains(strings.Join(events, "\n"), c.forbidEvent) {
			t.Errorf("%s: %s 이벤트가 나왔다: %v", c.id, c.forbidEvent, events)
		}
		if c.cause != "" && causeInMsg != c.wantCauseInMessage {
			t.Errorf("%s: 원인(%q)이 DUS message 에 있음=%v, 기대 %v (message %q)", c.id, c.cause, causeInMsg, c.wantCauseInMessage, dus.Status.Message)
		}
	}
	t.Log("\n| 사례 | 정책 | 호스트 | 커널 | 경로 | install/preflight Job | cordon | 원인 message/event | DUS message |\n|---|---|---|---|---|---|---|---|---|\n" + strings.Join(table, "\n"))
}

func orDash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}
