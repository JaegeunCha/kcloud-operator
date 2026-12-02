// ============================================================
// precondition_test.go: precondition.go 단위 테스트 — 항상/hardware변경 전제 분리·호스트 점유 검사
// 생성일: 2026-07-24 | 수정일: 2026-12-02
// ============================================================
package nvidia

import (
	"context"
	"os"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1alpha1 "kcloud-operator/api/v1alpha1"
	"kcloud-operator/internal/partition"
)

func TestPodHoldsGPU(t *testing.T) {
	gpuPod := corev1.Pod{Spec: corev1.PodSpec{Containers: []corev1.Container{{
		Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{
			"nvidia.com/gpu": resource.MustParse("1"),
		}},
	}}}}
	if !podHoldsGPU(gpuPod) {
		t.Fatal("nvidia.com/gpu limit 은 GPU 점유로 감지되어야 함")
	}

	migPod := corev1.Pod{Spec: corev1.PodSpec{Containers: []corev1.Container{{
		Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{
			"nvidia.com/mig-1g.5gb": resource.MustParse("1"),
		}},
	}}}}
	if !podHoldsGPU(migPod) {
		t.Fatal("nvidia.com/mig- prefix limit 은 GPU 점유로 감지되어야 함")
	}

	cpuPod := corev1.Pod{Spec: corev1.PodSpec{Containers: []corev1.Container{{
		Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{
			"cpu": resource.MustParse("1"),
		}},
	}}}}
	if podHoldsGPU(cpuPod) {
		t.Fatal("cpu limit 만 있으면 GPU 점유가 아니어야 함")
	}
}

func TestMigSafe(t *testing.T) {
	// Enabled + GI 없음(geometry "") 만 safe.
	if !migSafe(MigDevice{ModeCurrent: "Enabled"}) {
		t.Fatal("Enabled+no-GI 는 safe")
	}
	if migSafe(MigDevice{ModeCurrent: "Disabled", ModePending: "Disabled", Geometry: "disabled"}) {
		t.Fatal("Disabled 는 unsafe(MIG mode 사전 enable 필요)")
	}
	if migSafe(MigDevice{ModeCurrent: "Enabled", Geometry: "1g.6gb x4"}) {
		t.Fatal("Enabled+기존 GI 는 unsafe")
	}
	if migSafe(MigDevice{ModeCurrent: "Enabled", ObsError: "read failed"}) {
		t.Fatal("ObsError 있으면 fail-closed 로 unsafe")
	}
}

func TestCheckAlways_FailClosed(t *testing.T) {
	r := CheckAlways([]MigDevice{{PCI: "", ObsError: "x"}}, true)
	if !r.PCIMissing || !r.ObservationFailed {
		t.Fatal("항상-전제: PCI/관측 실패 감지")
	}
}

// 호스트 점유 검사를 가짜 프로세스 목록(관측 출력의 HOLD 섹션)에서 전제 판정까지 잇는다. 노드에는 MIG 대상
// A30 과 MIG 미지원 A2 가 함께 있다 — 점유 검사는 MIG 를 적용할 장치만 본다.
func TestCheckHardwareChange_HostHolders(t *testing.T) {
	const a30, a2 = "0000:41:00.0", "0000:81:00.0"
	lgip, err := os.ReadFile("testdata/mig_lgip_580.txt")
	if err != nil {
		t.Fatal(err)
	}
	section := func(pci, hold, mode, lgi, lgip string) string {
		return "===PCI " + pci + "===\n<<<HOLD\n" + hold + "\n>>>HOLD\n<<<MODE\n" + mode + "\n>>>MODE\n" +
			"<<<LGI\n" + lgi + "\n>>>LGI\n<<<LGIP\n" + lgip + "\n>>>LGIP\n"
	}
	ndr := &v1alpha1.NodeDeviceReport{
		ObjectMeta: metav1.ObjectMeta{Name: "worker1"},
		Status: v1alpha1.NodeDeviceReportStatus{Devices: []v1alpha1.DeviceEntry{
			{Vendor: "nvidia", Model: "generic", PCIeAddress: a30},
			{Vendor: "nvidia", Model: "generic", PCIeAddress: a2},
		}},
	}
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "worker1"}}
	minorErr := "? device minor not found for " + a30
	for _, c := range []struct{ name, a30Hold, a2Hold, want, wantErr string }{
		{"점유 없음이면 진행", "", "", "", ""},
		{"대상 GPU 점유면 멈춤", "2301 gnome-shell\n2455 Xwayland", "", a30 + ": gnome-shell(2301), Xwayland(2455)", ""},
		{"상한을 넘어 개수만 와도 멈춤", "+ 12", "", a30 + ": 12 processes", ""},
		{"다른 GPU 만 점유면 진행", "", "2301 gnome-shell", "", ""},
		{"점유 검사를 못 하면 점유와 다른 사유로 멈춤", minorErr, "", "", a30 + ": " + minorErr},
	} {
		t.Run(c.name, func(t *testing.T) {
			msg := section(a30, c.a30Hold, "Enabled, Enabled", "No GPU instances found.", string(lgip)) +
				section(a2, c.a2Hold, "[N/A], [N/A]", "No MIG-enabled devices found.", "No MIG-enabled devices found.")
			obs := map[string]Observation{}
			for _, o := range parseDelimitedMessage(msg, []string{a30, a2}) {
				obs[o.PCI] = o
			}
			cl := fake.NewClientBuilder().WithScheme(scheme()).WithObjects(ndr.DeepCopy(), node.DeepCopy()).
				WithIndex(&corev1.Pod{}, "spec.nodeName", func(o client.Object) []string {
					return []string{o.(*corev1.Pod).Spec.NodeName}
				}).Build()
			b := New(cl).WithObservations(obs)
			if _, err := b.Discover(partition.Target{Ctx: context.Background(), NodeName: "worker1"}); err != nil {
				t.Fatal(err)
			}
			if len(b.Targets()) != 1 || b.Targets()[0].PCI != a30 {
				t.Fatalf("MIG 대상은 A30 하나여야 한다: %+v", b.Targets())
			}
			hw, err := CheckHardwareChange(context.Background(), cl, "worker1", b.Targets())
			if err != nil {
				t.Fatal(err)
			}
			if hw.HostBusy != c.want || hw.HostCheckErr != c.wantErr {
				t.Errorf("HostBusy = %q, HostCheckErr = %q, want %q, %q", hw.HostBusy, hw.HostCheckErr, c.want, c.wantErr)
			}
			if hw.MigUnsafe || hw.MigModeNotEnabled {
				t.Errorf("점유 외 차단 사유가 섞이면 이 시험이 점유 판정을 보지 못한다: %+v", hw)
			}
		})
	}
}
