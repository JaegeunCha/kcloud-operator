// driverupgradestate_test.go: DriverUpgradeState CRD 필드 노출 시험
// 생성일: 2026-09-17 | 수정일: 2026-11-29

package v1alpha1

import (
	"os"
	"strings"
	"testing"
)

func TestDriverUpgradeStateCRDHasDriftFirstSeen(t *testing.T) {
	raw, err := os.ReadFile("../../config/crd/bases/npu.ai_driverupgradestates.yaml")
	if err != nil {
		t.Fatalf("CRD 읽기 실패: %v", err)
	}
	if !strings.Contains(string(raw), "driftFirstSeen") {
		t.Error("CRD 에 driftFirstSeen 필드가 없다 — make manifests 재생성 필요")
	}
}

func TestDriverUpgradeStateCRDHasRolledBackFields(t *testing.T) {
	raw, err := os.ReadFile("../../config/crd/bases/npu.ai_driverupgradestates.yaml")
	if err != nil {
		t.Fatalf("CRD 읽기 실패: %v", err)
	}
	for _, f := range []string{"rolledBackVersion", "rolledBackGeneration"} {
		if !strings.Contains(string(raw), f) {
			t.Errorf("CRD 에 %s 필드가 없다 — make manifests 재생성 필요", f)
		}
	}
}

func TestUpgradeCycleClosed(t *testing.T) {
	closed := []string{"", UpgradeStateIdle, UpgradeStateFailed, UpgradeStateHostAhead, UpgradeStateUnverifiedVersion,
		UpgradeStateKernelNotAllowed, UpgradeStatePassthroughReserved}
	open := []string{UpgradeStateRequired, UpgradeStatePreFlight, UpgradeStateCordoning, UpgradeStateDraining,
		UpgradeStateUpgrading, UpgradeStateValidating, UpgradeStateRebootRequired, UpgradeStateRebooting,
		UpgradeStateUncordoning, UpgradeStateRollback}
	for _, s := range closed {
		if !UpgradeCycleClosed(s) {
			t.Errorf("%q 는 사이클이 끝난 상태다", s)
		}
	}
	for _, s := range open {
		if UpgradeCycleClosed(s) {
			t.Errorf("%q 는 사이클 중간이다 — 라벨을 지우면 진행 중인 사이클을 깬다", s)
		}
	}
}

// TestReportOnlyStateObservesVersion 은 보고 전용 종점이 버전 관측 상태이기도 한지 본다 — 사이클을 열지 않은
// 노드라 NDR 실측을 currentVersion 에 계속 옮겨야 한다. Failed 와 사이클 중간은 둘 다 아니다.
func TestReportOnlyStateObservesVersion(t *testing.T) {
	for _, s := range []string{UpgradeStateUnverifiedVersion, UpgradeStateHostAhead, UpgradeStateKernelNotAllowed,
		UpgradeStatePassthroughReserved} {
		if !ReportOnlyState(s) || !VersionObservationAllowed(s) {
			t.Errorf("%q: ReportOnlyState=%v VersionObservationAllowed=%v, 둘 다 true 기대", s, ReportOnlyState(s), VersionObservationAllowed(s))
		}
	}
	for _, s := range []string{"", UpgradeStateIdle, UpgradeStateFailed, UpgradeStatePreFlight, UpgradeStateRollback} {
		if ReportOnlyState(s) {
			t.Errorf("%q 는 보고 전용 종점이 아니다", s)
		}
	}
}
