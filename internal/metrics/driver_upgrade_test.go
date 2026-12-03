// ============================================================
// driver_upgrade_test.go: 드라이버 업그레이드 상태 지표의 기록 동작 고정
// 상세: CRD 상태 전량을 거치며 상태 게이지가 한 시점에 하나만 1인지 검증
// 생성일: 2026-12-01 | 수정일: 2026-12-03
// ============================================================

package metrics

import (
	"testing"

	dto "github.com/prometheus/client_model/go"

	v1alpha1 "kcloud-operator/api/v1alpha1"
)

// allUpgradeStates 는 CRD 가 정의한 업그레이드 상태 전량이다. 지표가 미는 목록이
// 이것보다 좁으면 옛 시계열이 1로 남는다.
var allUpgradeStates = []string{
	v1alpha1.UpgradeStateIdle,
	v1alpha1.UpgradeStateRequired,
	v1alpha1.UpgradeStatePreFlight,
	v1alpha1.UpgradeStateCordoning,
	v1alpha1.UpgradeStateDraining,
	v1alpha1.UpgradeStateUpgrading,
	v1alpha1.UpgradeStateValidating,
	v1alpha1.UpgradeStateUncordoning,
	v1alpha1.UpgradeStateRollback,
	v1alpha1.UpgradeStateFailed,
	v1alpha1.UpgradeStateUnverifiedVersion,
	v1alpha1.UpgradeStateHostAhead,
	v1alpha1.UpgradeStateKernelNotAllowed,
	v1alpha1.UpgradeStatePassthroughReserved,
	v1alpha1.UpgradeStateRebootRequired,
	v1alpha1.UpgradeStateRebooting,
}

// TestSetUpgradeState_OnlyOneSeriesIsOne 은 상태를 옮길 때마다 1인 시계열이
// 정확히 하나인지 본다. 전이 순서를 CRD 상태 전량으로 돌려, 미는 목록에서
// 빠진 상태가 있으면 그 상태를 지난 다음 회차에서 2가 되어 실패한다. 마지막 상태도
// 떠나 보도록 끝에서 첫 상태로 한 번 더 옮긴다.
func TestSetUpgradeState_OnlyOneSeriesIsOne(t *testing.T) {
	UpgradeState.Reset()

	const node, vendor = "worker1", "nvidia"
	for i := 0; i <= len(allUpgradeStates); i++ {
		cur := allUpgradeStates[i%len(allUpgradeStates)]
		SetUpgradeState(node, vendor, cur)

		var ones int
		for _, s := range allUpgradeStates {
			var m dto.Metric
			if err := UpgradeState.WithLabelValues(node, vendor, s).Write(&m); err != nil {
				t.Fatal(err)
			}
			if m.GetGauge().GetValue() == 1 {
				ones++
			}
		}
		if ones != 1 {
			t.Errorf("상태 %q 에서 1인 시계열 %d개, 기대 1개", cur, ones)
		}
	}
}
