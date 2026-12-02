// ============================================================
// state_machine_job_test.go: Job 모드 상태 핸들러 단위 테스트
// 상세: fake client 기반. handleIdle 초기설치 분기, handleUpgradingJob(생성), handleValidatingJob(Job Complete+NDR→
//       Uncordoning / 미완료→requeue / 실패→Rollback), handleRollbackJob(재-Job / 이전버전 부재→Failed), daemonset
//       무영향(isJobMode), 지난 사이클이 남긴 완료 Job 의 재사용 금지, install 컨테이너 종료 기록 선택(최근 기록·같은
//       이름 Job 의 옛 파드 제외), 설치기 계약 종료 코드(3·4).
// 생성일: 2026-07-16 | 수정일: 2026-12-03
// ============================================================

package upgrade

import (
	"context"
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1alpha1 "kcloud-operator/api/v1alpha1"
	"kcloud-operator/internal/driverjob"
	"kcloud-operator/internal/metrics"
	"kcloud-operator/internal/naming"
)

// 공유 테스트 상수(goconst 회피 + 케이스 일관성).
const (
	jNode   = "n1"
	jDUSNm  = "n1-nvidia"
	jVendor = "nvidia"
	jModel  = "generic"
	imgOld  = "reg/nv:580.126.09-v16"
	imgNew  = "reg/nv:590.48.01-v16"
	verOld  = "580.126.09"
	verNew  = "590.48.01"
)

// ── 헬퍼 ─────────────────────────────────────────

func makeJobDIP(version, image string, autoUpgrade, rollbackOnFailure bool) *v1alpha1.DriverInstallPolicy {
	return &v1alpha1.DriverInstallPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: jVendor},
		Spec: v1alpha1.DriverInstallPolicySpec{
			Vendor: jVendor,
			Model:  jModel,
			// ngc: 이미지가 드라이버 버전을 담는 방식. 이 파일의 기존 시험들은 버전별 태그
			// 재구성을 전제로 쓰였으므로 그 방식을 명시한다.
			Driver: v1alpha1.DriverSpec{Version: version, Image: image, Mode: "job",
				Installer: v1alpha1.DriverInstallerNGC},
			UpgradePolicy: &v1alpha1.UpgradePolicy{
				AutoUpgrade:       autoUpgrade,
				RollbackOnFailure: rollbackOnFailure,
			},
		},
	}
}

func makeJobDUS(state, current, desired string) *v1alpha1.DriverUpgradeState {
	return &v1alpha1.DriverUpgradeState{
		ObjectMeta: metav1.ObjectMeta{Name: jDUSNm},
		Spec: v1alpha1.DriverUpgradeStateSpec{
			NodeName: jNode, Vendor: jVendor, Model: jModel,
		},
		Status: v1alpha1.DriverUpgradeStateStatus{
			State:              state,
			CurrentVersion:     current,
			DesiredVersion:     desired,
			LastTransitionTime: metav1.Now(),
		},
	}
}

func makeInstallJob(complete, failed bool) *batchv1.Job {
	j := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      naming.InstallJobName(jVendor, jModel, jNode),
			Namespace: driverjob.Namespace,
		},
		Spec: batchv1.JobSpec{
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "driver-install", Image: imgNew}}},
			},
		},
	}
	if complete {
		j.Status.Succeeded = 1
		j.Status.Conditions = append(j.Status.Conditions,
			batchv1.JobCondition{Type: batchv1.JobComplete, Status: corev1.ConditionTrue})
	}
	if failed {
		j.Status.Failed = 6
		j.Status.Conditions = append(j.Status.Conditions,
			batchv1.JobCondition{Type: batchv1.JobFailed, Status: corev1.ConditionTrue})
	}
	return j
}

// ── isJobMode ───────────────────────────────────

func TestIsJobMode(t *testing.T) {
	if isJobMode(nil) {
		t.Error("nil policy 는 job 모드 아님")
	}
	ds := &v1alpha1.DriverInstallPolicy{
		Spec: v1alpha1.DriverInstallPolicySpec{Vendor: jVendor, Driver: v1alpha1.DriverSpec{Version: "1.0"}},
	} // mode 미지정 = daemonset
	if isJobMode(ds) {
		t.Error("mode 미지정(daemonset) 이 job 으로 판정됨")
	}
	if !isJobMode(makeJobDIP("1.0", "img:1.0-v1", true, true)) {
		t.Error("mode=job 이 job 으로 판정 안 됨")
	}
}

// ── handleIdle 초기 설치 ────────────────────

// Job 모드 + currentVersion="" 이면 autoUpgrade 무관하게 초기 설치(UpgradeRequired)로 전이.
func TestHandleIdleJob_InitialInstall_IgnoresAutoUpgrade(t *testing.T) {
	dus := makeJobDUS(v1alpha1.UpgradeStateIdle, "", "")
	// autoUpgrade=false 인데도 초기 설치는 진행되어야 한다.
	dip := makeJobDIP(verOld, imgOld, false, true)
	sm := newUpgradeSMWithRecorder(dus, dip)

	req, _, err := sm.handleIdle(context.Background(), dus, dip)
	if err != nil {
		t.Fatalf("handleIdle 실패: %v", err)
	}
	if !req {
		t.Error("requeue 기대")
	}
	if dus.Status.State != v1alpha1.UpgradeStateRequired {
		t.Errorf("state=%q, want UpgradeRequired (Job 초기 설치)", dus.Status.State)
	}
	if dus.Status.DesiredVersion != verOld {
		t.Errorf("desiredVersion=%q, want %q", dus.Status.DesiredVersion, verOld)
	}
}

// 버전 일치(cur==des)여도 NDR.driverLoaded=false 면 install Job 을 트리거해야 한다
// (self-heal — 재부팅/수동 rmmod 로 모듈 언로드된 job 모드 노드 복구).
func TestHandleIdleJob_DriverNotLoaded_TriggersReinstall(t *testing.T) {
	dus := makeJobDUS(v1alpha1.UpgradeStateIdle, verNew, verNew)
	dip := makeJobDIP(verNew, imgNew, false, true) // autoUpgrade=false 여도 복구 진행
	ndr := &v1alpha1.NodeDeviceReport{
		ObjectMeta: metav1.ObjectMeta{Name: jNode},
		Spec:       v1alpha1.NodeDeviceReportSpec{NodeName: jNode},
		Status: v1alpha1.NodeDeviceReportStatus{
			Devices: []v1alpha1.DeviceEntry{
				{Vendor: jVendor, Model: jModel, DriverLoaded: false, DriverVersion: verNew, Count: 1},
			},
		},
	}
	sm := newUpgradeSMWithRecorder(dus, dip, ndr)

	if _, _, err := sm.handleIdle(context.Background(), dus, dip); err != nil {
		t.Fatalf("handleIdle 실패: %v", err)
	}
	if dus.Status.State != v1alpha1.UpgradeStateRequired {
		t.Errorf("state=%q, want UpgradeRequired (driverLoaded=false self-heal)", dus.Status.State)
	}
}

// TrackOnly 정책은 driverLoaded=false self-heal 엣지에서도 install Job 을 트리거하지
// 않아야 한다 — DriverSpec.TrackOnly 계약: 설치 경로 없음.
func TestHandleIdleJob_TrackOnly_NeverTriggersInstall(t *testing.T) {
	dus := makeJobDUS(v1alpha1.UpgradeStateIdle, verNew, verNew)
	dip := makeJobDIP(verNew, imgNew, false, true)
	dip.Spec.Driver.TrackOnly = true
	// driverLoaded=false 여도(self-heal 엣지) TrackOnly 면 재설치 트리거 금지.
	ndr := &v1alpha1.NodeDeviceReport{
		ObjectMeta: metav1.ObjectMeta{Name: jNode},
		Spec:       v1alpha1.NodeDeviceReportSpec{NodeName: jNode},
		Status: v1alpha1.NodeDeviceReportStatus{
			Devices: []v1alpha1.DeviceEntry{
				{Vendor: jVendor, Model: jModel, DriverLoaded: false, DriverVersion: verNew, Count: 1},
			},
		},
	}
	sm := newUpgradeSMWithRecorder(dus, dip, ndr)

	if _, _, err := sm.handleIdle(context.Background(), dus, dip); err != nil {
		t.Fatalf("handleIdle 실패: %v", err)
	}
	if dus.Status.State == v1alpha1.UpgradeStateRequired {
		t.Error("TrackOnly 인데 driverLoaded=false self-heal 로 install Job 트리거됨 (계약 위반)")
	}
}

// driverLoaded=true + 버전 일치면 Idle 유지(불필요한 재설치 트리거 금지).
func TestHandleIdleJob_DriverLoaded_StaysIdle(t *testing.T) {
	dus := makeJobDUS(v1alpha1.UpgradeStateIdle, verNew, verNew)
	dip := makeJobDIP(verNew, imgNew, true, true)
	ndr := &v1alpha1.NodeDeviceReport{
		ObjectMeta: metav1.ObjectMeta{Name: jNode},
		Spec:       v1alpha1.NodeDeviceReportSpec{NodeName: jNode},
		Status: v1alpha1.NodeDeviceReportStatus{
			Devices: []v1alpha1.DeviceEntry{
				{Vendor: jVendor, Model: jModel, DriverLoaded: true, DriverVersion: verNew, Count: 1},
			},
		},
	}
	sm := newUpgradeSMWithRecorder(dus, dip, ndr)

	if _, _, err := sm.handleIdle(context.Background(), dus, dip); err != nil {
		t.Fatalf("handleIdle 실패: %v", err)
	}
	if dus.Status.State == v1alpha1.UpgradeStateRequired {
		t.Error("driverLoaded=true + 버전 일치인데 재설치 트리거됨 (불필요)")
	}
}

// makeNewDUS 는 컨트롤러가 방금 만든 DUS 다. 생성 때 status 가 버려져 상태·버전·전이 시각이 모두 비어 있다.
// 전이 시각이 비어 있으면 Idle 쿨다운 가드가 동작하지 않는다(실제 새 DUS 와 같다).
func makeNewDUS() *v1alpha1.DriverUpgradeState {
	dus := makeJobDUS("", "", "")
	dus.Status.LastTransitionTime = metav1.Time{}
	return dus
}

// 새로 만든 DUS(currentVersion 빈 값)라도 목표 버전 드라이버가 로드돼 있으면 사이클을 열지 않는다. 지난 사이클이
// 건 cordon 이 남아 있으면(Failed 뒤 DUS 삭제) Idle 로 맞추며 푼다.
func TestHandleIdleJob_NewDUSWithLoadedTarget_AdoptsWithoutCycle(t *testing.T) {
	dus := makeNewDUS()
	dip := makeAptJobDIP(verNew)
	sm := newUpgradeSMWithRecorder(dus, dip, makeNDRWithDriver(true, verNew), makeCordonedNode(dus.Name, nil))
	if _, _, err := sm.TransitionState(context.Background(), dus, dip); err != nil {
		t.Fatalf("TransitionState: %v", err)
	}
	if dus.Status.State != v1alpha1.UpgradeStateIdle || dus.Status.CurrentVersion != verNew {
		t.Errorf("state=%q current=%q, want Idle·%s", dus.Status.State, dus.Status.CurrentVersion, verNew)
	}
	ev := drainEvents(sm)
	if hasEvent(ev, "InstallRequired") || !hasEvent(ev, "CurrentVersionAdopted") {
		t.Errorf("events=%v, want CurrentVersionAdopted·InstallRequired 없음", ev)
	}
	if getNode(t, sm).Spec.Unschedulable {
		t.Error("지난 사이클이 건 cordon 이 남음")
	}
}

// 로드된 버전이 목표보다 낮으면 채택 뒤 일반 업그레이드 경로로 간다 — 이전 버전이 롤백 대상이 된다.
func TestHandleIdleJob_NewDUSWithOlderLoaded_UpgradesWithRollbackTarget(t *testing.T) {
	dus := makeNewDUS()
	dip := makeAptJobDIP(verNew) // autoUpgrade=true
	sm := newUpgradeSMWithRecorder(dus, dip, makeNDRWithDriver(true, verOld))
	if _, _, err := sm.handleIdle(context.Background(), dus, dip); err != nil {
		t.Fatalf("handleIdle: %v", err)
	}
	if dus.Status.State != v1alpha1.UpgradeStateRequired || dus.Status.PreviousVersion != verOld {
		t.Errorf("state=%q previous=%q, want UpgradeRequired·%s", dus.Status.State, dus.Status.PreviousVersion, verOld)
	}
}

// 같은 경우에 autoUpgrade=false 면 사이클을 열지 않고 현재 버전만 기록한다.
func TestHandleIdleJob_NewDUSWithOlderLoaded_AutoUpgradeOff_NoCycle(t *testing.T) {
	dus := makeNewDUS()
	dip := makeJobDIP(verNew, imgNew, false, true)
	sm := newUpgradeSMWithRecorder(dus, dip, makeNDRWithDriver(true, verOld))
	if _, _, err := sm.handleIdle(context.Background(), dus, dip); err != nil {
		t.Fatalf("handleIdle: %v", err)
	}
	if dus.Status.State != v1alpha1.UpgradeStateIdle || dus.Status.CurrentVersion != verOld {
		t.Errorf("state=%q current=%q, want Idle·%s", dus.Status.State, dus.Status.CurrentVersion, verOld)
	}
}

// 장치 중 하나라도 로드되지 않았으면 채택 뒤에도 설치(복구) 사이클을 연다.
func TestHandleIdleJob_NewDUSPartiallyLoaded_StillReinstalls(t *testing.T) {
	dus := makeNewDUS()
	dip := makeAptJobDIP(verNew)
	ndr := makeNDRWithDriver(true, verNew)
	ndr.Status.Devices = append(ndr.Status.Devices,
		v1alpha1.DeviceEntry{Vendor: jVendor, Model: jModel, DriverLoaded: false, DriverVersion: verNew})
	sm := newUpgradeSMWithRecorder(dus, dip, ndr)
	if _, _, err := sm.handleIdle(context.Background(), dus, dip); err != nil {
		t.Fatalf("handleIdle: %v", err)
	}
	if dus.Status.State != v1alpha1.UpgradeStateRequired {
		t.Errorf("state=%q, want UpgradeRequired(일부 장치 미로드 복구)", dus.Status.State)
	}
}

// 모듈이 로드되지 않은 노드는 새 DUS 라도 버전을 채택하지 않고 설치 사이클을 연다.
func TestHandleIdleJob_NewDUSDriverNotLoaded_InstallsWithoutAdoption(t *testing.T) {
	dus := makeNewDUS()
	dip := makeAptJobDIP(verNew)
	sm := newUpgradeSMWithRecorder(dus, dip, makeNDRWithDriver(false, verNew))
	if _, _, err := sm.handleIdle(context.Background(), dus, dip); err != nil {
		t.Fatalf("handleIdle: %v", err)
	}
	if dus.Status.State != v1alpha1.UpgradeStateRequired || dus.Status.CurrentVersion != "" {
		t.Errorf("state=%q current=%q, want UpgradeRequired·빈 값", dus.Status.State, dus.Status.CurrentVersion)
	}
	if ev := drainEvents(sm); hasEvent(ev, "CurrentVersionAdopted") || !hasEvent(ev, "InstallRequired") {
		t.Errorf("events=%v, want InstallRequired·CurrentVersionAdopted 없음", ev)
	}
}

// 이미 기록된 currentVersion 은 로드된 버전으로 덮지 않고 채택 이벤트도 내지 않는다.
func TestHandleIdleJob_RecordedCurrentVersion_NotAdopted(t *testing.T) {
	dus := makeJobDUS(v1alpha1.UpgradeStateIdle, verNew, verNew)
	dip := makeAptJobDIP(verNew)
	sm := newUpgradeSMWithRecorder(dus, dip, makeNDRWithDriver(true, verOld))
	if _, _, err := sm.handleIdle(context.Background(), dus, dip); err != nil {
		t.Fatalf("handleIdle: %v", err)
	}
	if dus.Status.CurrentVersion != verNew {
		t.Errorf("current=%q, want %s(기록된 값 유지)", dus.Status.CurrentVersion, verNew)
	}
	if ev := drainEvents(sm); hasEvent(ev, "CurrentVersionAdopted") {
		t.Errorf("events=%v, want CurrentVersionAdopted 없음", ev)
	}
}

// 사이클 없이 Idle 에 머물 때(버전 일치, autoUpgrade=false) 이 DUS 가 건 cordon 은 풀고 남의 cordon 은 둔다. 사람이
// 먼저 uncordon 해 소유 표식만 남았으면 표식을 지운다. 같은 노드의 다른 DUS(다른 벤더)가 남긴 표식은 cordon 여부와
// 무관하게 건드리지 않는다. 새 DUS(state 빈 값)는 목표 버전을 채워 Idle 로 맞춘다.
func TestHandleIdleJob_SettleIdle_ReleasesOwnCordonOnly(t *testing.T) {
	const self, other = "self", "n1-furiosa" // owner 값: self = 이 DUS, 그 밖은 다른 DUS 이름
	for _, path := range []struct {
		name        string
		current     string
		autoUpgrade bool
	}{
		{"버전 일치", verNew, true},
		{"autoUpgrade=false", verOld, false},
	} {
		for _, tc := range []struct {
			name              string
			owner             string
			cordoned          bool
			wantUnschedulable bool
			wantMarker        string
		}{
			{"own", self, true, false, ""},
			{"foreign", "", true, true, ""},
			{"stale 표식", self, false, false, ""},
			{"다른 DUS 표식·cordon", other, true, true, other},
			{"다른 DUS 표식·schedulable", other, false, false, other},
		} {
			t.Run(path.name+"/"+tc.name, func(t *testing.T) {
				dus := makeJobDUS("", path.current, "")
				owner := tc.owner
				if owner == self {
					owner = dus.Name
				}
				node := makeCordonedNode(owner, nil)
				node.Spec.Unschedulable = tc.cordoned
				dip := makeJobDIP(verNew, imgNew, path.autoUpgrade, true)
				sm := newUpgradeSMWithRecorder(dus, dip, node, makeNDRWithDriver(true, path.current))
				if _, _, err := sm.TransitionState(context.Background(), dus, dip); err != nil {
					t.Fatalf("TransitionState: %v", err)
				}
				n := getNode(t, sm)
				if n.Spec.Unschedulable != tc.wantUnschedulable {
					t.Errorf("Unschedulable=%v, want %v", n.Spec.Unschedulable, tc.wantUnschedulable)
				}
				if got := n.Annotations[cordonOwnerAnnotationKey]; got != tc.wantMarker {
					t.Errorf("소유 표식=%q, want %q", got, tc.wantMarker)
				}
				if dus.Status.State != v1alpha1.UpgradeStateIdle || dus.Status.DesiredVersion != verNew {
					t.Errorf("state=%q desired=%q, want Idle·%s", dus.Status.State, dus.Status.DesiredVersion, verNew)
				}
			})
		}
	}
}

// 같은 벤더라도 모델이 다른 장치에 로드된 드라이버 버전은 채택하지 않는다. 이 DUS 의 장치는 로드 여부를 알 수 없으므로
// 종전대로 설치 사이클을 연다.
func TestHandleIdleJob_NewDUSOtherModelLoaded_NotAdopted(t *testing.T) {
	dus := makeNewDUS()
	dus.Spec.Model = "a30"
	dip := makeAptJobDIP(verNew)
	ndr := makeNDRWithDriver(true, verNew)
	ndr.Status.Devices[0].Model = "h100"
	sm := newUpgradeSMWithRecorder(dus, dip, ndr)
	if _, _, err := sm.handleIdle(context.Background(), dus, dip); err != nil {
		t.Fatalf("handleIdle: %v", err)
	}
	if dus.Status.State != v1alpha1.UpgradeStateRequired || dus.Status.CurrentVersion != "" {
		t.Errorf("state=%q current=%q, want UpgradeRequired·빈 값", dus.Status.State, dus.Status.CurrentVersion)
	}
	if ev := drainEvents(sm); hasEvent(ev, "CurrentVersionAdopted") {
		t.Errorf("events=%v, want CurrentVersionAdopted 없음", ev)
	}
}

// driverNotLoaded 헬퍼 단위 검증.
func TestDriverNotLoaded(t *testing.T) {
	mkNDR := func(loaded bool) *v1alpha1.NodeDeviceReport {
		return &v1alpha1.NodeDeviceReport{
			ObjectMeta: metav1.ObjectMeta{Name: jNode},
			Spec:       v1alpha1.NodeDeviceReportSpec{NodeName: jNode},
			Status: v1alpha1.NodeDeviceReportStatus{
				Devices: []v1alpha1.DeviceEntry{
					{Vendor: jVendor, Model: jModel, DriverLoaded: loaded, DriverVersion: verNew},
				},
			},
		}
	}
	// 로드 안 됨 → true
	sm := newUpgradeSMWithRecorder(mkNDR(false))
	if nl, err := sm.driverNotLoaded(context.Background(), jNode, jVendor, jModel); err != nil || !nl {
		t.Errorf("driverLoaded=false 인데 notLoaded=%v err=%v", nl, err)
	}
	// 로드됨 → false
	sm2 := newUpgradeSMWithRecorder(mkNDR(true))
	if nl, err := sm2.driverNotLoaded(context.Background(), jNode, jVendor, jModel); err != nil || nl {
		t.Errorf("driverLoaded=true 인데 notLoaded=%v err=%v", nl, err)
	}
	// NDR 부재 → false(에러 아님)
	sm3 := newUpgradeSMWithRecorder()
	if nl, err := sm3.driverNotLoaded(context.Background(), jNode, jVendor, jModel); err != nil || nl {
		t.Errorf("NDR 부재인데 notLoaded=%v err=%v", nl, err)
	}
}

// daemonset 모드에서는 autoUpgrade=false 이면 초기 설치 분기가 발동하지 않아야 한다(회귀 0).
func TestHandleIdleDaemonset_NoInitialInstallBranch(t *testing.T) {
	dus := makeJobDUS(v1alpha1.UpgradeStateIdle, "", "")
	// daemonset(mode 미지정) + autoUpgrade 없음.
	dip := &v1alpha1.DriverInstallPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: jVendor},
		Spec: v1alpha1.DriverInstallPolicySpec{
			Vendor: jVendor, Model: jModel,
			Driver: v1alpha1.DriverSpec{Version: verOld},
		},
	}
	sm := newUpgradeSMWithRecorder(dus, dip)

	if _, _, err := sm.handleIdle(context.Background(), dus, dip); err != nil {
		t.Fatalf("handleIdle 실패: %v", err)
	}
	if dus.Status.State == v1alpha1.UpgradeStateRequired {
		t.Error("daemonset 모드가 Job 초기 설치 분기로 전이됨 (회귀)")
	}
}

// ── handleUpgradingJob ───────────────────────────

func TestHandleUpgradingJob_CreatesJob(t *testing.T) {
	dus := makeJobDUS(v1alpha1.UpgradeStateUpgrading, verOld, verNew)
	// handleIdle 이 Upgrading 진입 전에 PreviousVersion 을 세팅한다(Q2 캡처의 소스).
	dus.Status.PreviousVersion = verOld
	dip := makeJobDIP(verNew, imgNew, true, true)
	sm := newUpgradeSMWithRecorder(dus, dip)

	req, _, err := sm.handleUpgradingJob(context.Background(), dus, dip)
	if err != nil {
		t.Fatalf("handleUpgradingJob 실패: %v", err)
	}
	if !req {
		t.Error("requeue 기대")
	}
	if dus.Status.State != v1alpha1.UpgradeStateValidating {
		t.Errorf("state=%q, want Validating", dus.Status.State)
	}
	var job batchv1.Job
	jn := naming.InstallJobName(jVendor, jModel, jNode)
	if err := sm.Get(context.Background(), types.NamespacedName{Name: jn, Namespace: driverjob.Namespace}, &job); err != nil {
		t.Fatalf("install Job 미생성: %v", err)
	}
	if jobContainerImage(&job) != imgNew {
		t.Errorf("job image=%q, want %q", jobContainerImage(&job), imgNew)
	}
	// Q2: rollback 대상 이미지 캡처 (PreviousVersion=verOld + variant -v16)
	if dus.Status.PreviousImage != imgOld {
		t.Errorf("PreviousImage 캡처 실패: got %q, want %q", dus.Status.PreviousImage, imgOld)
	}
}

// ── handleValidatingJob ──────────────────────────

func TestHandleValidatingJob_CompleteAndNDRMatch_Uncordoning(t *testing.T) {
	dus := makeJobDUS(v1alpha1.UpgradeStateValidating, verOld, verNew)
	dip := makeJobDIP(verNew, imgNew, true, true)
	job := makeInstallJob(true, false)
	ndr := &v1alpha1.NodeDeviceReport{
		ObjectMeta: metav1.ObjectMeta{Name: jNode},
		Spec:       v1alpha1.NodeDeviceReportSpec{NodeName: jNode},
		Status: v1alpha1.NodeDeviceReportStatus{
			Devices: []v1alpha1.DeviceEntry{
				{Vendor: jVendor, Model: jModel, DriverLoaded: true, DriverVersion: verNew, Count: 1},
			},
		},
	}
	dp := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      jVendor + "-device-plugin-abc",
			Namespace: "kube-system",
			Labels:    map[string]string{"app.kubernetes.io/name": jVendor + "-device-plugin"},
		},
		Spec: corev1.PodSpec{NodeName: jNode},
		Status: corev1.PodStatus{
			Conditions: []corev1.PodCondition{{Type: corev1.ContainersReady, Status: corev1.ConditionTrue}},
		},
	}
	sm := newUpgradeSMWithRecorder(dus, dip, job, ndr, dp)

	if _, _, err := sm.handleValidatingJob(context.Background(), dus, dip); err != nil {
		t.Fatalf("handleValidatingJob 실패: %v", err)
	}
	if dus.Status.State != v1alpha1.UpgradeStateUncordoning {
		t.Errorf("state=%q, want Uncordoning", dus.Status.State)
	}
	if dus.Status.CurrentVersion != verNew {
		t.Errorf("currentVersion=%q, want %q (검증 성공 후 갱신)", dus.Status.CurrentVersion, verNew)
	}
}

func TestHandleValidatingJob_NotComplete_Requeue(t *testing.T) {
	dus := makeJobDUS(v1alpha1.UpgradeStateValidating, verOld, verNew)
	dip := makeJobDIP(verNew, imgNew, true, true)
	job := makeInstallJob(false, false) // 미완료
	sm := newUpgradeSMWithRecorder(dus, dip, job)

	req, after, err := sm.handleValidatingJob(context.Background(), dus, dip)
	if err != nil {
		t.Fatalf("handleValidatingJob 실패: %v", err)
	}
	if !req || after == 0 {
		t.Error("미완료 Job 은 requeue 기대")
	}
	if dus.Status.State != v1alpha1.UpgradeStateValidating {
		t.Errorf("state=%q, want Validating 유지", dus.Status.State)
	}
}

func TestHandleValidatingJob_Failed_RollbackOnFailure(t *testing.T) {
	dus := makeJobDUS(v1alpha1.UpgradeStateValidating, verOld, verNew)
	dip := makeJobDIP(verNew, imgNew, true, true) // rollbackOnFailure=true
	job := makeInstallJob(false, true)            // 실패
	sm := newUpgradeSMWithRecorder(dus, dip, job)

	if _, _, err := sm.handleValidatingJob(context.Background(), dus, dip); err != nil {
		t.Fatalf("handleValidatingJob 실패: %v", err)
	}
	if dus.Status.State != v1alpha1.UpgradeStateRollback {
		t.Errorf("state=%q, want Rollback (Job 실패+RollbackOnFailure)", dus.Status.State)
	}
}

func TestHandleValidatingJob_Failed_NoRollback_Failed(t *testing.T) {
	dus := makeJobDUS(v1alpha1.UpgradeStateValidating, verOld, verNew)
	dip := makeJobDIP(verNew, imgNew, true, false) // rollbackOnFailure=false
	job := makeInstallJob(false, true)
	sm := newUpgradeSMWithRecorder(dus, dip, job)

	if _, _, err := sm.handleValidatingJob(context.Background(), dus, dip); err != nil {
		t.Fatalf("handleValidatingJob 실패: %v", err)
	}
	if dus.Status.State != v1alpha1.UpgradeStateFailed {
		t.Errorf("state=%q, want Failed (Job 실패+rollback 비활성)", dus.Status.State)
	}
}

// ── handleRollbackJob ────────────────────────────

func TestHandleRollbackJob_NoPreviousVersion_Failed(t *testing.T) {
	dus := makeJobDUS(v1alpha1.UpgradeStateRollback, verNew, verNew)
	dus.Status.PreviousVersion = "" // 이전 버전 없음
	dip := makeJobDIP(verNew, imgNew, true, true)
	sm := newUpgradeSMWithRecorder(dus, dip)

	if _, _, err := sm.handleRollbackJob(context.Background(), dus, dip); err != nil {
		t.Fatalf("handleRollbackJob 실패: %v", err)
	}
	if dus.Status.State != v1alpha1.UpgradeStateFailed {
		t.Errorf("state=%q, want Failed (이전 버전 없음)", dus.Status.State)
	}
}

// 롤백 횟수를 소진한 Failed 메시지와 RollbackExhausted 이벤트는 직전 전이에 실린 설치 원인(저장소에 요청 버전 없음 등)을
// 이어 붙인다. 원인이 없으면 "롤백 N회 초과" 만 남아 무엇이 설치를 막았는지 알 수 없다.
func TestHandleRollbackJob_Exhausted_KeepsLastCause(t *testing.T) {
	dus := makeJobDUS(v1alpha1.UpgradeStateRollback, verNew, verNew)
	dus.Status.PreviousVersion = verOld
	dus.Status.RollbackAttempts = 3
	dus.Status.Message = withCause("install Job 실패: 롤백 시작", versionUnavailableDefaultCause)
	dip := makeJobDIP(verNew, imgNew, true, true)
	sm := newUpgradeSMWithRecorder(dus, dip)
	if _, _, err := sm.handleRollbackJob(context.Background(), dus, dip); err != nil {
		t.Fatalf("handleRollbackJob: %v", err)
	}
	if dus.Status.State != v1alpha1.UpgradeStateFailed || !strings.Contains(dus.Status.Message, "롤백 3회 초과") ||
		!strings.Contains(dus.Status.Message, versionUnavailableDefaultCause) {
		t.Errorf("state=%s message=%q", dus.Status.State, dus.Status.Message)
	}
	events := drainEvents(sm)
	if !hasEvent(events, "RollbackExhausted") || !hasEvent(events, versionUnavailableDefaultCause) {
		t.Errorf("RollbackExhausted 이벤트에 직전 원인이 없다: %v", events)
	}
}

func TestHandleRollbackJob_CreatesRollbackJob(t *testing.T) {
	dus := makeJobDUS(v1alpha1.UpgradeStateRollback, verNew, verNew)
	dus.Status.PreviousVersion = verOld
	dus.Status.PreviousImage = imgOld // 캡처본 존재
	dip := makeJobDIP(verNew, imgNew, true, true)
	sm := newUpgradeSMWithRecorder(dus, dip)

	if _, _, err := sm.handleRollbackJob(context.Background(), dus, dip); err != nil {
		t.Fatalf("handleRollbackJob 실패: %v", err)
	}
	if dus.Status.State != v1alpha1.UpgradeStateValidating {
		t.Errorf("state=%q, want Validating (rollback Job 생성 후)", dus.Status.State)
	}
	if dus.Status.DesiredVersion != verOld {
		t.Errorf("desiredVersion=%q, want %q (이전 버전)", dus.Status.DesiredVersion, verOld)
	}
	if dus.Status.RollbackAttempts != 1 {
		t.Errorf("rollbackAttempts=%d, want 1", dus.Status.RollbackAttempts)
	}
	var job batchv1.Job
	jn := naming.InstallJobName(jVendor, jModel, jNode)
	if err := sm.Get(context.Background(), types.NamespacedName{Name: jn, Namespace: driverjob.Namespace}, &job); err != nil {
		t.Fatalf("rollback Job 미생성: %v", err)
	}
	if jobContainerImage(&job) != imgOld {
		t.Errorf("rollback job image=%q, want %q (이전 버전)", jobContainerImage(&job), imgOld)
	}

	// 정책은 allowDowngrade 를 켜지 않았다(makeJobDIP 는 이 필드를 건드리지 않는다). 그래도
	// 롤백 Job 은 다운그레이드를 허용받아야 한다 — 아니면 installer 자신의 가드가 설치를
	// 거부해 롤백이 무동작이 된다(라이브 관측).
	//
	// **이 단언이 호출부를 지킨다.** 렌더러 쪽 시험(driverjob/rollbackjob_test.go)만으로는
	// 이 자리를 RenderInstallJob 으로 되돌려도 아무도 실패하지 않는다.
	var allowDowngrade string
	for _, e := range job.Spec.Template.Spec.Containers[0].Env {
		if e.Name == "ALLOW_DOWNGRADE" {
			allowDowngrade = e.Value
		}
	}
	if allowDowngrade != "true" {
		t.Errorf("rollback job ALLOW_DOWNGRADE=%q, want \"true\" — 롤백이 자기 가드에 막힌다", allowDowngrade)
	}
}

// ── install Job 신원(이미지+목표 버전) ────────────
// apt/script 인스톨러는 같은 이미지가 모든 드라이버 버전을 설치한다 — 목표 버전은 이미지 태그가 아니라
// DRIVER_VERSION env 로 들어간다. 그래서 이미지만으로 Job 을 식별하면 지난 사이클이 남긴 완료된 Job 을 이번
// 사이클의 Job 으로 착각한다. 라이브 클러스터에서 관측한 순서: 595.84 사이클이 끝난 12초 뒤 580.173.02 사이클이
// 시작하고, 앞 사이클의 완료된 Job 이 TTL 안에 살아 있어 재사용된다. 580 설치는 한 번도 생성되지 않은 채 validator 가
// 앞 Job 의 결과(595.84)를 10분간 채점하고, 검증 예산 만료 → 불필요한 rollback → 불필요한 재부팅으로 이어진다.

// makeAptJobDIP 는 apt 인스톨러 정책이다 — 모든 버전이 같은 이미지를 쓴다(라이브 구성).
func makeAptJobDIP(version string) *v1alpha1.DriverInstallPolicy {
	dip := makeJobDIP(version, imgNew, true, true)
	dip.Spec.Driver.Installer = v1alpha1.DriverInstallerAPT
	return dip
}

// makeVersionedInstallJob 는 DRIVER_VERSION env 를 담은 install Job 이다(RenderInstallJob 과 동일 형태).
func makeVersionedInstallJob(image, version string, complete bool) *batchv1.Job {
	j := makeInstallJob(complete, false)
	j.Spec.Template.Spec.Containers[0].Image = image
	j.Spec.Template.Spec.Containers[0].Env = []corev1.EnvVar{
		{Name: "RUN_MODE", Value: "job"},
		{Name: "DRIVER_VERSION", Value: version},
	}
	return j
}

// 같은 이미지 + 다른 목표 버전인 잔여 Job 은 이번 사이클의 Job 이 아니다 — 삭제 후 재생성.
func TestHandleUpgradingJob_StaleJobSameImageOtherVersion_Recreated(t *testing.T) {
	dus := makeJobDUS(v1alpha1.UpgradeStateUpgrading, verNew, verOld)
	dip := makeAptJobDIP(verOld)
	stale := makeVersionedInstallJob(imgNew, verNew, true) // 지난 사이클(verNew) 산물, 완료됨
	sm := newUpgradeSMWithRecorder(dus, dip, stale)

	if _, _, err := sm.handleUpgradingJob(context.Background(), dus, dip); err != nil {
		t.Fatalf("handleUpgradingJob 실패: %v", err)
	}
	if dus.Status.State == v1alpha1.UpgradeStateValidating {
		t.Error("지난 사이클의 완료된 Job 을 이번 사이클 Job 으로 재사용했다 — 목표 버전이 설치되지 않는다")
	}
	var job batchv1.Job
	jn := naming.InstallJobName(jVendor, jModel, jNode)
	if err := sm.Get(context.Background(), types.NamespacedName{Name: jn, Namespace: driverjob.Namespace}, &job); err == nil {
		t.Errorf("잔여 Job 이 삭제되지 않음 (DRIVER_VERSION=%q, 목표=%q)", jobDriverVersion(&job), verOld)
	}
}

// 같은 이미지 + 같은 목표 버전이면 이번 사이클의 Job 이다 — 재사용(재생성 금지).
func TestHandleUpgradingJob_SameImageSameVersion_Reused(t *testing.T) {
	dus := makeJobDUS(v1alpha1.UpgradeStateUpgrading, verOld, verNew)
	dip := makeAptJobDIP(verNew)
	mine := makeVersionedInstallJob(imgNew, verNew, false) // 이번 사이클, 진행 중
	sm := newUpgradeSMWithRecorder(dus, dip, mine)

	if _, _, err := sm.handleUpgradingJob(context.Background(), dus, dip); err != nil {
		t.Fatalf("handleUpgradingJob 실패: %v", err)
	}
	if dus.Status.State != v1alpha1.UpgradeStateValidating {
		t.Errorf("state=%q, want Validating (같은 버전 Job 재사용)", dus.Status.State)
	}
	var job batchv1.Job
	jn := naming.InstallJobName(jVendor, jModel, jNode)
	if err := sm.Get(context.Background(), types.NamespacedName{Name: jn, Namespace: driverjob.Namespace}, &job); err != nil {
		t.Error("진행 중인 이번 사이클 Job 이 삭제됨 — 설치가 중단된다")
	}
}

// rollback 도 같은 신원 규칙을 쓴다 — 실패한 desired 버전 Job 을 rollback Job 으로 오인하면
// 되돌리기가 한 번도 실행되지 않는다.
func TestHandleRollbackJob_StaleJobSameImageOtherVersion_Recreated(t *testing.T) {
	dus := makeJobDUS(v1alpha1.UpgradeStateRollback, verOld, verNew)
	dus.Status.PreviousVersion = verOld
	dip := makeAptJobDIP(verNew)
	failedDesired := makeVersionedInstallJob(imgNew, verNew, true) // 되돌릴 대상이 아닌 Job
	sm := newUpgradeSMWithRecorder(dus, dip, failedDesired)

	if _, _, err := sm.handleRollbackJob(context.Background(), dus, dip); err != nil {
		t.Fatalf("handleRollbackJob 실패: %v", err)
	}
	var job batchv1.Job
	jn := naming.InstallJobName(jVendor, jModel, jNode)
	err := sm.Get(context.Background(), types.NamespacedName{Name: jn, Namespace: driverjob.Namespace}, &job)
	if err == nil && jobDriverVersion(&job) == verNew {
		t.Error("desired 버전 Job 을 rollback Job 으로 오인 — 되돌리기가 실행되지 않는다")
	}
}

// ── job status 헬퍼 ──────────────────────────────

func TestJobStatusHelpers(t *testing.T) {
	if c := makeInstallJob(true, false); !jobComplete(c) || jobFailed(c) {
		t.Error("complete job 판정 오류")
	}
	if f := makeInstallJob(false, true); jobComplete(f) || !jobFailed(f) {
		t.Error("failed job 판정 오류")
	}
	if r := makeInstallJob(false, false); jobComplete(r) || jobFailed(r) {
		t.Error("running job 판정 오류")
	}
}

func TestReconstructPrevImage(t *testing.T) {
	cases := []struct {
		dipImage, installer, prevVersion, want string
	}{
		// ngc: 이미지가 드라이버를 담으므로 버전별 태그를 재구성한다.
		{imgNew, v1alpha1.DriverInstallerNGC, verOld, imgOld},
		{"reg/nv:1.7.8-v3", v1alpha1.DriverInstallerNGC, "1.7.7", "reg/nv:1.7.7-v3"},
		{"reg/nv:590.48.01", v1alpha1.DriverInstallerNGC, verOld, ""}, // variant 없음 → 재구성 불가
		{"", v1alpha1.DriverInstallerNGC, verOld, ""},                 // 이미지 없음
		{imgNew, v1alpha1.DriverInstallerNGC, "", ""},                 // prevVersion 없음
		// apt/script: 이미지는 버전과 무관하다. 태그를 갈아 끼우면 없는 이미지가 만들어져
		// rollback Job 이 ImagePullBackOff 로 앉는다 — 같은 이미지를 그대로 쓴다.
		{imgNew, v1alpha1.DriverInstallerAPT, verOld, imgNew},
		{"reg/nv:580.159.03-v179", v1alpha1.DriverInstallerAPT, "580.173.02", "reg/nv:580.159.03-v179"},
		{imgNew, v1alpha1.DriverInstallerScript, verOld, imgNew},
		{imgNew, v1alpha1.DriverInstallerAPT, "", ""}, // prevVersion 없음은 여전히 재구성 불가
	}
	for _, c := range cases {
		if got := reconstructPrevImage(c.dipImage, c.installer, c.prevVersion); got != c.want {
			t.Errorf("reconstructPrevImage(%q,%q,%q)=%q, want %q",
				c.dipImage, c.installer, c.prevVersion, got, c.want)
		}
	}
}

// TestRestartStaleDevicePluginPods 는 install Job 완료 시각 이전에 기동한 device-plugin
// Pod 만 삭제(재스캔 유도)하고, 완료 이후 기동 Pod 와 비-plugin Pod 는 보존함을 고정한다.
// device-plugin 재스캔 레이스(업그레이드 후 allocatable=0) 회귀를 방지한다.
func TestRestartStaleDevicePluginPods(t *testing.T) {
	since := metav1.NewTime(metav1.Now().Time)
	mkPod := func(name string, isDP bool, offset time.Duration) *corev1.Pod {
		labels := map[string]string{}
		if isDP {
			labels["app.kubernetes.io/name"] = "kcloud-tt-device-plugin"
		}
		st := metav1.NewTime(since.Add(offset))
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "kcloud", Labels: labels},
			Spec:       corev1.PodSpec{NodeName: jNode},
			Status:     corev1.PodStatus{StartTime: &st},
		}
	}
	stale := mkPod("tt-dp-stale", true, -time.Minute) // 완료 전 기동 → 삭제
	fresh := mkPod("tt-dp-fresh", true, time.Minute)  // 완료 후 기동 → 보존
	other := mkPod("some-app", false, -time.Minute)   // 비-plugin → 보존
	sm := newUpgradeSMWithRecorder(stale, fresh, other)

	n, err := sm.restartStaleDevicePluginPods(context.Background(), jNode, since)
	if err != nil {
		t.Fatalf("restartStaleDevicePluginPods 실패: %v", err)
	}
	if n != 1 {
		t.Fatalf("삭제 건수=%d, want 1 (stale 만)", n)
	}
	var got corev1.Pod
	if err := sm.Get(context.Background(), types.NamespacedName{Name: "tt-dp-stale", Namespace: "kcloud"}, &got); err == nil {
		t.Error("stale device-plugin Pod 가 삭제되지 않음")
	}
	if err := sm.Get(context.Background(), types.NamespacedName{Name: "tt-dp-fresh", Namespace: "kcloud"}, &got); err != nil {
		t.Error("fresh device-plugin Pod 가 삭제됨(보존돼야)")
	}
}

// TestHandleRollbackJob_AptInstallerKeepsImage 는 apt 인스톨러에서 rollback Job 이 정책 이미지를
// 그대로 쓰는 것을 고정한다. 버전으로 태그를 갈아 끼우면 레지스트리에 없는 이미지가 되고
// (실측: nvidia-driver-ds:580.173.02-v179 not found) Job 이 ImagePullBackOff 로 앉아
// 노드가 cordon 상태로 고착된다.
func TestHandleRollbackJob_AptInstallerKeepsImage(t *testing.T) {
	dus := makeJobDUS(v1alpha1.UpgradeStateRollback, verOld, verNew)
	dus.Status.PreviousVersion = verOld
	dip := makeJobDIP(verNew, imgNew, true, true)
	dip.Spec.Driver.Installer = v1alpha1.DriverInstallerAPT
	sm := newUpgradeSMWithRecorder(dus, dip)

	if _, _, err := sm.handleRollbackJob(context.Background(), dus, dip); err != nil {
		t.Fatalf("handleRollingBackJob 실패: %v", err)
	}
	var job batchv1.Job
	jn := naming.InstallJobName(jVendor, jModel, jNode)
	if err := sm.Get(context.Background(), types.NamespacedName{Name: jn, Namespace: driverjob.Namespace}, &job); err != nil {
		t.Fatalf("rollback Job 미생성: %v", err)
	}
	if got := jobContainerImage(&job); got != imgNew {
		t.Errorf("rollback job image=%q, want %q (정책 이미지 그대로)", got, imgNew)
	}
	if dus.Status.DesiredVersion != verOld {
		t.Errorf("desiredVersion=%q, want %q (이전 버전으로 되돌림)", dus.Status.DesiredVersion, verOld)
	}
}

// TestHandleValidatingJob_RunningJobDoesNotConsumeBudget 는 install Job 이 아직 돌고 있는 동안
// 검증 예산이 만료되어 롤백으로 밀려나지 않는 것을 고정한다. 라이브에서 관측한 사례: apt 로 313MB 를
// 받는 도중 10분 예산이 끝나면 설치가 중단되고, 이어진 롤백이 없는 이미지를 집어 노드가 굳는다.
func TestHandleValidatingJob_RunningJobDoesNotConsumeBudget(t *testing.T) {
	dus := makeJobDUS(v1alpha1.UpgradeStateValidating, verOld, verNew)
	dus.Status.LastTransitionTime = metav1.NewTime(time.Now().Add(-30 * time.Minute))
	dip := makeJobDIP(verNew, imgNew, true, true)
	dip.Spec.UpgradePolicy.ValidationTimeout = "10m"
	running := makeInstallJob(false, false)
	sm := newUpgradeSMWithRecorder(dus, dip, running)

	requeue, _, err := sm.handleValidatingJob(context.Background(), dus, dip)
	if err != nil {
		t.Fatalf("handleValidatingJob 실패: %v", err)
	}
	if !requeue {
		t.Error("진행 중인 Job 은 재확인 대기여야 한다")
	}
	if dus.Status.State != v1alpha1.UpgradeStateValidating {
		t.Errorf("state=%q, want Validating — 진행 중인 설치가 예산 만료로 중단됐다", dus.Status.State)
	}
}

// TestHandleValidatingJob_BudgetStartsAfterJobCompletion 는 Job 이 끝난 뒤부터 검증 예산이
// 흐르는 것을 고정한다. 완료 직후라면 Validating 진입이 아무리 오래됐어도 타임아웃이 아니다.
func TestHandleValidatingJob_BudgetStartsAfterJobCompletion(t *testing.T) {
	dus := makeJobDUS(v1alpha1.UpgradeStateValidating, verOld, verNew)
	dus.Status.LastTransitionTime = metav1.NewTime(time.Now().Add(-30 * time.Minute))
	dip := makeJobDIP(verNew, imgNew, true, true)
	dip.Spec.UpgradePolicy.ValidationTimeout = "10m"
	done := makeInstallJob(true, false)
	now := metav1.NewTime(time.Now())
	done.Status.CompletionTime = &now
	sm := newUpgradeSMWithRecorder(dus, dip, done)

	if _, _, err := sm.handleValidatingJob(context.Background(), dus, dip); err != nil {
		t.Fatalf("handleValidatingJob 실패: %v", err)
	}
	if dus.Status.State == v1alpha1.UpgradeStateRollback {
		t.Error("완료 직후인데 검증 타임아웃으로 롤백됐다")
	}
}

// detector 가 PCI 식별자로 제품명을 싣기 시작하면 장치 쪽 model 만 "generic" 에서 "a30" 으로
// 바뀐다 — DriverUpgradeState.spec.model 은 생성 시점 값이라 갱신되지 않는다. 픽스처가 양쪽 다
// "generic" 이면 두 값이 갈린 조합의 불일치가 시험에 잡히지 않고, 라이브에서는 재부팅 게이트와
// 자가복구 게이트가 모든 장치를 걸러 조용히 죽는다(과거 결함 재발 지점). 양방향을 다 고정한다.
func TestDeviceModelMatchesTreatsGenericAsWildcard(t *testing.T) {
	for _, tc := range []struct {
		name, deviceModel, specModel string
		want                         bool
	}{
		{"둘 다 미판정", "generic", "generic", true},
		{"장치만 판정됨 — 기록은 미판정 시점 값", "a30", "generic", true},
		{"기록만 판정됨 — 이미지 되돌린 뒤", "generic", "a30", true},
		{"둘 다 판정됐고 같다", "a30", "a30", true},
		{"둘 다 판정됐고 다르다", "a2", "a30", false},
		{"spec 이 비면 벤더 전체", "a30", "", true},
		{"대소문자 무시", "A30", "a30", true},
		// 표준 PCI DB 계층이 붙으면 장치 이름만 구체화된다(실측 10de:20f1 → a100-pcie-40gb).
		// 제품군 이름으로 쓴 spec 이 안 걸리면 정책이 nil 이 되어 아무 일도 안 일어난다.
		{"장치가 구체화됨 — spec 은 제품군", "a100-pcie-40gb", "a100", true},
		{"기록이 구체적 — 장치가 제품군", "a100", "a100-pcie-40gb", true},
		{"제품군이 다르다", "a100-pcie-40gb", "a30", false},
		{"접두어 경계 없음 — a1 은 a100 이 아니다", "a100-pcie-40gb", "a1", false},
		{"표기가 통째로 바뀜 — 접두어로 못 덮는다", "a100-sxm4-40gb", "a100-pcie-40gb", false},
	} {
		if got := DeviceModelMatches(tc.deviceModel, tc.specModel); got != tc.want {
			t.Errorf("%s: DeviceModelMatches(%q, %q) = %v, want %v",
				tc.name, tc.deviceModel, tc.specModel, got, tc.want)
		}
	}
}

// ── 지난 사이클·단계가 남긴 끝난 Job ─────────────────
// install·rollback Job 은 노드 이름으로 이름이 정해지고 끝난 뒤 TTL(600초) 동안 남는다. 성공한 설치 뒤 10분 안에
// 드라이버가 내려가 self-heal 이 열리거나 같은 이름으로 노드를 다시 만들면, 같은 목표의 그 완료 Job 을 재사용해
// 설치 없이 검증으로 가고 cordon·drain 뒤 검증 시한에 실패한다.

// completedJob 은 완료 시각이 done 인 job 이다.
func completedJob(job *batchv1.Job, done time.Time) *batchv1.Job {
	ts := metav1.NewTime(done)
	job.Status.Succeeded = 1
	job.Status.Conditions = append(job.Status.Conditions,
		batchv1.JobCondition{Type: batchv1.JobComplete, Status: corev1.ConditionTrue})
	job.Status.CompletionTime = &ts
	return job
}

// failedJobAt 은 done 에 Failed 조건이 선 job 이다.
func failedJobAt(job *batchv1.Job, done time.Time) *batchv1.Job {
	job.Status.Failed = 6
	job.Status.Conditions = append(job.Status.Conditions, batchv1.JobCondition{
		Type: batchv1.JobFailed, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(done)})
	return job
}

// 드라이버가 내려가 Idle 이 self-heal 사이클을 열면, 지난 사이클이 남긴 같은 목표의 완료 install Job 을 재사용하지
// 않고 새 Job 을 만든다(InstallJobCreated).
func TestSelfHealCycleRunsFreshInstallJob(t *testing.T) {
	dus := makeJobDUS(v1alpha1.UpgradeStateIdle, verNew, verNew)
	dus.Status.LastTransitionTime = metav1.NewTime(time.Now().Add(-time.Hour))
	dip := makeJobDIP(verNew, imgNew, true, true)
	stale := completedJob(driverjob.RenderInstallJob(dip, jNode, imgNew, verNew), time.Now().Add(-5*time.Minute))
	sm := newUpgradeSMWithRecorder(dus, dip, kernel515Node(), makeNDRWithDriver(false, verNew), stale)

	for i := 0; i < 12 && dus.Status.State != v1alpha1.UpgradeStateValidating; i++ {
		if _, _, err := sm.TransitionState(context.Background(), dus, dip); err != nil {
			t.Fatalf("TransitionState(%s): %v", dus.Status.State, err)
		}
	}
	if dus.Status.State != v1alpha1.UpgradeStateValidating {
		t.Fatalf("state=%q, Validating 기대(message %q)", dus.Status.State, dus.Status.Message)
	}
	if !hasEvent(drainEvents(sm), "InstallJobCreated") {
		t.Error("InstallJobCreated 없음 — 지난 사이클의 완료 Job 을 재사용했다(설치 없이 검증)")
	}
	if job := installJobOf(t, sm); jobComplete(job) {
		t.Error("완료된 옛 Job 이 그대로 남았다")
	}
}

// Upgrading 의 재사용 판단은 Job 이 끝난 시각과 상태 진입 시각을 비교한다. 이 Upgrading 에서 만든 Job(진입 뒤
// 완료 — 상태 저장 실패·operator 재시작 뒤 재진입)은 재사용한다. 진입 전에 끝난 Job(지난 사이클의 완료·실패, 또는
// 재부팅 뒤 재진입에서 handleRebooting 의 삭제가 아직 반영되지 않은 재부팅 전 Job)은 지우고 새로 만든다.
func TestHandleUpgradingJob_ReusesOnlyJobsOfThisState(t *testing.T) {
	for _, c := range []struct {
		name    string
		entered time.Duration // 상태 진입 시각(지금 기준)
		failed  bool
		reuse   bool
	}{
		{"같은 상태 재진입(진입 뒤 완료)", -10 * time.Minute, false, true},
		{"지난 사이클·재부팅 전에 끝난 Job", 0, false, false},
		{"지난 사이클에 실패한 Job", 0, true, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx := context.Background()
			dus := makeJobDUS(v1alpha1.UpgradeStateUpgrading, verOld, verNew)
			dus.Status.LastTransitionTime = metav1.NewTime(time.Now().Add(c.entered))
			dip := makeAptJobDIP(verNew)
			job := completedJob(driverjob.RenderInstallJob(dip, jNode, imgNew, verNew), time.Now().Add(-5*time.Minute))
			if c.failed {
				job = failedJobAt(driverjob.RenderInstallJob(dip, jNode, imgNew, verNew), time.Now().Add(-5*time.Minute))
			}
			sm := newUpgradeSMWithRecorder(dus, dip, job)

			if _, _, err := sm.handleUpgradingJob(ctx, dus, dip); err != nil {
				t.Fatalf("handleUpgradingJob: %v", err)
			}
			if c.reuse {
				if dus.Status.State != v1alpha1.UpgradeStateValidating || !jobComplete(installJobOf(t, sm)) {
					t.Errorf("state=%s — 이 상태의 Job 을 재사용해야 한다", dus.Status.State)
				}
				return
			}
			key := types.NamespacedName{Name: job.Name, Namespace: job.Namespace}
			if err := sm.Get(ctx, key, &batchv1.Job{}); !apierrors.IsNotFound(err) || dus.Status.State != v1alpha1.UpgradeStateUpgrading {
				t.Fatalf("state=%s err=%v — 옛 Job 을 지우고 Upgrading 에 머물러야 한다", dus.Status.State, err)
			}
			if _, _, err := sm.handleUpgradingJob(ctx, dus, dip); err != nil {
				t.Fatalf("2차 handleUpgradingJob: %v", err)
			}
			if job := installJobOf(t, sm); !hasEvent(drainEvents(sm), "InstallJobCreated") || jobComplete(job) || jobFailed(job) {
				t.Error("새 install Job 을 만들지 않았다")
			}
		})
	}
}

// rollback 경로도 같은 규칙이다 — 이 Rollback 진입 전에 끝난 rollback 대상 Job(지난 롤백 시도)은 재사용하지 않고
// 다시 만든다(그때 시도 횟수를 센다). 이 Rollback 에서 만든 Job 은 재사용하고 세지 않는다.
func TestHandleRollbackJob_ReusesOnlyJobsOfThisState(t *testing.T) {
	for _, c := range []struct {
		name    string
		entered time.Duration
		reuse   bool
	}{
		{"같은 상태 재진입(진입 뒤 완료)", -10 * time.Minute, true},
		{"이 Rollback 진입 전에 끝난 Job", 0, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx := context.Background()
			dus := makeJobDUS(v1alpha1.UpgradeStateRollback, verOld, verNew)
			dus.Status.PreviousVersion = verOld
			dus.Status.LastTransitionTime = metav1.NewTime(time.Now().Add(c.entered))
			dus.Status.Message = timeoutRollbackMsg
			dip := makeAptJobDIP(verNew)
			job := completedJob(driverjob.RenderRollbackJob(dip, jNode, imgNew, verOld), time.Now().Add(-5*time.Minute))
			sm := newUpgradeSMWithRecorder(dus, dip, job)

			for i := 0; i < 3 && dus.Status.State == v1alpha1.UpgradeStateRollback; i++ {
				if _, _, err := sm.handleRollbackJob(ctx, dus, dip); err != nil {
					t.Fatalf("handleRollbackJob: %v", err)
				}
			}
			if dus.Status.State != v1alpha1.UpgradeStateValidating {
				t.Fatalf("state=%s, Validating 기대", dus.Status.State)
			}
			wantAttempts := int32(1)
			if c.reuse {
				wantAttempts = 0
			}
			if dus.Status.RollbackAttempts != wantAttempts || jobComplete(installJobOf(t, sm)) != c.reuse {
				t.Errorf("RollbackAttempts=%d complete=%v — 재사용=%v 기대", dus.Status.RollbackAttempts,
					jobComplete(installJobOf(t, sm)), c.reuse)
			}
			// 재사용·새로 만들기 모두 롤백 원인(Rollback 으로 전이한 메시지)을 Validating 메시지에 잇는다.
			if !strings.HasSuffix(dus.Status.Message, " — "+timeoutRollbackMsg) {
				t.Errorf("message=%q — 롤백 원인 %q 이 빠졌다", dus.Status.Message, timeoutRollbackMsg)
			}
		})
	}
}

// timeoutRollbackMsg 는 검증 시한으로 Rollback 에 들어온 상태 메시지다(handleValidatingJob).
const timeoutRollbackMsg = "검증 타임아웃(job): 롤백 시작"

// newSplitReaderSM 은 캐시(Client)에는 cached 가, API 서버(APIReader)에는 live 가 보이는 상태 기계다 — 캐시가
// API 서버를 아직 따라오지 못한 순간을 흉내 낸다.
func newSplitReaderSM(live []client.Object, cached ...client.Object) *UpgradeStateMachine {
	sm := newUpgradeSMWithRecorder(cached...)
	sm.APIReader = fake.NewClientBuilder().WithScheme(newUpgradeTestScheme()).WithObjects(live...).
		WithStatusSubresource(&v1alpha1.DriverUpgradeState{}).Build()
	return sm
}

// 재사용 판단은 캐시 없는 읽기(APIReader)로 한다. 재부팅 뒤 handleRebooting 이 지운 Job 이 캐시에 진행 중으로 남아
// 보일 때 캐시를 믿으면 그 Job 을 재사용해 Validating 으로 가고, Job 이 사라진 뒤 새 Job 없이 검증 시한(기본 15분)까지
// cordon 한 채 기다린다. 아래 SM 은 캐시(Client)에만 그 Job 이 있고 API 서버 쪽(APIReader)에는 없다.
func TestReuseDecisionReadsLiveJob(t *testing.T) {
	ctx := context.Background()
	t.Run("install", func(t *testing.T) {
		dus := makeJobDUS(v1alpha1.UpgradeStateUpgrading, verOld, verNew)
		dip := makeAptJobDIP(verNew)
		cachedOnly := driverjob.RenderInstallJob(dip, jNode, imgNew, verNew) // 지워졌지만 캐시에 남은 진행 중 Job
		sm := newSplitReaderSM(nil, cachedOnly)

		if _, _, err := sm.handleUpgradingJob(ctx, dus, dip); err != nil {
			t.Fatalf("handleUpgradingJob: %v", err)
		}
		if !hasEvent(drainEvents(sm), "InstallJobCreated") || dus.Status.Message == "install Job 재사용" {
			t.Errorf("message=%q — 캐시에만 남은 Job 을 재사용했다", dus.Status.Message)
		}
	})
	t.Run("rollback", func(t *testing.T) {
		dus := makeJobDUS(v1alpha1.UpgradeStateRollback, verOld, verNew)
		dus.Status.PreviousVersion = verOld
		dip := makeAptJobDIP(verNew)
		cachedOnly := driverjob.RenderRollbackJob(dip, jNode, imgNew, verOld)
		sm := newSplitReaderSM(nil, cachedOnly)

		if _, _, err := sm.handleRollbackJob(ctx, dus, dip); err != nil {
			t.Fatalf("handleRollbackJob: %v", err)
		}
		if dus.Status.RollbackAttempts != 1 || !hasEvent(drainEvents(sm), "RollbackStarted") {
			t.Errorf("RollbackAttempts=%d message=%q — 캐시에만 남은 rollback Job 을 재사용했다",
				dus.Status.RollbackAttempts, dus.Status.Message)
		}
	})
}

// ── 설치 기록으로 고르는 롤백 이미지(ngc) ─────────────
// 이미지가 버전을 담는 정책의 이전 이미지를 "새 정책 이미지의 -vN + 이전 버전" 으로 재구성하면, 빌드 개정이 버전마다
// 다를 때 없는 이미지가 나오고(…:580.126.09-v16 → …:590.48.01-v17 업그레이드의 롤백이 …:580.126.09-v17) 규칙 밖
// 태그는 재구성하지 못한다.

// recordedT1Image 는 규칙 밖 태그(시험 이미지 …-t1-<rev>)로 580.126.09 를 설치한 기록 이미지다.
const recordedT1Image = "reg/nv:580.126.09-t1-a1"

// installRecord 는 설치 기록(lastInstalledImage·lastInstalledVersion)만 담은 DUS 다.
func installRecord(image, version string) *v1alpha1.DriverUpgradeState {
	return &v1alpha1.DriverUpgradeState{Status: v1alpha1.DriverUpgradeStateStatus{
		LastInstalledImage: image, LastInstalledVersion: version}}
}

func TestPreviousImageForUsesInstallRecord(t *testing.T) {
	ngcV17 := makeJobDIP(verNew, "reg/nv:590.48.01-v17", true, true)
	ngcT1 := makeJobDIP(verNew, "reg/nv:590.48.01-t1-b2", true, true)
	for _, c := range []struct {
		name       string
		pol        *v1alpha1.DriverInstallPolicy
		state      *v1alpha1.DriverUpgradeState
		prev, want string
	}{
		{"ngc: 기록 버전이 같으면 기록 이미지", ngcV17, installRecord(imgOld, verOld), verOld, imgOld},
		{"ngc: 기록이 없으면 종전 재구성", ngcV17, installRecord("", ""), verOld, "reg/nv:580.126.09-v17"},
		{"ngc: 기록 버전이 다르면 재구성", ngcV17, installRecord("reg/nv:570.195.03-v15", "570.195.03"), verOld,
			"reg/nv:580.126.09-v17"},
		{"ngc: 규칙 밖 태그도 기록이면 그대로", ngcT1, installRecord(recordedT1Image, verOld), verOld, recordedT1Image},
		{"ngc: 규칙 밖 태그에 기록이 없으면 재구성 실패", ngcT1, installRecord("", ""), verOld, ""},
		{"apt: 이미지 규칙 그대로(기록 무시)", makeAptJobDIP(verNew), installRecord("reg/other:v1", verOld), verOld, imgNew},
		{"ngc: 정책 이미지와 저장소가 다른 기록(레지스트리 이전)은 재구성", makeJobDIP(verNew, "newreg/nv:590.48.01-v17", true, true),
			installRecord("oldreg/nv:580.126.09-v15", verOld), verOld, "newreg/nv:580.126.09-v17"},
	} {
		if got := previousImageFor(c.state, c.pol, c.prev); got != c.want {
			t.Errorf("%s: previousImageFor=%q, want %q", c.name, got, c.want)
		}
	}
}

func TestImageRepository(t *testing.T) {
	for ref, want := range map[string]string{
		"reg/nv:580.126.09-v15":      "reg/nv",
		"reg:5000/nv:580.126.09-v15": "reg:5000/nv",
		"reg:5000/nv":                "reg:5000/nv",
		"reg/nv@sha256:0abc":         "reg/nv",
		"nv":                         "nv",
	} {
		if got := imageRepository(ref); got != want {
			t.Errorf("imageRepository(%q)=%q, want %q", ref, got, want)
		}
	}
}

// 검증을 마치면 그 Job 의 이미지와 버전을 이 노드의 설치 기록으로 남긴다. 기록 이미지를 쓰지 않는 정책(apt)은 버전만 남기고
// 이미지를 비운다 — 지난 ngc 설치의 이미지가 남으면 apt → ngc 로 바꾼 뒤의 롤백이 그 이미지를 고른다.
func TestHandleValidatingJob_RecordsInstalledImage(t *testing.T) {
	for _, c := range []struct {
		name      string
		dip       *v1alpha1.DriverInstallPolicy
		wantImage string
	}{
		{"ngc", makeJobDIP(verNew, imgNew, true, true), imgNew},
		{"apt", makeAptJobDIP(verNew), ""},
	} {
		dus := makeJobDUS(v1alpha1.UpgradeStateValidating, verOld, verNew)
		dus.Status.LastInstalledImage, dus.Status.LastInstalledVersion = "reg/nv:570.1-v1", "570.1" // 지난 설치의 기록
		dp := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: jVendor + "-device-plugin-abc", Namespace: "kube-system",
				Labels: map[string]string{"app.kubernetes.io/name": jVendor + "-device-plugin"}},
			Spec: corev1.PodSpec{NodeName: jNode},
			Status: corev1.PodStatus{Conditions: []corev1.PodCondition{
				{Type: corev1.ContainersReady, Status: corev1.ConditionTrue}}},
		}
		sm := newUpgradeSMWithRecorder(dus, c.dip, makeInstallJob(true, false), makeNDRWithDriver(true, verNew), dp)

		if _, _, err := sm.handleValidatingJob(context.Background(), dus, c.dip); err != nil {
			t.Fatalf("%s: handleValidatingJob: %v", c.name, err)
		}
		if dus.Status.State != v1alpha1.UpgradeStateUncordoning ||
			dus.Status.LastInstalledImage != c.wantImage || dus.Status.LastInstalledVersion != verNew {
			t.Errorf("%s: state=%s 기록=(%q, %q), want Uncordoning·(%q, %q)", c.name, dus.Status.State,
				dus.Status.LastInstalledImage, dus.Status.LastInstalledVersion, c.wantImage, verNew)
		}
	}
}

// 규칙 밖 태그(시험 이미지 …-t1-<rev>)로 설치한 노드도 롤백 이미지를 고른다 — 기록이 없으면 재구성에 실패해
// RollbackRefused 로 끝난다. 그 기록에서 온 PreviousImage 는 검증 태그가 아니어도 reconcile 진입 정리가 지우지 않는다.
func TestRollbackUsesRecordedImageForNonStandardTags(t *testing.T) {
	ctx := context.Background()
	pol := makeJobDIP(verNew, "reg/nv:590.48.01-t1-b2", true, true)
	dus := makeJobDUS(v1alpha1.UpgradeStateRollback, verOld, verNew)
	dus.Status.PreviousVersion = verOld
	dus.Status.LastInstalledImage, dus.Status.LastInstalledVersion = recordedT1Image, verOld
	sm := newUpgradeSMWithRecorder(dus, pol)

	if _, _, err := sm.handleRollbackJob(ctx, dus, pol); err != nil {
		t.Fatalf("handleRollbackJob: %v", err)
	}
	if job := installJobOf(t, sm); jobContainerImage(job) != recordedT1Image || dus.Status.State != v1alpha1.UpgradeStateValidating {
		t.Fatalf("state=%s image=%q message=%q — 기록 이미지로 롤백해야 한다", dus.Status.State, jobContainerImage(job), dus.Status.Message)
	}

	kept := makeJobDUS(v1alpha1.UpgradeStateIdle, verNew, verNew)
	kept.Status.PreviousImage = recordedT1Image
	if brokenPreviousImage(kept, pol) {
		t.Error("Job 모드 ngc 정책의 기록 이미지를 검증 태그가 아니라는 이유로 지운다")
	}
	if !brokenPreviousImage(kept, &v1alpha1.DriverInstallPolicy{}) {
		t.Error("daemonset 정책의 규칙 밖 PreviousImage 는 종전대로 정리해야 한다")
	}
	dsNGC := pol.DeepCopy()
	dsNGC.Spec.Driver.Mode = "" // daemonset
	if !brokenPreviousImage(kept, dsNGC) {
		t.Error("daemonset 모드 ngc 정책의 규칙 밖 PreviousImage 도 종전대로 정리해야 한다")
	}
}

// Validating 의 install Job 조회도 캐시 없이 읽는다. 재부팅 뒤 Upgrading 이 옛 완료 Job 을 지우고 새 Job 을 만든 직후 캐시에
// 옛 완료본이 남아 있으면, 그것을 믿고 재설치가 끝나기 전에 검증을 통과하거나(job) 재부팅 전 완료 시각으로 재부팅 뒤 마커를
// fresh 로 읽어 재부팅 한도에 걸린다(reboot marker). 아래 SM 은 캐시(Client)에 옛 완료 Job, APIReader 에 새 진행 중 Job 이 있다.
func TestValidatingReadsLiveJob(t *testing.T) {
	ctx := context.Background()
	done := time.Now().Add(-10 * time.Minute) // 재부팅 전에 끝난 옛 Job 의 완료 시각
	dip := makeJobDIP(verNew, imgNew, true, true)
	t.Run("job", func(t *testing.T) {
		dus := makeJobDUS(v1alpha1.UpgradeStateValidating, verOld, verNew)
		sm := newSplitReaderSM([]client.Object{makeInstallJob(false, false)},
			completedInstallJobAt(done), makeNDRWithDriver(true, verNew), readyDevicePluginPod())

		if _, _, err := sm.handleValidatingJob(ctx, dus, dip); err != nil {
			t.Fatalf("handleValidatingJob: %v", err)
		}
		if dus.Status.State != v1alpha1.UpgradeStateValidating {
			t.Errorf("state=%s — 캐시에만 남은 옛 완료 Job 으로 검증을 통과했다", dus.Status.State)
		}
	})
	t.Run("reboot marker", func(t *testing.T) {
		dus := makeJobDUS(v1alpha1.UpgradeStateValidating, verNew, verNew)
		dus.Status.RebootAttempts = 1
		sm := newSplitReaderSM([]client.Object{makeInstallJob(false, false)},
			rebootNDRAt(true, time.Now()), completedInstallJobAt(done))

		if sm.rebootMarkerIsFresh(ctx, dus) {
			t.Error("캐시에만 남은 재부팅 전 Job 의 완료 시각으로 재부팅 뒤 마커를 fresh 로 읽었다")
		}
	})
}

// readyDevicePluginPod 는 노드의 준비된 device-plugin 파드다(validator 체인의 DevicePlugin 통과용).
func readyDevicePluginPod() *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: jVendor + "-device-plugin-abc", Namespace: "kube-system",
			Labels: map[string]string{"app.kubernetes.io/name": jVendor + "-device-plugin"}},
		Spec: corev1.PodSpec{NodeName: jNode},
		Status: corev1.PodStatus{Conditions: []corev1.PodCondition{
			{Type: corev1.ContainersReady, Status: corev1.ConditionTrue}}},
	}
}

// ── 설치 이미지를 받지 못하는 install·rollback Job ─────────────
// 이미지를 받지 못한 install Job 은 Job 시한(30분)까지 ImagePullBackOff 로 앉아 있고 그동안 노드는 cordon 된다.
// installPullGrace(5분)가 지나면 Job 을 지우고 실패 경로로 간다.

// makeJobPod 는 jobName 의 파드 하나다. container 가 exitCode·reason·message 로 끝난 기록을 지금(lastState 면 직전
// 시도, 컨테이너는 재시작 대기) 남긴다. 라벨은 1.26 부터 붙는 옛 job-name 이다.
func makeJobPod(jobName, container string, exitCode int32, reason, message string, lastState bool) *corev1.Pod {
	term := &corev1.ContainerStateTerminated{ExitCode: exitCode, Reason: reason, Message: message,
		FinishedAt: metav1.Now()}
	cs := corev1.ContainerStatus{Name: container}
	if lastState {
		cs.LastTerminationState.Terminated = term
		cs.State.Waiting = &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}
	} else {
		cs.State.Terminated = term
	}
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: jobName + "-p", Namespace: driverjob.Namespace,
			Labels: map[string]string{"job-name": jobName}},
		Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{cs}},
	}
}

// makeWaitingPod 는 job 의 파드 하나로, container 가 reason·message 로 기다리는 중이다.
func makeWaitingPod(job *batchv1.Job, container, reason, message string) *corev1.Pod {
	p := makeJobPod(job.Name, container, 0, "", "", false)
	p.Status.ContainerStatuses[0].State = corev1.ContainerState{
		Waiting: &corev1.ContainerStateWaiting{Reason: reason, Message: message}}
	return p
}

// pullStuckValidatingSM 은 install 컨테이너가 ImagePullBackOff 로 기다리는 진행 중 install Job(started 에 시작)이 있는
// Validating 상태 기계다.
func pullStuckValidatingSM(dus *v1alpha1.DriverUpgradeState, dip *v1alpha1.DriverInstallPolicy,
	started *metav1.Time) *UpgradeStateMachine {
	job := makeInstallJob(false, false)
	job.Status.StartTime = started
	pod := makeWaitingPod(job, driverjob.InstallContainerName, "ImagePullBackOff", `Back-off pulling image "`+imgNew+`"`)
	return newUpgradeSMWithRecorder(dus, dip, job, pod)
}

// installJobGone 은 install Job 이 지워졌는지다.
func installJobGone(t *testing.T, sm *UpgradeStateMachine) bool {
	t.Helper()
	key := types.NamespacedName{Name: naming.InstallJobName(jVendor, jModel, jNode), Namespace: driverjob.Namespace}
	return apierrors.IsNotFound(sm.Get(context.Background(), key, &batchv1.Job{}))
}

const pullStuckCause = "설치 이미지를 받지 못함(ImagePullBackOff): Back-off pulling image"

// 유예가 지나도 받지 못하면 Job 을 지우고 실패 경로로 간다 — 이전 버전이 있으면 롤백, 첫 설치는 Failed.
func TestHandleValidatingJob_InstallImagePullStuck_FailsAfterGrace(t *testing.T) {
	started := metav1.NewTime(time.Now().Add(-installPullGrace - time.Minute))
	for _, c := range []struct {
		name, previous, wantState, wantHead string
	}{
		{"첫 설치", "", v1alpha1.UpgradeStateFailed, "install Job 실패: 수동 조치 필요"},
		{"업그레이드", verOld, v1alpha1.UpgradeStateRollback, "install Job 실패: 롤백 시작"},
	} {
		dus := makeJobDUS(v1alpha1.UpgradeStateValidating, c.previous, verNew)
		dus.Status.PreviousVersion = c.previous
		dip := makeAptJobDIP(verNew) // rollbackOnFailure=true
		sm := pullStuckValidatingSM(dus, dip, &started)

		if _, _, err := sm.handleValidatingJob(context.Background(), dus, dip); err != nil {
			t.Fatalf("%s: handleValidatingJob: %v", c.name, err)
		}
		if dus.Status.State != c.wantState || !strings.HasPrefix(dus.Status.Message, c.wantHead) ||
			!strings.Contains(dus.Status.Message, pullStuckCause) || !installJobGone(t, sm) {
			t.Errorf("%s: state=%s message=%q gone=%v, want %s·%q·Job 삭제", c.name, dus.Status.State,
				dus.Status.Message, installJobGone(t, sm), c.wantState, pullStuckCause)
		}
	}
}

// 유예(5분) 안이거나 Job 시작 시각을 모르면 kubelet 의 pull 재시도를 기다린다 — Job 과 상태를 그대로 둔다. 유예가 지나도
// pull 실패가 아닌 대기 사유(이미지를 받는 중인 ContainerCreating, 재시작을 기다리는 CrashLoopBackOff)는 계속 기다린다.
func TestHandleValidatingJob_InstallImagePullWithinGrace_KeepsWaiting(t *testing.T) {
	inside := metav1.NewTime(time.Now().Add(-3 * time.Minute))
	outside := metav1.NewTime(time.Now().Add(-installPullGrace - time.Minute))
	for _, c := range []struct {
		name    string
		started *metav1.Time
		reason  string
	}{
		{"유예 안(시작 3분 뒤)", &inside, "ImagePullBackOff"},
		{"시작 시각 없음", nil, "ImagePullBackOff"},
		{"유예 뒤 ContainerCreating", &outside, "ContainerCreating"},
		{"유예 뒤 CrashLoopBackOff", &outside, "CrashLoopBackOff"},
	} {
		dus := makeJobDUS(v1alpha1.UpgradeStateValidating, verOld, verNew)
		dus.Status.PreviousVersion = verOld
		dip := makeAptJobDIP(verNew)
		job := makeInstallJob(false, false)
		job.Status.StartTime = c.started
		sm := newUpgradeSMWithRecorder(dus, dip, job, makeWaitingPod(job, driverjob.InstallContainerName, c.reason, ""))

		requeue, _, err := sm.handleValidatingJob(context.Background(), dus, dip)
		if err != nil || !requeue || dus.Status.State != v1alpha1.UpgradeStateValidating || installJobGone(t, sm) {
			t.Errorf("%s: err=%v requeue=%v state=%s gone=%v, want Validating 대기·Job 유지", c.name, err, requeue,
				dus.Status.State, installJobGone(t, sm))
		}
	}
}

// rollback Job 이 이미지를 받지 못하면 다시 롤백하지 않고 Failed 로 간다 — 다음 롤백도 같은 이미지를 받는다. 롤백 없이
// 끝나므로 failure 지표를 한 번 센다. Failed 메시지는 롤백 원인(Rollback 으로 전이한 메시지)을 직전 상태로 잇는다 — 그
// 시점 상태 메시지는 롤백 시작이라 잇지 않으면 원인이 이벤트에만 남는다.
func TestHandleValidatingJob_RollbackImagePullStuck_FailsWithoutRollback(t *testing.T) {
	ctx := context.Background()
	const rollbackCause = "install Job 실패: 롤백 시작 — " + pullStuckCause // 업그레이드 Job 도 같은 이미지를 받지 못한 경우
	dus := makeJobDUS(v1alpha1.UpgradeStateRollback, verOld, verNew)
	dus.Status.PreviousVersion = verOld
	dus.Status.Message = rollbackCause
	dip := makeAptJobDIP(verNew)
	sm := newUpgradeSMWithRecorder(dus, dip)
	if _, _, err := sm.handleRollbackJob(ctx, dus, dip); err != nil || dus.Status.State != v1alpha1.UpgradeStateValidating {
		t.Fatalf("handleRollbackJob: err=%v state=%s, want Validating(rollback Job 생성)", err, dus.Status.State)
	}
	// 만든 rollback Job 이 유예가 지나도록 이미지를 받지 못한 회차다.
	job := installJobOf(t, sm)
	started := metav1.NewTime(time.Now().Add(-installPullGrace - time.Minute))
	job.Status.StartTime = &started
	sm = newUpgradeSMWithRecorder(dus, dip, job,
		makeWaitingPod(job, driverjob.InstallContainerName, "ImagePullBackOff", `Back-off pulling image "`+imgNew+`"`))
	before := counterValue(t, metrics.UpgradeTotal.WithLabelValues(jVendor, "failure"))

	if _, _, err := sm.handleValidatingJob(ctx, dus, dip); err != nil {
		t.Fatalf("handleValidatingJob: %v", err)
	}
	if d := counterValue(t, metrics.UpgradeTotal.WithLabelValues(jVendor, "failure")) - before; d != 1 {
		t.Errorf("failure 지표 +%v, want 1", d)
	}
	head, tail := "rollback Job 실패: 수동 조치 필요 — "+pullStuckCause, "직전 상태: 롤백 시작(job): "+verOld+" — "+rollbackCause
	if dus.Status.State != v1alpha1.UpgradeStateFailed || !strings.HasPrefix(dus.Status.Message, head) ||
		!strings.HasSuffix(dus.Status.Message, tail) || !installJobGone(t, sm) {
		t.Errorf("state=%s message=%q gone=%v, want Failed·%q…%q·Job 삭제", dus.Status.State,
			dus.Status.Message, installJobGone(t, sm), head, tail)
	}
	if !hasEvent(drainEvents(sm), "RollbackFailed") {
		t.Error("RollbackFailed 이벤트 없음")
	}
}

// 종료 코드 4(저장소에 요청 버전 없음)는 NVIDIA·Furiosa apt 설치기의 계약이다 — backoffLimit 를 기다리지 않고 Job 을 지운
// 뒤 실패로 가고, 종료 메시지가 비면 기본 사유를 쓴다. 계약 밖 설치기(Tenstorrent script, NVIDIA ngc, 다른 벤더의 apt)의
// 4 는 일반 실패처럼 재시작을 기다린다.
func TestHandleValidatingJob_VersionUnavailableExit(t *testing.T) {
	const msg = "저장소에 요청한 드라이버 버전 590.48.01 이 없다"
	for _, c := range []struct {
		name, vendor, installer, message, wantState, wantCause string
		lastState                                              bool
	}{
		{"nvidia apt", "nvidia", v1alpha1.DriverInstallerAPT, msg, v1alpha1.UpgradeStateFailed, msg, true},
		{"furiosa apt", "furiosa", v1alpha1.DriverInstallerAPT, msg, v1alpha1.UpgradeStateFailed, msg, false},
		{"종료 메시지 없음", "furiosa", v1alpha1.DriverInstallerAPT, "", v1alpha1.UpgradeStateFailed,
			versionUnavailableDefaultCause, true},
		{"계약 밖 설치기(script)", "tenstorrent", v1alpha1.DriverInstallerScript, msg, v1alpha1.UpgradeStateValidating, "", true},
		{"계약 밖 설치기(ngc)", "nvidia", v1alpha1.DriverInstallerNGC, msg, v1alpha1.UpgradeStateValidating, "", true},
		{"계약 밖 벤더(apt)", "rebellions", v1alpha1.DriverInstallerAPT, msg, v1alpha1.UpgradeStateValidating, "", true},
	} {
		dip := makeAptJobDIP(verNew)
		dip.Spec.Vendor, dip.Spec.Driver.Installer = c.vendor, c.installer
		dus := makeJobDUS(v1alpha1.UpgradeStateValidating, "", verNew)
		dus.Spec.Vendor = c.vendor
		job := driverjob.RenderInstallJob(dip, jNode, imgNew, verNew)
		pod := makeJobPod(job.Name, driverjob.InstallContainerName, driverjob.ExitCodeVersionUnavailable, "Error",
			c.message, c.lastState)
		sm := newUpgradeSMWithRecorder(dus, dip, job, pod)

		if _, _, err := sm.handleValidatingJob(context.Background(), dus, dip); err != nil {
			t.Fatalf("%s: handleValidatingJob: %v", c.name, err)
		}
		gone := apierrors.IsNotFound(sm.Get(context.Background(), client.ObjectKeyFromObject(job), &batchv1.Job{}))
		if dus.Status.State != c.wantState || !strings.Contains(dus.Status.Message, c.wantCause) ||
			gone != (c.wantState == v1alpha1.UpgradeStateFailed) {
			t.Errorf("%s: state=%s message=%q gone=%v, want %s·%q", c.name, dus.Status.State, dus.Status.Message,
				gone, c.wantState, c.wantCause)
		}
	}
}

// 종료 코드 3(hold 된 호스트 패키지가 설치를 막음)은 NVIDIA apt 설치기의 계약이다 — 재시작해도 같은 결과라 Job 을 지운 뒤
// 실패로 가고, 종료 메시지가 비면 기본 사유를 쓴다. 다른 벤더·설치기의 3 은 일반 실패처럼 재시작을 기다린다.
func TestHandleValidatingJob_HoldConflictExit(t *testing.T) {
	const msg = "hold 된 호스트 패키지가 설치를 막는다: libx11-6"
	for _, c := range []struct {
		name, vendor, installer, message, wantState, wantCause string
	}{
		{"nvidia apt", "nvidia", v1alpha1.DriverInstallerAPT, msg, v1alpha1.UpgradeStateFailed, msg},
		{"종료 메시지 없음", "nvidia", v1alpha1.DriverInstallerAPT, "", v1alpha1.UpgradeStateFailed,
			holdConflictDefaultCause},
		{"계약 밖 벤더(furiosa apt)", "furiosa", v1alpha1.DriverInstallerAPT, msg, v1alpha1.UpgradeStateValidating, ""},
		{"계약 밖 설치기(ngc)", "nvidia", v1alpha1.DriverInstallerNGC, msg, v1alpha1.UpgradeStateValidating, ""},
	} {
		dip := makeAptJobDIP(verNew)
		dip.Spec.Vendor, dip.Spec.Driver.Installer = c.vendor, c.installer
		dus := makeJobDUS(v1alpha1.UpgradeStateValidating, "", verNew)
		dus.Spec.Vendor = c.vendor
		job := driverjob.RenderInstallJob(dip, jNode, imgNew, verNew)
		pod := makeJobPod(job.Name, driverjob.InstallContainerName, driverjob.ExitCodeHostPackageConflict, "Error",
			c.message, true)
		sm := newUpgradeSMWithRecorder(dus, dip, job, pod)

		if _, _, err := sm.handleValidatingJob(context.Background(), dus, dip); err != nil {
			t.Fatalf("%s: handleValidatingJob: %v", c.name, err)
		}
		gone := apierrors.IsNotFound(sm.Get(context.Background(), client.ObjectKeyFromObject(job), &batchv1.Job{}))
		if dus.Status.State != c.wantState || !strings.Contains(dus.Status.Message, c.wantCause) ||
			gone != (c.wantState == v1alpha1.UpgradeStateFailed) {
			t.Errorf("%s: state=%s message=%q gone=%v, want %s·%q", c.name, dus.Status.State, dus.Status.Message,
				gone, c.wantState, c.wantCause)
		}
	}
}

// ── install 컨테이너 종료 기록(jobTermination·jobPods) ─────────────
// 현재 상태(State)와 직전 상태(LastTerminationState)의 종료 기록 중 어느 쪽이 더 최근이든 최근 기록을 고른다. 이름이
// 다른 컨테이너의 기록은 고르지 않는다.
func TestJobTermination_PicksLatest(t *testing.T) {
	job := makeInstallJob(false, false)
	older := metav1.NewTime(time.Now().Add(-2 * time.Minute))
	newer := metav1.NewTime(time.Now().Add(-1 * time.Minute))
	for _, c := range []struct {
		name            string
		stateAt, lastAt metav1.Time
		wantExit        int32
		wantMessage     string
	}{
		{"현재 상태가 더 최근", newer, older, 1, "state"},
		{"직전 상태가 더 최근", older, newer, driverjob.ExitCodeVersionUnavailable, "last"},
	} {
		pod := makeJobPod(job.Name, driverjob.InstallContainerName, driverjob.ExitCodeVersionUnavailable, "Error", "last", true)
		pod.Status.ContainerStatuses[0].LastTerminationState.Terminated.FinishedAt = c.lastAt
		pod.Status.ContainerStatuses[0].State = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
			ExitCode: 1, Reason: "Error", Message: "state", FinishedAt: c.stateAt}}
		sm := newUpgradeSMWithRecorder(job, pod)
		got, err := sm.jobTermination(context.Background(), job, driverjob.InstallContainerName)
		if err != nil || !got.found || got.exitCode != c.wantExit || got.message != c.wantMessage {
			t.Errorf("%s: got=%+v err=%v, want 최근 종료(exit %d, %s)", c.name, got, err, c.wantExit, c.wantMessage)
		}
		if other, err := sm.jobTermination(context.Background(), job, "other"); err != nil || other.found {
			t.Errorf("%s: 이름이 다른 컨테이너의 기록을 골랐다(found=%v err=%v)", c.name, other.found, err)
		}
	}
	none, err := newUpgradeSMWithRecorder(job).jobTermination(context.Background(), job, driverjob.InstallContainerName)
	if err != nil || none.found {
		t.Errorf("파드 없음인데 found=%v err=%v", none.found, err)
	}
}

// 종료 메시지는 여러 줄일 수 있다(설치기 로그 꼬리 등). 상태 메시지·이벤트에 한 줄로 실리도록 공백을 접는다.
func TestJobTermination_FoldsMultilineMessage(t *testing.T) {
	job := makeInstallJob(false, false)
	pod := makeJobPod(job.Name, driverjob.InstallContainerName, 1, "Error", " 첫 줄\n\t둘째  줄\r\n셋째\n", false)
	got, err := newUpgradeSMWithRecorder(job, pod).jobTermination(context.Background(), job, driverjob.InstallContainerName)
	if err != nil || got.message != "첫 줄 둘째 줄 셋째" {
		t.Errorf("message=%q err=%v, want 한 줄로 접힌 %q", got.message, err, "첫 줄 둘째 줄 셋째")
	}
}

// 같은 이름으로 다시 만든 Job(install Job 을 지운 뒤의 rollback Job)의 종료 기록에는 옛 Job 의 파드가 섞이지 않는다.
// 지워지는 중인 옛 파드는 같은 job-name 라벨을 달고 있어도 다른 UID 의 Job 이 소유한다.
func TestJobTermination_SkipsPodsOfRecreatedJob(t *testing.T) {
	const container, oldMsg, newMsg = driverjob.InstallContainerName, "옛 Job 의 파드", "새 Job 의 파드"
	ctx := context.Background()
	jobKind := batchv1.SchemeGroupVersion.WithKind("Job")
	job := makeInstallJob(false, false)
	job.UID = "uid-new"
	oldJob := job.DeepCopy()
	oldJob.UID = "uid-old"
	recent := metav1.NewTime(time.Now())
	earlier := metav1.NewTime(time.Now().Add(-time.Minute))

	// 옛 파드는 종료 기록이 더 최근이고 종료 코드가 4 다. 고르면 새 Job 을 "저장소에 요청 버전 없음" 으로 오판한다.
	oldPod := makeJobPod(job.Name, container, driverjob.ExitCodeVersionUnavailable, "Error", oldMsg, true)
	oldPod.Name += "-old"
	oldPod.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(oldJob, jobKind)}
	oldPod.Status.ContainerStatuses[0].LastTerminationState.Terminated.FinishedAt = recent
	newPod := makeJobPod(job.Name, container, 1, "Error", newMsg, true)
	newPod.Name += "-new"
	newPod.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(job, jobKind)}
	newPod.Status.ContainerStatuses[0].LastTerminationState.Terminated.FinishedAt = earlier

	got, err := newUpgradeSMWithRecorder(oldPod, newPod).jobTermination(ctx, job, container)
	if err != nil || !got.found || got.exitCode != 1 || got.message != newMsg {
		t.Errorf("got=%+v err=%v, want 새 Job 소유 파드의 종료(exit 1, %s)", got, err, newMsg)
	}
	onlyOld, err := newUpgradeSMWithRecorder(oldPod).jobTermination(ctx, job, container)
	if err != nil || onlyOld.found {
		t.Errorf("옛 Job 의 파드뿐인데 found=%v exit=%d err=%v, want found=false", onlyOld.found, onlyOld.exitCode, err)
	}
}
