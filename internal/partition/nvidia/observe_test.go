// ============================================================
// observe_test.go: operator-driven MIG 관측 단위 테스트 — fail-closed parse + Job 렌더 + 구분자 파싱·점유 검사 스크립트
// 생성일: 2026-07-27 | 수정일: 2026-12-02
// ============================================================
package nvidia

import (
	"bufio"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// obsTestPCI 는 테스트에서 반복 사용하는 A30 PCI 선택자다(goconst 회피).
const obsTestPCI = "0000:41:00.0"

func TestParseObservation_FailClosed(t *testing.T) {
	// Enabled 인데 -lgi 파싱 불가 → Unknown+Err (조용히 disabled 로 오판 금지).
	got := parseObservation(obsTestPCI, "Enabled, Enabled", "garbage no gi here", "")
	if got.ModeCurrent != modeUnknown || got.Err == "" {
		t.Errorf("Enabled+unparseable lgi must be Unknown+Err, got %+v", got)
	}
	if got.Geometry == geomDisabled {
		t.Errorf("must never report disabled on unparseable Enabled, got %+v", got)
	}

	// pending Unknown → Err.
	got = parseObservation(obsTestPCI, "Disabled, bogus", "", "")
	if got.ModePending != modeUnknown || got.Err == "" {
		t.Errorf("unrecognized pending must be Unknown+Err, got %+v", got)
	}

	// unparseable mode csv → Unknown+Err.
	got = parseObservation(obsTestPCI, "onlyonefield", "", "")
	if got.ModeCurrent != modeUnknown || got.Err == "" {
		t.Errorf("unparseable mode csv must be Unknown+Err, got %+v", got)
	}

	// Disabled → geometry "disabled".
	got = parseObservation(obsTestPCI, "Disabled, Disabled", "No MIG-enabled devices found.", "")
	if got.Err != "" || got.Geometry != geomDisabled {
		t.Errorf("Disabled must be clean geometry=disabled, got %+v", got)
	}

	// Enabled + GI 없음 → geometry ""(안전 baseline), 에러 아님.
	got = parseObservation(obsTestPCI, "Enabled, Enabled", "No GPU instances found.", "")
	if got.Err != "" || got.Geometry != "" || got.ModeCurrent != modeEnabled {
		t.Errorf("Enabled+no-GI must be clean geometry=\"\" (enabled-no-GI), got %+v", got)
	}
}

func TestParseDelimitedMessage(t *testing.T) {
	lgip, err := os.ReadFile("testdata/mig_lgip_580.txt")
	if err != nil {
		t.Fatal(err)
	}
	// Job 이 termination-log 에 쓰는 실제 포맷을 재현(A30: Disabled + 실 lgip fixture).
	msg := "===PCI " + obsTestPCI + "===\n" +
		"<<<MODE\nDisabled, Disabled\n>>>MODE\n" +
		"<<<LGI\nNo MIG-enabled devices found.\n>>>LGI\n" +
		"<<<LGIP\n" + string(lgip) + "\n>>>LGIP\n"

	obs := parseDelimitedMessage(msg, []string{obsTestPCI})
	if len(obs) != 1 {
		t.Fatalf("want 1 observation, got %d", len(obs))
	}
	o := obs[0]
	if o.PCI != obsTestPCI {
		t.Errorf("PCI = %q, want %q", o.PCI, obsTestPCI)
	}
	if o.Err != "" {
		t.Errorf("clean A30 observation should have no Err, got %q", o.Err)
	}
	if o.ModeCurrent != modeDisabled || o.Geometry != geomDisabled {
		t.Errorf("A30 disabled expected, got mode=%q geometry=%q", o.ModeCurrent, o.Geometry)
	}
	profiles := ParseMigProfiles(o.LgipOutput)
	if len(profiles) == 0 {
		t.Fatalf("expected supported profiles parsed from lgip, got none")
	}
	found := false
	for _, p := range profiles {
		if p.Name == "1g.6gb" {
			found = true
		}
	}
	if !found {
		t.Errorf("expected 1g.6gb in supported profiles, got %+v", profiles)
	}

	// section 누락 → fail-closed(조용히 드롭 금지).
	missing := parseDelimitedMessage("===PCI 0000:99:00.0===\n", []string{obsTestPCI})
	if len(missing) != 1 || missing[0].Err == "" || missing[0].ModeCurrent != modeUnknown {
		t.Errorf("missing PCI section must fail-close, got %+v", missing)
	}
}

// TestObserveJobNameSeparatesStreams 는 같은 노드를 보는 두 관측 루프가 서로 다른 Job 이름을
// 쓰는지 고정한다. 이름이 같으면 Observe 의 "시작할 때 기존 Job 삭제" 규율이 상대의 Job 을
// 지워, 진 쪽은 fail-closed 관측만 받고 NodeDeviceReport 의 geometry 가 영영 갱신되지 않는다
// (ACPP 가 VerifyingAllocatableResources 에서 무한 정체한다).
func TestObserveJobNameSeparatesStreams(t *testing.T) {
	apply := observeJobName(StreamApply, "worker1")
	standing := observeJobName(StreamStanding, "worker1")
	if apply == standing {
		t.Fatalf("streams share job name %q; concurrent observers will delete each other", apply)
	}
	if same := observeJobName(StreamApply, "worker1"); same != apply {
		t.Errorf("job name must stay deterministic per stream: %q != %q", same, apply)
	}
	if other := observeJobName(StreamApply, "worker3"); other == apply {
		t.Errorf("job name must stay distinct per node, got %q for both", apply)
	}
}

func TestObserveJobRender(t *testing.T) {
	job := renderObserveJob("acpp-mig-observe-abc", "worker1", []string{obsTestPCI}, "harbor/kcloud-host-exec:latest", "kcloud-operator")

	pod := job.Spec.Template.Spec
	if !pod.HostPID {
		t.Errorf("HostPID must be true")
	}
	if pod.RestartPolicy != "Never" {
		t.Errorf("RestartPolicy = %q, want Never", pod.RestartPolicy)
	}
	if pod.NodeName != "worker1" {
		t.Errorf("NodeName = %q, want worker1", pod.NodeName)
	}
	if job.Spec.BackoffLimit == nil || *job.Spec.BackoffLimit != 0 {
		t.Errorf("BackoffLimit must be 0")
	}
	if job.Spec.TTLSecondsAfterFinished == nil {
		t.Errorf("TTLSecondsAfterFinished must be set")
	}
	ctr := pod.Containers[0]
	if ctr.Image != "harbor/kcloud-host-exec:latest" {
		t.Errorf("Image = %q", ctr.Image)
	}
	if ctr.SecurityContext == nil || ctr.SecurityContext.Privileged == nil || !*ctr.SecurityContext.Privileged {
		t.Errorf("container must be privileged")
	}
	script := ctr.Command[len(ctr.Command)-1]
	for _, want := range []string{"nsenter", obsTestPCI, "/dev/termination-log", "mig.mode.current",
		"<<<HOLD", "/proc/driver/nvidia/gpus/", "/proc/1/fd"} {
		if !strings.Contains(script, want) {
			t.Errorf("script missing %q:\n%s", want, script)
		}
	}
	// 점유 검사는 sh -c '…' 안에 들어간다 — 따옴표가 어긋나면 Job 이 문법 오류로 끝난다. 바깥 검사는 작은따옴표
	// 안을 문자열로만 보므로 안쪽 스크립트도 따로 검사한다.
	for _, s := range []string{script, holderScan} {
		if out, err := exec.Command("sh", "-n", "-c", s).CombinedOutput(); err != nil {
			t.Errorf("script syntax: %v: %s\n%s", err, out, s)
		}
	}
	if strings.Contains(script, "set -e") {
		t.Errorf("observe script must NOT use set -e (must capture failed nvidia-smi as text)")
	}
}

// TestHolderScan 은 holderScan 을 실제 /proc 스캔으로 실행한다. 장치 정보·장치 파일·cgroup 경로만 임시 디렉터리로 바꾸고
// 그 파일을 연 프로세스를 띄워, 대상 minor 를 연 호스트 프로세스만 한 번씩 고르는지(다른 minor·kubepods cgroup·
// nvidia-persistenced 제외), 이름의 구분자·제어 문자를 지우는지, 상한을 넘으면 개수만 내는지, 점검하지 못하면 "?" 줄을
// 내는지 본다.
func TestHolderScan(t *testing.T) {
	for _, old := range []string{"/proc/driver/nvidia/gpus/", "/dev/nvidia", "/proc/1/fd", "/proc/$p/cgroup"} {
		if !strings.Contains(holderScan, old) {
			t.Fatalf("holderScan 에 %q 가 없어 경로를 바꿔 실행할 수 없다", old)
		}
	}
	base, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	// setup 은 Device Minor 7 인 information(withInfo 일 때)과 장치 파일 nvidia7·nvidia17, cgroup 파일을 둘 cg 를 둔
	// 디렉터리를 만든다.
	setup := func(t *testing.T, name string, withInfo bool) string {
		dir := filepath.Join(base, name)
		for _, d := range []string{filepath.Join(dir, "gpus", obsTestPCI), filepath.Join(dir, "cg")} {
			if err := os.MkdirAll(d, 0o755); err != nil {
				t.Fatal(err)
			}
		}
		if withInfo {
			info := "Model: \t\t NVIDIA A30\nBus Location: \t " + obsTestPCI + "\nDevice Minor: \t 7\n"
			if err := os.WriteFile(filepath.Join(dir, "gpus", obsTestPCI, "information"), []byte(info), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		for _, f := range []string{"nvidia7", "nvidia17"} {
			if err := os.WriteFile(filepath.Join(dir, f), nil, 0o600); err != nil {
				t.Fatal(err)
			}
		}
		return dir
	}
	// hold 는 path 를 fd 3·4 로 두 번 연 채 기다리는 셸을 띄운다. comm 은 자기 자신만 바꿀 수 있어 셸이 스스로 쓴다.
	hold := func(t *testing.T, path, comm string) int {
		cmd := exec.Command("sh", "-c", `exec 3<"$1" 4<"$1"; [ -z "$2" ] || printf "$2" > /proc/$$/comm; echo; read x`,
			"sh", path, comm)
		stdin, err := cmd.StdinPipe()
		if err != nil {
			t.Fatal(err)
		}
		stdout, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = stdin.Close(); _ = cmd.Wait() })
		if _, err := bufio.NewReader(stdout).ReadString('\n'); err != nil {
			t.Fatalf("hold %s: %v", path, err)
		}
		return cmd.Process.Pid
	}
	// 시험은 root 가 아니라 PID 1 의 fd 를 읽지 못하므로 읽기 확인은 셸 자신의 fd 로 바꾼다. 프로세스의 cgroup 은
	// <dir>/cg/<PID> 파일로 바꾼다(파일이 없으면 kubepods 가 아닌 것으로 본다).
	scan := func(t *testing.T, dir, pid1FD string) string {
		r := strings.NewReplacer("/proc/driver/nvidia/gpus/", dir+"/gpus/", "/dev/nvidia", dir+"/nvidia", "/proc/1/fd", pid1FD,
			"/proc/$p/cgroup", dir+"/cg/$p")
		out, err := exec.Command("sh", "-c", r.Replace(holderScan), "sh", obsTestPCI).CombinedOutput()
		if err != nil {
			t.Fatalf("%v: %s", err, out)
		}
		return strings.TrimSpace(string(out))
	}
	const selfFD = "/proc/$$/fd"

	t.Run("아무도 열지 않으면 빈 출력", func(t *testing.T) {
		if got := scan(t, setup(t, "idle", true), selfFD); got != "" {
			t.Errorf("got %q, want empty", got)
		}
	})
	t.Run("대상 minor 를 연 호스트 프로세스만 한 번, 이름 정리", func(t *testing.T) {
		dir := setup(t, "busy", true)
		pid := hold(t, dir+"/nvidia7", `a>>>HOLD\033b`)
		hold(t, dir+"/nvidia7", "nvidia-persistenced")
		hold(t, dir+"/nvidia17", "")
		for p, cg := range map[int]string{
			pid:                         "0::/system.slice/gdm.service",
			hold(t, dir+"/nvidia7", ""): "0::/kubepods.slice/kubepods-burstable.slice/cri-containerd-0.scope",
		} {
			if err := os.WriteFile(filepath.Join(dir, "cg", fmt.Sprint(p)), []byte(cg+"\n"), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		if got, want := scan(t, dir, selfFD), fmt.Sprintf("%d a___HOLD_b", pid); got != want {
			t.Errorf("got %q, want %q", got, want)
		}
	})
	t.Run("9개 이상이면 개수만", func(t *testing.T) {
		dir := setup(t, "many", true)
		for range 9 {
			hold(t, dir+"/nvidia7", "")
		}
		if got := scan(t, dir, selfFD); got != "+ 9" {
			t.Errorf("got %q, want %q", got, "+ 9")
		}
	})
	t.Run("장치 번호를 못 찾으면 점검 실패 줄", func(t *testing.T) {
		if got, want := scan(t, setup(t, "noinfo", false), selfFD), "? device minor not found for "+obsTestPCI; got != want {
			t.Errorf("got %q, want %q", got, want)
		}
	})
	t.Run("PID 1 의 fd 링크를 못 읽으면 점검 실패 줄", func(t *testing.T) {
		dir := setup(t, "nofd", true)
		hold(t, dir+"/nvidia7", "")
		// 디렉터리가 없는 경우와, 디렉터리는 열려도 읽히는 링크가 없는 경우(링크가 아닌 파일만 둔 디렉터리로 흉내 낸다).
		plain := filepath.Join(dir, "plain-fd")
		if err := os.MkdirAll(plain, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(plain, "0"), nil, 0o600); err != nil {
			t.Fatal(err)
		}
		for _, fd := range []string{dir + "/no-such-fd", plain} {
			if got, want := scan(t, dir, fd), "? cannot read fd links of PID 1"; got != want {
				t.Errorf("%s: got %q, want %q", fd, got, want)
			}
		}
	})
}

// TestChunkPCIsKeepsOneDevicePerJob 은 관측 Job 하나가 장치 하나만 담는지 고정한다.
// 관측 출력은 /dev/termination-log 로 나가고 kubelet 이 4096 바이트에서 자른다. MIG 를 켠
// A30 한 장의 출력이 약 2.5KB 라 두 장을 한 Job 에 담으면 뒤쪽 장치 섹션이 통째로 사라지고,
// 그 장치가 target 에서 빠지면서 ACPP 가 자기가 적용한 배치를 남의 것으로 판정해 굳는다.
func TestChunkPCIsKeepsOneDevicePerJob(t *testing.T) {
	in := []string{"0000:18:00.0", "0000:af:00.0", "0000:3b:00.0"}
	got := chunkPCIs(in)

	if len(got) != len(in) {
		t.Fatalf("묶음 수 = %d, want %d (장치당 Job 하나)", len(got), len(in))
	}
	var flat []string
	for _, c := range got {
		if len(c) != 1 {
			t.Errorf("묶음 크기 = %d, want 1 — 여러 장치를 한 Job 에 담으면 출력이 잘린다", len(c))
		}
		flat = append(flat, c...)
	}
	for i := range in {
		if i < len(flat) && flat[i] != in[i] {
			t.Errorf("순서 어긋남 [%d]: %q, want %q", i, flat[i], in[i])
		}
	}
}
