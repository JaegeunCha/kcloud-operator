// ============================================================
// driverinstallpolicy_pattern_test.go: DIP CRD image·env 이름 pattern 검증 단위 테스트
// 상세: kubebuilder Pattern annotation 으로 정의된 DriverSpec.Image·KV.Name 의 syntactic 검증.
// regex 가 sub-version(예: "-v17.1")을 허용하고 invalid char 는 차단하는지 확인한다.
// 생성일: 2026-04-28 | 수정일: 2026-11-30
// ============================================================

package v1alpha1

import (
	"os"
	"regexp"
	"strings"
	"testing"
)

// dipImagePattern 은 driverinstallpolicy_types.go 의 DriverSpec.Image 에 부착된
// kubebuilder Pattern annotation 과 동일한 regex 다. CRD 가 빌드되지 않은 상태에서도
// 단위 테스트가 가능하도록 코드와 정확히 동일한 문자열을 명시한다 (drift 시 양쪽 모두 갱신).
const dipImagePattern = `^[a-zA-Z0-9._:/-]+:[a-zA-Z0-9._+-]+$`

// TestDIPPattern_AllowsSubVersion 은 minor sub-version 접미사(예: "-v17.1", "-v172")를
// 포함한 image tag 가 CRD pattern 에서 허용됨을 검증한다.
func TestDIPPattern_AllowsSubVersion(t *testing.T) {
	re := regexp.MustCompile(dipImagePattern)
	cases := []string{
		"foo:v17",
		"foo:v17.1",
		"foo:v172",
		"foo:580.142-v17",
		"foo:580.142-v17.1",
		"foo:580.142-v17.2",
		"foo:580.142-v172",
		"foo:580.142-v18",
		"foo:590.48.01-v17",
		"foo:590.48.01-v17.1",
		"foo:latest",
		"registry.example.com/nvidia-driver-ds:580.142-v17.1",
		"registry.example.com/nvidia-driver-ds:580.142-v172",
		"ghcr.io/you/repo:1.7.8",
		"registry.example.com:5000/furiosa-driver-installer:1.7.8",
	}
	for _, img := range cases {
		if !re.MatchString(img) {
			t.Errorf("DIP pattern 이 합법 image 를 거부함: %q", img)
		}
	}
}

// TestDIPPattern_RejectsInvalidChars 는 docker tag 로 허용되지 않는 문자 (공백, `*`, `@`,
// 한글 등) 가 포함된 image 가 CRD pattern 에서 차단됨을 검증한다.
//
// 의미론적 검증 (broken plain semver tag 차단) 은 isVerifiedBuildTag 가 담당하므로
// 여기서는 syntactic invalid 만 거부하면 충분하다.
func TestDIPPattern_RejectsInvalidChars(t *testing.T) {
	re := regexp.MustCompile(dipImagePattern)
	cases := []string{
		"foo:bar baz",    // space in tag
		"foo:bar*",       // glob char
		"foo:bar@sha",    // @ char (digest 표기는 별도 형식)
		"foo:한글",         // non-ASCII
		"no-colon-image", // 콜론 없음 (registry/repo:tag 형식 아님)
		":no-name-tag",   // host 부 비어있음
		"name:",          // tag 부 비어있음
		"foo:bar/baz",    // tag 에 slash 금지
		"foo:bar\nbaz",   // newline
		"",               // empty
	}
	for _, img := range cases {
		if re.MatchString(img) {
			t.Errorf("DIP pattern 이 invalid image 를 허용함: %q", img)
		}
	}
}

// envNamePattern 은 KV.Name 에 붙은 kubebuilder Pattern 과 같은 regex 다(바꾸면 양쪽 모두 갱신).
const envNamePattern = `^[-._a-zA-Z][-._a-zA-Z0-9]*$`

// TestEnvNamePattern 은 정책 env 이름 규칙이 설치기 옵션 이름은 받고, API 서버가 컨테이너 env 로 거절하는 이름
// (빈 값·숫자 시작·`=`·공백)은 admission 에서 막는지, 생성된 DIP CRD 의 두 env(driver·toolkit)에 규칙이 실렸는지 본다.
func TestEnvNamePattern(t *testing.T) {
	re := regexp.MustCompile(envNamePattern)
	for _, name := range []string{"FURIOSA_APT_REPO", "NVIDIA_INSTALL_OPTS", "_x", "a.b-c"} {
		if !re.MatchString(name) {
			t.Errorf("env 이름 규칙이 합법 이름을 거부함: %q", name)
		}
	}
	for _, name := range []string{"", "1ABC", "A=B", "A B", "한글"} {
		if re.MatchString(name) {
			t.Errorf("env 이름 규칙이 잘못된 이름을 받음: %q", name)
		}
	}
	raw, err := os.ReadFile("../../config/crd/bases/npu.ai_driverinstallpolicies.yaml")
	if err != nil {
		t.Fatalf("CRD 읽기 실패: %v", err)
	}
	lines := strings.Split(string(raw), "\n")
	found := 0
	for i := 1; i < len(lines); i++ {
		if strings.TrimSpace(lines[i]) == "pattern: "+envNamePattern && strings.TrimSpace(lines[i-1]) == "minLength: 1" {
			found++
		}
	}
	if found != 2 {
		t.Errorf("DIP CRD 의 env 이름 minLength·pattern %d곳, 2곳(driver·toolkit) 기대 — make manifests 재생성 필요", found)
	}
	// kubectl explain 에 보이는 설명은 규칙 한 줄이다(내부 장애 경위를 적지 않는다). YAML 이 긴 줄을 접으므로 공백을 펴서 센다.
	flat := strings.Join(strings.Fields(string(raw)), " ")
	if n := strings.Count(flat, "Name 은 환경변수 이름입니다(영문자·숫자와 - . _ 만 쓰고 숫자로 시작할 수 없음)."); n != 2 {
		t.Errorf("DIP CRD 의 env 이름 설명 %d곳, 2곳 기대 — make manifests 재생성 필요", n)
	}
}
