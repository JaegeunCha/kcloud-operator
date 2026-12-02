<!-- README.md: 드라이버 버전 × 커널 설치 가능성 시험(T1, 장치 없는 VM)과 passthrough VM 클러스터 시험(T2) 실행 절차 | 생성일: 2026-11-29 -->

# 드라이버 버전 행렬 시험 (driver-matrix)

## 왜

차트의 `verifiedVersions` 와 커널 허용 목록은 실제로 설치해 본 조합에서 나와야 한다. 호스트에서는 노드에 설치된
커널 하나와 지금 깔린 드라이버 상태에서만 시험할 수 있다. 이 디렉터리는 장치 없는 VM 을 커널마다 만들어 설치기
컨테이너를 install Job 과 같은 환경 변수·마운트로 실행하고, 설치·재부팅 유지·커널 갱신 뒤 재빌드를 버전별로 판정한다.

## 파일

| 파일 | 용도 |
|---|---|
| `lib.sh` | VM 만들기·지우기·접속 공통 함수 |
| `build-base.sh` | 시험할 커널 하나만 남긴 기준 이미지(qcow2)를 커널마다 만든다 |
| `build-tt-images.sh` | Tenstorrent 설치기 시험 이미지를 tt-kmd 버전마다 빌드해 올린다 |
| `run-t1.sh` | 사례 표의 T1 행을 동시 N 대로 실행하고 `summary.csv` 와 사례별 증거를 남긴다 |
| `evidence.sh` | VM 안에서 dpkg·dkms·모듈 파일을 읽어 증거를 낸다(장치를 열지 않음) |
| `t0-installer-probe.sh` | 설치기 셸 함수의 지금 동작을 입력 사례별로 표로 낸다 |
| `bundle.sh` | 드라이버 .deb 묶음을 ORAS 로 비공개 프로젝트에 올리고, 시험 VM 에서 받아 apt 저장소로 쓴다 |
| `passthrough-host.sh` | 장치를 부팅 때부터 vfio-pci 로 묶는 호스트 설정을 켜고 되돌린다 |
| `vm-cluster.sh` | control-plane VM 과 worker VM(장치 passthrough)으로 kubeadm 클러스터를 만들고 지운다 |
| `install-operator.sh` | control-plane VM 안에서 공개 OCI 차트로 operator 를 설치한다 |
| `run-t2.sh` | 정책을 바꾸고 DUS 전이를 관찰해 사례별로 판정한다(T2) |
| `cases-t1-r1.csv`, `cases-t2-r1.csv` | 1차 사례 표(지금 설치기·operator) |
| `cases-t1-r2.csv`, `cases-t2-r2.csv` | 2차 사례 표(수정판 설치기·operator) |
| `cases-t2-r3.csv` | T2 3차 사례 표(설치 이미지를 받지 못할 때의 조기 실패) |
| `cases-t2-r4.csv` | T2 4차 사례 표(설치 전 점검 단계의 이미지 받기 실패는 cordon 전에 Failed, 정상 재부팅에 재부팅 한도 초과 경고 없음) |
| `cases-t2-lines.csv` | T2 K8s 판별 사례 표(1.28 은 0.6.3-k8s1.28 차트 묶음, 1.31·1.36 은 0.8.4) |
| `cases-t2-k8s.csv` | T2 K8s 1.32·1.33 사례 표(첫 설치·업그레이드) |
| `cases-t2-t10.csv`, `cases-t2-t10c.csv`, `cases-t2-t10d.csv`, `cases-t2-t10e.csv` | T2 빌드 실패 사례 표(빌드에 실패한 버전·커널 조합의 기록과 변경 전 거부, 빌드 실패 뒤 롤백)와 설치기를 고친 뒤의 재실행 표 |
| `cases-t1-t8.csv` | T1 Ubuntu 26.04 RNGD 사례 표(저장소에 furiosa-libsmi 가 없을 때) |
| `cases-t1-t9.csv`, `cases-t1-t9b.csv`, `gen-cases-t9.py` | T1 다른 OS 릴리스용 저장소 등록 사례 표와 재실행 표, 사례 표 생성기 |

## 전제

- VM 호스트에 qemu·libvirt·OVMF·cloud-image-utils 가 있고 libvirt 기본 망(`default`)이 켜져 있다.
- VM 호스트의 `$IMGDIR/base/<os>-server-cloudimg-amd64.img` 에 Ubuntu cloud image 가 있다(SHA256SUMS 로 확인).
- 내부 레지스트리에 proxy cache 프로젝트 `cache-ghcr` 와 비공개 프로젝트(시험 이미지)가 있다.
- 사이트 값은 저장소 밖 파일에 두고 `SITE_ENV` 로 지정한다.

```bash
# site.env 예
VMHOST=<vm-host>
REG=<registry>
TT_REPO=$REG/<private-project>/tenstorrent-driver-ds
PULL_USER='<robot-account>'
```

- robot 계정 비밀은 `~/.config/kcloud-test-cache/robot-puller.json`(`{"secret": ...}`), Warboy 저장소 인증 파일은
  `~/.config/kcloud-test-cache/furiosa-secrets/`(`furiosa.conf`, `furiosa.list`)에 둔다. 둘 다 저장소에 넣지 않는다.

## 사용법

```bash
export SITE_ENV=/path/to/site.env
./build-base.sh 5.15.0-179-generic 6.8.0-149-generic      # 기준 이미지
./build-tt-images.sh 2.11.0 2.12.0                         # Tenstorrent 시험 이미지
OUT=/path/to/results/<날짜>-t1 PARALLEL=10 ./run-t1.sh cases-t1-r1.csv   # 전체
./run-t1.sh cases-t1-r1.csv 'nv-r1-12|rg-r1-12'            # 일부 사례
```

`summary.csv` 에 이미 있는 id 는 건너뛰므로 같은 `OUT` 으로 다시 실행하면 남은 사례만 돈다.

## T2: passthrough VM 클러스터

- VM 호스트는 IOMMU 를 켜고 넘길 장치를 부팅 때부터 vfio-pci 로 묶는다(`passthrough-host.sh enable <vendor:device,...>`
  뒤 재부팅). Ubuntu 커널은 vfio-pci 가 내장이라 `vfio-pci.ids` 를 커널 인자로 준다.
- 장치마다 클러스터를 하나씩 둔다. 업그레이드 슬롯이 클러스터에 하나이고 정책이 벤더마다 하나라, 같은 클러스터에서는
  장치 둘을 서로 다른 버전으로 동시에 시험할 수 없다. worker 가 하나뿐이므로 operator 는 control-plane VM 에 둔다
  (nodeSelector·toleration 사이트 값).
- 사이트 파일에 `CLUSTER_<model>`·`WORKER_SPEC_<model>`(예: `hostdev=<BDF>,mmio64=65536,vcpu=8,mem=32768`)을 둔다.
  BAR 가 큰 장치는 `mmio64` 로 OVMF 의 64-bit MMIO 영역을 넓힌다.

```bash
./vm-cluster.sh create <cl> 1.34 <cp-base.qcow2> w=<worker-base.qcow2>,hostdev=<BDF>,mmio64=65536
./install-operator.sh <cl> 0.8.4 values-k8s1.34.yaml --set driverInstallPolicies.nvidia.enabled=false
OUT=/path/to/results/<날짜>-t2 ./run-t2.sh cases-t2-r1.csv
```

- 사례의 시작 상태가 `-` 면 정책을 먼저 바꾼 뒤 worker VM 을 기준 이미지에서 다시 만들어 붙이고, 버전이면 그 버전을
  먼저 설치해 Idle 이 된 뒤 목표 정책으로 바꾼다. 앞 사례가 바꾼 allowDowngrade·kernelAllowlist 는 사례마다 시험 도구의 기본값으로 되돌린다.
  kernelAllowlist 기본값은 차트 기본값보다 넓은 `5.15.*`·`6.8.*`(RNGD 는 `6.3.*`·`6.5.*`·`6.8.*`)라 빌드되지 않는 커널
  조합도 설치 Job 에서 실패를 기록한다.
- 판정: 설치 계열은 DUS Idle·current=목표, NDR driverVersion=목표·driverLoaded, cordon 없음, 장치를 요청한 시험 파드 성공.
  거부·실패 계열은 기대한 종점(UnverifiedVersion·HostAhead·Failed·rolledBack 등)에 멈췄는지와 DUS message 를 남긴다.
- 이벤트가 "없었다"는 판정은 operator 로그의 이벤트 줄로만 한다(이벤트 API 는 한 객체에 이벤트가 몰리면 일부를 버린다).
  operator 파드가 사례 중 바뀌거나 재시작하면 통과를 인정하지 않는다.
- `op=unavailable` 은 저장소에 없는 버전 사례다(설치기 종료 코드 4, install Job 재시도 없음, 첫 설치는 Failed·갱신은 롤백).
- 설치기 칸이 `<프로젝트>/<이미지>:<태그>` 면 helm 대신 kubectl 로 DIP 전체(이미지·env 포함)를 바꾼다.
  `KEEP_JOBS=1` 은 Job 정리를 생략한다. 두 번째 인자(id 정규식)를 주면 일부 사례만 돈다.

## 판정

- 장치가 없으므로 종료 코드가 아니라 디스크 쪽 설치 증거로 판정한다. NVIDIA 설치기는 needs-reboot 를 남기고 exit 0,
  Furiosa·Tenstorrent 설치기는 장치 확인 단계에서 exit 1 로 끝나는 것이 정상이다.
- 벤더별 증거: NVIDIA 는 dpkg `nvidia-driver-<계열>`·dkms·`nvidia.ko` 버전, Furiosa 는 dpkg 버전 문자열(revision
  포함)·dkms·모듈 파일, Tenstorrent 는 dkms·`tenstorrent.ko` 버전(설치기가 dpkg 를 거치지 않음).
- PASS 는 설치 직후, 재부팅 뒤, 같은 계열의 다음 커널을 설치하고 재부팅한 뒤에 모두 증거가 맞을 때다.
- FAIL 단계: `pin`(저장소에 정책 버전 없음), `apt`(의존·후보 오류), `repo`(저장소 인증·서명), `build`(DKMS 빌드),
  `host-tool`(호스트에 dkms·빌드 도구 없음), `version`(다른 버전 설치), `reboot`, `kupd`(새 커널에서 모듈 없음).
- BLOCKED 는 시험 전제가 성립하지 않은 경우다(기준 이미지 없음, VM 부팅 실패, 시작 상태에 드라이버가 있음).

## 사례 표

`id,tier,vendor,model,from,to,repo,flavor,installer,kernel,os,k8s,op,expect_now,expect_fixed`

- `from` 은 시작 상태다. `-` 는 기준 이미지 그대로, `dkms` 는 dkms·build-essential 을 미리 설치한 노드다.
- `installer` 는 설치기 이미지 태그다. Tenstorrent 는 `build-tt-images.sh` 가 만든 태그를 쓴다.
- `expect_now` 는 지금 코드의 예상, `expect_fixed` 는 결함 수정 뒤의 예상이다.
