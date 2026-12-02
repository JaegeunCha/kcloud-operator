#!/usr/bin/env bash
# ============================================================
# bundle.sh: 드라이버 .deb 묶음을 깨끗한 기준 VM 에서 만들어 비공개 프로젝트에 ORAS 로 올리고, 시험 VM 에서 받아 apt 저장소로 쓴다
# 상세: build 는 기준 이미지로 VM 을 만들어 apt-get install --download-only 로 받은 .deb 와 Packages.gz·SHA256SUMS 를
#       한 태그로 올린다(태그 불변 규칙). use 는 VM 에 묶음을 받아 sources.list 맨 앞의 file: 저장소로 등록한다.
#       사용: ./bundle.sh build <태그> <os-커널> <apt 인자...> | use <VM IP> <태그>
# 생성일: 2026-11-29
# ============================================================
set -uo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"
source ./lib.sh
REPO="${BUNDLE_REPO:?묶음 저장소(BUNDLE_REPO)를 지정하십시오}"   # 예: <registry>/<private-project>/nvidia-debs
ORAS_BIN="${ORAS_BIN:-$HOME/.local/bin/oras}"
PUSHER="${PUSHER:-$HOME/.config/kcloud-test-cache/robot-pusher.json}"
PULLER="${PULLER:-$HOME/.config/kcloud-test-cache/robot-puller.json}"
PUSH_USER="${PUSH_USER:?push 계정(PUSH_USER)을 지정하십시오}"

oras_login() {  # oras_login VM_IP 비밀파일 계정
  scp -q "${SSHO[@]}" -i "$SSH_KEY" -o ProxyJump="$VMHOST" "$ORAS_BIN" "ubuntu@$1:/tmp/oras" && vm "$1" 'sudo install -m 755 /tmp/oras /usr/local/bin/oras'
  python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["secret"])' "$2" | vm "$1" "sudo oras login --plain-http -u '$3' --password-stdin ${REPO%%/*} >/dev/null"
}

build() {
  local tag=$1 base=$2; shift 2
  local name="bundle-$RANDOM" ip
  vm_create "$name" "$IMGDIR/base/$base.qcow2" 8 8192 40 || return 1
  ip=$(vm_wait_ssh "$name" 900) || { vm_destroy "$name"; return 1; }
  oras_login "$ip" "$PUSHER" "$PUSH_USER" || { vm_destroy "$name"; return 1; }
  # 내려받기를 먼저 한다 — dpkg-dev 를 먼저 깔면 그 의존(gcc·make 등)이 묶음에서 빠진다
  vm "$ip" "set -e; export DEBIAN_FRONTEND=noninteractive; sudo apt-get update -qq
    sudo mkdir -p /tmp/drv/partial; sudo apt-get install -y --download-only -o Dir::Cache::archives=/tmp/drv $*
    sudo apt-get install -y -qq dpkg-dev >/dev/null
    cd /tmp/drv && sudo sh -c 'dpkg-scanpackages . /dev/null 2>/dev/null | gzip -9c > Packages.gz && sha256sum *.deb Packages.gz > SHA256SUMS'
    echo \"debs=\$(ls *.deb | wc -l) size=\$(du -sh . | cut -f1)\"
    sudo oras push --plain-http $REPO:$tag ./*.deb Packages.gz SHA256SUMS >/dev/null && echo pushed $REPO:$tag"
  local rc=$?
  vm_destroy "$name"; return $rc
}

use() {
  local ip=$1 tag=$2
  oras_login "$ip" "$PULLER" "${PULL_USER:?PULL_USER}" || return 1
  vm "$ip" "set -e; sudo rm -rf /var/cache/kcloud-debs; sudo oras pull --plain-http -o /var/cache/kcloud-debs $REPO:$tag >/dev/null
    cd /var/cache/kcloud-debs && sha256sum -c --quiet SHA256SUMS
    # 같은 버전이 여러 출처에 있으면 apt 는 우선순위가 아니라 출처 순서로 받을 곳을 고르므로 맨 앞에 둔다
    sudo sed -i '1i deb [trusted=yes] file:/var/cache/kcloud-debs ./' /etc/apt/sources.list
    printf 'Package: *\nPin: origin \"\"\nPin-Priority: 1001\n' | sudo tee /etc/apt/preferences.d/kcloud-cache >/dev/null
    sudo apt-get update -qq"
}

case "${1:-}" in
  build) shift; build "$@" ;;
  use) shift; use "$@" ;;
  *) echo "usage: $0 build <tag> <os-kernel> <apt args...> | use <vm-ip> <tag>" >&2; exit 2 ;;
esac
