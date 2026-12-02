#!/usr/bin/env bash
# ============================================================
# lib.sh: driver-matrix 실행기 공통 함수 — VM 호스트(libvirt)에 overlay VM 을 만들고 지우며 VM 에 ssh 로 명령을 보낸다
# 상세: 이 파일은 source 로 읽는다. VM 호스트에는 qemu·libvirt·OVMF·cloud-image-utils 가 있어야 한다.
#       VM 은 libvirt 기본 NAT 망(default)에 붙고, 이 호스트에서 VM 호스트를 거쳐(ProxyJump) 접속한다.
#       사이트 값(VMHOST·REG 등)은 저장소 밖 파일을 SITE_ENV 로 지정하거나 환경 변수로 준다.
# 생성일: 2026-11-29 | 수정일: 2026-11-30
# ============================================================

# shellcheck source=/dev/null
[ -z "${SITE_ENV:-}" ] || source "$SITE_ENV"
VMHOST="${VMHOST:?VM 호스트 주소(VMHOST)를 지정하십시오}"
REG="${REG:?내부 레지스트리 주소(REG)를 지정하십시오}"
IMGDIR="${IMGDIR:-/var/lib/libvirt/images}"
SSH_KEY="${SSH_KEY:-$HOME/.ssh/id_ed25519}"
# Ubuntu 저장소 상태를 이 시각으로 고정한다(snapshot.ubuntu.com). 1차·2차 시험이 같은 색인을 본다.
SNAPSHOT="${SNAPSHOT:-20261128T000000Z}"
OVMF_CODE="${OVMF_CODE:-/usr/share/OVMF/OVMF_CODE_4M.fd}"
OVMF_VARS="${OVMF_VARS:-/usr/share/OVMF/OVMF_VARS_4M.fd}"
SSHO=(-o BatchMode=yes -o ConnectTimeout=10 -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR -o ServerAliveInterval=15)

# 원격 셸에 없는 locale 경고가 출력에 섞이지 않게 C locale 로 접속한다
host() { LC_ALL=C LANG=C ssh -o BatchMode=yes -o ConnectTimeout=10 "$VMHOST" "$@"; }

# vm IP 명령... : VM 안에서 명령 실행(ubuntu 계정)
vm() { local ip=$1; shift; LC_ALL=C LANG=C ssh "${SSHO[@]}" -i "$SSH_KEY" -J "$VMHOST" "ubuntu@$ip" "$@"; }

vm_ip() {
  host "sudo virsh domifaddr '$1' --source lease 2>/dev/null" | awk '/ipv4/ {sub(/\/.*/, "", $4); print $4; exit}'
}

vm_state() { host "sudo virsh domstate '$1' 2>/dev/null" | head -1; }

# cloud-init user-data 기본 부분. 저장소를 snapshot 으로 고정하고 패키지 갱신을 하지 않는다.
user_data_common() {
  local name=$1
  cat <<UD
#cloud-config
hostname: $name
ssh_authorized_keys:
  - $(cat "$SSH_KEY.pub")
apt:
  primary:
    - arches: [default]
      uri: http://snapshot.ubuntu.com/ubuntu/$SNAPSHOT
  security:
    - arches: [default]
      uri: http://snapshot.ubuntu.com/ubuntu/$SNAPSHOT
package_update: false
package_upgrade: false
UD
}

# vm_create 이름 기준디스크(절대경로) vCPU 메모리MB 디스크GB [user-data 파일] [추가 virt-install 인자...]
vm_create() {
  local name=$1 base=$2 vcpu=$3 mem=$4 disk=$5 ud=${6:-} ; shift 6 || shift $#
  local extra=("$@")
  local tmpud; tmpud=$(mktemp)
  if [ -n "$ud" ]; then cp "$ud" "$tmpud"; else user_data_common "$name" > "$tmpud"; fi
  scp -q -o BatchMode=yes "$tmpud" "$VMHOST:/tmp/$name-user-data" && rm -f "$tmpud"
  host "set -e
    sudo mkdir -p '$IMGDIR/run'
    sudo qemu-img create -q -f qcow2 -F qcow2 -b '$base' '$IMGDIR/run/$name.qcow2' ${disk}G
    printf 'instance-id: %s-%s\nlocal-hostname: %s\n' '$name' \$(date +%s) '$name' > /tmp/$name-meta-data
    sudo cloud-localds '$IMGDIR/run/$name-seed.iso' /tmp/$name-user-data /tmp/$name-meta-data
    rm -f /tmp/$name-user-data /tmp/$name-meta-data
    sudo virt-install --name '$name' --memory $mem --vcpus $vcpu --machine q35 --cpu host-passthrough \
      --boot loader=$OVMF_CODE,loader.readonly=yes,loader.type=pflash,nvram.template=$OVMF_VARS \
      --disk path='$IMGDIR/run/$name.qcow2',bus=virtio \
      --disk path='$IMGDIR/run/$name-seed.iso',device=cdrom \
      --network network=default,model=virtio \
      --graphics none --serial file,path='$IMGDIR/run/$name-console.log' \
      --os-variant ubuntu22.04 --import --noautoconsole ${extra[*]} >/dev/null"
}

# vm_wait_ssh 이름 [시한초] : IP 를 받고 ssh 가 열릴 때까지 기다린 뒤 IP 를 출력한다
vm_wait_ssh() {
  local name=$1 limit=${2:-600} t0=$SECONDS ip=""
  while [ $((SECONDS - t0)) -lt "$limit" ]; do
    ip=$(vm_ip "$name")
    if [ -n "$ip" ] && vm "$ip" 'cloud-init status --wait >/dev/null 2>&1; true' 2>/dev/null; then echo "$ip"; return 0; fi
    sleep 5
  done
  return 1
}

# vm_wait_off 이름 [시한초] : VM 이 꺼질 때까지 기다린다
vm_wait_off() {
  local name=$1 limit=${2:-1800} t0=$SECONDS
  while [ $((SECONDS - t0)) -lt "$limit" ]; do
    [ "$(vm_state "$name")" = "shut off" ] && return 0
    sleep 10
  done
  return 1
}

# vm_reboot 이름 IP [시한초] : VM 안에서 재부팅하고 ssh 가 다시 열릴 때까지 기다린다
# 재부팅 뒤 주소를 이름으로 다시 조회해 전역 VM_IP 에 둔다. Ubuntu 26.04 는 종료할 때 DHCP lease 를
# 반납하므로 주소가 바뀌거나, 반납한 주소를 그사이 다른 VM 이 받을 수 있다(옛 주소로 읽으면 남의 VM 상태를 읽는다).
vm_reboot() {
  local name=$1 ip=$2 limit=${3:-600} t0=$SECONDS bootid new
  bootid=$(vm "$ip" cat /proc/sys/kernel/random/boot_id)
  vm "$ip" 'sudo systemctl reboot' >/dev/null 2>&1 || true
  sleep 10
  while [ $((SECONDS - t0)) -lt "$limit" ]; do
    ip=$(vm_ip "$name"); new=
    [ -n "$ip" ] && new=$(vm "$ip" cat /proc/sys/kernel/random/boot_id 2>/dev/null)
    if [ -n "$new" ] && [ "$new" != "$bootid" ]; then VM_IP=$ip; return 0; fi
    sleep 5
  done
  return 1
}

vm_destroy() {
  local name=$1
  host "sudo virsh destroy '$name' >/dev/null 2>&1; sudo virsh undefine --nvram '$name' >/dev/null 2>&1
        sudo rm -f '$IMGDIR/run/$name.qcow2' '$IMGDIR/run/$name-seed.iso'; true"
}
