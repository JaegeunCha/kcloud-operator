#!/usr/bin/env bash
# ============================================================
# build-base.sh: Ubuntu cloud image 에 시험할 커널 하나만 남긴 VM 기준 이미지를 VM 호스트에 만든다
# 상세: 커널마다 VM 을 한 번 켜 cloud-init 으로 커널·docker 설치, 다른 커널 제거, 자동 갱신 끄기,
#       설치기 이미지 미리 받기를 하고 끈다. 결과는 $IMGDIR/base/<os>-<커널>.qcow2(읽기 전용).
#       사용: ./build-base.sh 5.15.0-179-generic 6.8.0-149-generic ...  (OS=jammy 기본)
# 생성일: 2026-11-29 | 수정일: 2026-11-30
# ============================================================
set -uo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"
source ./lib.sh

OS="${OS:-jammy}"
CLOUD_IMG="${CLOUD_IMG:-$IMGDIR/base/$OS-server-cloudimg-amd64.img}"
# 기준 이미지에 미리 받아 둘 설치기 이미지(proxy cache 경유 → 원래 이름으로 태그)
PREPULL="${PREPULL:-ghcr.io/openkcloud/nvidia-driver-ds:v9 ghcr.io/openkcloud/furiosa-driver-ds:v4}"

build_one() {
  local k=$1 name="build-$OS-${1%-generic}" out="$IMGDIR/base/$OS-$1.qcow2" ud
  if host "test -e '$out'"; then echo "$k: exists"; return 0; fi
  ud=$(mktemp)
  { user_data_common "$name"
    cat <<UD
write_files:
  - path: /etc/docker/daemon.json
    content: '{"insecure-registries": ["$REG"]}'
  - path: /usr/local/sbin/kcloud-base-build.sh
    permissions: '0755'
    content: |
      #!/bin/bash
      set -euxo pipefail
      export DEBIAN_FRONTEND=noninteractive
      K=$k
      # snapshot 서버가 일시적으로 503 을 돌려주는 경우가 있어 저장소 조회·내려받기는 간격을 두고 다시 시도한다
      retry() { local i; for i in 1 2 3 4 5 6; do "\$@" && return 0; sleep 60; done; return 1; }
      systemctl disable --now unattended-upgrades.service apt-daily.timer apt-daily-upgrade.timer || true
      systemctl mask apt-daily.service apt-daily-upgrade.service unattended-upgrades.service
      printf 'APT::Periodic::Update-Package-Lists "0";\nAPT::Periodic::Unattended-Upgrade "0";\n' > /etc/apt/apt.conf.d/20auto-upgrades
      retry apt-get update
      retry apt-get install -y --no-install-recommends linux-image-\$K linux-modules-\$K docker.io
      echo 'linux-base linux-base/removing-running-kernel boolean false' | debconf-set-selections
      others=\$(dpkg-query -W -f='\${db:Status-Abbrev} \${binary:Package}\n' 'linux-*' | awk '\$1=="ii" {print \$2}' \
        | grep -E '^linux-(image|modules|modules-extra|headers)-[0-9]|^linux-(virtual|image-virtual|headers-virtual|generic|image-generic|headers-generic)(-hwe-[0-9.]+)?\$' \
        | grep -v -- "\$K" || true)
      [ -z "\$others" ] || apt-get purge -y \$others
      apt-get autoremove -y --purge
      update-grub
      ls /boot/vmlinuz-* | grep -qv -- "\$K" && { echo "other kernel remains"; exit 1; }
      systemctl enable --now docker
      for img in $PREPULL; do
        docker pull -q "$REG/cache-ghcr/\${img#ghcr.io/}"
        docker tag "$REG/cache-ghcr/\${img#ghcr.io/}" "\$img"
        docker rmi "$REG/cache-ghcr/\${img#ghcr.io/}" >/dev/null
      done
      apt-get clean
      echo "os=$OS kernel=\$K snapshot=$SNAPSHOT built=\$(date -u +%FT%TZ)" > /etc/kcloud-base
runcmd:
  - [bash, -c, '/usr/local/sbin/kcloud-base-build.sh > /var/log/kcloud-base-build.log 2>&1; rc=\$?; tail -n 40 /var/log/kcloud-base-build.log > /dev/ttyS0; echo "KCLOUD_BUILD_RC=\$rc" > /dev/ttyS0; if [ \$rc = 0 ]; then cloud-init clean --logs; truncate -s 0 /etc/machine-id; rm -f /etc/ssh/ssh_host_*; fi; sync; systemctl poweroff']
UD
  } > "$ud"
  vm_create "$name" "$CLOUD_IMG" 4 4096 40 "$ud" || { echo "$k: vm_create failed"; rm -f "$ud"; return 1; }
  rm -f "$ud"
  if ! vm_wait_off "$name" 2400; then echo "$k: build timeout"; return 1; fi
  local rc; rc=$(host "sudo grep -a -o 'KCLOUD_BUILD_RC=[0-9]*' '$IMGDIR/run/$name-console.log' | tail -1")
  if [ "$rc" != "KCLOUD_BUILD_RC=0" ]; then
    echo "$k: build failed ($rc) — console: $IMGDIR/run/$name-console.log"
    host "sudo virsh undefine --nvram '$name' >/dev/null 2>&1; true"; return 1
  fi
  host "set -e; sudo virsh undefine --nvram '$name' >/dev/null
        sudo mv '$IMGDIR/run/$name.qcow2' '$out'; sudo chmod 0444 '$out'
        sudo rm -f '$IMGDIR/run/$name-seed.iso'; sudo mv '$IMGDIR/run/$name-console.log' '$IMGDIR/base/$OS-$k.build.log'"
  echo "$k: built $out"
}

[ $# -gt 0 ] || { echo "usage: $0 <kernel>..." >&2; exit 2; }
pids=()
for k in "$@"; do build_one "$k" & pids+=($!); done
rc=0; for p in "${pids[@]}"; do wait "$p" || rc=1; done
exit $rc
