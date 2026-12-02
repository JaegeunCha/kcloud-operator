#!/usr/bin/env bash
# ============================================================
# passthrough-host.sh: 장치를 부팅 때부터 vfio-pci 로 묶는 passthrough 호스트 설정을 켜고 되돌린다(T2·T3)
# 상세: 호스트에서 sudo 로 실행한다. enable 은 IOMMU·vfio-pci.ids 커널 인자(Ubuntu 커널은 vfio-pci 가 내장이라
#       modprobe 옵션이 듣지 않는다)와 벤더 모듈 blacklist 를 넣는다(재부팅은 호출자 몫). disable 은 같은 파일만 지운다.
#       GRUB_DEFAULT·hold 는 건드리지 않는다. 사용: passthrough-host.sh record <dir> | enable <vendor:device,...> | disable
# 생성일: 2026-11-29
# ============================================================
set -euo pipefail
MODPROBE=/etc/modprobe.d/kcloud-passthrough.conf
INITRAMFS_MODULES=/etc/initramfs-tools/modules
GRUB_DROPIN=/etc/default/grub.d/90-kcloud-passthrough.cfg
VENDOR_MODULES="nvidia nvidia_drm nvidia_modeset nvidia_uvm npu_mgmt npu_pdma furiosa_rngd tenstorrent rebellions"

record() {
  local d=$1; mkdir -p "$d"
  uname -r > "$d/kernel.txt"; cat /proc/cmdline > "$d/cmdline.txt"
  apt-mark showhold > "$d/holds.txt"; dpkg-query -W -f='${Package} ${Version}\n' > "$d/packages.txt"
  lsmod > "$d/lsmod.txt"; iptables-save > "$d/iptables.txt" 2>/dev/null || true
  for dev in /sys/bus/pci/devices/*; do
    case "$(cat "$dev/vendor")" in 0x10de|0x1ed2|0x1eff|0x1e52) ;; *) continue ;; esac
    echo "$(basename "$dev") $(cat "$dev/vendor"):$(cat "$dev/device") drv=$(basename "$(readlink "$dev/driver" 2>/dev/null)" 2>/dev/null) group=$(basename "$(readlink "$dev/iommu_group" 2>/dev/null)" 2>/dev/null)"
  done > "$d/pci.txt"
  systemctl is-active nvidia-persistenced apt-daily.timer apt-daily-upgrade.timer > "$d/services.txt" 2>&1 || true
}

enable() {
  local ids=$1   # 예: 10de:20b7,10de:25b6,1ed2:0000
  {
    echo "# kcloud passthrough 시험: 부팅 때 vfio-pci 가 먼저 장치를 잡고 벤더 모듈은 자동 적재하지 않는다"
    echo "options vfio-pci ids=$ids"   # vfio-pci 가 모듈인 커널용. 내장 커널은 아래 커널 인자가 쓰인다
    for m in $VENDOR_MODULES; do echo "softdep $m pre: vfio-pci"; echo "blacklist $m"; done
  } > "$MODPROBE"
  grep -q '^vfio_pci$' "$INITRAMFS_MODULES" || printf 'vfio\nvfio_iommu_type1\nvfio_pci\n' >> "$INITRAMFS_MODULES"
  echo "GRUB_CMDLINE_LINUX_DEFAULT=\"\$GRUB_CMDLINE_LINUX_DEFAULT intel_iommu=on iommu=pt vfio-pci.ids=$ids\"" > "$GRUB_DROPIN"
  systemctl mask --now nvidia-persistenced 2>/dev/null || true
  update-initramfs -u -k "$(uname -r)"
  update-grub
}

disable() {
  rm -f "$MODPROBE" "$GRUB_DROPIN"
  sed -i '/^vfio$/d; /^vfio_iommu_type1$/d; /^vfio_pci$/d' "$INITRAMFS_MODULES"
  update-initramfs -u -k "$(uname -r)"
  update-grub
  systemctl unmask nvidia-persistenced 2>/dev/null || true
}

case "${1:-}" in
  record) record "${2:?dir}" ;;
  enable) enable "${2:?vendor:device 목록}" ;;
  disable) disable ;;
  *) echo "usage: $0 record <dir> | enable <ids> | disable" >&2; exit 2 ;;
esac
