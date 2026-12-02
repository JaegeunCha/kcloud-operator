#!/usr/bin/env bash
# ============================================================
# evidence.sh: 시험 VM 안에서 드라이버 설치 증거(디스크 쪽)를 key=value 줄로 출력한다
# 상세: run-t1.sh 가 `bash -s -- <vendor> <model>` 로 VM 에 보낸다. 장치를 열지 않고 dpkg·dkms·모듈 파일만 읽는다.
# 생성일: 2026-11-29
# ============================================================
vendor=$1 model=${2:-}
k=$(uname -r)
echo "kernel=$k"
echo "base=$(cat /etc/kcloud-base 2>/dev/null)"
case "$vendor" in
  nvidia) pat='nvidia-*' ;;
  furiosa) pat='furiosa-*' ;;
  tenstorrent) pat='tenstorrent-*' ;;
esac
dpkg-query -W -f='pkg=${Package} ${Version} ${db:Status-Abbrev}\n' "$pat" 2>/dev/null | awk '$3 ~ /^(ii|hi|iF|iU|hF|hU)/'
dkms status 2>/dev/null | sed 's/^/dkms=/'
for d in /lib/modules/*/updates/dkms; do
  [ -d "$d" ] || continue
  for f in "$d"/*.ko*; do
    [ -e "$f" ] || continue
    echo "modfile=$f version=$(modinfo -F version "$f" 2>/dev/null) srcversion=$(modinfo -F srcversion "$f" 2>/dev/null)"
  done
done
ls /var/lib/kcloud-operator 2>/dev/null | sed 's/^/marker=/'
apt-mark showhold 2>/dev/null | tr '\n' ' ' | sed 's/^/holds=/'; echo
ls /etc/apt/sources.list.d/ 2>/dev/null | tr '\n' ' ' | sed 's/^/sources=/'; echo
ls /boot/vmlinuz-* 2>/dev/null | tr '\n' ' ' | sed 's/^/kernels=/'; echo
