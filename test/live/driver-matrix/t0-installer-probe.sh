#!/usr/bin/env bash
# ============================================================
# t0-installer-probe.sh: 설치기 셸 함수의 지금 동작을 입력 사례별로 표로 남긴다(드라이버 버전 시험 T0)
# 상세: 각 설치기 entrypoint 를 ENTRYPOINT_LIB_ONLY=1 로 함수 정의까지만 읽고, 버전 문자열·NVRM 줄·설치 판단
#       함수에 사례를 넣어 출력과 종료 코드를 적는다. 호스트 명령(ns)은 부르지 않거나 가짜로 둔다.
#       사용: ./t0-installer-probe.sh [images 저장소 경로]
# 생성일: 2026-11-29
# ============================================================
set -u
IMG="${1:-$(cd "$(dirname "${BASH_SOURCE[0]}")/../../../../images/kcloud-operator-images" && pwd)}"
row() { printf '| %s | %s | %s | %s |\n' "$1" "$2" "$3" "$4"; }
echo "| 함수 | 입력 | 출력(종료 코드) | 기대 |"
echo "|---|---|---|---|"
(
  INSTALL_METHOD=containerized ENTRYPOINT_LIB_ONLY=1
  ns() { bash -c "$*"; }
  # shellcheck source=/dev/null
  source "$IMG/driver-installer/nvidia/entrypoint.sh" >/dev/null 2>&1
  set +eEu
  prop='NVRM version: NVIDIA UNIX x86_64 Kernel Module  580.178.04  Release Build  (dvs-builder@U22-I3-AE18-23-3)  Thu Oct 30 2026'
  open='NVRM version: NVIDIA UNIX Open Kernel Module for x86_64  595.84  Release Build  (dvs-builder@U22-I3-AE18-23-3)  Thu Oct 30 2026'
  open3='NVRM version: NVIDIA UNIX Open Kernel Module for x86_64  580.178.04  Release Build  (dvs-builder@U22-I3-AE18-23-3)  Thu Oct 30 2026'
  for c in prop open open3; do
    out=$(printf '%s\n' "${!c}" | parse_nvrm_version 2>/dev/null); rc=$?
    case $c in prop|open3) want=580.178.04 ;; open) want=595.84 ;; esac
    row nvidia/parse_nvrm_version "$c 모듈 줄" "${out:-빈 값}($rc)" "$want"
  done
  for v in 580.178.04-0ubuntu0.22.04.1 580.142 595.84 1:580.126.09-0ubuntu1; do
    out=$(nvidia_upstream_ver "$v"); want=${v#*:}; want=${want%%-*}
    row nvidia/nvidia_upstream_ver "$v" "${out:-빈 값}" "$want"
  done
  log_error() { :; }
  for p in "580.142 580.142" "595.84 595.84" "580.178.04 580.178.04"; do
    set -- $p; nvidia_prebuilt_coherent "$1" "$2"; rc=$?
    row nvidia/nvidia_prebuilt_coherent "동봉 $1, 정책 $2" "($rc)" "(0)"
  done
)
(
  ns() { bash -c "$*"; }
  # shellcheck source=/dev/null
  source "$IMG/driver-installer/furiosa/install-decision.sh"
  for p in ":: :: 1.9.9-3 false install" "1.9.9-3 installed 1.9.9 false skip" "1.9.9-3 installed 1.9.9-2 false skip-downgrade" \
           "1.9.8-3 installed 1.9.9-3 false install" "2026.4.0 installed 2026.3.1 false skip-downgrade" "1.9.11 installed 1.9.9-3 false skip-downgrade"; do
    set -- $p; ev=$1 st=$2; [ "$ev" = "::" ] && ev="" st=""
    out=$(decide_install_action "$ev" "$st" "$3" "$4")
    row furiosa/decide_install_action "설치 ${ev:-없음}, 목표 $3" "$out" "$5"
  done
)
# Tenstorrent entrypoint 에는 함수 정의만 읽는 가드가 없다(source 하면 설치 본문이 실행된다). 정적으로만 확인한다.
TT="$IMG/driver-installer/tenstorrent/entrypoint.sh"
if grep -Eq 'vfio|passthrough' "$TT"; then pt=있음; else pt=없음; fi
row "tenstorrent/passthrough 검사" "entrypoint 의 vfio·passthrough 확인 코드" "$pt" "있음"
if grep -q 'ENTRYPOINT_LIB_ONLY' "$TT"; then lg=있음; else lg=없음; fi
row "tenstorrent/시험 가드" "ENTRYPOINT_LIB_ONLY" "$lg" "있음"
