#!/usr/bin/env bash
# ============================================================
# install-operator.sh: VM 클러스터의 control-plane VM 안에서 공개 OCI 차트로 kcloud-operator 를 설치·갱신한다(T2)
# 상세: 차트는 발행본(oci://ghcr.io/openkcloud/charts/kcloud-operator)이나 로컬 차트 묶음(.tgz)을 쓴다.
#       Warboy 저장소 인증 파일이 있으면 Secret furiosa-apt-auth 를 operator 네임스페이스에 만든다.
#       사용: ./install-operator.sh <클러스터> <차트 버전|tgz 경로> <values 파일> [추가 helm 인자...]
# 생성일: 2026-11-29
# ============================================================
set -uo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"
source ./lib.sh
CL=${1:?클러스터}; CHART=${2:?차트 버전 또는 tgz}; VALUES=${3:?values 파일}; shift 3
NS="${NS:-kcloud}"
FURIOSA_SECRETS="${FURIOSA_SECRETS:-$HOME/.config/kcloud-test-cache/furiosa-secrets}"
cp=$(vm_ip "$CL-cp") || { echo "CP VM 없음" >&2; exit 1; }
put() { scp -q "${SSHO[@]}" -i "$SSH_KEY" -o ProxyJump="$VMHOST" "$1" "ubuntu@$cp:$2"; }
put "$VALUES" /tmp/values.yaml
src="oci://ghcr.io/openkcloud/charts/kcloud-operator --version $CHART"
if [ -f "$CHART" ]; then put "$CHART" /tmp/chart.tgz; vm "$cp" 'rm -rf /tmp/chart && mkdir -p /tmp/chart && tar -xzf /tmp/chart.tgz -C /tmp/chart --strip-components=1'; src=/tmp/chart; fi
vm "$cp" "kubectl create namespace $NS --dry-run=client -o yaml | kubectl apply -f - >/dev/null"
if [ -f "$FURIOSA_SECRETS/furiosa.conf" ]; then
  put "$FURIOSA_SECRETS/furiosa.conf" /tmp/furiosa.conf; put "$FURIOSA_SECRETS/furiosa.list" /tmp/furiosa.list
  vm "$cp" "kubectl -n $NS create secret generic furiosa-apt-auth --from-file=furiosa.conf=/tmp/furiosa.conf --from-file=furiosa.list=/tmp/furiosa.list --dry-run=client -o yaml | kubectl apply -f - >/dev/null; rm -f /tmp/furiosa.conf /tmp/furiosa.list"
fi
vm "$cp" "helm upgrade --install kcloud-operator $src -n $NS --reset-values -f /tmp/values.yaml $* --wait --wait-for-jobs --timeout 15m 2>&1 | grep -E '^(NAME|STATUS|REVISION|Error)'; kubectl -n $NS get pods -o wide"
