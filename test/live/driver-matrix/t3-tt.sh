#!/usr/bin/env bash
# ============================================================
# t3-tt.sh: Tenstorrent 호스트에서 DIP 를 직접 바꿔 업그레이드·다운그레이드·관리자 롤백·커널 갱신을 관찰한다(T3)
# 상세: helm 차트를 다시 적용하지 않고 DIP spec 만 patch 한다(시험 뒤 restore 로 되돌림). DUS 전이를 시한 안에서 기록하고
#       DUS·NDR·이벤트·Job 로그·노드 sysfs·dkms·시험 파드 결과를 OUT 에 남긴다. 사용: OUT=<dir> ./t3-tt.sh <동작> [인자]
#       동작: save | upgrade <버전> <이미지> | downgrade <버전> <이미지> | rollback | reboot | restore. 사이트 값: NODE, NODE_IP
# 생성일: 2026-11-29
# ============================================================
set -uo pipefail
NODE="${NODE:?노드 이름(NODE)}"; NODE_IP="${NODE_IP:?노드 주소(NODE_IP)}"
DIP="${DIP:-tenstorrent-blackhole-ds}"; DUS="${DUS:-$NODE-tenstorrent}"; NS="${NS:-kcloud}"
OUT="${OUT:?결과 경로(OUT)}"; TIMEOUT="${TIMEOUT:-1800}"
mkdir -p "$OUT"
log() { printf '%s %s\n' "$(date -u +%FT%TZ)" "$*" | tee -a "$OUT/run.log" >&2; }
node() { LC_ALL=C ssh -o BatchMode=yes -o ConnectTimeout=10 "$NODE_IP" "$@"; }
patch() { kubectl patch dip "$DIP" --type merge -p "$1" >> "$OUT/run.log" 2>&1; }

watch_dus() {  # watch_dus 목표버전 → 전이 경로를 남기고 끝 상태를 출력
  local want=$1 t0=$SECONDS last="" st cur rb stable=0 trail=""
  while [ $((SECONDS - t0)) -lt "$TIMEOUT" ]; do
    IFS='|' read -r st cur rb < <(kubectl get dus "$DUS" -o jsonpath='{.status.state}|{.status.currentVersion}|{.status.rolledBackVersion}' 2>/dev/null)
    if [ "$st" != "$last" ]; then trail="${trail:+$trail>}$st"; last=$st; stable=0; log "dus $st cur=$cur rb=$rb"; else stable=$((stable + 1)); fi
    case "$st" in
      Idle) { [ "$cur" = "$want" ] || [ -n "$rb" ]; } && [ "${#trail}" -gt 4 ] && break ;;
      Failed|UnverifiedVersion|HostAhead|KernelNotAllowed|PassthroughReserved) [ $stable -ge 6 ] && break ;;
    esac
    sleep 10
  done
  echo "$st|$cur|$rb|$trail|$((SECONDS - t0))"
}

collect() {
  local tag=$1
  kubectl get dus "$DUS" -o yaml > "$OUT/$tag-dus.yaml" 2>&1
  kubectl get ndr "$NODE" -o yaml > "$OUT/$tag-ndr.yaml" 2>&1
  kubectl get events -A --field-selector involvedObject.name="$DUS" --sort-by=.lastTimestamp -o custom-columns=T:.lastTimestamp,TYPE:.type,REASON:.reason,MSG:.message > "$OUT/$tag-events.txt" 2>&1
  for j in $(kubectl get jobs -n "$NS" -o name | grep tenstorrent); do kubectl logs -n "$NS" "$j" --tail=200 > "$OUT/$tag-${j##*/}.log" 2>&1; done
  node 'uname -r; cat /sys/module/tenstorrent/version 2>/dev/null || echo no-module; dkms status 2>/dev/null | grep tenstorrent; ls /dev/tenstorrent 2>/dev/null' > "$OUT/$tag-node.txt" 2>&1
  kubectl get node "$NODE" -o jsonpath='{.spec.unschedulable} {.status.allocatable}' > "$OUT/$tag-nodeobj.txt" 2>&1
}

devtest() {  # 장치를 요청한 파드가 장치 파일을 보는지(장치를 리셋하지 않음)
  local img; img=$(kubectl get dip "$DIP" -o jsonpath='{.spec.driver.image}')
  kubectl delete pod t3-devtest --ignore-not-found --wait=true >/dev/null 2>&1
  kubectl run t3-devtest --image="$img" --restart=Never --overrides="{\"spec\":{\"nodeName\":\"$NODE\",\"containers\":[{\"name\":\"t\",\"image\":\"$img\",\"command\":[\"sh\",\"-c\",\"ls -l /dev/tenstorrent && echo DEVICE-OK\"],\"resources\":{\"limits\":{\"tenstorrent.com/blackhole\":\"1\"}}}]}}" >/dev/null 2>&1
  kubectl wait --for=jsonpath='{.status.phase}'=Succeeded pod/t3-devtest --timeout=300s >/dev/null 2>&1
  kubectl logs t3-devtest > "$OUT/devtest.log" 2>&1; kubectl delete pod t3-devtest --wait=false >/dev/null 2>&1
  grep -q DEVICE-OK "$OUT/devtest.log"
}

case "${1:-}" in
  save) kubectl get dip "$DIP" -o json > "$OUT/dip-before.json"; collect before; log "saved" ;;
  upgrade|downgrade)
    ver=$2 img=$3 ad=false; [ "$1" = downgrade ] && ad=true
    vv=$(kubectl get dip "$DIP" -o json | python3 -c 'import json,sys; v=json.load(sys.stdin)["spec"].get("verifiedVersions") or []; x=sys.argv[1]; print(json.dumps(v if x in v else v+[x]))' "$ver")
    log "$1 → $ver ($img)"
    patch "{\"spec\":{\"driver\":{\"version\":\"$ver\",\"image\":\"$img\",\"allowDowngrade\":$ad},\"verifiedVersions\":$vv,\"upgradePolicy\":{\"autoUpgrade\":true}}}"
    r=$(watch_dus "$ver"); collect "$1-$ver"; log "result $r"
    if devtest; then log "devtest ok"; else log "devtest FAIL"; fi ;;
  rollback)
    log "kubectl npu driver rollback"; kubectl npu driver rollback --node "$NODE" --vendor tenstorrent --force >> "$OUT/run.log" 2>&1
    want=$(kubectl get dus "$DUS" -o jsonpath='{.status.previousVersion}'); r=$(watch_dus "${want:-x}"); collect rollback; log "result $r"
    if devtest; then log "devtest ok"; else log "devtest FAIL"; fi ;;
  reboot)
    before=$(node uname -r); log "reboot (kernel $before)"; node 'sudo systemctl reboot' >/dev/null 2>&1; sleep 60
    t0=$SECONDS; until node true 2>/dev/null || [ $((SECONDS - t0)) -gt 900 ]; do sleep 10; done
    kubectl wait --for=condition=Ready "node/$NODE" --timeout=600s >/dev/null 2>&1
    cur=$(kubectl get dip "$DIP" -o jsonpath='{.spec.driver.version}'); r=$(watch_dus "$cur"); collect "reboot"; log "kernel $before → $(node uname -r), result $r"
    if devtest; then log "devtest ok"; else log "devtest FAIL"; fi ;;
  restore)
    python3 - "$OUT/dip-before.json" <<'PY' > "$OUT/restore-patch.json"
import json, sys
s = json.load(open(sys.argv[1]))["spec"]
print(json.dumps({"spec": {"driver": {k: s["driver"].get(k) for k in ("version", "image", "allowDowngrade")},
                           "verifiedVersions": s.get("verifiedVersions"), "upgradePolicy": {"autoUpgrade": s["upgradePolicy"].get("autoUpgrade", False)}}}))
PY
    patch "$(cat "$OUT/restore-patch.json")"; log "restored DIP spec" ;;
  *) echo "usage: $0 save|upgrade <ver> <image>|downgrade <ver> <image>|rollback|reboot|restore" >&2; exit 2 ;;
esac
