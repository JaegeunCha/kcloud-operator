#!/usr/bin/env bash
# ============================================================
# run-t2.sh: 장치를 넘긴 VM 클러스터에서 operator 전체 흐름(DUS 전이·Job·검증·재부팅·롤백)을 사례별로 판정한다(T2)
# 상세: 사례마다 정책을 helm 으로 먼저 바꾸고, 시작 상태가 새 노드면 worker VM 을 기준 이미지에서 다시 만들어 붙인다.
#       DUS 를 시한 안에서 관찰해 전이 경로를 남기고, 판정 기준(DUS·NDR·설치 증거·allocatable·시험 파드·cordon)으로 판정한다.
#       사용: ./run-t2.sh cases-t2.csv ['id 정규식']. 사이트 파일·설치기 칸·KEEP_JOBS·판정 규칙은 README 의 T2 절에 있다.
# 생성일: 2026-11-29 | 수정일: 2026-12-02
# ============================================================
set -uo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"
source ./vm-cluster.sh   # lib.sh 와 create_node·wait_node_ready
CASES="${1:?사례 표}"; FILTER="${2:-[^,]+}"
OUT="${OUT:-/home/kcloud/archive/driver-matrix/results/$(date +%Y%m%d)-t2}"
CHART="${CHART:-0.8.4}"; NS="${NS:-kcloud}"; MINOR="${MINOR:-1.34}"
CASE_TIMEOUT="${CASE_TIMEOUT:-3600}"
mkdir -p "$OUT/evidence"
[ -s "$OUT/summary.csv" ] || echo "id,vendor,model,from,to,kernel,k8s,op,expect_now,verdict,final_state,current,trail,duration,note" > "$OUT/summary.csv"

pol_key() { case "$1/$2" in nvidia/*) echo nvidia ;; furiosa/warboy) echo furiosa ;; furiosa/rngd) echo rngd ;; tenstorrent/*) echo tenstorrent ;; esac; }
dus_vendor() { echo "$1"; }
mod_of() { case "$1/$2" in nvidia/*) echo nvidia ;; furiosa/warboy) echo npu_mgmt ;; furiosa/rngd) echo furiosa_rngd ;; tenstorrent/*) echo tenstorrent ;; esac; }

run_case() {
  local id vendor model from to repo flavor installer kernel os k8s op expect_now expect_fixed
  IFS=, read -r id _ vendor model from to repo flavor installer kernel os k8s op expect_now expect_fixed <<<"$1"
  local cl_var="CLUSTER_$model" spec_var="WORKER_SPEC_$model"
  local cl=${!cl_var:-} spec=${!spec_var:-}
  local ev="$OUT/evidence/$id" w cp key t0=$SECONDS trail="" verdict="" note="" final="" cur="" op0=""
  mkdir -p "$ev"; : > "$ev/run.log"
  log() { printf '%s %s\n' "$(date -u +%FT%TZ)" "$*" >> "$ev/run.log"; }
  finish() {
    verdict=$1 note=$2
    # operator 가 사례 중 재시작했으면 통과를 인정하지 않는다(컨트롤러가 재시작 사이에만 일한 결과일 수 있다)
    if [[ "$verdict" == PASS* ]]; then
      local op1; op1=$(op_state)
      if [ -z "$op0" ] || [ -z "$op1" ]; then verdict=BLOCKED note="operator 파드 상태를 읽지 못해 재시작 여부를 판정할 수 없음; $note"
      elif [ "$op0" != "$op1" ]; then verdict=FAIL note="operator 파드가 사례 중 바뀌거나 재시작함(시작 $op0 → 끝 $op1); $note"; fi
    fi
    note=$(printf '%s' "$note" | tr '\n",' "  ;")
    echo "$id,$vendor,$model,$from,$to,$kernel,$k8s,$op,$expect_now,$verdict,$final,$cur,\"$trail\",$((SECONDS - t0)),\"$note\"" >> "$OUT/summary.csv"
    log "verdict=$verdict final=$final note=$note"
  }
  [ -n "$cl" ] || { finish BLOCKED "CLUSTER_$model 미설정"; return; }
  cp=$(vm_ip "$cl-cp"); w="$cl-w"; key=$(pol_key "$vendor" "$model")
  [ -n "$cp" ] || { finish BLOCKED "CP VM 없음"; return; }
  kc() { vm "$cp" "kubectl $*"; }
  local dus="$w-$vendor"
  # 사례 시작·목표 단계 시작 시각(클러스터 시계). 같은 이름의 DUS 이벤트가 1시간 남으므로 앞 사례의 이벤트를 이 시각으로 거른다
  local t0iso tgt_iso; t0iso=$(vm "$cp" 'date -u +%FT%TZ'); tgt_iso=$t0iso
  # 이벤트 판정 자료(collect 가 고른다): operator 로그가 사례 시작 전부터 이어져 있으면 그 로그의 이벤트 줄(빠짐 없음, evfull=1),
  # 아니면 이벤트 API(빠질 수 있음, evfull=0)
  local evfile="$ev/events.txt" evfull=0
  ev_since() { awk -v t="$1" '$1 >= t' "$evfile"; }
  # 이벤트가 "없었다"는 판정은 빠짐없는 자료에서만 한다. 이벤트 API 만 있으면 판정 불가로 끝낸다
  absent_unprovable() {
    [ "$evfull" = 1 ] && return 1
    finish BLOCKED "operator 로그가 사례 전체를 덮지 못해 $1 이벤트가 없었는지 판정할 수 없음(이벤트 API 는 이벤트를 버릴 수 있음)"
  }
  # operator 파드 이름·UID·재시작 횟수. 사례 시작과 판정 때 비교한다
  op_state() { kc "get pods -n $NS -l app.kubernetes.io/name=kcloud-operator -o jsonpath='{range .items[*]}{.metadata.name}:{.metadata.uid}:{.status.containerStatuses[0].restartCount} {end}'" 2>/dev/null; }
  op0=$(op_state)

  # 정책 값: 검증 목록은 차트 기본값에 from·to 를 더한다(목록 밖 시험은 to 를 뺀다)
  local verified; verified=$(vm "$cp" "helm get values kcloud-operator -n $NS --all -o json" | python3 -c '
import json,sys; v=json.load(sys.stdin); k=sys.argv[1]; fr,to,op=sys.argv[2:5]
cur=(v["driverInstallPolicies"][k].get("verifiedVersions") or [])
s=[x for x in cur if not (op=="unverified" and x==to)]
for x in (fr,to):
    if x not in ("-","") and not (op=="unverified" and x==to) and x not in s: s.append(x)
print(",".join(s))' "$key" "$from" "$to" "$op")
  # 허용 커널은 차트 기본값보다 넓은 시험용 범위다 — 빌드되지 않는 커널 조합도 설치 Job 까지 가서 실패를 남긴다
  local allow="5.15.*,6.8.*"; [ "$key" = rngd ] && allow="6.3.*,6.5.*,6.8.*"
  local extra=""
  case "$op" in
    downgrade-allowed) extra="--set driverInstallPolicies.$key.driver.allowDowngrade=true" ;;
    kernel-deny) extra="--set 'driverInstallPolicies.$key.kernelAllowlist={9.9.*}'" ;;
  esac
  # 설치기 칸이 <프로젝트>/<이미지>:<태그>(레지스트리는 사이트 값 REG)인 사례는 DIP 를 kubectl 로만 바꾼다 —
  # helm 4 는 server-side apply 라 kubectl 로 바꾼 이미지·env 와 필드 소유권이 충돌한다
  dip_set() {  # dip_set 버전 [사례 값 적용]
    local ver=$1 dg=false kl=$allow env="" dip js
    if [ $# -gt 1 ]; then case "$op" in downgrade-allowed) dg=true ;; kernel-deny) kl="9.9.*" ;; esac; fi
    case "$vendor/$repo" in
      nvidia/cuda) env="NVIDIA_APT_REPO=cuda" ;;
      nvidia/ubuntu-noppa) env="NVIDIA_ADD_PPA=false" ;;
      furiosa/gar) env="FURIOSA_APT_REPO=gar" ;;
    esac
    case "$flavor" in proprietary|open) env="$env NVIDIA_MODULE_FLAVOR=$flavor" ;; esac
    dip=$(kc "get dip -o json" | python3 -c '
import json, sys
print(next((d["metadata"]["name"] for d in json.load(sys.stdin)["items"]
            if d["spec"].get("vendor") == sys.argv[1] and d["spec"].get("model") in (sys.argv[2], "generic", "-")), ""))' "$vendor" "$model")
    [ -n "$dip" ] || return 1
    # shellcheck disable=SC2086 # env 는 공백으로 나눈 NAME=VALUE 목록
    js=$(python3 -c '
import json, sys
ver, dg, image, verified, kl, *env = sys.argv[1:]
print(json.dumps({"spec": {"driver": {"version": ver, "allowDowngrade": dg == "true", "image": image,
                                      "env": [dict(zip(("name", "value"), e.split("=", 1))) for e in env]},
                           "verifiedVersions": [x for x in verified.split(",") if x],
                           "kernelAllowlist": kl.split(",")}}))' "$ver" "$dg" "$REG/$installer" "$verified" "$kl" $env)
    kc "patch dip $dip --type merge -p '$js'" >> "$ev/helm.log" 2>&1
  }
  set_policy() {  # set_policy 버전 [추가 --set ...] — 앞 사례가 바꾼 값(allowDowngrade·허용 목록)은 기본값으로 되돌린다
    local ver=$1; shift
    case "$installer" in */*) dip_set "$ver" "$@"; return ;; esac
    # 1.28 라인 차트는 OCI 저장소에 없어 install-operator.sh 가 CP 의 /tmp/chart 에 풀어 둔 묶음을 쓴다
    local src="oci://ghcr.io/openkcloud/charts/kcloud-operator --version $CHART"; [ "$k8s" = 1.28 ] && src=/tmp/chart
    vm "$cp" "helm upgrade kcloud-operator $src -n $NS --reuse-values --set driverInstallPolicies.$key.enabled=true \
      --set driverInstallPolicies.$key.driver.version=$ver --set 'driverInstallPolicies.$key.verifiedVersions={$verified}' \
      --set driverInstallPolicies.$key.driver.allowDowngrade=false --set 'driverInstallPolicies.$key.kernelAllowlist={$allow}' $* --wait --timeout 10m" >> "$ev/helm.log" 2>&1
  }
  fresh_worker() {  # worker VM 을 기준 이미지에서 다시 만들어 붙인다(정책은 먼저 바꿔 둔다)
    kc "delete node $w --wait=false" >/dev/null 2>&1; kc "delete dus $dus --ignore-not-found" >/dev/null 2>&1
    kc "delete ndr $w --ignore-not-found" >/dev/null 2>&1
    # 이전 노드의 완료된 install Job 이 TTL(600초) 동안 남으면 같은 이름의 새 노드에서 재사용된다(결함으로 따로 기록)
    [ "${KEEP_JOBS:-0}" = 1 ] || vm "$cp" "kubectl get jobs -n $NS -o name | grep -E 'install|preflight' | xargs -r kubectl delete -n $NS --wait=false" >/dev/null 2>&1
    vm_destroy "$w"
    IFS=, read -r -a parts <<<"$spec"
    create_node "$w" "$IMGDIR/base/$os-$kernel.qcow2" "${k8s:-$MINOR}" "${parts[@]}" >> "$ev/run.log" 2>&1 || return 1
    local wip join; wip=$(wait_node_ready "$w") || return 1
    "$@"   # 노드 준비 뒤·join 전 조작(hold 이미지, 드라이버 선설치)
    join=$(vm "$cp" 'sudo kubeadm token create --print-join-command')
    vm "$wip" "sudo $join" >> "$ev/run.log" 2>&1 || return 1
    kc "wait --for=condition=Ready node/$w --timeout=600s" >/dev/null || return 1
  }
  # wait_dus 대상버전 시한 → 전이 경로를 trail 에 남기고 final·cur 를 채운다
  wait_dus() {
    local target=$1 limit=$2 t=$SECONDS last="" seen_cycle=0 stable=0 line st c rb
    while [ $((SECONDS - t)) -lt "$limit" ]; do
      line=$(kc "get dus $dus -o jsonpath='{.status.state}|{.status.currentVersion}|{.status.rolledBackVersion}'" 2>/dev/null)
      IFS='|' read -r st c rb <<<"$line"
      [ -n "$st" ] || st="(none)"
      if [ "$st" != "$last" ]; then trail="${trail:+$trail>}$st"; last=$st; stable=0; log "dus $st cur=$c rb=$rb"; else stable=$((stable + 1)); fi
      case "$st" in Idle|"(none)") ;; *) seen_cycle=1 ;; esac
      case "$st" in
        UnverifiedVersion|HostAhead|Failed|KernelNotAllowed|PassthroughReserved|KnownBuildFailure) [ $stable -ge 6 ] && break ;;
        Idle) if [ -n "$rb" ] && [ $seen_cycle = 1 ]; then break; fi
              if [ "$c" = "$target" ] && { [ $seen_cycle = 1 ] || [ $stable -ge 12 ]; }; then break; fi
              if [ $seen_cycle = 1 ] && [ $stable -ge 12 ]; then break; fi
              [ $stable -ge 60 ] && break ;;   # 사이클 없이 Idle 이 10분 유지(설치 Secret 대기 등)
      esac
      # install Job 이 시한(activeDeadlineSeconds)으로 끝나면 파드가 지워져 로그가 남지 않는다. 진행 중에 1분마다 마지막 200줄을 저장한다
      if [ $((stable % 6)) = 5 ]; then
        kc "logs -n $NS -l job-name --tail=200 --prefix --all-containers --max-log-requests=10" > "$ev/install-live.tmp" 2>/dev/null
        [ -s "$ev/install-live.tmp" ] && mv "$ev/install-live.tmp" "$ev/install-live.log"
      fi
      sleep 10
    done
    final=$st; cur=$c
  }
  collect() {
    kc "get dus $dus -o yaml" > "$ev/dus.yaml" 2>&1
    kc "get ndr $w -o yaml" > "$ev/ndr.yaml" 2>&1
    kc "get events -A --field-selector involvedObject.name=$dus -o custom-columns=T:.lastTimestamp,TYPE:.type,REASON:.reason,MSG:.message --sort-by=.lastTimestamp" > "$ev/events.txt" 2>&1
    # operator 로그의 "DEBUG events" 줄은 이벤트 기록기가 버리기 전의 기록이다. 이 DUS 의 줄을 events.txt 와 같은 칸 순서로 뽑는다
    kc "logs -n $NS deploy/kcloud-operator" > "$ev/operator.log" 2>/dev/null
    python3 -c '
import json, sys
for line in open(sys.argv[1], encoding="utf-8", errors="replace"):
    p = line.rstrip("\n").split("\t")
    if len(p) < 5 or p[1] != "DEBUG" or p[2] != "events":
        continue
    try:
        meta = json.loads(p[4])
    except ValueError:
        continue
    if meta.get("object", {}).get("name") == sys.argv[2]:
        print(p[0], meta.get("type"), meta.get("reason"), p[3])' "$ev/operator.log" "$dus" > "$ev/oplog-events.txt"
    # 로그 첫 줄이 사례 시작보다 앞서야 사례 중 이벤트가 모두 들어 있다(operator 재시작·로그 회전이면 뒤에서 시작한다)
    local first; first=$(awk 'NR==1 {print $1}' "$ev/operator.log")
    evfile="$ev/events.txt"; evfull=0
    if [ -s "$ev/oplog-events.txt" ] && [[ "$first" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}T ]] && [[ "$first" < "$t0iso" ]]; then
      evfile="$ev/oplog-events.txt"; evfull=1
    fi
    log "events source=${evfile##*/} full=$evfull oplog-first=$first"
    kc "get jobs -n $NS -o wide" > "$ev/jobs.txt" 2>&1
    for j in $(kc "get jobs -n $NS -o name" 2>/dev/null); do kc "logs -n $NS $j --tail=200" > "$ev/${j##*/}.log" 2>&1; done
    kc "get node $w -o jsonpath='{.spec.unschedulable} {.status.allocatable}'" > "$ev/node.txt" 2>&1
    local wip; wip=$(vm_ip "$w")
    [ -n "$wip" ] && { vm "$wip" "sudo bash -s -- $vendor $model" < evidence.sh > "$ev/worker-evidence.txt" 2>/dev/null
      vm "$wip" "for m in nvidia npu_mgmt npu_pdma furiosa_rngd tenstorrent; do [ -d /sys/module/\$m ] && echo \"loaded \$m srcversion=\$(cat /sys/module/\$m/srcversion 2>/dev/null) version=\$(cat /sys/module/\$m/version 2>/dev/null)\"; done" > "$ev/worker-modules.txt" 2>/dev/null; }
  }
  test_pod() {  # 장치를 요청하는 파드가 장치를 열고 기본 명령이 성공하는지
    # 자원 이름은 판(차트·device plugin)마다 다르므로 노드 allocatable 에서 그 벤더 자원을 고른다
    local res; res=$(kc "get node $w -o json" | python3 -c '
import json, sys
alloc = json.load(sys.stdin)["status"].get("allocatable", {})
pat = {"nvidia": ("nvidia.com/",), "furiosa": ("furiosa.ai/", "beta.furiosa.ai/"), "tenstorrent": ("tenstorrent.com/",)}[sys.argv[1]]
print(next((k for k, v in alloc.items() if k.startswith(pat) and v not in ("0", "")), ""))' "$vendor")
    [ -n "$res" ] || { echo "allocatable 에 $vendor 자원 없음" > "$ev/devtest.log"; return 1; }
    local image cmd rc=""
    case "$vendor" in
      nvidia) image=nvcr.io/nvidia/cuda:12.6.3-base-ubuntu22.04; cmd='["nvidia-smi","-L"]'; rc='"runtimeClassName":"nvidia",' ;;
      *) image=docker.io/library/busybox:1.36; cmd='["sh","-c","ls -l /dev | grep -E \"npu|rngd|tenstorrent\" && echo DEVICE-OK"]' ;;
    esac
    kc "delete pod t2-devtest --ignore-not-found --wait=true" >/dev/null 2>&1
    kc "run t2-devtest --image=$image --restart=Never --overrides='{\"spec\":{${rc}\"nodeName\":\"$w\",\"containers\":[{\"name\":\"t\",\"image\":\"$image\",\"command\":$cmd,\"resources\":{\"limits\":{\"$res\":\"1\"}}}]}}'" >/dev/null 2>&1
    kc "wait --for=jsonpath='{.status.phase}'=Succeeded pod/t2-devtest --timeout=300s" >/dev/null 2>&1
    kc "logs t2-devtest" > "$ev/devtest.log" 2>&1
    kc "get pod t2-devtest -o jsonpath='{.status.phase}'" > "$ev/devtest.phase" 2>&1
    kc "delete pod t2-devtest --ignore-not-found --wait=false" >/dev/null 2>&1
    grep -q Succeeded "$ev/devtest.phase"
  }

  log "start op=$op from=$from to=$to cluster=$cl"
  [ "$repo" = gar ] && kc "delete secret -n $NS furiosa-apt-auth --ignore-not-found" >/dev/null
  if [ "$model" = warboy ] && [ "$op" != nosecret ] && [ "$repo" != gar ] && [ -f "${FURIOSA_SECRETS:-$HOME/.config/kcloud-test-cache/furiosa-secrets}/furiosa.conf" ]; then
    local fs=${FURIOSA_SECRETS:-$HOME/.config/kcloud-test-cache/furiosa-secrets}
    scp -q "${SSHO[@]}" -i "$SSH_KEY" -o ProxyJump="$VMHOST" "$fs/furiosa.conf" "$fs/furiosa.list" "ubuntu@$cp:/tmp/" \
      && kc "-n $NS create secret generic furiosa-apt-auth --from-file=furiosa.conf=/tmp/furiosa.conf --from-file=furiosa.list=/tmp/furiosa.list --dry-run=client -o yaml | kubectl apply -f - >/dev/null; rm -f /tmp/furiosa.conf /tmp/furiosa.list"
  fi
  # 시작 상태
  local pre=true
  case "$op" in
    # 패키지 목록 명령에 $ 를 쓰지 않는다(원격 셸이 "${Package}" 같은 형식 문자열을 빈 값으로 펼친다)
    hold) pre='vm "$wip" "sudo apt-mark hold \$(dpkg --get-selections | grep -v deinstall | cut -f1 | grep -vE \"^(linux-headers|dkms|build-essential|gcc|make)\") >/dev/null"' ;;
  esac
  # pullfail: 목표 단계의 설치기 이미지를 레지스트리에 없는 태그로 바꾼다(시작 상태는 원래 이미지로 설치)
  bad_image() { [ "$op" = pullfail ] && installer=${installer%:*}:kcloud-pull-fail-test; return 0; }
  if [ "$from" = "-" ]; then
    bad_image
    set_policy "$to" $extra || { finish BLOCKED "정책 갱신 실패"; return; }
    [ "$op" = nosecret ] && kc "delete secret -n $NS furiosa-apt-auth --ignore-not-found" >/dev/null
    fresh_worker eval "$pre" || { finish BLOCKED "worker 재생성 실패"; return; }
  else
    set_policy "$from" || { finish BLOCKED "정책 갱신 실패"; return; }
    fresh_worker true || { finish BLOCKED "worker 재생성 실패"; return; }
    wait_dus "$from" "$CASE_TIMEOUT"
    if [ "$final" != Idle ] || [ "$cur" != "$from" ]; then collect; finish BLOCKED "시작 상태 $from 에 도달하지 못함($final/$cur)"; return; fi
    log "start state reached: $from"; trail="$trail|"
    case "$op" in
      reboot) local wip; wip=$(vm_ip "$w"); vm_reboot "$w" "$wip" 900 ;;
      kernel-update) local wip k2; wip=$(vm_ip "$w"); k2=${flavor#k2=}
        vm "$wip" "sudo DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends linux-image-$k2 linux-modules-$k2 linux-headers-$k2" >> "$ev/run.log" 2>&1 \
          || { collect; finish BLOCKED "새 커널 $k2 패키지 설치 실패"; return; }
        vm_reboot "$w" "$wip" 900
        # 커널이 실제로 바뀌지 않았으면 판정하지 않는다(바뀌지 않은 채 Idle 이면 통과로 보이기 때문)
        local kn; kn=$(vm "$(vm_ip "$w")" 'uname -r' 2>/dev/null)
        [ "$kn" = "$k2" ] || { collect; finish BLOCKED "재부팅 뒤 커널이 $k2 가 아님(${kn:-조회 실패})"; return; } ;;
      *) tgt_iso=$(vm "$cp" 'date -u +%FT%TZ'); bad_image; set_policy "$to" $extra || { finish BLOCKED "정책 갱신 실패"; return; } ;;
    esac
  fi
  local target=$to; [ "$op" = reboot ] || [ "$op" = kernel-update ] && target=$from
  wait_dus "$target" "$CASE_TIMEOUT"
  collect
  # 판정
  local loaded drv cordon
  read -r loaded drv < <(python3 -c '
import sys, yaml
d = yaml.safe_load(open(sys.argv[1])) or {}
devs = [x for x in (d.get("status") or {}).get("devices") or [] if x.get("vendor") == sys.argv[2]]
print(str(all(x.get("driverLoaded") for x in devs) and bool(devs)).lower(), (devs[0].get("driverVersion") or "-") if devs else "-")' "$ev/ndr.yaml" "$vendor" 2>/dev/null)
  cordon=$(kc "get node $w -o jsonpath='{.spec.unschedulable}'" 2>/dev/null); cordon=${cordon:-false}
  local exp_note=""; [ "$expect_now" = PASS ] || exp_note=" (예상 $expect_now)"
  case "$op" in
    unverified|downgrade|nosecret|kernel-deny|rollback|unavailable)
      # 거부·실패 계열: 기대한 종점에 멈췄는지
      if [ "$op" = unavailable ]; then
        # 저장소에 없는 버전: 설치기가 그 사유와 종료 코드 4 로 끝내고, operator 는 install Job 을 재시도하지 않고 실패·롤백한다
        local why; why=$(ev_since "$tgt_iso" | grep InstallJobFailed)
        if [[ "$why" != *"exit=4"*저장소* ]]; then
          finish FAIL "final=$final cur=$cur — 종료 코드 4 와 저장소 버전 부재 사유를 담은 InstallJobFailed 이벤트 없음: ${why:0:200}"; return
        fi
        if ev_since "$tgt_iso" | grep -q InstallAttemptFailed; then
          finish FAIL "final=$final cur=$cur — install Job 을 재시도함(InstallAttemptFailed)"; return
        fi
        absent_unprovable InstallAttemptFailed && return
      fi
      # rolledBackVersion 은 롤백을 시작할 때 기록되므로 그것만으로는 롤백 성공이 아니다. 롤백이 끝나 Idle 로 돌아와야 통과다
      if [ "$final" = "$expect_now" ] || { [ "$expect_now" = rolledBack ] && [ "$final" = Idle ] && grep -q "rolledBackVersion: " "$ev/dus.yaml"; }; then
        finish "PASS($expect_now)" "$(awk '/^  message:/ {sub(/^  message: /,""); print; exit}' "$ev/dus.yaml" | cut -c1-200)"
      else finish FAIL "final=$final cur=$cur 기대 $expect_now"; fi ;;
    pullfail)
      # 설치 이미지를 받지 못하면 Job 시한(30분)을 기다리지 않고 유예(5분) 뒤 실패한다. 설치 전 점검 Job 을 쓰는
      # 정책(NVIDIA apt)은 점검 단계에서 노드를 cordon 하지 않고 Failed 로 멈추고, 그 밖의 정책은 install Job 단계에서 실패한다
      local msg ncordon
      msg=$(awk '/^  message:/ {sub(/^  message: /,""); print; exit}' "$ev/dus.yaml" | cut -c1-200)
      ncordon=$(ev_since "$tgt_iso" | grep -c NodeCordoned)
      if ! grep -q "설치 이미지를 받지 못함" "$ev/dus.yaml" "$ev/events.txt"; then
        finish FAIL "final=$final cur=$cur cordon=$cordon — 이미지 받기 실패 원인 없음"
      elif [ "$vendor" = nvidia ] && { [ "$final" != Failed ] || [ "$ncordon" != 0 ]; }; then
        finish FAIL "점검 단계에서 멈추지 않음: final=$final, 목표 단계 cordon 이벤트 ${ncordon}건; $msg"
      elif [ "$vendor" = nvidia ] && absent_unprovable NodeCordoned; then :
      else finish "PASS($final-pull)" "cordon=$cordon, 목표 단계 cordon 이벤트 ${ncordon}건; $msg"; fi ;;
    hold)
      # hold 된 이미지(#5): 충돌이면 cordon 없이 멈추고 막는 패키지를 알림, 충돌이 없으면 설치 성공
      if [ "$final" = Failed ] && [ "$cordon" != true ] && grep -qiE "hold|보류" "$ev/dus.yaml"; then
        finish "PASS(Failed-hold)" "$(awk '/^  message:/ {sub(/^  message: /,""); print; exit}' "$ev/dus.yaml" | cut -c1-200)"
      elif [ "$final" = Idle ] && [ "$cur" = "$target" ] && [ "$loaded" = true ] && test_pod; then finish PASS "충돌 없이 설치, 시험 파드 성공"
      else finish FAIL "final=$final cur=$cur cordon=$cordon"; fi ;;
    *)
      # 설치 계열: 판정 기준을 그대로 적용한다(예상이 실패였어도 결과가 맞으면 PASS)
      if [ "$final" = Idle ] && [ "$cur" = "$target" ] && [ "$drv" = "$target" ] && [ "$loaded" = true ] && [ "$cordon" != true ]; then
        # 재부팅 한도 초과 경고는 Failed 로 가는 사이클에서만 나야 한다
        if ev_since "$t0iso" | grep -q RebootLimitExceeded && [[ "$trail" != *Failed* ]]; then
          finish FAIL "재부팅 한도 초과 경고(RebootLimitExceeded)가 났지만 Failed 로 가지 않음$exp_note"; return
        fi
        [[ "$trail" != *Failed* ]] && absent_unprovable RebootLimitExceeded && return
        # Furiosa 모듈에는 버전 정보가 없다 — 적재 모듈 srcversion 이 실행 커널의 설치본과 같아야 새 모듈이 적재된 것이다
        if [ "$vendor" = furiosa ]; then
          local m; m=$(mod_of "$vendor" "$model"); local f=${m//_/-}; [ "$model" = rngd ] && f=$m
          local k; k=$(awk -F= '/^kernel=/ {print $2; exit}' "$ev/worker-evidence.txt")
          local lsrc dsrc
          lsrc=$(awk -v m="$m" '$1=="loaded" && $2==m {sub("srcversion=","",$3); print $3}' "$ev/worker-modules.txt")
          dsrc=$(grep "^modfile=/lib/modules/$k/updates/dkms/$f.ko" "$ev/worker-evidence.txt" | sed -E 's/.*srcversion=([^ ]*).*/\1/' | head -1)
          if [ -z "$lsrc" ] || [ "$lsrc" != "$dsrc" ]; then finish FAIL "적재 모듈 srcversion($lsrc) 이 설치본($dsrc)과 다름 — 옛 모듈 잔류$exp_note"; return; fi
        fi
        if test_pod; then finish PASS "Idle $cur, 시험 파드 성공$exp_note"; else finish FAIL "시험 파드 실패: $(tail -2 "$ev/devtest.log")$exp_note"; fi
      else
        local rb; rb=$(awk '/^  rolledBackVersion:/ {print $2; exit}' "$ev/dus.yaml")
        finish FAIL "final=$final cur=$cur ndr=$drv/$loaded cordon=$cordon${rb:+ 롤백됨(rolledBackVersion=$rb)}$exp_note"
      fi ;;
  esac
}

mapfile -t rows < <(grep -v '^#' "$CASES" | awk -F, '$2=="T2"' | grep -E "^($FILTER),")
echo "사례 ${#rows[@]}건, 결과 $OUT"
# 같은 클러스터 사례는 차례로, 클러스터끼리는 동시에
declare -A byc
for r in "${rows[@]}"; do m=$(cut -d, -f4 <<<"$r"); byc[$m]+="$r"$'\n'; done
for m in "${!byc[@]}"; do
  ( while IFS= read -r r <&3; do
      [ -n "$r" ] || continue
      id=${r%%,*}; grep -q "^$id," "$OUT/summary.csv" && continue
      run_case "$r" < /dev/null
    done 3<<<"${byc[$m]}" ) &
done
wait
echo "완료: $(tail -n +2 "$OUT/summary.csv" | wc -l)건"
