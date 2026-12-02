#!/usr/bin/env bash
# ============================================================
# run-t1.sh: 장치 없는 VM 에서 설치기 컨테이너를 install Job 과 같은 환경 변수·마운트로 실행하고 사례별로 판정한다(T1)
# 상세: 사례 표(cases-*.csv)의 tier=T1 행마다 기준 이미지 overlay 로 VM 을 만들고, 설치 → 재부팅 유지 →
#       커널 갱신 뒤 재빌드를 확인한 뒤 VM 을 지운다. 판정은 종료 코드가 아니라 벤더별 디스크 쪽 설치 증거로 한다.
#       결과: $OUT/summary.csv, $OUT/evidence/<id>/. 사용: ./run-t1.sh cases-t1-r1.csv ['id 정규식']. 환경 변수: PARALLEL,
#       OUT, VCPU, MEM_MB, INSTALL_TIMEOUT, NVIDIA_REPO·FURIOSA_REPO(시험 이미지 저장소), FLAVOR_ENV=1(flavor 칸 전달)
# 생성일: 2026-11-29 | 수정일: 2026-11-30
# ============================================================
set -uo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"
source ./lib.sh

CASES="${1:?사례 표 경로}"; FILTER="${2:-[^,]+}"
OUT="${OUT:-/home/kcloud/archive/driver-matrix/results/$(date +%Y%m%d)-t1}"
PARALLEL="${PARALLEL:-8}"; VCPU="${VCPU:-8}"; MEM_MB="${MEM_MB:-16384}"
INSTALL_TIMEOUT="${INSTALL_TIMEOUT:-3600}"
TT_REPO="${TT_REPO:?Tenstorrent 시험 이미지 저장소(TT_REPO)를 지정하십시오}"
PULL_USER="${PULL_USER:?비공개 캐시 프로젝트 pull 계정(PULL_USER)을 지정하십시오}"
FURIOSA_SECRETS="${FURIOSA_SECRETS:-$HOME/.config/kcloud-test-cache/furiosa-secrets}"
PULLER="${PULLER:-$HOME/.config/kcloud-test-cache/robot-puller.json}"
mkdir -p "$OUT/evidence"
[ -s "$OUT/summary.csv" ] || echo "id,vendor,model,to,kernel,op,expect_now,verdict,stage,installer_exit,t_boot,t_install,t_reboot,t_kupd,note" > "$OUT/summary.csv"

# 커널 갱신 시험에 쓰는 다음 커널(같은 계열에서 더 높은 커널). 없으면 커널 갱신 단계를 건너뛴다.
next_kernel() {
  case "$1" in
    5.15.0-171-generic) echo 5.15.0-179-generic ;;
    5.15.0-179-generic|5.15.0-198-generic) echo 5.15.0-204-generic ;;
    6.8.0-106-generic|6.8.0-138-generic) echo 6.8.0-149-generic ;;
    *) echo "" ;;
  esac
}

upstream() { local v=${1#*:}; [[ "$v" == *-* ]] && v=${v%-*}; echo "$v"; }

# judge 증거파일 vendor model to kernel → "ok" 또는 실패 사유 한 단어
judge() {
  local f=$1 vendor=$2 model=$3 to=$4 k=$5
  case "$vendor" in
    nvidia)
      local major=${to%%.*} pv
      # CUDA 저장소 590 이상은 계열 번호 없는 이름(nvidia-driver, nvidia-driver-open)
      pv=$(awk -v p="nvidia-driver-$major" '$1=="pkg="p || $1 ~ "^pkg="p"-(open|server|server-open)$" || $1 ~ "^pkg=nvidia-driver(-open)?$" {print $2; exit}' "$f")
      if [ -z "$pv" ]; then
        grep -Eq "^pkg=nvidia-driver-[0-9]+" "$f" && { echo version; return; }
        echo nopkg; return
      fi
      [ "$(upstream "$pv")" = "$to" ] || { echo version; return; }
      if ! grep -q "^dkms=nvidia/$to, $k, x86_64: installed" "$f"; then
        # 전환 패키지가 상위 계열을 끌어오면 다른 버전의 모듈이 설치된다
        grep -q "^dkms=nvidia/.*, $k, x86_64: installed" "$f" && echo version || echo dkms
        return
      fi
      grep -Eq "^modfile=/lib/modules/$k/updates/dkms/nvidia\.ko(\.zst)? version=$to " "$f" || { echo modfile; return; } ;;
    furiosa)
      local pkg="furiosa-driver-$model" pv
      pv=$(awk -v p="pkg=$pkg" '$1==p {print $2; exit}' "$f")
      [ -n "$pv" ] || { echo nopkg; return; }
      [ "$pv" = "$to" ] || { echo version; return; }
      grep -Eq "^dkms=$pkg/($to|$(upstream "$to")), $k, x86_64: installed" "$f" || { echo dkms; return; }
      grep -q "^modfile=/lib/modules/$k/updates/dkms/" "$f" || { echo modfile; return; } ;;
    tenstorrent)
      grep -q "^dkms=tenstorrent/$to, $k, x86_64: installed" "$f" || { grep -q "^dkms=tenstorrent/" "$f" && echo version || echo dkms; return; }
      grep -Eq "^modfile=/lib/modules/$k/updates/dkms/tenstorrent\.ko(\.zst)? version=$to " "$f" || { echo modfile; return; } ;;
  esac
  echo ok
}

# 설치 실패의 단계를 설치기 로그·dkms 상태로 좁힌다
fail_stage() {
  local log=$1 ev=$2 why=$3
  if grep -q "host 저장소에 없다" "$log"; then echo pin
  elif grep -Eq "(dkms|make|gcc): command not found" "$log"; then echo host-tool
  elif grep -Eqi "Bad return status for module build|Error! Bad return status|dkms.*build.*fail|make.*Error [0-9]|DKMS 빌드 실패" "$log" || grep -Eq "^dkms=.*: (added|built)$" "$ev"; then echo build
  elif [ "$why" = version ]; then echo version
  elif grep -Eqi "Unable to locate package|has no installation candidate|Version '.*' for '.*' was not found|E: Unable to correct problems|held broken packages|unmet dependencies" "$log"; then echo apt
  elif grep -Eqi "401|Unauthorized|NO_PUBKEY|Release file .* is not valid|Failed to fetch" "$log"; then echo repo
  else echo "$why"; fi
}

run_case() {
  local id vendor model from to repo flavor installer kernel os k8s op expect_now expect_fixed
  IFS=, read -r id _ vendor model from to repo flavor installer kernel os k8s op expect_now expect_fixed <<<"$1"
  # repo 칸의 "@릴리스" 는 설치기의 시험용 선택 항목(다른 OS 릴리스의 저장소)으로 넘긴다 — 예) cuda@ubuntu2404, gar@jammy
  local rel=""
  case "$repo" in *@*) rel=${repo#*@}; repo=${repo%@*} ;; esac
  local name="t1-$id" ev="$OUT/evidence/$id" ip="" rc="" verdict="" stage="" note=""
  local tb=0 ti=0 tr=0 tk=0 t
  mkdir -p "$ev"; : > "$ev/run.log"
  log() { printf '%s %s\n' "$(date -u +%FT%TZ)" "$*" >> "$ev/run.log"; }
  finish() {
    verdict=$1 stage=$2 note=$3
    echo "$id,$vendor,$model,$to,$kernel,$op,$expect_now,$verdict,$stage,$rc,$tb,$ti,$tr,$tk,\"$note\"" >> "$OUT/summary.csv"
    log "verdict=$verdict stage=$stage note=$note"
    host "sudo cp '$IMGDIR/run/$name-console.log' /tmp/$name-console.log 2>/dev/null; sudo chmod 644 /tmp/$name-console.log 2>/dev/null; true"
    scp -q -o BatchMode=yes "$VMHOST:/tmp/$name-console.log" "$ev/console.log" 2>/dev/null; host "sudo rm -f /tmp/$name-console.log '$IMGDIR/run/$name-console.log'"
    [ "${KEEP_VM:-0}" = 1 ] || vm_destroy "$name"
  }
  local base="$IMGDIR/base/$os-$kernel.qcow2"
  host "test -e '$base'" || { finish BLOCKED base "기준 이미지 없음"; return; }
  t=$SECONDS
  vm_create "$name" "$base" "$VCPU" "$MEM_MB" 40 >> "$ev/run.log" 2>&1 || { finish BLOCKED vm "vm_create 실패"; return; }
  ip=$(vm_wait_ssh "$name" 900) || { finish BLOCKED boot "ssh 대기 시한"; return; }
  tb=$((SECONDS - t)); log "boot ok ip=$ip ${tb}s"

  # 시작 상태: 설치 동작인데 대상 벤더 드라이버가 이미 있으면 BLOCKED
  vm "$ip" "sudo bash -s -- $vendor $model" < evidence.sh > "$ev/start.txt" 2>/dev/null
  if [ "$op" = install ] && grep -Eq "^(pkg=(nvidia-driver|furiosa-driver|tenstorrent)|dkms=)" "$ev/start.txt"; then
    finish BLOCKED start "시작 상태에 드라이버가 있음"; return
  fi

  # 시작 상태 from=dkms: 다른 벤더 설치기나 관리자가 dkms·빌드 도구를 이미 설치한 노드
  if [ "$from" = dkms ]; then
    vm "$ip" "sudo DEBIAN_FRONTEND=noninteractive apt-get install -y dkms build-essential" > "$ev/prep-dkms.log" 2>&1 \
      || { finish BLOCKED prep "dkms 사전 설치 실패"; return; }
  fi

  # 벤더별 준비: 설치기 이미지, Warboy 저장소 인증 파일
  local image extra_env="" extra_vol="" pull=""
  # 설치기 옵션: repo 칸은 저장소 선택, flavor 칸은 NVIDIA 모듈 계열(수정판 설치기에서만 쓰임)
  case "$vendor/$repo" in
    nvidia/cuda) extra_env="-e NVIDIA_APT_REPO=cuda -e NVIDIA_ADD_PPA=false${rel:+ -e NVIDIA_CUDA_REPO_RELEASE=$rel}" ;;
    furiosa/gar) [ "$model" = warboy ] && extra_env="-e FURIOSA_APT_REPO=gar" ;;
  esac
  [ "$vendor" = furiosa ] && [ -n "$rel" ] && extra_env="$extra_env -e FURIOSA_APT_CODENAME=$rel"
  [ "$vendor" = nvidia ] && [ -n "$flavor" ] && [ "$flavor" != - ] && [ "${FLAVOR_ENV:-0}" = 1 ] && extra_env="$extra_env -e NVIDIA_MODULE_FLAVOR=$flavor"
  case "$vendor" in
    nvidia) image="ghcr.io/openkcloud/nvidia-driver-ds:$installer"; [ -n "${NVIDIA_REPO:-}" ] && { image="$NVIDIA_REPO:$installer"; pull=1; } ;;
    furiosa) image="ghcr.io/openkcloud/furiosa-driver-ds:$installer"; [ -n "${FURIOSA_REPO:-}" ] && { image="$FURIOSA_REPO:$installer"; pull=1; }
      extra_env="$extra_env -e FURIOSA_MODEL=$model"
      if [ "$model" = warboy ] && [ "$repo" = archive ]; then
        vm "$ip" 'mkdir -p /tmp/kcloud-secrets' && scp -q "${SSHO[@]}" -i "$SSH_KEY" -o ProxyJump="$VMHOST" "$FURIOSA_SECRETS"/furiosa.conf "$FURIOSA_SECRETS"/furiosa.list "ubuntu@$ip:/tmp/kcloud-secrets/" \
          && vm "$ip" 'sudo mv /tmp/kcloud-secrets /root/kcloud-secrets && sudo chmod 700 /root/kcloud-secrets' || { finish BLOCKED prep "인증 파일 복사 실패"; return; }
        extra_vol="-v /root/kcloud-secrets:/secrets:ro"
      fi ;;
    tenstorrent) image="$TT_REPO:$installer"; pull=1 ;;
  esac
  if [ -n "$pull" ]; then
    python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["secret"])' "$PULLER" \
      | vm "$ip" "sudo docker login -u '${PULL_USER}' --password-stdin $REG >/dev/null 2>&1 && sudo docker pull -q $image >/dev/null" \
      || { finish BLOCKED prep "설치기 이미지 받기 실패 $image"; return; }
  fi
  vm "$ip" "sudo docker image inspect $image >/dev/null 2>&1" || { finish BLOCKED prep "설치기 이미지 없음 $image"; return; }

  # 설치기 실행: driverjob/job.go 의 env·hostPath 마운트와 같게 둔다(차트 기본 정책 값)
  t=$SECONDS
  vm "$ip" "sudo timeout $INSTALL_TIMEOUT docker run --rm --name kcloud-install --privileged --pid=host --net=host \
      -v /lib/modules:/lib/modules -v /usr/src:/usr/src -v /etc:/etc \
      -v /var/lib/kcloud-operator:/var/lib/kcloud-operator \
      -v /var/lib/kubelet/device-plugins:/var/lib/kubelet/device-plugins $extra_vol \
      -e RUN_MODE=job -e VENDOR=$vendor -e DRIVER_VERSION=$to -e REBOOT_STRATEGY=IfNeeded \
      -e ALLOW_DOWNGRADE=false -e VERSION_SOURCE=Policy -e SKIP_ON_PASSTHROUGH=true $extra_env $image" > "$ev/installer.log" 2>&1
  rc=$?; ti=$((SECONDS - t)); log "installer exit=$rc ${ti}s"
  vm "$ip" "sudo bash -s -- $vendor $model" < evidence.sh > "$ev/after-install.txt" 2>/dev/null
  vm "$ip" 'sudo tail -n 400 /var/log/apt/history.log; for f in /var/lib/dkms/*/*/build/make.log; do [ -e "$f" ] && { echo "== $f"; sudo tail -n 60 "$f"; }; done' > "$ev/apt-dkms.txt" 2>/dev/null
  local why; why=$(judge "$ev/after-install.txt" "$vendor" "$model" "$to" "$kernel")
  if [ "$why" != ok ]; then
    stage=$(fail_stage "$ev/installer.log" "$ev/after-install.txt" "$why")
    finish FAIL "$stage" "$(grep -E '\[(ERR|ERROR)\]|ERROR|Error|E: |command not found' "$ev/installer.log" | tail -2 | tr '",\n' "'  " | cut -c1-240)"; return
  fi

  # 재부팅 뒤 유지
  t=$SECONDS
  vm_reboot "$name" "$ip" 600 || { finish FAIL reboot "재부팅 뒤 ssh 없음"; return; }
  ip=$VM_IP; log "reboot ok ip=$ip"
  tr=$((SECONDS - t))
  vm "$ip" "sudo bash -s -- $vendor $model" < evidence.sh > "$ev/after-reboot.txt" 2>/dev/null
  why=$(judge "$ev/after-reboot.txt" "$vendor" "$model" "$to" "$kernel")
  [ "$why" = ok ] || { finish FAIL reboot "재부팅 뒤 $why"; return; }

  # 커널 갱신 뒤 재빌드: 다음 커널과 헤더를 설치하고 재부팅해 그 커널용 모듈이 생겼는지 본다
  local k2; k2=$(next_kernel "$kernel")
  if [ -z "$k2" ]; then finish PASS - "커널 갱신 단계 없음(같은 계열 최신 커널)"; return; fi
  t=$SECONDS
  vm "$ip" "sudo DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends linux-image-$k2 linux-modules-$k2 linux-headers-$k2" > "$ev/kupd.log" 2>&1 \
    || { finish FAIL kupd-apt "다음 커널 설치 실패"; return; }
  vm_reboot "$name" "$ip" 900 || { finish FAIL kupd-reboot "커널 갱신 재부팅 뒤 ssh 없음"; return; }
  ip=$VM_IP; log "reboot ok ip=$ip"
  tk=$((SECONDS - t))
  vm "$ip" "sudo bash -s -- $vendor $model" < evidence.sh > "$ev/after-kupd.txt" 2>/dev/null
  grep -q "^kernel=$k2$" "$ev/after-kupd.txt" || { finish FAIL kupd-boot "새 커널로 부팅하지 않음"; return; }
  why=$(judge "$ev/after-kupd.txt" "$vendor" "$model" "$to" "$k2")
  [ "$why" = ok ] || { finish FAIL kupd "새 커널 $k2 에서 $why"; return; }
  finish PASS - "재부팅·커널 갱신($k2) 뒤 유지"
}

export -f run_case
mapfile -t rows < <(tail -n +2 "$CASES" | grep -v '^#' | awk -F, '$2=="T1"' | grep -E "^($FILTER)," )
echo "사례 ${#rows[@]}건, 동시 $PARALLEL, 결과 $OUT"
running=0
for r in "${rows[@]}"; do
  id=${r%%,*}
  if grep -q "^$id," "$OUT/summary.csv"; then echo "$id: 이미 결과 있음, 건너뜀"; continue; fi
  run_case "$r" &
  running=$((running + 1))
  if [ "$running" -ge "$PARALLEL" ]; then wait -n; running=$((running - 1)); fi
done
wait
echo "완료: $(tail -n +2 "$OUT/summary.csv" | wc -l)건 기록"
