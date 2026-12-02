#!/usr/bin/env bash
# ============================================================
# build-tt-images.sh: 시험용 Tenstorrent 설치기 이미지를 tt-kmd 버전마다 빌드해 비공개 캐시 프로젝트에 올린다
# 상세: 설치기 이미지는 tt-kmd 소스를 빌드 때 굽는다(imageVersionBaked). 발행 이미지는 2.8.0·2.11.0 뿐이라
#       T1 은 TT_KMD_GIT_TAG 빌드 인자로 버전마다 이미지를 만든다. 태그: <버전>-t1-<images 저장소 커밋>.
#       Harbor 로그인은 robot 계정 전용 DOCKER_CONFIG 를 쓴다(기본 docker 설정의 계정을 바꾸지 않음). TAG_KIND 로 t1 을 바꾼다.
#       사용: ./build-tt-images.sh 2.2.0 2.3.0 ...
# 생성일: 2026-11-29
# ============================================================
set -uo pipefail
SRC="${SRC:-$(cd "$(dirname "${BASH_SOURCE[0]}")/../../../../images/kcloud-operator-images" && pwd)}"
# shellcheck source=/dev/null
[ -z "${SITE_ENV:-}" ] || source "$SITE_ENV"
REPO="${TT_REPO:?Tenstorrent 시험 이미지 저장소(TT_REPO)를 지정하십시오}"
DOCKER_CONFIG_DIR="${DOCKER_CONFIG_DIR:-/root/.docker-kcloud-test}"
rev=$(git -C "$SRC" rev-parse --short HEAD); kind="${TAG_KIND:-t1}"
rc=0
for v in "$@"; do
  tag="$REPO:$v-$kind-$rev"
  if sudo DOCKER_CONFIG="$DOCKER_CONFIG_DIR" docker manifest inspect --insecure "$tag" >/dev/null 2>&1; then echo "$v: exists $tag"; continue; fi
  if sudo docker build -q --build-arg TT_KMD_VERSION="$v" --build-arg TT_KMD_GIT_TAG="ttkmd-$v" \
       -t "$tag" "$SRC/driver-installer/tenstorrent" >/dev/null 2>"/tmp/tt-build-$v.err" \
     && sudo DOCKER_CONFIG="$DOCKER_CONFIG_DIR" docker push -q "$tag" >/dev/null; then
    echo "$v: pushed $tag"
  else
    echo "$v: FAILED ($(tail -3 "/tmp/tt-build-$v.err" | tr '\n' ' '))"; rc=1
  fi
done
exit $rc
