#!/usr/bin/env python3
# ============================================================
# driver-version-availability.py: 차트의 드라이버 기본 버전·verifiedVersions 를 공개 저장소에서 받을 수 있는지 표로 낸다
# 상세: Ubuntu 아카이브(snapshot)·graphics-drivers PPA·CUDA 저장소, Furiosa GAR, Tenstorrent ppa·태그·설치기 이미지를 읽는다.
#       NVIDIA 는 전환 패키지와 지금 설치기(Ubuntu·PPA 의 nvidia-driver-<계열> 고정)로 설치되는지를 함께 판정한다.
#       사용: python3 hack/driver-version-availability.py [values.yaml] [--all]. 받을 수 없는 버전이 있으면 종료 1.
# 생성일: 2026-11-29
# ============================================================
import gzip, json, os, re, sys, urllib.request

SNAPSHOT = os.environ.get("SNAPSHOT", "20261128T000000Z")
UBUNTU = os.environ.get("UBUNTU_ARCHIVE", f"http://snapshot.ubuntu.com/ubuntu/{SNAPSHOT}")
PPA = "https://ppa.launchpadcontent.net/graphics-drivers/ppa/ubuntu"
CUDA = "https://developer.download.nvidia.com/compute/cuda/repos/ubuntu2204/x86_64"
GAR = "https://asia-northeast3-apt.pkg.dev/projects/furiosa-ai"
TTPPA = "https://ppa.tenstorrent.com/ubuntu"
TT_IMAGE = os.environ.get("TT_IMAGE", "openkcloud/tenstorrent-driver-ds")


def fetch(url, timeout=120):
    req = urllib.request.Request(url, headers={"User-Agent": "kcloud-driver-version-availability"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        data = r.read()
    return gzip.decompress(data) if url.endswith(".gz") else data


def packages(url):
    """apt Packages 색인 → [{Package, Version, Depends, Description}]"""
    out, cur = [], {}
    for line in fetch(url).decode("utf-8", "replace").splitlines():
        if not line.strip():
            if cur:
                out.append(cur)
            cur = {}
        elif line[0] not in " \t" and ":" in line:
            k, v = line.split(":", 1)
            cur[k] = v.strip()
    if cur:
        out.append(cur)
    return out


def upstream(debver):
    """Debian 버전에서 epoch 와 revision 을 뗀 upstream 부분"""
    v = debver.split(":", 1)[-1]
    return v.rsplit("-", 1)[0] if "-" in v else v


def debkey(v):
    """Debian 버전 비교 근사: 숫자는 숫자로, 나머지는 문자로 나눠 비교한다"""
    return [(0, int(t)) if t.isdigit() else (1, t) for t in re.findall(r"\d+|[A-Za-z]+", v.split(":", 1)[-1])]


def index(urls):
    idx = {}
    for u in urls:
        try:
            for p in packages(u):
                idx.setdefault(p["Package"], []).append(p)
        except Exception as e:  # 저장소 하나가 실패해도 나머지 판정은 낸다
            print(f"경고: {u} 읽기 실패: {e}", file=sys.stderr)
    return idx


def nvidia(versions, show_all):
    ub = index([f"{UBUNTU}/dists/{s}/restricted/binary-amd64/Packages.gz" for s in ("jammy", "jammy-updates", "jammy-security")])
    ppa = index([f"{PPA}/dists/jammy/main/binary-amd64/Packages.gz"])
    cuda = index([f"{CUDA}/Packages.gz"])

    def find(idx, pkg, want):
        return [p for p in idx.get(pkg, []) if upstream(p["Version"]) == want]

    def transitional(p):
        m = re.search(r"\bnvidia-driver-(\d+)\b", p.get("Depends", ""))
        return m.group(1) if m and m.group(1) != p["Package"].split("-")[2] else ""

    rows = []
    cuda_all = sorted({upstream(p["Version"]) for k, ps in cuda.items() if re.fullmatch(r"nvidia-driver(-\d+)?(-open)?", k) or k == "cuda-drivers" for p in ps},
                      key=lambda s: [int(x) for x in re.findall(r"\d+", s)])
    want_list = list(dict.fromkeys(versions + (cuda_all if show_all else [])))
    for want in want_list:
        major = want.split(".")[0]
        src, note, now = [], [], "불가"
        for name, idx in (("ubuntu", ub), ("ppa", ppa)):
            drv = find(idx, f"nvidia-driver-{major}", want)
            if not drv:
                op = find(idx, f"nvidia-driver-{major}-open", want)
                if op:
                    src.append(f"{name}(open)")
                    note.append(f"{name} 에는 -open 패키지만 있음")
                continue
            t = transitional(drv[0])
            if t:
                src.append(f"{name}(전환→{t})")
                note.append(f"{name} nvidia-driver-{major} 는 {t} 계열로 넘어가는 전환 패키지")
                if now == "불가":
                    now = f"FAIL({t} 설치)"
                continue
            src.append(name)
            if all(find(idx, f"{p}-{major}", want) for p in ("nvidia-dkms", "nvidia-kernel-source")):
                # 설치기는 세 패키지만 고정한다. 새 노드에서는 나머지 의존이 두 저장소 중 최신 후보로 풀리므로
                # 계열의 최신 후보가 아니면 의존이 깨진다(T1 1차에서 580.126.09 로 확인).
                newest = max((p["Version"] for i in (ub, ppa) for p in i.get(f"nvidia-driver-{major}", [])
                              if not transitional(p)), key=debkey, default="")
                now = f"가능({name})" if upstream(newest) == want else f"FAIL(의존이 {upstream(newest)} 로 풀림)"
        cu = sorted({p["Package"] for k, ps in cuda.items() for p in ps
                     if re.fullmatch(r"nvidia-driver(-\d+)?(-open)?|cuda-drivers(-\d+)?", k) and upstream(p["Version"]) == want})
        if cu:
            src.append("cuda(" + ",".join(cu) + ")")
        if not src:
            note.append("어느 저장소에도 없음")
        rows.append(("nvidia", want, ", ".join(src) or "-", now, "; ".join(note)))
    return rows


def furiosa(model, versions, show_all, auth_file=None):
    dist = "warboy-jammy" if model == "warboy" else "jammy"
    pkg = f"furiosa-driver-{model}"
    gar = index([f"{GAR}/dists/{dist}/main/binary-{a}/Packages" for a in ("amd64", "all")])
    have = sorted({p["Version"] for p in gar.get(pkg, [])}, key=lambda s: [int(x) for x in re.findall(r"\d+", s)])
    rows = []
    for want in list(dict.fromkeys(versions + (have if show_all else []))):
        exact = want in have
        loose = [h for h in have if upstream(h) == upstream(want)]
        src = f"gar {dist}" if exact else (f"gar {dist}(표기 {','.join(loose)})" if loose else "-")
        if model == "warboy":
            # 지금 설치기는 archive.furiosa.ai(인증)만 쓴다. 인증 정보가 없으면 그쪽 존재는 판정하지 않는다.
            now = "판정 불가(archive.furiosa.ai 인증 필요)"
        else:
            now = "가능(gar)" if exact else ("FAIL(문자열 불일치)" if loose else "불가")
        note = "" if exact or loose else "공개 GAR 에 없음"
        rows.append((f"furiosa/{model}", want, src, now, note))
    return rows


def ghcr_tags(repo):
    tok = json.loads(fetch(f"https://ghcr.io/token?scope=repository:{repo}:pull"))["token"]
    req = urllib.request.Request(f"https://ghcr.io/v2/{repo}/tags/list?n=1000", headers={"Authorization": f"Bearer {tok}"})
    with urllib.request.urlopen(req, timeout=60) as r:
        return json.loads(r.read()).get("tags") or []


def tenstorrent(versions, show_all):
    ppa = index([f"{TTPPA}/dists/jammy/main/binary-{a}/Packages" for a in ("amd64", "all")])
    debs = {upstream(p["Version"]) for p in ppa.get("tenstorrent-dkms", [])}
    tags, page = set(), 1
    while True:
        batch = json.loads(fetch(f"https://api.github.com/repos/tenstorrent/tt-kmd/tags?per_page=100&page={page}"))
        tags |= {t["name"] for t in batch}
        if len(batch) < 100:
            break
        page += 1
    src_versions = {t[len("ttkmd-"):] for t in tags if t.startswith("ttkmd-")}
    try:
        images = ghcr_tags(TT_IMAGE)
    except Exception as e:
        print(f"경고: ghcr {TT_IMAGE} 태그 조회 실패: {e}", file=sys.stderr)
        images = []
    rows = []
    allv = sorted(src_versions, key=lambda s: [int(x) for x in re.findall(r"\d+", s)])
    for want in list(dict.fromkeys(versions + (allv if show_all else []))):
        src = []
        if want in src_versions:
            src.append("github")
        if want in debs:
            src.append("ppa")
        img = sorted(t for t in images if t.startswith(want + "-"))
        now = f"가능(이미지 {','.join(img)})" if img else "불가(설치기 이미지 없음)"
        rows.append(("tenstorrent", want, ", ".join(src) or "-", now, "" if src else "소스 태그 없음"))
    return rows


def main():
    args = [a for a in sys.argv[1:] if not a.startswith("--")]
    show_all = "--all" in sys.argv
    import yaml  # PyYAML: hack 의 다른 검사와 같은 의존
    values = yaml.safe_load(open(args[0] if args else "deploy/helm/values.yaml"))
    rows, bad = [], []
    for key, p in (values.get("driverInstallPolicies") or {}).items():
        if not isinstance(p, dict) or not p.get("enabled") or (p.get("driver") or {}).get("trackOnly"):
            continue
        d = p.get("driver") or {}
        default, verified = d.get("version") or "", p.get("verifiedVersions") or []
        vs = list(dict.fromkeys([default] + verified)) if default else verified
        vendor, model = p.get("vendor"), p.get("model")
        if vendor == "nvidia":
            got = nvidia(vs, show_all)
        elif vendor == "furiosa":
            got = furiosa(model, vs, show_all)
        elif vendor == "tenstorrent":
            got = tenstorrent(vs, show_all)
        else:
            continue
        for r in got:
            tag = ("기본" if r[1] == default else "") + ("·검증" if r[1] in verified else "")
            rows.append((r[0], r[1], tag.strip("·") or "-", r[2], r[3], r[4]))
            if r[1] == default and not r[3].startswith(("가능", "판정 불가")):
                bad.append(f"{r[0]} 기본 버전 {r[1]}: {r[3]}")
            if r[1] in verified and r[2] == "-":
                bad.append(f"{r[0]} 검증 버전 {r[1]}: 공개 저장소에 없음")
    print("| 벤더 | 버전 | 차트 | 받을 수 있는 곳 | 지금 설치기 | 비고 |")
    print("|---|---|---|---|---|---|")
    for r in rows:
        print("| " + " | ".join(r) + " |")
    for b in bad:
        print("FAIL: " + b, file=sys.stderr)
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
