#!/usr/bin/env python3
# ============================================================
# gen-cases-t1-r2.py: T1 2차(수정판 설치기) 사례 표를 버전 × 커널 × 모듈 계열 조합으로 만든다
# 상세: 버전 목록은 1차 사례 표에서 읽고, 커널 조합은 시험 계획의 2차 행렬을 따른다. 설치기 태그는 인자로 받는다.
#       사용: python3 gen-cases-t1-r2.py <nvidia 태그> <furiosa 태그> <tenstorrent 태그 접미사> > cases-t1-r2.csv
# 생성일: 2026-11-29
# ============================================================
import csv, sys

nv_tag, fu_tag, tt_suffix = sys.argv[1:4]
r1 = [r for r in csv.DictReader(l for l in open("cases-t1-r1.csv") if not l.startswith("#"))]
ver = lambda v: [r["to"] for r in r1 if r["vendor"] + "/" + r["model"] == v and r["from"] == "-"]
nv, wb, rg, tt = ver("nvidia/-"), ver("furiosa/warboy"), ver("furiosa/rngd"), ver("tenstorrent/blackhole")
J = lambda k: (k, "jammy")
rows = []
def add(prefix, vendor, model, to, repo, flavor, inst, kernel, os_, expect="PASS"):
    rows.append([f"{prefix}-{len([r for r in rows if r[0].startswith(prefix)]) + 1:03d}", "T1", vendor, model, "-", to,
                 repo, flavor, inst, kernel, os_, "-", "install", "-", expect])
base_k = ["5.15.0-179-generic", "5.15.0-204-generic", "6.8.0-106-generic", "6.8.0-149-generic"]
rep_k = ["5.15.0-171-generic", "5.15.0-198-generic", "6.8.0-138-generic"]
for v in nv:
    major = int(v.split(".")[0])
    flavors = ["open"] if major >= 615 else ["proprietary", "open"]
    for f in flavors:
        for k in base_k + (rep_k if v in ("535.309.01", "580.178.04", "595.112.13") else []):
            add("nv-r2", "nvidia", "-", v, "cuda", f, nv_tag, k, "jammy")
for v in wb:
    for k in base_k:
        add("wb-r2", "furiosa", "warboy", v, "gar", "-", fu_tag, k, "jammy")
for v in rg:
    for k in ["6.8.0-106-generic", "6.8.0-138-generic", "6.8.0-149-generic", "5.15.0-204-generic"]:
        add("rg-r2", "furiosa", "rngd", v, "gar", "-", fu_tag, k, "jammy")
for v in tt:
    for k in ["5.15.0-179-generic", "5.15.0-198-generic", "5.15.0-204-generic", "6.8.0-106-generic", "6.8.0-149-generic"]:
        add("tt-r2", "tenstorrent", "blackhole", v, "image", "-", f"{v}-{tt_suffix}", k, "jammy")
# 24.04 일부: GA 6.8 과 HWE(6.17, 7.0)
for k in ["6.8.0-151-generic", "6.17.0-42-generic", "7.0.0-44-generic"]:
    for v, f in (("580.178.04", "proprietary"), ("595.112.13", "open"), ("620.70.10", "open")):
        add("nv-r2n", "nvidia", "-", v, "cuda", f, nv_tag, k, "noble")
    add("rg-r2n", "furiosa", "rngd", "2026.4.1", "gar", "-", fu_tag, k, "noble")
    add("tt-r2n", "tenstorrent", "blackhole", "2.12.0", "image", "-", f"2.12.0-{tt_suffix}", k, "noble")
w = csv.writer(sys.stdout, lineterminator="\n")
print("# cases-t1-r2.csv: T1 2차(수정판 설치기, 버전 × 커널 × 모듈 계열) 사례 표 | 생성일: 2026-11-29")
w.writerow(["id", "tier", "vendor", "model", "from", "to", "repo", "flavor", "installer", "kernel", "os", "k8s", "op", "expect_now", "expect_fixed"])
w.writerows(rows)
print(f"# {len(rows)}건", file=sys.stderr)
