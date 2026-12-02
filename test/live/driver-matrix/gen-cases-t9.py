#!/usr/bin/env python3
# ============================================================
# gen-cases-t9.py: 시험 9(다른 OS 릴리스의 저장소를 쓰는 설치기 시험용 선택 항목) 사례 표 생성
# 상세: 저장소에 패키지가 없어 실패했던 사례를 repo 칸 "저장소@릴리스" 형식으로 다시 만든다.
#       사용: gen-cases-t9.py <NVIDIA 설치기 태그> <Furiosa 설치기 태그> > cases-t1-t9.csv
# 생성일: 2026-11-30 | 수정일: 2026-11-30
# ============================================================
import glob, json, os, sys

HERE = os.path.dirname(os.path.abspath(__file__))
LOOKUP = os.path.join(HERE, '..', 'results', '20261130-repo-lookup', 'reclass.json')
OLD5 = {'2024.1.0-3', '2024.1.1-3', '2024.2.0-3', '2024.2.1-3', '2025.1.0-3'}
OLD8 = OLD5 | {'2025.2.0-3', '2025.3.0-3', '2025.3.1-3'}


def furiosa_rows():
    """지난 사례 표의 Furiosa 행을 (model, to, kernel, os) 로 중복 없이 모은다."""
    seen = set()
    for f in sorted(glob.glob(os.path.join(HERE, 'cases-t1-r*.csv'))):
        for line in open(f, encoding='utf-8', errors='replace'):
            p = line.strip().split(',')
            if len(p) >= 15 and p[1] == 'T1' and p[2] == 'furiosa':
                seen.add((p[3], p[5], p[9], p[10]))
    return sorted(seen)


def cases(nv_tag, fu_tag):
    nv = json.load(open(LOOKUP))['nvidia']
    fu = furiosa_rows()
    out = []

    def add(prefix, vendor, model, to, repo, flavor, tag, kernel, osr):
        n = sum(1 for r in out if r[0].startswith(prefix)) + 1
        out.append((f'{prefix}-{n:03d}', 'T1', vendor, model, '-', to, repo, flavor, tag, kernel, osr, '-', 'install', '-', 'PASS'))

    is535 = lambda x: x['to'].startswith('535.')
    # 1차: 같은 커널에서 24.04 로는 통과한 26.04 사례
    for x in nv:
        if x['os'] == 'resolute' and x['peer'] == 'pass' and not x['same'] and not is535(x):
            add('t9-nva', 'nvidia', '-', x['to'], 'cuda@ubuntu2404', x['fl'], nv_tag, x['k'], 'resolute')
    for m, to, k, o in fu:
        if m == 'rngd' and o == 'resolute' and to == '2026.2.0':
            add('t9-rga', 'furiosa', 'rngd', to, 'gar@noble', '-', fu_tag, k, o)
    # 2차: 빌드 근거가 없는 사례
    for m, to, k, o in fu:
        if m == 'rngd' and o == 'noble' and to in OLD5:
            add('t9-rgb', 'furiosa', 'rngd', to, 'gar@jammy', '-', fu_tag, k, o)
        if m == 'rngd' and o == 'resolute' and to in OLD8:
            add('t9-rgc', 'furiosa', 'rngd', to, 'gar@jammy', '-', fu_tag, k, o)
        if m == 'warboy' and o in ('noble', 'resolute'):
            add('t9-wb', 'furiosa', 'warboy', to, 'gar@jammy', '-', fu_tag, k, o)
    for x in nv:
        if is535(x) and x['fl'] == 'proprietary' and x['os'] != 'jammy':
            add('t9-nvp', 'nvidia', '-', x['to'], 'cuda@ubuntu2204', 'proprietary', nv_tag, x['k'], x['os'])
        if is535(x) and x['fl'] == 'open':
            add('t9-nvo', 'nvidia', '-', x['to'], 'cuda' if x['os'] == 'jammy' else 'cuda@ubuntu2204', 'open', nv_tag, x['k'], x['os'])
    return out


if __name__ == '__main__':
    rows = cases(sys.argv[1], sys.argv[2])
    print('# ============================================================')
    print('# cases-t1-t9.csv: 시험 9 사례 표(다른 OS 릴리스의 저장소를 쓰는 시험용 선택 항목, 설치기 단독 시험)')
    print('# 상세: gen-cases-t9.py 가 만든다. repo 칸의 "@릴리스" 는 run-t1.sh 가 설치기 env 로 넘긴다.')
    print('# 생성일: 2026-11-30 | 수정일: 2026-11-30')
    print('# ============================================================')
    for r in rows:
        print(','.join(r))
