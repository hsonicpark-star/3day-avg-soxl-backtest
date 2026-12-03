"""🧪 TQ 5T 최적화 포함 조합 평가 — 학습 구간 밖(2011~2014, 2026-09-29~)을 따로 본다.

🧪 는 2015-01-01~2026-09-28 로 최적화 → 그 구간 성과는 '학습 성적'. 2011~2014 는 2차 최적화의 검증 구간,
2026-09-29 이후(10~11월 급락)는 최적화 뒤 처음 본 실전 구간.
모든 프리셋을 2011-01-03 부터 $50,000 로 돌림 (TQQQ 2010-02 상장). 균등 비중 · 연 1회 리밸런싱 · 수수료 0.
"""
import os, sys, itertools
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.argv = [sys.argv[0]]
import pandas as pd
import importlib.util

spec = importlib.util.spec_from_file_location("tc", os.path.join(os.path.dirname(os.path.abspath(__file__)), "t16_combo.py"))
src = open(spec.origin, encoding="utf-8").read()
src = src.split("# ══ A. 16분할 + 2T-as")[0]            # 공용 함수·데이터만 사용
ns = {"__file__": spec.origin}
exec(compile(src, spec.origin, "exec"), ns)
eq_of, combo, stats, aug, END = ns["eq_of"], ns["combo"], ns["stats"], ns["aug"], ns["END"]
PRE = ns["PRE"]

S0 = "2011-01-03"
E = {k: eq_of(k, S0, 50000.0) for k in PRE}
P = {"11~14(검증)": ("2011-01-03", "2014-12-31"), "15~18": ("2015-01-02", "2018-12-31"),
     "19~22": ("2019-01-02", "2022-12-30"), "23~": ("2023-01-03", END)}
IS = ("2015-01-02", "2026-09-28")


def oos2(v):
    w = v[v.index >= "2026-09-29"]
    base = v[v.index < "2026-09-29"].iloc[-1]
    ww = pd.concat([pd.Series([base]), w.reset_index(drop=True)])
    return w.iloc[-1] / base - 1, (ww / ww.cummax() - 1).min()


def line(nm, v):
    m = stats(v); r2, d2 = oos2(v)
    per = [stats(v, s, e)["Calmar"] for s, e in P.values()]
    return (nm, m, per, r2, d2)


def show(title, rows):
    print(title)
    print("  " + " " * 24 + "  CAGR    MDD   Calmar | " + " · ".join(P) + " | 9/29~ 수익·MDD")
    for nm, m, per, r2, d2 in rows:
        print(f"  {nm:24} {m['CAGR']*100:5.0f}% {m['MDD']*100:6.1f}%  {m['Calmar']:5.2f} | "
              + " · ".join(f"{x:5.2f}" for x in per) + f" | {r2*100:+5.1f}% {d2*100:5.1f}%")


print(f"▶ 단독 · $50,000 · {S0} ~ {END}")
show("", [line(k, v) for k, v in E.items()])
print("▶ TQ5T vs 🧪 — 학습 구간 / 검증 구간")
for k in ("TQ5T", "TQ🧪"):
    a = stats(E[k], *IS); b = stats(E[k], *P["11~14(검증)"]); r2, d2 = oos2(E[k])
    print(f"  {k:5} 학습 15~26/09 Calmar {a['Calmar']:.2f} (CAGR {a['CAGR']*100:.0f}% · MDD {a['MDD']*100:.1f}%) | "
          f"검증 11~14 Calmar {b['Calmar']:.2f} (CAGR {b['CAGR']*100:.0f}% · MDD {b['MDD']*100:.1f}%) | 9/29~ {r2*100:+.1f}% · MDD {d2*100:.1f}%")

rows = []
names = list(E)
for n in (2, 3):
    for c in itertools.combinations(names, n):
        if "TQ5T" in c and "TQ🧪" in c:
            continue
        rows.append(line("+".join(c), combo({k: E[k] for k in c}, {k: 1 / n for k in c})))
rows += [line(k + " (단독)", v) for k, v in E.items()]
show("\n▶ Calmar 상위 15 (2011~현재)", sorted(rows, key=lambda r: -r[1]["Calmar"])[:15])
show("\n▶ 구간 최저 Calmar 상위 15 (2011~14 검증 구간 포함 4구간)", sorted(rows, key=lambda r: -min(r[2]))[:15])
show("\n▶ 검증 구간(2011~14) Calmar 상위 10", sorted(rows, key=lambda r: -r[2][0])[:10])
print("\n▶ 같은 조합에서 TQ5T ↔ 🧪 교체 효과")
for base in ("2T-as", "4일+2T-as", "4일+TQ9T", "2T-as+16분할", "4일", "TQ9T+2T-as"):
    parts = base.split("+")
    for tq in ("TQ5T", "TQ🧪"):
        c = parts + [tq]
        show("", [line("+".join(c), combo({k: E[k] for k in c}, {k: 1 / len(c) for k in c}))]) if False else None
    out = []
    for tq in ("TQ5T", "TQ🧪"):
        c = parts + [tq]
        out.append(line("+".join(c), combo({k: E[k] for k in c}, {k: 1 / len(c) for k in c})))
    show("", out)
