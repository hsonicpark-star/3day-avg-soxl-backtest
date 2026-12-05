"""2T-as '박자' 분산 검증 + 2026 하반기 시작일별 흐름.

1) 계좌 쪼개기: 2T-as 를 N개 계좌로 나눠 g 거래일 간격으로 시작하면 시작일에 따른 편차가 줄어드나
   - 연초 진입 창 2012~2025 (14개) + 2026-07 창. 창마다 시작일 40개(하루씩), 비교 구간 = 모두 시작한 뒤 2년(또는 최신까지)
   - 편차 = 최종자산 최대÷최소, 꼴찌÷중앙, 최악 MDD
2) 좋은 박자는 계속 좋은가: 앞 6개월 수익 순위와 뒤 12개월 수익 순위의 상관 (창별)
3) 2026 하반기: 시작일별 수익·MDD·현재 보유 상태(박자 그룹)
수수료 0 · $50,000.
"""
import os, sys, warnings, logging
sys.stdout.reconfigure(encoding="utf-8", line_buffering=True)
os.chdir(r"D:\04.backtest\02.종가평균매매"); sys.path.insert(0, os.getcwd())
warnings.filterwarnings("ignore"); logging.disable(logging.CRITICAL)
import numpy as np
import pandas as pd
from manse_engine import preset_to_params, run_backtest, build_mode_frame
from common.pricedb import load_prices_hybrid
from strategies.manse import _MANSE_PRESETS

PR = {t: load_prices_hybrid(t) for t in ("SOXL", "QQQ")}
END = str(min(PR[t].index[-1] for t in PR).date())
DAYS = PR["SOXL"].index
PRE = [x for x in _MANSE_PRESETS if "2T-as" in x["label"]][0]
MFR = build_mode_frame(preset_to_params(PRE, "SOXL", 50000.0), PR)


def run(start, end=END):
    r = run_backtest(PR, preset_to_params(PRE, "SOXL", 50000.0), start=str(pd.Timestamp(start).date()),
                     end=str(pd.Timestamp(end).date()), mode_frame=MFR)
    df = r["df"]
    if "날짜" in df.columns:
        df = df.set_index("날짜")
    return df, r["trades"]


def mdd(v):
    return float((v / v.cummax() - 1).min())


SCHEMES = [(1, 0), (2, 1), (2, 2), (2, 5), (2, 10), (3, 1), (3, 5), (4, 1), (5, 1), (5, 5)]
N, GAP, HOR = 40, 20, 504
windows = [f"{y}-01-02" for y in range(2012, 2026)] + ["2026-07-01"]
agg = {s: [] for s in SCHEMES}
pers = []
print("▶ 1. 계좌 쪼개기 — 창별 최종자산 최대÷최소 (1계좌 → 2계좌·1일 → 3계좌·1일 → 5계좌·1일) · 최악 MDD (1계좌 → 3계좌·1일)")
for w in windows:
    i0 = DAYS.searchsorted(pd.Timestamp(w))
    gap = GAP if w != "2026-07-01" else 5
    iev = i0 + N - 1 + gap
    iend = min(iev + HOR, len(DAYS) - 1)
    ev, we = DAYS[iev], DAYS[iend]
    cur = []
    for k in range(N):
        df, _ = run(DAYS[i0 + k], we)
        v = df["총자산"].astype(float)
        v = v[v.index >= ev]
        cur.append(v / v.iloc[0])
    out = {}
    for n, g in SCHEMES:
        ks = range(N - (n - 1) * g) if n > 1 else range(N)
        port = [sum(cur[k + j * g] for j in range(n)) / n for k in ks]
        fin = np.array([p.iloc[-1] for p in port]); md = np.array([mdd(p) for p in port])
        out[(n, g)] = (fin.max() / fin.min(), fin.min() / np.median(fin), md.min(), np.median(md))
        agg[(n, g)].append(out[(n, g)])
    print(f"  {w[:7]} ({ev.date()}~{we.date()}) x{out[(1,0)][0]:.2f} → x{out[(2,1)][0]:.2f} → x{out[(3,1)][0]:.2f} → x{out[(5,1)][0]:.2f}"
          f" | MDD {out[(1,0)][2]*100:.0f}% (중앙 {out[(1,0)][3]*100:.0f}%) → {out[(3,1)][2]*100:.0f}%")
    # 2) 지속성: 앞 125일 vs 뒤 250일
    if iend - iev >= 375:
        a = np.array([c.iloc[125] for c in cur]); b = np.array([c.iloc[375] / c.iloc[125] for c in cur])
        if a.std() > 1e-9 and b.std() > 1e-9:
            rho = pd.Series(a).rank().corr(pd.Series(b).rank())
            top = b[a >= np.quantile(a, 0.75)].mean() / np.median(b) - 1
            bot = b[a <= np.quantile(a, 0.25)].mean() / np.median(b) - 1
            pers.append((w[:4], rho, top, bot))

print("\n▶ 1-요약. 15개 창 — 최대÷최소 (중앙 · 최악) | 꼴찌÷중앙 (최악) | 최악 MDD (창 평균 · 최악)")
for (n, g), rows in agg.items():
    r = np.array(rows)
    nm = "1계좌" if n == 1 else f"{n}계좌 · {g}일 간격"
    print(f"  {nm:14} x{np.median(r[:,0]):.2f} · x{r[:,0].max():.2f} | {r[:,1].min()*100:5.1f}% | {r[:,2].mean()*100:6.1f}% · {r[:,2].min()*100:6.1f}%")

print("\n▶ 2. 좋은 박자는 계속 좋은가 — 앞 6개월 순위 vs 뒤 12개월 순위")
for y, rho, top, bot in pers:
    print(f"  {y} 순위상관 {rho:+.2f} · 앞 6개월 상위 25% 의 뒤 12개월 (중앙 대비) {top*100:+.1f}% · 하위 25% {bot*100:+.1f}%")
if pers:
    P = np.array([[r[1], r[2], r[3]] for r in pers])
    print(f"  평균: 순위상관 {P[:,0].mean():+.2f} (양수인 해 {int((P[:,0] > 0).sum())}/{len(P)}) · 상위 {P[:,1].mean()*100:+.1f}% · 하위 {P[:,2].mean()*100:+.1f}%")

# 3) 2026 하반기 시작일별
print(f"\n▶ 3. 2026 하반기 시작일별 (2T-as · 시작 ~ {END})")
i0 = DAYS.searchsorted(pd.Timestamp("2026-07-01"))
i1 = DAYS.searchsorted(pd.Timestamp("2026-11-27"))
soxl = PR["SOXL"]["Close"]
rows = []
for i in range(i0, i1 + 1):
    s = DAYS[i]
    df, tr = run(s)
    v = df["총자산"].astype(float)
    op = tr[tr["청산"] == "보유중"] if len(tr) else tr
    sig = tuple(sorted((str(pd.Timestamp(d).date()), int(t)) for d, t in zip(op["매수일"], op["티어"]))) if len(op) else ()
    rows.append({"시작": s.date(), "수익": v.iloc[-1] / v.iloc[0] - 1, "MDD": mdd(v),
                 "SOXL": soxl.iloc[-1] / soxl[s] - 1, "sig": sig, "v": v})
R = pd.DataFrame(rows)
groups = {}
for _, r in R.iterrows():
    groups.setdefault(r["sig"], []).append(r["시작"])
print("  현재 보유 상태(박자 그룹):")
for gi, (sig, ds) in enumerate(sorted(groups.items(), key=lambda x: -len(x[1]))):
    desc = ", ".join(f"{t}티어 {d} 매수" for d, t in sig) or "보유 없음"
    print(f"   그룹{gi+1} ({len(ds)}개 시작일) — {desc}")
gid = {sig: gi + 1 for gi, (sig, ds) in enumerate(sorted(groups.items(), key=lambda x: -len(x[1])))}
print("  시작일 · 수익(시작~현재) · MDD · 같은 기간 SOXL 보유 · 그룹")
for _, r in R.iterrows():
    print(f"   {r['시작']}  {r['수익']*100:+7.1f}%  {r['MDD']*100:6.1f}%  SOXL {r['SOXL']*100:+6.1f}%  그룹{gid[r['sig']]}")
# 공통 구간(9/1~, 그 전에 시작한 것만) 비교 — 박자 차이만 보기
c0 = pd.Timestamp("2026-09-01")
early = R[R["시작"] < c0.date()]
vals = [(r["시작"], r["v"][r["v"].index >= c0].iloc[-1] / r["v"][r["v"].index >= c0].iloc[0] - 1,
         mdd(r["v"][r["v"].index >= c0]), gid[r["sig"]]) for _, r in early.iterrows()]
vals.sort(key=lambda x: -x[1])
print(f"  같은 구간(2026-09-01 ~ {END})만 비교 — 7~8월 시작 {len(vals)}개: 최고 {vals[0][1]*100:+.1f}% ({vals[0][0]}) · "
      f"중앙 {np.median([x[1] for x in vals])*100:+.1f}% · 최저 {vals[-1][1]*100:+.1f}% ({vals[-1][0]})")
print("   상위 5: " + " | ".join(f"{d} {x*100:+.0f}% (MDD {m*100:.0f}%)" for d, x, m, _ in vals[:5]))
print("   하위 5: " + " | ".join(f"{d} {x*100:+.0f}% (MDD {m*100:.0f}%)" for d, x, m, _ in vals[-5:]))
# 요일·홀짝 패턴
par = {}
for d, x, m, _ in vals:
    k = (DAYS.searchsorted(pd.Timestamp(d)) - i0) % 2
    par.setdefault(k, []).append(x)
print("   시작일 홀짝(연속 거래일 번호)별 평균: " + " · ".join(f"{'짝' if k == 0 else '홀'} {np.mean(v)*100:+.1f}%" for k, v in sorted(par.items())))
