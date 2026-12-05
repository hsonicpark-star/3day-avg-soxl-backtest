"""2T-as 날짜 선택 효과 — 구조인가, 값이 과거에 맞춰진 것인가.

A) 파라미터 없이 만든 단순 규칙들 (SOXL 단기 반전만 이용) 의 성과
B) ±10% 이웃 30개의 '든 날 − 쉰 날' 격차 (프리셋 +1.18%p/일 이 얼마나 남나)
C) 프리셋의 격차를 기간별로 (앞 8년 / 뒤 8년 · 연도별은 as_alpha.txt)
편도 수수료 0.023%.
"""
import os, sys, copy, warnings, logging
sys.stdout.reconfigure(encoding="utf-8", line_buffering=True)
os.chdir(r"D:\04.backtest\02.종가평균매매"); sys.path.insert(0, os.getcwd())
warnings.filterwarnings("ignore"); logging.disable(logging.CRITICAL)
from dataclasses import replace
import numpy as np
import pandas as pd
from manse_engine import preset_to_params, run_backtest, build_mode_frame
from common.pricedb import load_prices_hybrid
from strategies.manse import _MANSE_PRESETS

FEE = 0.00023
PR = {t: load_prices_hybrid(t) for t in ("SOXL", "QQQ")}
END = str(min(PR[t].index[-1] for t in PR).date())
AS = next(x for x in _MANSE_PRESETS if "2T-as" in x["label"])


def frame(pre):
    p = replace(preset_to_params(pre, "SOXL", 50000.0), fee=FEE)
    df = run_backtest(PR, p, start="2011-01-03", end=END, mode_frame=build_mode_frame(p, PR))["df"]
    if "날짜" in df.columns:
        df = df.set_index("날짜")
    v = df["총자산"].astype(float)
    D = pd.DataFrame({"r": df["종가"].astype(float).pct_change(), "e": (df["평가금"].astype(float) / v).shift(1),
                      "s": v.pct_change()}).dropna()
    return D


def neighbor(seed, amp):
    pre = copy.deepcopy(AS)
    g = np.random.default_rng(seed)
    j = lambda x: x * (1 + g.uniform(-amp, amp))
    pre["ma_days"] = int(round(j(pre["ma_days"])))
    pre["ma_low"] = j(pre["ma_low"]); pre["ma_high"] = j(pre["ma_high"])
    pre["profit_comp"] = min(1.0, j(pre["profit_comp"])); pre["loss_comp"] = min(1.0, j(pre["loss_comp"]))
    lv2 = {}
    for name, (s, a, b, c, tiers) in pre["levels"].items():
        t = [list(x) for x in tiers]
        t[0][1] = j(t[0][1]); t[0][2] = j(t[0][2]); t[0][3] = max(2, int(round(j(t[0][3]))))
        t[1][1] = j(t[1][1]); t[1][2] = j(t[1][2])
        lv2[name] = (s, a, b, c, [tuple(x) for x in t])
    pre["levels"] = lv2
    return pre


D = frame(AS)
rr, ee = D["r"].values, D["e"].values
N = len(D); YRS = (D.index[-1] - D.index[0]).days / 365.25
cagr = lambda x: float(np.exp(np.log1p(x).sum() / YRS) - 1)


def mdd(x):
    eq = np.cumprod(1 + x)
    return float((eq / np.maximum.accumulate(eq) - 1).min())


def edge(r, e):
    b = e > 0.5
    return r[b].mean() - r[~b].mean(), b.mean()


W = 0.84
prev = np.roll(rr, 1); prev[0] = 0.0
prev2 = np.roll(rr, 2); prev2[:2] = 0.0
print("▶ A. 파라미터 없는 단순 규칙 (든 날 비중 84% · 왕복 수수료 반영)")
rules = {
    "매일 보유": np.ones(N, bool),
    "전날 +5% 이상이면 쉼": prev < 0.05,
    "전날 내린 날만 보유": prev < 0,
    "전날 -5% 이하일 때만 보유": prev <= -0.05,
    "전날 오른 날만 보유": prev >= 0,
    "전날 -3% 이하 또는 0~+5%": (prev <= -0.03) | ((prev >= 0) & (prev < 0.05)),
}
for nm, m in rules.items():
    e = np.where(m, W, 0.0)
    turn = np.abs(np.diff(np.concatenate([[0.0], e])))          # 비중 변화만큼 매매
    x = e * rr - turn * FEE
    d, share = rr[m].mean() - (rr[~m].mean() if (~m).any() else np.nan), m.mean()
    print(f"   {nm:22} 보유 {share*100:3.0f}% 의 날 · 든 날 − 쉰 날 {d*100:+.2f}%p · CAGR {cagr(x)*100:6.1f}% · MDD {mdd(x)*100:5.0f}%")
d0, sh0 = edge(rr, ee)
print(f"   {'2T-as 프리셋':22} 보유 {sh0*100:3.0f}% 의 날 · 든 날 − 쉰 날 {d0*100:+.2f}%p · CAGR {cagr(D['s'].values)*100:6.1f}% · MDD {mdd(D['s'].values)*100:5.0f}%")

print("\n▶ B. ±10% 이웃 30개 — 든 날 − 쉰 날 격차 (프리셋과 같은 날에 드는 비율)")
rows = []
bigA = ee > 0.5
for s in range(30):
    X = frame(neighbor(1000 + s, 0.10)).reindex(D.index).dropna()
    r2, e2 = X["r"].values, X["e"].values
    d, sh = edge(r2, e2)
    same = ((e2 > 0.5) == bigA[-len(e2):]).mean()
    rows.append((d, sh, same, cagr(X["s"].values)))
A = np.array(rows)
print(f"   격차: 프리셋 {d0*100:+.2f}%p → 이웃 중앙 {np.median(A[:,0])*100:+.2f}%p (최저 {A[:,0].min()*100:+.2f} · 최고 {A[:,0].max()*100:+.2f})"
      f" · 프리셋과 같은 날 보유/휴식 {np.median(A[:,2])*100:.0f}% (최저 {A[:,2].min()*100:.0f}%) · CAGR 중앙 {np.median(A[:,3])*100:.0f}%")
o = np.argsort(A[:, 2])
print("   프리셋과 겹치는 정도별: " + " | ".join(f"겹침 {A[i,2]*100:.0f}% → 격차 {A[i,0]*100:+.2f}%p · CAGR {A[i,3]*100:.0f}%" for i in o[[0, 7, 15, 22, 29]]))

print("\n▶ C. 프리셋의 격차 — 기간별")
for a, b in (("2011", "2014"), ("2015", "2018"), ("2019", "2022"), ("2023", "2026")):
    m = (D.index.year >= int(a)) & (D.index.year <= int(b))
    d, sh = edge(rr[m], ee[m])
    yr = (D.index[m][-1] - D.index[m][0]).days / 365.25
    print(f"   {a}~{b}: 든 날 − 쉰 날 {d*100:+.2f}%p · 전략 CAGR {(np.exp(np.log1p(D['s'].values[m]).sum()/yr)-1)*100:.0f}% · SOXL 보유 {(np.exp(np.log1p(rr[m]).sum()/yr)-1)*100:.0f}%"
          f" · SOXL 1일 자기상관 {np.corrcoef(rr[m][1:], rr[m][:-1])[0,1]:+.3f}")
