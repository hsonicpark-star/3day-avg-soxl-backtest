"""16분할 + 이평-2T-as 조합 분석 · 추천 조합 탐색 (만능 스위치 프리셋).

A. SOXL 2011-01-03~ ($10,000): 16분할 ↔ 2T-as 비중별 × 리밸런싱 주기, 기간별, 이웃 교란 시 조합이 버티는지
B. 2015-01-02~ ($50,000, TQQQ 프리셋 포함): 상관, 2·3종 조합 전수 (연 1회 리밸런싱), 기간별 최저 Calmar 로 순위
중심주가형은 비추라 제외. 수수료 0 · 각 프리셋은 별도 계좌, 리밸런싱 = 계좌 간 자금 이동 가정.
"""
import os, sys, copy, random, itertools, warnings, logging
sys.stdout.reconfigure(encoding="utf-8", line_buffering=True)
os.chdir(r"D:\04.backtest\02.종가평균매매"); sys.path.insert(0, os.getcwd())
warnings.filterwarnings("ignore"); logging.disable(logging.CRITICAL)
import numpy as np
import pandas as pd
from manse_engine import preset_to_params, run_backtest, build_mode_frame, LEVELS
from common.pricedb import load_prices_hybrid
from strategies.manse import _MANSE_PRESETS

PR = {t: load_prices_hybrid(t) for t in ("SOXL", "TQQQ", "QQQ")}
END = str(min(PR[t].index[-1] for t in PR).date())
SHORT = {"🧱 이평-16분할": "16분할", "📐 이평-2T-as": "2T-as", "📈 이평선형 (4일) ⭐": "4일",
         "📉 이평선형 (1일)": "1일", "🌀 RSI형": "RSI", "🛡️ TQ모멘텀9T": "TQ9T",
         "🚀 TQ 모멘텀 5T (TQQQ)": "TQ5T", "🧪 TQ 5T 최적화 (실험)": "TQ🧪"}
PRE = {SHORT[x["label"]]: x for x in _MANSE_PRESETS if x["label"] in SHORT}
MF = {}


def run(p, start):
    p.fee = 0.0
    key = (p.mode_basis, p.ma_days, round(p.ma_low, 6), round(p.ma_high, 6), p.mom_days,
           round(p.mom_low, 6), round(p.mom_high, 6), p.rsi_period)
    prices = {t: PR[t] for t in p.needed_tickers()}
    if key not in MF:
        MF[key] = build_mode_frame(p, prices)
    df = run_backtest(prices, p, start=start, end=END, mode_frame=MF[key])["df"]
    s = df.set_index("날짜")["총자산"] if "날짜" in df.columns else df["총자산"]
    return s.astype(float)


def eq_of(name, start, cap):
    pre = PRE[name]
    return run(preset_to_params(pre, pre.get("ticker") or "SOXL", cap), start)


def combo(eqs: dict, w: dict, freq="Y"):
    """eqs: {이름: 자산곡선}, w: {이름: 비중}. freq: None/'Y'/'Q'/'M' 리밸런싱."""
    df = pd.DataFrame(eqs).dropna()
    rel = df / df.iloc[0]
    names = list(w)
    hold = {k: w[k] / rel[k].iloc[0] for k in names}
    per = {"Y": df.index.year, "Q": df.index.year * 10 + df.index.quarter,
           "M": df.index.year * 100 + df.index.month}.get(freq)
    out = np.empty(len(df))
    for i in range(len(df)):
        if per is not None and i > 0 and per[i] != per[i - 1]:
            tot = sum(hold[k] * rel[k].iat[i - 1] for k in names)
            hold = {k: tot * w[k] / rel[k].iat[i - 1] for k in names}
        out[i] = sum(hold[k] * rel[k].iat[i] for k in names)
    return pd.Series(out, index=df.index)


def stats(v: pd.Series, s=None, e=None):
    if s or e:
        v = v[(v.index >= (s or v.index[0])) & (v.index <= (e or v.index[-1]))]
    v = v / v.iloc[0]
    yrs = (v.index[-1] - v.index[0]).days / 365.25
    cagr = v.iloc[-1] ** (1 / yrs) - 1
    dd = v / v.cummax() - 1
    r = v.pct_change().dropna()
    uw, best = 0, 0
    for x in (dd < -1e-9):
        uw = uw + 1 if x else 0
        best = max(best, uw)
    ye = v.groupby(v.index.year).last()
    yr = ye / ye.shift(1).fillna(1.0) - 1
    return {"CAGR": cagr, "MDD": dd.min(), "Calmar": cagr / abs(dd.min()),
            "Sharpe": r.mean() / r.std() * np.sqrt(252), "최악연": yr.min(), "수중일": best,
            "MDD일": dd.idxmin().date()}


def aug(v):
    base = v[v.index < "2026-08-01"].iloc[-1]
    w = v[v.index >= "2026-08-01"]
    return w.iloc[-1] / base - 1


def row(tag, v, extra=""):
    m = stats(v)
    print(f"  {tag:30} CAGR {m['CAGR']*100:6.1f}% · MDD {m['MDD']*100:6.1f}% · Calmar {m['Calmar']:.2f} · "
          f"Sharpe {m['Sharpe']:.2f} · 최악연 {m['최악연']*100:+.0f}% · 최장수중 {m['수중일']}일 · 8월~ {aug(v)*100:+.1f}%{extra}")


# ══ A. 16분할 + 2T-as (SOXL 2011~) ══
A0 = "2011-01-03"
EA = {k: eq_of(k, A0, 10000.0) for k in ("16분할", "2T-as", "4일", "RSI")}
print(f"▶ A. 16분할 + 2T-as · SOXL · $10,000 · {A0} ~ {END} · 수수료 0")
row("16분할 단독", EA["16분할"])
row("2T-as 단독", EA["2T-as"])
print(f"  일별 수익 상관 {EA['16분할'].pct_change().corr(EA['2T-as'].pct_change()):.2f}")
print("▶ A1. 리밸런싱 주기 (50:50)")
for f, nm in ((None, "안 함"), ("Y", "연 1회"), ("Q", "분기 1회"), ("M", "월 1회")):
    row(f"50:50 · {nm}", combo({k: EA[k] for k in ("16분할", "2T-as")}, {"16분할": .5, "2T-as": .5}, f))
print("▶ A2. 비중 (16분할 : 2T-as · 연 1회)")
for a in (0, 20, 30, 40, 50, 60, 70, 80, 100):
    row(f"{a}:{100-a}", combo({k: EA[k] for k in ("16분할", "2T-as")}, {"16분할": a / 100, "2T-as": 1 - a / 100}))
W = {"2011~2014": ("2011-01-03", "2014-12-31"), "2015~2018": ("2015-01-02", "2018-12-31"),
     "2019~2022": ("2019-01-02", "2022-12-30"), "2023~현재": ("2023-01-03", END)}
print("▶ A3. 기간별 Calmar (연 1회)")
cand = {"16분할": EA["16분할"], "2T-as": EA["2T-as"],
        "50:50": combo({k: EA[k] for k in ("16분할", "2T-as")}, {"16분할": .5, "2T-as": .5}),
        "30:70": combo({k: EA[k] for k in ("16분할", "2T-as")}, {"16분할": .3, "2T-as": .7}),
        "4일": EA["4일"],
        "4일+2T-as": combo({k: EA[k] for k in ("4일", "2T-as")}, {"4일": .5, "2T-as": .5}),
        "16+2T+4일": combo({k: EA[k] for k in ("16분할", "2T-as", "4일")}, {"16분할": 1 / 3, "2T-as": 1 / 3, "4일": 1 / 3})}
for k, v in cand.items():
    print(f"  {k:10} " + " | ".join(f"{wn} {stats(v, s, e)['Calmar']:.2f}" for wn, (s, e) in W.items()))
print("▶ A4. 연도별 (%)")
yt = {}
for k in ("16분할", "2T-as", "50:50"):
    v = cand[k]; ye = v.groupby(v.index.year).last(); yt[k] = ((ye / ye.shift(1).fillna(v.iloc[0]) - 1) * 100).round(1)
print(pd.DataFrame(yt).to_string())


# A5. 과최적화 대비: 두 프리셋을 각각 ±5% 이웃으로 바꿔도 조합이 버티나
def jitter(p, pct, rnd):
    q = copy.deepcopy(p)
    q.ma_low += rnd.uniform(-pct / 20, pct / 20)
    q.ma_high += rnd.uniform(-pct / 20, pct / 20)
    q.ma_days = max(20, int(round(q.ma_days * (1 + rnd.uniform(-pct, pct)))))
    for lv in LEVELS:
        for t in q.levels[lv].tiers:
            t.buy_gap += rnd.uniform(-pct / 10, pct / 10)
            t.sell_gap = max(0.001, t.sell_gap * (1 + rnd.uniform(-pct, pct)))
            t.stop_days = max(1, int(round(t.stop_days * (1 + rnd.uniform(-pct, pct)))))
    return q


print("▶ A5. 이웃 교란 ±5% 20쌍 — Calmar (중앙 · 하위25% · 최저), 2011~현재")
rnd = random.Random(11)
b16 = preset_to_params(PRE["16분할"], "SOXL", 10000.0)
b2t = preset_to_params(PRE["2T-as"], "SOXL", 10000.0)
res = {"16분할": [], "2T-as": [], "50:50": [], "30:70": []}
for _ in range(20):
    e16 = run(jitter(b16, 0.05, rnd), A0)
    e2t = run(jitter(b2t, 0.05, rnd), A0)
    res["16분할"].append(stats(e16)["Calmar"])
    res["2T-as"].append(stats(e2t)["Calmar"])
    res["50:50"].append(stats(combo({"a": e16, "b": e2t}, {"a": .5, "b": .5}))["Calmar"])
    res["30:70"].append(stats(combo({"a": e16, "b": e2t}, {"a": .3, "b": .7}))["Calmar"])
for k, v in res.items():
    v = sorted(v)
    print(f"  {k:8} {v[10]:.2f} · {v[5]:.2f} · {v[0]:.2f}")

# ══ B. 추천 조합 탐색 (2015-01-02~, TQQQ 프리셋 포함) ══
B0 = "2015-01-02"
EB = {k: eq_of(k, B0, 50000.0) for k in PRE}
print(f"\n▶ B. 프리셋 단독 · $50,000 · {B0} ~ {END}")
for k, v in EB.items():
    row(k, v)
print("▶ B1. 일별 수익 상관")
print(pd.DataFrame({k: v.pct_change() for k, v in EB.items()}).corr().round(2).to_string())
WB = {"15~18": ("2015-01-02", "2018-12-31"), "19~22": ("2019-01-02", "2022-12-30"), "23~": ("2023-01-03", END)}
out = []
names = list(EB)
for n in (2, 3):
    for cmb in itertools.combinations(names, n):
        v = combo({k: EB[k] for k in cmb}, {k: 1 / n for k in cmb})
        m = stats(v)
        wc = min(stats(v, s, e)["Calmar"] for s, e in WB.values())
        out.append(("+".join(cmb), m, wc, aug(v)))
for k in names:
    m = stats(EB[k]); wc = min(stats(EB[k], s, e)["Calmar"] for s, e in WB.values())
    out.append((k + " (단독)", m, wc, aug(EB[k])))


def show(title, rows):
    print(title)
    for nm, m, wc, a in rows:
        print(f"  {nm:22} CAGR {m['CAGR']*100:6.1f}% · MDD {m['MDD']*100:6.1f}% · Calmar {m['Calmar']:.2f} · "
              f"기간최저 {wc:.2f} · Sharpe {m['Sharpe']:.2f} · 최악연 {m['최악연']*100:+.0f}% · 8월~ {a*100:+.1f}%")


ok = [r for r in out if "TQ🧪" not in r[0]]          # 🧪 는 실험(과최적화) — 추천 후보에서 제외
show("▶ B2. Calmar 상위 12 (🧪 제외, 균등 비중 · 연 1회)", sorted(ok, key=lambda r: -r[1]["Calmar"])[:12])
show("▶ B3. 기간별 최저 Calmar 상위 12 (어느 구간에서도 버티는 조합)", sorted(ok, key=lambda r: -r[2])[:12])
show("▶ B4. MDD 얕은 순 상위 10", sorted(ok, key=lambda r: -r[1]["MDD"])[:10])
show("▶ B5. CAGR 상위 10 (MDD -45% 이내)", sorted([r for r in ok if r[1]["MDD"] > -0.45], key=lambda r: -r[1]["CAGR"])[:10])
show("▶ B6. 참고 — 🧪 포함 Calmar 상위 5", sorted([r for r in out if "TQ🧪" in r[0]], key=lambda r: -r[1]["Calmar"])[:5])
