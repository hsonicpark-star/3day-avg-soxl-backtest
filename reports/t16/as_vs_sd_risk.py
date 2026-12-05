"""2T-as 실전 위험 — (1) 하루·5일 최대 손실 (2) 수수료 민감도 (3) 회전율. 비교: 만능 4일 · 표준편차 균형형V."""
import os, sys, warnings, logging
sys.stdout.reconfigure(encoding="utf-8", line_buffering=True)
os.chdir(r"D:\04.backtest\02.종가평균매매"); sys.path.insert(0, os.getcwd()); sys.path.insert(0, os.path.join(os.getcwd(), "scripts"))
warnings.filterwarnings("ignore"); logging.disable(logging.CRITICAL)
from dataclasses import replace

import pandas as pd
import stdev_engine as E
from manse_engine import preset_to_params, run_backtest, build_mode_frame
from common.pricedb import load_prices_hybrid
from strategies.manse import _MANSE_PRESETS
from update_preset_stats import load_adjusted, extract_literal

PR = {t: load_prices_hybrid(t) for t in ("SOXL", "QQQ")}
ADJ = load_adjusted("SOXL")[["Close"]]
START = "2011-01-03"
END = str(min(PR["SOXL"].index[-1], PR["QQQ"].index[-1], ADJ.index[-1]).date())


def manse(key, fee=0.0):
    pre = next(x for x in _MANSE_PRESETS if key in x["label"])
    p = replace(preset_to_params(pre, "SOXL", 50000.0), fee=fee)
    r = run_backtest(PR, p, start=START, end=END, mode_frame=build_mode_frame(p, PR))
    df = r["df"]
    if "날짜" in df.columns:
        df = df.set_index("날짜")
    return df, r["trades"]


def st(v):
    yrs = (v.index[-1] - v.index[0]).days / 365.25
    c = (v.iloc[-1] / v.iloc[0]) ** (1 / yrs) - 1
    m = float((v / v.cummax() - 1).min())
    return c, m, c / abs(m)


SD = {p["label"]: p for p in extract_literal("strategies/stdev.py", "_SD_PRESETS_DB")["SOXL"]}
p = SD["균형형V"]
r = E.run_backtest_stdev(ADJ, START, END, sigma_period=p["sigma_period"], k_buy=p["k_buy"], k_sell=p["k_sell"],
                         sell_ratio=p["sell_ratio"], divisions=p["divisions"], renewal=p["renewal"], pcr=1.0, lcr=1.0,
                         initial_capital=50000.0, return_history=True, vreg=E.sd_vreg(p.get("vreg", "")))
sd_v = pd.Series(r["assets"], index=r["dates"]).dropna().astype(float)

print("▶ 1. 하루 · 5거래일 최대 손실 (2011~)")
for nm, key in (("만능 2T-as", "2T-as"), ("만능 4일", "(4일)")):
    df, tr = manse(key)
    v = df["총자산"].astype(float); d = v.pct_change().dropna(); w = df["평가금"].astype(float) / v
    worst = d.nsmallest(5)
    print(f"   {nm}: 하루 최악 {d.min()*100:.1f}% ({d.idxmin().date()}) · 하루 -10% 이하 {int((d <= -0.10).sum())}번 · -15% 이하 {int((d <= -0.15).sum())}번"
          f" · 5일 최악 {(v / v.shift(5) - 1).min()*100:.1f}% · 주식 비중 평균 {w.mean()*100:.0f}% (든 날 {(w > 0.2).mean()*100:.0f}%, 그날 평균 {w[w > 0.2].mean()*100:.0f}%)")
    print("      최악 5일: " + " · ".join(f"{i.date()} {x*100:.1f}%" for i, x in worst.items()))
d = sd_v.pct_change().dropna()
print(f"   표준편차 균형형V: 하루 최악 {d.min()*100:.1f}% ({d.idxmin().date()}) · 하루 -10% 이하 {int((d <= -0.10).sum())}번 · -15% 이하 {int((d <= -0.15).sum())}번"
      f" · 5일 최악 {(sd_v / sd_v.shift(5) - 1).min()*100:.1f}%")
sx = ADJ["Close"].pct_change().dropna(); sx = sx[sx.index >= START]
print(f"   SOXL 자체: 하루 최악 {sx.min()*100:.1f}% ({sx.idxmin().date()}) · -15% 이하 {int((sx <= -0.15).sum())}번 · -20% 이하 {int((sx <= -0.20).sum())}번")

print("\n▶ 2. 수수료 민감도 (편도 수수료 · 전체 기간 CAGR · MDD · Calmar | 2026 수익)")
for nm, key in (("만능 2T-as", "2T-as"), ("만능 4일", "(4일)"), ("만능 16분할", "16분할")):
    out = []
    for fee in (0.0, 0.0005, 0.0007, 0.001, 0.0025):
        df, tr = manse(key, fee)
        v = df["총자산"].astype(float)
        c, m, cal = st(v)
        y = v[v.index.year == 2026].iloc[-1] / v[v.index.year < 2026].iloc[-1] - 1
        out.append(f"{fee*100:.2f}% → {c*100:5.1f}% · {m*100:5.1f}% · {cal:4.2f} | {y*100:+5.0f}%")
    df, tr = manse(key)
    v = df["총자산"].astype(float); yrs = (v.index[-1] - v.index[0]).days / 365.25
    buy = (tr["매수가"] * tr["수량"]).sum()
    turn = float(((tr["매수가"] * tr["수량"]) / v.reindex(pd.to_datetime(tr["매수일"])).values).sum()) / yrs
    print(f"   {nm} (연 매수 회전 약 {turn:.0f}배 · 매수 {len(tr)/yrs:.0f}건/년)")
    for o in out:
        print("      " + o)
h = r["history"]
print(f"   표준편차 균형형V: 엔진에 수수료 항목 없음 — 매수 {r['buy_count']/((sd_v.index[-1]-sd_v.index[0]).days/365.25):.0f}건/년 · 매도 {r['sell_count']/((sd_v.index[-1]-sd_v.index[0]).days/365.25):.0f}건/년"
      f" (history 열: {list(h.columns)[:12]})")
