"""'풀 티어 싫어, moc 싫어' 16분할 — 글 성과 재현 (SOXL/TQQQ 둘 다) + 최신까지."""
import os, sys, warnings, logging
sys.stdout.reconfigure(encoding="utf-8", line_buffering=True)
os.chdir(r"D:\04.backtest\02.종가평균매매"); sys.path.insert(0, os.getcwd())
warnings.filterwarnings("ignore"); logging.disable(logging.CRITICAL)
import pandas as pd
from manse_engine import preset_to_params, run_backtest, build_mode_frame
from common.pricedb import load_prices_hybrid
from strategies.manse import _MANSE_PRESETS

T16 = {"label": "16분할", "mode_basis": "이평선",
       "profit_comp": 0.94, "loss_comp": 0.46, "renew_cycle": 1, "extra_range": -0.20,
       "order_type": "추가 주문 건수 고정", "extra_step": 2, "extra_count": 4,
       "ma_ticker": "QQQ", "ma_days": 120, "ma_low": -0.045, "ma_high": 0.065, "tier_method": "보유",
       "levels": {"바닥": (16, True, True, False, [(0.0625, 0.08, 0.08, 35)] * 16),
                  "중간": (16, True, True, False, [(0.0625, 0.08, 0.08, 15)] * 16),
                  "천장": (16, True, True, False, [(0.0625, 0.045, 0.025, 24)] * 16)}}
POST = {2011: 32.12, 2012: 17.06, 2013: 86.26, 2014: 69.61, 2015: 14.08, 2016: 63.53, 2017: 66.59, 2018: 7.91,
        2019: 73.29, 2020: 90.82, 2021: 81.96, 2022: 8.87, 2023: 104.23, 2024: 64.93, 2025: 115.02, 2026: 73.87}
PR = {t: load_prices_hybrid(t) for t in ("SOXL", "TQQQ", "QQQ")}
END = str(min(PR[t].index[-1] for t in PR).date())


def eqs(r):
    df = r["df"]
    return (df.set_index("날짜")["총자산"] if "날짜" in df.columns else df["총자산"]).astype(float)


def yearly(v, cap):
    ye = v.groupby(v.index.year).last(); prev = ye.shift(1); prev.iloc[0] = cap
    return (ye / prev - 1) * 100


def run(pre, tk, cap, s, e, fee0=True):
    p = preset_to_params(pre, tk, cap); p.fee = 0.0
    prices = {t: PR[t] for t in p.needed_tickers()}
    return run_backtest(prices, p, start=s, end=e, mode_frame=build_mode_frame(p, prices))


def line(tag, r, cap):
    m = r["metrics"]; v = eqs(r); dd = v / v.cummax() - 1
    print(f"  {tag:26} CAGR {m['CAGR']*100:6.2f}% · MDD {m['MDD']*100:6.2f}% ({dd.idxmin().date()}) · "
          f"Calmar {m['CAGR']/abs(m['MDD']):.2f} · 승률 {m['승률']*100:.1f}% · 거래 {m['거래횟수']}")
    return v


print("▶ 글 성과: CAGR 57.76% · MDD -30.12% (2022-08-15→09-30) · Calmar 1.92 · 승률 81.08% · 완료 거래 2,521")
for tk, cap in (("SOXL", 10000.0), ("TQQQ", 10000.0)):
    r = run(T16, tk, cap, "2011-01-03", "2026-10-27")
    v = line(f"{tk} 2011-01-03~2026-10-27", r, cap)
    y = yearly(v, cap)
    diff = sum(abs(y.get(k, 0) - POST[k]) for k in POST) / len(POST)
    print(f"    연도별 평균 오차 {diff:.2f}%p | " + " ".join(f"{k}:{y.get(k, float('nan')):.1f}/{POST[k]:.1f}" for k in POST))
    t = r["trades"]; held = t.groupby("매수일").size()
    print(f"    최대 동시 보유 티어 추정: 티어 최댓값 {int(t['티어'].max())}, 16티어 도달 매수 {int((t['티어'] == 16).sum())}건")

print(f"\n▶ 최신까지 (2011-01-03 ~ {END}) · 같은 종목 프리셋과 비교")
for tk, cap in (("TQQQ", 10000.0), ("SOXL", 10000.0)):
    EQ = {}
    EQ["16분할"] = line(f"{tk} 16분할", run(T16, tk, cap, "2011-01-03", END), cap)
    for pre in _MANSE_PRESETS:
        if (pre.get("ticker") or "SOXL") != tk:
            continue
        EQ[pre["label"][:12]] = line(f"{tk} {pre['label'][:20]}", run(pre, tk, cap, "2011-01-03", END), cap)
    print(f"  {tk} 2026-08 이후:")
    for k, v in EQ.items():
        base = v[v.index < "2026-08-01"].iloc[-1]; w = v[v.index >= "2026-08-01"]
        ww = pd.concat([pd.Series([base]), w.reset_index(drop=True)])
        print(f"    {k:14} {(w.iloc[-1]/base-1)*100:+6.1f}% · 구간 MDD {(ww/ww.cummax()-1).min()*100:6.1f}%")
    if tk == "TQQQ":
        for s in ("2015-01-02",):
            print(f"  TQQQ {s}~ ($50,000, TQ 프리셋 표와 같은 조건):")
            for pre in [T16] + [x for x in _MANSE_PRESETS if x.get("ticker") == "TQQQ"]:
                line(pre["label"][:20], run(pre, "TQQQ", 50000.0, s, END), 50000.0)
