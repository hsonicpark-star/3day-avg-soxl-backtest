"""9T + 5T 50:50 조합 — 리밸런싱 없음 / 연 1회 / 월 1회 (+ 참고: 9T + 🧪)."""
import os, sys, json, warnings, logging
sys.stdout.reconfigure(encoding="utf-8", line_buffering=True)
os.chdir(r"D:\04.backtest\02.종가평균매매"); sys.path.insert(0, os.getcwd())
warnings.filterwarnings("ignore"); logging.disable(logging.CRITICAL)
import numpy as np
import pandas as pd
from manse_engine import preset_to_params, run_backtest, build_mode_frame
from common.pricedb import load_prices_hybrid
from strategies.manse import _MANSE_PRESETS

SP = os.path.dirname(os.path.abspath(__file__))
NEW = json.load(open(os.path.join(SP, "roc9t_preset.json"), encoding="utf-8"))
PR = {t: load_prices_hybrid(t) for t in ("TQQQ", "QQQ")}
END = str(min(PR[t].index[-1] for t in PR).date())
TQ = {x["label"]: x for x in _MANSE_PRESETS if x.get("ticker") == "TQQQ"}
P5 = TQ["🚀 TQ 모멘텀 5T (TQQQ)"]; PX = TQ["🧪 TQ 5T 최적화 (실험)"]


def eq(pre, s, e):
    p = preset_to_params(pre, "TQQQ", 50000.0)
    r = run_backtest(PR, p, start=s, end=e, mode_frame=build_mode_frame(p, PR))
    df = r["df"]
    return (df.set_index("날짜")["총자산"] if "날짜" in df.columns else df["총자산"]).astype(float)


def combo(a, b, freq=None):
    ra, rb = a.pct_change().fillna(0), b.pct_change().fillna(0)
    if freq is None:   # 처음 50:50 후 그대로
        return (a / a.iloc[0] + b / b.iloc[0]) / 2
    key = a.index.year if freq == "Y" else a.index.year * 100 + a.index.month
    out, va, vb, last = [], 0.5, 0.5, None
    for i, k in enumerate(key):
        if last is not None and k != last:
            tot = va + vb; va = vb = tot / 2
        va *= 1 + ra.iloc[i]; vb *= 1 + rb.iloc[i]; last = k
        out.append(va + vb)
    return pd.Series(out, index=a.index)


def st(v):
    yrs = (v.index[-1] - v.index[0]).days / 365.25
    cagr = (v.iloc[-1] / v.iloc[0]) ** (1 / yrs) - 1
    dd = v / v.cummax() - 1
    return cagr, dd.min(), cagr / abs(dd.min()), dd.idxmin().date()


def yearly(v):
    ye = v.groupby(v.index.year).last(); prev = ye.shift(1); prev.iloc[0] = v.iloc[0]
    return (ye / prev - 1) * 100


for s, e, nm in (("2015-01-02", END, "2015~현재"), ("2015-01-02", "2022-12-30", "2015~2022"),
                 ("2023-01-03", END, "2023~현재")):
    a, b, x = eq(NEW, s, e), eq(P5, s, e), eq(PX, s, e)
    j = a.index.intersection(b.index); a, b, x = a[j], b[j], x[j]
    rows = {"9T 단독": a / a.iloc[0], "5T 단독": b / b.iloc[0],
            "9T+5T 그대로": combo(a, b), "9T+5T 연1회": combo(a, b, "Y"), "9T+5T 월1회": combo(a, b, "M"),
            "🧪 단독": x / x.iloc[0], "9T+🧪 연1회": combo(a, x, "Y")}
    print(f"\n▶ {nm} ({a.index[0].date()} ~ {a.index[-1].date()})")
    for k, v in rows.items():
        c, m, cal, at = st(v)
        print(f"  {k:12} CAGR {c*100:6.1f}% · MDD {m*100:6.1f}% ({at}) · Calmar {cal:.2f}")
    if nm == "2015~현재":
        print("  일별 수익 상관계수 9T~5T:", round(a.pct_change().corr(b.pct_change()), 3),
              "· 9T~🧪:", round(a.pct_change().corr(x.pct_change()), 3))
        yt = pd.DataFrame({k: yearly(rows[k]) for k in ("9T 단독", "5T 단독", "9T+5T 연1회", "🧪 단독", "9T+🧪 연1회")}).round(1)
        print(yt.to_string())
        print("  2026-08 이후:")
        for k in ("9T 단독", "5T 단독", "9T+5T 연1회", "🧪 단독", "9T+🧪 연1회"):
            v = rows[k]; base = v[v.index < "2026-08-01"].iloc[-1]; w = v[v.index >= "2026-08-01"]
            ww = pd.concat([pd.Series([base]), w.reset_index(drop=True)])
            print(f"    {k:12} {(w.iloc[-1]/base-1)*100:+.1f}% · 구간 MDD {(ww/ww.cummax()-1).min()*100:.1f}%")
        # 비중별 (연 1회)
        print("  9T 비중별 (5T 와 연 1회 리밸런싱):")
        for wgt in (0, 0.25, 0.4, 0.5, 0.6, 0.75, 1.0):
            ra, rb = a.pct_change().fillna(0), b.pct_change().fillna(0)
            out, va, vb, last = [], wgt, 1 - wgt, None
            for i, k in enumerate(a.index.year):
                if last is not None and k != last:
                    tot = va + vb; va, vb = tot * wgt, tot * (1 - wgt)
                va *= 1 + ra.iloc[i]; vb *= 1 + rb.iloc[i]; last = k; out.append(va + vb)
            c, m, cal, at = st(pd.Series(out, index=a.index))
            print(f"    9T {int(wgt*100):3}% : CAGR {c*100:6.1f}% · MDD {m*100:6.1f}% · Calmar {cal:.2f}")
