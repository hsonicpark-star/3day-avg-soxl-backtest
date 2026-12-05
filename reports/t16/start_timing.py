"""'박자' 점검 — 시작일을 하루씩 밀었을 때 성과가 얼마나 달라지나 (2T-as vs 다른 프리셋).

방법: 시작일 s_0..s_{N-1} (연속 N 거래일)로 각각 돌린 뒤, 모두가 시작한 뒤인 공통 구간 [평가 시작, 최신]만 비교.
  - 공통 구간 CAGR / MDD / Calmar 의 최소·중앙·최대
  - 합류일: 기준(s_0)과 일별 수익률이 끝까지 같아지는 첫 날 (없으면 '끝까지 다름')
수수료 0 · SOXL/TQQQ 무조정 종가.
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

PR = {t: load_prices_hybrid(t) for t in ("SOXL", "TQQQ", "QQQ")}
END = str(min(PR[t].index[-1] for t in PR).date())
DAYS = PR["SOXL"].index
NAMES = {"📐 이평-2T-as": "2T-as", "📈 이평선형 (4일) ⭐": "4일", "🧱 이평-16분할": "16분할",
         "🚀 TQ 모멘텀 5T (TQQQ)": "TQ5T", "🛡️ TQ모멘텀9T": "TQ9T"}
PRE = {NAMES[x["label"]]: x for x in _MANSE_PRESETS if x["label"] in NAMES}
MF = {}


def eq(name, start, cap=50000.0):
    pre = PRE[name]
    p = preset_to_params(pre, pre.get("ticker") or "SOXL", cap)
    prices = {t: PR[t] for t in p.needed_tickers()}
    if name not in MF:
        MF[name] = build_mode_frame(p, prices)
    df = run_backtest(prices, p, start=start, end=END, mode_frame=MF[name])["df"]
    if "날짜" in df.columns:
        df = df.set_index("날짜")
    return df["총자산"].astype(float)


def st(v):
    v = v / v.iloc[0]
    yrs = (v.index[-1] - v.index[0]).days / 365.25
    c = v.iloc[-1] ** (1 / yrs) - 1
    m = (v / v.cummax() - 1).min()
    return c, m, c / abs(m), v.iloc[-1]


def study(title, first, n, gap):
    i0 = DAYS.searchsorted(pd.Timestamp(first))
    starts = [DAYS[i0 + k] for k in range(n)]
    ev = DAYS[i0 + n - 1 + gap]                      # 공통 평가 시작 (마지막 시작일 + gap 거래일)
    print(f"\n▶ {title}: 시작일 {starts[0].date()} ~ {starts[-1].date()} ({n}개, 하루씩) · 비교 구간 {ev.date()} ~ {END}")
    print(f"  {'':8} {'CAGR 최소·중앙·최대':28} {'MDD 최악·중앙·최선':28} {'Calmar 최소·중앙·최대':24} 최종자산 최대/최소  합류")
    for name in PRE:
        curves = [eq(name, str(s.date())) for s in starts]
        cut = [v[v.index >= ev] for v in curves]
        S = np.array([st(v) for v in cut])
        base = cut[0].pct_change().fillna(0)
        merged = 0
        late = []
        for v in cut[1:]:
            d = (v.pct_change().fillna(0) - base).abs() > 1e-9
            if not d.any():
                merged += 1
                late.append(0)
            else:
                last = d[d].index[-1]
                late.append((last - ev).days)
                if last < cut[0].index[-1] - pd.Timedelta(days=180):
                    merged += 1
        q = lambda a: (np.min(a), np.median(a), np.max(a))
        c, m, k = q(S[:, 0]), q(S[:, 1]), q(S[:, 2])
        print(f"  {name:8} {c[0]*100:6.1f}% · {c[1]*100:6.1f}% · {c[2]*100:6.1f}%   "
              f"{m[0]*100:6.1f}% · {m[1]*100:6.1f}% · {m[2]*100:6.1f}%   "
              f"{k[0]:5.2f} · {k[1]:5.2f} · {k[2]:5.2f}    x{S[:, 3].max() / S[:, 3].min():6.2f}"
              f"   {merged}/{n - 1} 합류 (늦은 합류 {max(late) if late else 0}일 뒤)")


study("A. 2016년 초 진입", "2016-01-04", 40, 20)
study("B. 2021년 초 진입", "2021-01-04", 40, 20)
study("C. 2025년 초 진입", "2025-01-02", 40, 20)
study("D. 2026년 여름 진입 (급락 직전)", "2026-07-01", 40, 5)

# E. 실제로 체감하는 박자: 진입 후 첫 3개월·1년 수익이 시작일에 따라 얼마나 다른가 (구간이 서로 달라 시장 차이 포함)
print("\n▶ E. 진입 후 첫 60거래일 / 250거래일 수익 — 시작일 40개 (2025-01-02부터 하루씩)")
i0 = DAYS.searchsorted(pd.Timestamp("2025-01-02"))
for name in PRE:
    r60, r250, bh60 = [], [], []
    tk = PRE[name].get("ticker") or "SOXL"
    px = PR[tk]["Close"]
    for k in range(40):
        s = DAYS[i0 + k]
        v = eq(name, str(s.date()))
        r60.append(v.iloc[min(60, len(v) - 1)] / v.iloc[0] - 1)
        r250.append(v.iloc[min(250, len(v) - 1)] / v.iloc[0] - 1)
        bh60.append(px[px.index >= s].iloc[60] / px[px.index >= s].iloc[0] - 1)
    print(f"  {name:8} 60일 {min(r60)*100:+6.1f}% ~ {max(r60)*100:+6.1f}% (중앙 {np.median(r60)*100:+.1f}%, {tk} 보유 {min(bh60)*100:+.0f}~{max(bh60)*100:+.0f}%)"
          f" | 250일 {min(r250)*100:+6.1f}% ~ {max(r250)*100:+6.1f}% (중앙 {np.median(r250)*100:+.1f}%)")
