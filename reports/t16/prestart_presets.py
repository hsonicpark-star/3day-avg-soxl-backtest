"""'가상 선행 진입'이 2T-as 만의 현상인가 — 만능 스위치 내장 프리셋 전부에 같은 비교.

기존 진입(D) = D 에 새로 시작 · 가상 선행(D) = D 의 126거래일 전에 시작한 모델에 D 종가부터 합류.
진입일 2012-01~ 9거래일마다 · 진입 후 60 / 125 거래일 · 수수료 0 · $50,000.
"""
import os, sys, time, warnings, logging
sys.stdout.reconfigure(encoding="utf-8", line_buffering=True)
os.chdir(r"D:\04.backtest\02.종가평균매매"); sys.path.insert(0, os.getcwd())
warnings.filterwarnings("ignore"); logging.disable(logging.CRITICAL)
import numpy as np
import pandas as pd
from manse_engine import preset_to_params, run_backtest, build_mode_frame
from common.pricedb import load_prices_hybrid
from strategies.manse import _MANSE_PRESETS

PR = {t: load_prices_hybrid(t) for t in ("SOXL", "TQQQ", "QQQ")}
DAYS = PR["SOXL"].index.intersection(PR["TQQQ"].index).intersection(PR["QQQ"].index)
LAST = len(DAYS) - 1
ix = lambda d: int(DAYS.searchsorted(pd.Timestamp(d)))
L, STEP = 126, 9
starts = list(range(ix("2012-01-03"), LAST - 125, STEP))

print(f"▶ 프리셋별 — 진입일 {len(starts)}개 (2012-01~, {STEP}거래일마다) · 선행 {L}일")
print("   프리셋                     | 60일: 차이 평균 · 승/패 · 최악 기존→선행 | 125일: 차이 평균 · 승/패 · 최악 기존→선행 · 하위5% 기존→선행 | 최악 MDD 기존→선행")
for pre in _MANSE_PRESETS:
    tk = pre.get("ticker") or "SOXL"
    try:
        p0 = preset_to_params(pre, tk, 50000.0)
        prices = {t: PR[t] for t in p0.needed_tickers()}
        mfr = build_mode_frame(p0, prices)
    except Exception as e:
        print(f"   {pre['label']}: 건너뜀 ({e})")
        continue
    t0 = time.time()

    def run(i_start, i_end):
        r = run_backtest(prices, preset_to_params(pre, tk, 50000.0), start=str(DAYS[i_start].date()),
                         end=str(DAYS[i_end].date()), mode_frame=mfr)
        df = r["df"]
        if "날짜" in df.columns:
            df = df.set_index("날짜")
        return df["총자산"].astype(float)

    def seg(v, a, b):
        x = v[(v.index >= DAYS[a]) & (v.index <= DAYS[b])]
        return x.iloc[-1] / x.iloc[0] - 1, float((x / x.cummax() - 1).min())

    out = {60: ([], []), 125: ([], [])}
    for i in starts:
        vf = run(i, i + 125); vp = run(i - L, i + 125)
        for H in (60, 125):
            out[H][0].append(seg(vf, i, i + H)); out[H][1].append(seg(vp, i, i + H))
    txt = []
    for H in (60, 125):
        F, P = np.array(out[H][0]), np.array(out[H][1])
        d = P[:, 0] - F[:, 0]
        s = f"{d.mean()*100:+5.2f}%p · {(d>0.005).mean()*100:3.0f}/{(d<-0.005).mean()*100:3.0f} · {F[:,0].min()*100:+6.1f}→{P[:,0].min()*100:+6.1f}%"
        if H == 125:
            s += f" · {np.quantile(F[:,0],.05)*100:+6.1f}→{np.quantile(P[:,0],.05)*100:+6.1f}% | {F[:,1].min()*100:6.1f}→{P[:,1].min()*100:6.1f}%"
        txt.append(s)
    print(f"   {pre['label'][:22]:22} ({tk}) | {txt[0]} | {txt[1]}   [{time.time()-t0:.0f}초]")
