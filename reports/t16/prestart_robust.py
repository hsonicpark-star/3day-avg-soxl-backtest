"""'가상 선행 진입'의 이점이 진짜 구조인지, 프리셋 값이 2011년 시작 경로에 맞춰져서 생긴 것인지 점검.

A) 노출 차이: 오래 돌린 모델은 복리 보정(이익 0.67 · 손실 0.44) 때문에 시드가 총자산과 달라진다 → 2티어 보유일의 주식 비중
B) 파라미터를 흔든 변형들에서도 '선행(6개월) > 기존' 이 유지되는가 (H=125일 · 진입일 9거래일마다 · 2012~)
수수료 0 · $50,000.
"""
import os, sys, copy, time, warnings, logging
sys.stdout.reconfigure(encoding="utf-8", line_buffering=True)
os.chdir(r"D:\04.backtest\02.종가평균매매"); sys.path.insert(0, os.getcwd())
warnings.filterwarnings("ignore"); logging.disable(logging.CRITICAL)
import numpy as np
import pandas as pd
from manse_engine import preset_to_params, run_backtest, build_mode_frame
from common.pricedb import load_prices_hybrid
from strategies.manse import _MANSE_PRESETS

PR = {t: load_prices_hybrid(t) for t in ("SOXL", "QQQ")}
DAYS = PR["SOXL"].index
LAST = len(DAYS) - 1
BASE = [x for x in _MANSE_PRESETS if "2T-as" in x["label"]][0]
ix = lambda d: int(DAYS.searchsorted(pd.Timestamp(d)))


def variant(fn):
    pre = copy.deepcopy(BASE)
    pre["levels"] = {k: (s, a, b, c, [list(t) for t in tiers]) for k, (s, a, b, c, tiers) in pre["levels"].items()}
    fn(pre)
    pre["levels"] = {k: (s, a, b, c, [tuple(t) for t in tiers]) for k, (s, a, b, c, tiers) in pre["levels"].items()}
    return pre


def run(pre, mfr, i_start, i_end):
    r = run_backtest(PR, preset_to_params(pre, "SOXL", 50000.0), start=str(DAYS[i_start].date()),
                     end=str(DAYS[i_end].date()), mode_frame=mfr)
    df = r["df"]
    if "날짜" in df.columns:
        df = df.set_index("날짜")
    return df


def seg(df, i_from, i_to):
    v = df["총자산"].astype(float)
    a = v[(v.index >= DAYS[i_from]) & (v.index <= DAYS[i_to])]
    return a.iloc[-1] / a.iloc[0] - 1, float((a / a.cummax() - 1).min())


# ── A) 노출 ──────────────────────────────────────────────────────────────────
mfr0 = build_mode_frame(preset_to_params(BASE, "SOXL", 50000.0), PR)
df = run(BASE, mfr0, ix("2011-01-03"), LAST)
w = df["평가금"].astype(float) / df["총자산"].astype(float)
held = w[w > 0.2]
print("▶ A. 2티어 보유일의 주식 비중 (2011년부터 돌린 모델) — 연도별 중앙값 · 보유일 비율")
print("   " + " · ".join(f"{y} {g.median()*100:.0f}%" for y, g in held.groupby(held.index.year)))
print(f"   전체 중앙 {held.median()*100:.0f}% · 2티어를 든 날 {len(held)/len(w)*100:.0f}%")
fr = []
for i in range(ix("2024-01-02"), ix("2026-06-01"), 21):
    d2 = run(BASE, mfr0, i, i + 40)
    w2 = d2["평가금"].astype(float) / d2["총자산"].astype(float)
    fr.append(w2[w2 > 0.2].median())
print(f"   새로 시작한 모델의 첫 40일: 중앙 {np.nanmedian(fr)*100:.0f}%")


# ── B) 변형 ──────────────────────────────────────────────────────────────────
def t1_stop(dx):
    def f(p):
        for lv in p["levels"].values():
            lv[4][0][3] = max(2, lv[4][0][3] + dx)
    return f


def t1_sell(m):
    def f(p):
        for lv in p["levels"].values():
            lv[4][0][2] *= m
    return f


def t1_buy(m):
    def f(p):
        for lv in p["levels"].values():
            lv[4][0][1] *= m
    return f


def t2_buy(m):
    def f(p):
        for lv in p["levels"].values():
            lv[4][1][1] *= m
    return f


def t2_sell(m):
    def f(p):
        for lv in p["levels"].values():
            lv[4][1][2] *= m
    return f


def setk(**kw):
    def f(p):
        p.update(kw)
    return f


def rnd(seed, amp):
    def f(p):
        g = np.random.default_rng(seed)
        j = lambda x: x * (1 + g.uniform(-amp, amp))
        p["ma_days"] = int(round(j(p["ma_days"])))
        p["ma_low"] = j(p["ma_low"]); p["ma_high"] = j(p["ma_high"])
        p["profit_comp"] = min(1.0, j(p["profit_comp"])); p["loss_comp"] = min(1.0, j(p["loss_comp"]))
        for lv in p["levels"].values():
            lv[4][0][1] = j(lv[4][0][1]); lv[4][0][2] = j(lv[4][0][2])
            lv[4][0][3] = max(2, int(round(j(lv[4][0][3]))))
            lv[4][1][1] = j(lv[4][1][1]); lv[4][1][2] = j(lv[4][1][2])
    return f


VARS = [("기준 (프리셋 그대로)", lambda p: None),
        ("1티어 손절일 +2", t1_stop(2)), ("1티어 손절일 -2", t1_stop(-2)),
        ("1티어 손절일 +5", t1_stop(5)), ("1티어 손절일 -5", t1_stop(-5)),
        ("1티어 매도목표 x0.5", t1_sell(0.5)), ("1티어 매도목표 x1.5", t1_sell(1.5)),
        ("1티어 매수목표 x0.7", t1_buy(0.7)), ("1티어 매수목표 x1.3", t1_buy(1.3)),
        ("2티어 매수목표 x0.8", t2_buy(0.8)), ("2티어 매수목표 x1.2", t2_buy(1.2)),
        ("2티어 매도목표 x0.5", t2_sell(0.5)), ("2티어 매도목표 x2", t2_sell(2.0)),
        ("이평 100일", setk(ma_days=100)), ("이평 140일", setk(ma_days=140)),
        ("복리 100%/100%", setk(profit_comp=1.0, loss_comp=1.0)),
        ] + [(f"무작위 ±10% #{k+1}", rnd(100 + k, 0.10)) for k in range(6)] \
          + [(f"무작위 ±20% #{k+1}", rnd(200 + k, 0.20)) for k in range(4)]

H, L, STEP = 125, 126, 9
starts = [i for i in range(ix("2012-01-03"), LAST - H, STEP)]
print(f"\n▶ B. 파라미터 변형별 — 진입 후 {H}거래일 · 진입일 {len(starts)}개 · 선행 {L}일")
print("   변형                    전체기간 Calmar | 차이(선행-기존) 평균 · 승/패 | 최악 수익 기존→선행 | 하위5% 기존→선행 | 최악 MDD 기존→선행")
summ = []
t0 = time.time()
for nm, fn in VARS:
    pre = variant(fn)
    mfr = build_mode_frame(preset_to_params(pre, "SOXL", 50000.0), PR)
    full = run(pre, mfr, ix("2011-01-03"), LAST)["총자산"].astype(float)
    yrs = (full.index[-1] - full.index[0]).days / 365.25
    cal = ((full.iloc[-1] / full.iloc[0]) ** (1 / yrs) - 1) / abs((full / full.cummax() - 1).min())
    F, P = [], []
    for i in starts:
        F.append(seg(run(pre, mfr, i, i + H), i, i + H))
        P.append(seg(run(pre, mfr, i - L, i + H), i, i + H))
    F, P = np.array(F), np.array(P)
    d = P[:, 0] - F[:, 0]
    summ.append((nm, d.mean(), (d > 0.005).mean(), (d < -0.005).mean(), F[:, 0].min(), P[:, 0].min(), F[:, 1].min(), P[:, 1].min()))
    print(f"   {nm:20} {cal:5.2f} | {d.mean()*100:+6.2f}%p · {(d>0.005).mean()*100:3.0f}% / {(d<-0.005).mean()*100:3.0f}% | "
          f"{F[:,0].min()*100:+6.1f}% → {P[:,0].min()*100:+6.1f}% | {np.quantile(F[:,0],.05)*100:+6.1f}% → {np.quantile(P[:,0],.05)*100:+6.1f}% | "
          f"{F[:,1].min()*100:6.1f}% → {P[:,1].min()*100:6.1f}%")
S = summ[1:]
print(f"\n   변형 {len(S)}개 요약: 차이 평균이 양수 {sum(1 for s in S if s[1] > 0)}개 · 최악 수익이 선행 쪽이 나은 것 {sum(1 for s in S if s[5] > s[4])}개 · "
      f"최악 MDD 가 선행 쪽이 얕은 것 {sum(1 for s in S if s[7] > s[6])}개 | 차이 평균의 중앙 {np.median([s[1] for s in S])*100:+.2f}%p")
print(f"   ({time.time()-t0:.0f}초)")
