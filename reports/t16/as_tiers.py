"""2T-as 티어 해석 검증 — 각 장치를 하나씩 끄거나 바꿔 본다.

해석(커뮤니티): 2티어 = 과한 상승일을 거르는 필터 (매도목표 불필요 · 손절 1일 고정)
               1티어 = 2티어 가동 조건 (매수목표 = 대기 요건 · 매도목표/손절일수 = 리셋 요건)
               바닥 = 더 낮은 매수목표 · 중간 = 변동성이 커서 리셋이 까다로움
편도 수수료 0.023% · 2011~ . 실행: python as_tiers.py > as_tiers.txt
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
NEVER = 6000          # 손절일수 '없음' (데이터 길이보다 김)


def run(pre):
    p = replace(preset_to_params(pre, "SOXL", 50000.0), fee=FEE)
    r = run_backtest(PR, p, start="2011-01-03", end=END, mode_frame=build_mode_frame(p, PR))
    return r["df"], r["trades"]


def edit(fn):
    """fn(mode, tier_no, (w, buy, sell, stop)) → 새 튜플"""
    pre = copy.deepcopy(AS)
    lv = {}
    for name, (s, a, b, c, tiers) in pre["levels"].items():
        lv[name] = (s, a, b, c, [tuple(fn(name, k + 1, tuple(t))) for k, t in enumerate(tiers)])
    pre["levels"] = lv
    return pre


def stats(df):
    v = df["총자산"].astype(float)
    r = df["종가"].astype(float).pct_change()
    e = (df["평가금"].astype(float) / v).shift(1)
    s = v.pct_change()
    D = pd.DataFrame({"r": r, "e": e, "s": s}).dropna()
    yrs = (D.index[-1] - D.index[0]).days / 365.25
    cagr = float((v.iloc[-1] / v.iloc[0]) ** (1 / yrs) - 1)
    mdd = float((v / v.cummax() - 1).min())
    big = D["e"] > 0.4
    gap = D["r"][big].mean() - D["r"][~big].mean() if big.any() and (~big).any() else np.nan
    # 든 날 표시만 남기고 비중을 84% 로 맞춘 값 (수량 효과 제거 · 수수료 제외)
    x = np.where(big, 0.84, 0.0) * D["r"].values
    ncagr = float(np.exp(np.log1p(x).sum() / yrs) - 1)
    return cagr, mdd, big.mean(), D["e"][big].mean() if big.any() else np.nan, gap, ncagr


def line(name, pre):
    df, tr = run(pre)
    c, m, sh, w, g, nc = stats(df)
    t1 = tr[tr["티어"] == 1]
    print(f"   {name:34} CAGR {c*100:6.1f}% · MDD {m*100:6.1f}% · 든 날 {sh*100:4.1f}% (비중 {w*100:3.0f}%) · "
          f"든 날 − 쉰 날 {g*100:+.2f}%p · 비중 84% 환산 {nc*100:6.1f}% · 1티어 매매 {len(t1):3d}번")
    return df, tr


print(f"▶ 0. 기준 ({END} 까지 · 편도 {FEE*100:.3f}%)")
DF, TR = line("프리셋 그대로", AS)

print("\n▶ 1. 2티어 — 매도목표는 정말 필요 없나 · 손절 1일을 바꾸면")
line("2티어 매도목표 전부 20%", edit(lambda m, k, t: (t[0], t[1], 0.20, t[3]) if k == 2 else t))
line("2티어 매도목표 전부 0.01%", edit(lambda m, k, t: (t[0], t[1], 0.0001, t[3]) if k == 2 else t))
line("2티어 손절 2일", edit(lambda m, k, t: (t[0], t[1], t[2], 2) if k == 2 else t))
line("2티어 손절 3일", edit(lambda m, k, t: (t[0], t[1], t[2], 3) if k == 2 else t))

print("\n▶ 2. 2티어 매수목표 = 과열 필터 (값이 커질수록 수량은 1/(1+값) 로 줄어듦 → '비중 84% 환산' 으로 비교)")
for g in (0.02, 0.03, 0.045, 0.055, 0.065, 0.08, 0.10, 0.15, 0.30):
    line(f"2티어 매수목표 전 구간 {g*100:.1f}%", edit(lambda m, k, t, g=g: (t[0], g, t[2], t[3]) if k == 2 else t))

print("\n▶ 3. 1티어 = 리셋 장치 — 끄면")
line("1티어 리셋 없음 (매도목표·손절 끔)", edit(lambda m, k, t: (t[0], t[1], 10.0, NEVER) if k == 1 else t))
line("1티어 매도목표만 끔 (손절은 유지)", edit(lambda m, k, t: (t[0], t[1], 10.0, t[3]) if k == 1 else t))
line("1티어 손절만 끔 (매도목표 유지)", edit(lambda m, k, t: (t[0], t[1], t[2], NEVER) if k == 1 else t))
line("1티어 매수목표 30% (항상 재매수)", edit(lambda m, k, t: (t[0], 0.30, t[2], t[3]) if k == 1 else t))
line("필터·리셋 둘 다 끔 (순수 홀짝)", edit(lambda m, k, t: (t[0], 0.30, 10.0, NEVER) if k == 1 else (t[0], 0.30, t[2], t[3])))
line("리셋 없음 + 2티어 필터 유지", edit(lambda m, k, t: (t[0], 0.30, 10.0, NEVER) if k == 1 else t))

print("\n▶ 4. 1티어 값 하나씩")
for g in (0.005, 0.01, 0.02, 0.03, 0.05, 0.075, 0.10):
    line(f"1티어 매도목표 전 구간 {g*100:.1f}%", edit(lambda m, k, t, g=g: (t[0], t[1], g, t[3]) if k == 1 else t))
line("중간만 1티어 매도목표 1%", edit(lambda m, k, t: (t[0], t[1], 0.01, t[3]) if (k == 1 and m == "중간") else t))
line("바닥·천장만 1티어 매도목표 7.5%", edit(lambda m, k, t: (t[0], t[1], 0.075, t[3]) if (k == 1 and m != "중간") else t))
for d in (5, 10, 21, 40):
    line(f"1티어 손절 전 구간 {d}일", edit(lambda m, k, t, d=d: (t[0], t[1], t[2], d) if k == 1 else t))
for g in (0.01, 0.045, 0.05):
    line(f"1티어 매수목표 전 구간 {g*100:.1f}%", edit(lambda m, k, t, g=g: (t[0], g, t[2], t[3]) if k == 1 else t))

print("\n▶ 5. 구간 — 한 구간의 값을 전 구간에 쓰면")
for src in ("바닥", "중간", "천장"):
    T = AS["levels"][src][4]
    line(f"전 구간 = {src} 값", edit(lambda m, k, t, T=T: tuple(T[k - 1])))

print("\n▶ 6. 프리셋 그대로 — 구간별 실제 동작")
r = DF["종가"].astype(float).pct_change()
nxt = r.shift(-1)
e = (DF["평가금"].astype(float) / DF["총자산"].astype(float))
for mode in ("바닥", "중간", "천장"):
    M = DF["모드"] == mode
    t1 = TR[(TR["티어"] == 1) & (TR["구간"] == mode)]
    t2try = M & (DF["티어"] == 2)                       # 2티어 매수 시도일
    miss = t2try & DF["매수체결"].isna()
    fill = t2try & DF["매수체결"].notna()
    t1try = M & (DF["티어"] == 1)
    t1miss = t1try & DF["매수체결"].isna()
    ex = t1["청산"].value_counts().to_dict()
    print(f"   {mode}: {M.mean()*100:4.1f}% 의 날 · SOXL 일 변동성 {r[M].std()*100:.1f}%")
    print(f"      1티어 {len(t1)}번 (목표 {ex.get('목표', 0)} · 손절 {ex.get('MOC', 0)}) · 평균 보유 {t1['보유일'].mean():.1f}일 · 중앙 {t1['보유일'].median():.0f}일")
    print(f"      2티어 시도 {int(t2try.sum())}일 → 체결 {int(fill.sum())} · 불발 {int(miss.sum())} ({miss.sum()/max(t2try.sum(),1)*100:.0f}%)"
          f" | 다음 날 SOXL: 체결 후 {nxt[fill].mean()*100:+.2f}% · 불발 후 {nxt[miss].mean()*100:+.2f}%")
    print(f"      1티어 시도 {int(t1try.sum())}일 → 불발 {int(t1miss.sum())}")

print("\n▶ 7. 2티어를 산 날(=든 날의 전날)은 어떤 날이었나 — '돌파'인가")
buy2 = (DF["티어"] == 2) & DF["매수체결"].notna()
rb = r[buy2]
print(f"   매수일 {int(buy2.sum())}일 · 그날 SOXL 평균 {rb.mean()*100:+.2f}% · 내린 날 {(rb < 0).mean()*100:.0f}% · -5% 이하 {(rb <= -0.05).mean()*100:.0f}% · +3% 이상 {(rb >= 0.03).mean()*100:.0f}%")
for lo, hi, nm in ((-9, -0.05, "-5% 이하에 산 날"), (-0.05, 0, "-5~0% 에 산 날"), (0, 0.03, "0~+3% 에 산 날"), (0.03, 9, "+3% 이상에 산 날")):
    k = buy2 & (r >= lo) & (r < hi)
    print(f"      {nm}: {int(k.sum()):4d}일 · 다음 날(보유일) SOXL 평균 {nxt[k].mean()*100:+.2f}%")

print("\n▶ 8. 1티어 리셋(매도) 뒤 — 쉬게 되는 이틀")
sells = pd.to_datetime(TR[(TR["티어"] == 1) & TR["매도일"].notna()]["매도일"])
pos = DF.index.get_indexer(sells)
rv = r.values
ev = e.values
for k, nm in ((0, "리셋 당일"), (1, "다음 날"), (2, "2일 뒤"), (3, "3일 뒤"), (4, "4일 뒤")):
    ii = pos + k; ii = ii[ii < len(rv)]
    held = ev[ii - 1] > 0.4
    print(f"   {nm}: SOXL 평균 {np.nanmean(rv[ii])*100:+.2f}% · 그날 크게 들고 있던 비율 {held.mean()*100:.0f}%")
