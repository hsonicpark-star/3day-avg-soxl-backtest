"""'가상 선행 진입' 검증 — 2T-as 를 오늘 새로 시작(기존 진입)하는 것과,
L 거래일 전에 시작한 셈 치고 그 모델에 오늘 합류(가상 선행)하는 것의 비교.

  기존 진입(D)  = D 에 시작한 백테스트의 D→D+H 수익
  가상 선행(D)  = D-L 에 시작한 백테스트의 D→D+H 수익 (D 종가에 모델 보유 비중을 그대로 맞춰 합류한다고 가정)

1) 그림 재현: 2026 하반기 9개 날짜 (선행 6개월 = 126거래일) · 시작 ~ 최신
2) 2026 하반기 모든 날짜 (105개) — 고른 9개가 아니라 전부
3) 전체 기간(2012~): 진입일을 3거래일마다, H = 60 / 125 / 250 거래일
4) 선행 길이별 (1·3·6·12개월 · 2011년부터)
수수료 0 · $50,000.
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

PR = {t: load_prices_hybrid(t) for t in ("SOXL", "QQQ")}
END = str(min(PR[t].index[-1] for t in PR).date())
DAYS = PR["SOXL"].index
PRE = [x for x in _MANSE_PRESETS if "2T-as" in x["label"]][0]
MFR = build_mode_frame(preset_to_params(PRE, "SOXL", 50000.0), PR)
CACHE = {}


def eq(i_start, i_end):
    """DAYS[i_start] 에 시작해 DAYS[i_end] 까지 — 총자산·주식비중 (캐시: 같은 시작이면 더 긴 쪽 재사용)."""
    c = CACHE.get(i_start)
    if c is not None and c[0] >= i_end:
        return c[1], c[2]
    r = run_backtest(PR, preset_to_params(PRE, "SOXL", 50000.0), start=str(DAYS[i_start].date()),
                     end=str(DAYS[i_end].date()), mode_frame=MFR)
    df = r["df"]
    if "날짜" in df.columns:
        df = df.set_index("날짜")
    v = df["총자산"].astype(float); w = (df["평가금"].astype(float) / v)
    CACHE[i_start] = (i_end, v, w)
    return v, w


def ret(i_start, i_from, i_to):
    v, _ = eq(i_start, i_to)
    a = v[v.index >= DAYS[i_from]]
    a = a[a.index <= DAYS[i_to]]
    return a.iloc[-1] / a.iloc[0] - 1, float((a / a.cummax() - 1).min())


LAST = len(DAYS) - 1
ix = lambda d: int(DAYS.searchsorted(pd.Timestamp(d)))

# ── 1) 그림 재현 ─────────────────────────────────────────────────────────────
print(f"▶ 1. 그림 재현 — 진입일 ~ {END} · 선행 6개월(126거래일)")
print("   진입일       기존 진입 (MDD)      가상 선행 (MDD)      그림 값(기존 / 선행)")
PIC = {"2026-09-10": (14.4, 56.7), "2026-09-24": (23.5, 35.2), "2026-09-29": (27.2, 31.2),
       "2026-10-06": (-73.6, 22.8), "2026-10-08": (-71.3, 26.7), "2026-10-12": (-63.8, 28.8),
       "2026-11-05": (-31.4, 44.5), "2026-11-11": (-31.4, 15.2), "2026-11-12": (-31.4, 15.2)}
for d, (pa, pb) in PIC.items():
    i = ix(d)
    f, fm = ret(i, i, LAST); p, pm = ret(i - 126, i, LAST)
    print(f"   {d}  {f*100:+7.1f}% ({fm*100:5.1f}%)   {p*100:+7.1f}% ({pm*100:5.1f}%)   {pa:+.1f} / {pb:+.1f}")

# ── 2) 2026 하반기 전체 ──────────────────────────────────────────────────────
i0, i1 = ix("2026-07-01"), ix("2026-11-27")
F, P, FM, PM, same = [], [], [], [], []
for i in range(i0, i1 + 1):
    f, fm = ret(i, i, LAST); p, pm = ret(i - 126, i, LAST)
    F.append(f); P.append(p); FM.append(fm); PM.append(pm)
F, P, FM, PM = map(np.array, (F, P, FM, PM))
D = P - F
print(f"\n▶ 2. 2026 하반기 모든 진입일 ({len(F)}개) — 진입일 ~ {END}")
print(f"   기존 진입   최악 {F.min()*100:+.1f}% · 하위10% {np.quantile(F,.1)*100:+.1f}% · 중앙 {np.median(F)*100:+.1f}% · 최고 {F.max()*100:+.1f}% · 손실 {int((F<0).sum())}개 · 최악 MDD {FM.min()*100:.1f}%")
print(f"   가상 선행   최악 {P.min()*100:+.1f}% · 하위10% {np.quantile(P,.1)*100:+.1f}% · 중앙 {np.median(P)*100:+.1f}% · 최고 {P.max()*100:+.1f}% · 손실 {int((P<0).sum())}개 · 최악 MDD {PM.min()*100:.1f}%")
print(f"   선행이 나은 날 {int((D>0.005).sum())} · 같은 날(±0.5%p) {int((np.abs(D)<=0.005).sum())} · 기존이 나은 날 {int((D<-0.005).sum())}"
      f" | 차이(선행-기존) 평균 {D.mean()*100:+.1f}%p · 중앙 {np.median(D)*100:+.1f}%p")
for m in (7, 8, 9, 10, 11):
    k = np.array([DAYS[i].month == m for i in range(i0, i1 + 1)])
    print(f"     {m:2}월 ({int(k.sum())}일)  기존 평균 {F[k].mean()*100:+7.1f}% (최악 {F[k].min()*100:+.1f}%) · 선행 평균 {P[k].mean()*100:+7.1f}% (최악 {P[k].min()*100:+.1f}%)"
          f" · 선행 승 {int((D[k]>0.005).sum())} / 패 {int((D[k]<-0.005).sum())}")

# ── 3) 전체 기간 ─────────────────────────────────────────────────────────────
print("\n▶ 3. 전체 기간 — 진입일 2012-01 ~ (3거래일마다), 진입 후 H 거래일 수익 · 선행 6개월(126일)")
t0 = time.time()
STEP = 3
starts = list(range(ix("2012-01-03"), LAST - 60, STEP))
RES = {}
for H in (60, 125, 250):
    rows = []
    for i in starts:
        if i + H > LAST:
            break
        f, fm = ret(i, i, i + H); p, pm = ret(i - 126, i, i + H)
        rows.append((DAYS[i], f, p, fm, pm))
    R = pd.DataFrame(rows, columns=["d", "f", "p", "fm", "pm"]); RES[H] = R
    d = R["p"] - R["f"]
    n = len(R)
    print(f"  H={H:3}일 ({n}개 진입일)")
    print(f"     기존 진입  평균 {R['f'].mean()*100:+6.1f}% · 중앙 {R['f'].median()*100:+6.1f}% · 하위5% {R['f'].quantile(.05)*100:+6.1f}% · 최악 {R['f'].min()*100:+6.1f}% · 손실 {(R['f']<0).mean()*100:4.1f}% · MDD 최악 {R['fm'].min()*100:.1f}% (하위5% {R['fm'].quantile(.05)*100:.1f}%)")
    print(f"     가상 선행  평균 {R['p'].mean()*100:+6.1f}% · 중앙 {R['p'].median()*100:+6.1f}% · 하위5% {R['p'].quantile(.05)*100:+6.1f}% · 최악 {R['p'].min()*100:+6.1f}% · 손실 {(R['p']<0).mean()*100:4.1f}% · MDD 최악 {R['pm'].min()*100:.1f}% (하위5% {R['pm'].quantile(.05)*100:.1f}%)")
    print(f"     선행 승 {(d>0.005).mean()*100:4.1f}% · 같음 {(d.abs()<=0.005).mean()*100:4.1f}% · 패 {(d<-0.005).mean()*100:4.1f}%"
          f" | 차이 평균 {d.mean()*100:+.2f}%p · 중앙 {d.median()*100:+.2f}%p · 선행이 20%p↑ 나은 경우 {(d>0.2).mean()*100:.1f}% · 20%p↑ 못한 경우 {(d<-0.2).mean()*100:.1f}%")
print(f"   ({time.time()-t0:.0f}초)")
R = RES[125]; R["y"] = R["d"].dt.year; R["x"] = R["p"] - R["f"]
print("  연도별 (H=125일) — 차이(선행-기존) 평균 · 선행 승/패 · 기존 최악 / 선행 최악")
for y, g in R.groupby("y"):
    print(f"     {y}  {g['x'].mean()*100:+6.1f}%p · 승 {int((g['x']>0.005).sum()):3} / 패 {int((g['x']<-0.005).sum()):3} (총 {len(g)})"
          f" · 기존 최악 {g['f'].min()*100:+6.1f}% / 선행 최악 {g['p'].min()*100:+6.1f}%")
# 2026 하반기를 뺀 나머지
for H in (60, 125):
    R = RES[H]; g = R[R["d"] < "2026-06-01"]; d = g["p"] - g["f"]
    print(f"  2026 하반기 진입 제외 (H={H}): 차이 평균 {d.mean()*100:+.2f}%p · 승 {(d>0.005).mean()*100:.1f}% / 패 {(d<-0.005).mean()*100:.1f}%"
          f" · 기존 최악 {g['f'].min()*100:+.1f}% / 선행 최악 {g['p'].min()*100:+.1f}%")

# ── 4) 선행 길이별 ───────────────────────────────────────────────────────────
print("\n▶ 4. 선행 길이별 — H=125일, 전체 기간 (진입일 9거래일마다) + 2026 하반기(시작~최신)")
sub = starts[::3]
base_i = ix("2011-01-03")
for nm, L in (("기존(0)", 0), ("1일", 1), ("2일", 2), ("5일", 5), ("1개월", 21), ("3개월", 63), ("6개월", 126), ("12개월", 252), ("2011년부터", None)):
    a = []
    for i in sub:
        if i + 125 > LAST:
            break
        s = base_i if L is None else i - L
        a.append(ret(s, i, i + 125))
    a = np.array(a)
    h = np.array([ret(base_i if L is None else i - L, i, LAST)[0] for i in range(i0, i1 + 1)])
    print(f"   {nm:9} 전체: 평균 {a[:,0].mean()*100:+6.1f}% · 하위5% {np.quantile(a[:,0],.05)*100:+6.1f}% · 최악 {a[:,0].min()*100:+6.1f}% · MDD 최악 {a[:,1].min()*100:.1f}%"
          f" | 2026 하반기: 평균 {h.mean()*100:+6.1f}% · 최악 {h.min()*100:+6.1f}% · 손실 {int((h<0).sum())}/{len(h)}")
