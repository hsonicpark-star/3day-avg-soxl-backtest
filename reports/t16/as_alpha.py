"""이평-2T-as 의 수익은 어디서 나오나 — 분해.

노출 e_t = 전일 종가의 주식 비중. 전략 일수익 ≈ e_t x SOXL 일수익 r_t.
1) SOXL 자체: 산술평균 vs 기하평균 (변동성 손실)
2) 든 날 / 쉰 날의 SOXL 수익 — 날짜 선택이 얼마나 좋은가
3) 반사실: 같은 노출을 (a) 무작위로 섞기 (b) 하루씩 밀기 (c) 무조건 하루 걸러 (d) 항상 일정 비중
4) SOXL 일수익의 조건부 구조 (전날 등락 · 모드별)
5) 쉬는 날이 어떻게 정해지나 — 교대 / 매수 불발(전날 급등) / 스위치(1티어) 리셋
6) 모드별 · 연도별 기여, 상위 며칠에 얼마나 몰려 있나
편도 수수료 0.023% · 2011-01-03 부터 돌린 경로.
"""
import os, sys, warnings, logging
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
PRE = next(x for x in _MANSE_PRESETS if "2T-as" in x["label"])
p = replace(preset_to_params(PRE, "SOXL", 50000.0), fee=FEE)
res = run_backtest(PR, p, start="2011-01-03", end=END, mode_frame=build_mode_frame(p, PR))
df, tr = res["df"], res["trades"]
if "날짜" in df.columns:
    df = df.set_index("날짜")
v = df["총자산"].astype(float)
w = (df["평가금"].astype(float) / v)
c = df["종가"].astype(float)
r = c.pct_change()
e = w.shift(1)
s = v.pct_change()
D = pd.DataFrame({"r": r, "e": e, "s": s, "mode": df["모드"], "w": w}).dropna()
N = len(D); YRS = (D.index[-1] - D.index[0]).days / 365.25


def cagr_from(x):                       # 일수익 배열 → 연환산
    return float(np.exp(np.log1p(x).sum() / YRS) - 1)


def mdd_from(x):
    eq = np.cumprod(1 + x)
    return float((eq / np.maximum.accumulate(eq) - 1).min())


rr, ee, ss = D["r"].values, D["e"].values, D["s"].values
print(f"▶ 0. 기본 — {D.index[0].date()} ~ {D.index[-1].date()} ({N}일)")
print(f"   전략 실제: CAGR {cagr_from(ss)*100:.1f}% · MDD {mdd_from(ss)*100:.1f}%   |   e x r 로 다시 만든 값: CAGR {cagr_from(ee*rr)*100:.1f}% · MDD {mdd_from(ee*rr)*100:.1f}% (수수료 제외)")

print("\n▶ 1. SOXL 자체 — 왜 그냥 들고 있으면 안 되나")
print(f"   하루 평균(산술) {rr.mean()*100:+.3f}% · 표준편차 {rr.std()*100:.2f}% · 오른 날 {(rr>0).mean()*100:.1f}%")
print(f"   산술평균을 그대로 복리하면 연 {((1+rr.mean())**252-1)*100:.0f}% 인데 실제 보유 CAGR 은 {cagr_from(rr)*100:.1f}% — 변동성 손실(σ²/2 ≈ 하루 {rr.var()/2*100:.3f}%)이 대부분을 깎음")

big = ee > 0.5; small = (ee > 0.05) & ~big; flat = ee <= 0.05
print("\n▶ 2. 든 날 vs 쉰 날의 SOXL 일수익")
for nm, m in (("크게 든 날 (비중>50%)", big), ("조금 든 날 (5~50%)", small), ("쉰 날", flat)):
    x = rr[m]
    print(f"   {nm:18} {m.mean()*100:5.1f}% 의 날 · 평균 비중 {ee[m].mean()*100:4.0f}% · SOXL 평균 {x.mean()*100:+.3f}% · 중앙 {np.median(x)*100:+.2f}% · 오른 날 {(x>0).mean()*100:.1f}%"
          f" · 표준편차 {x.std()*100:.2f}% · -10% 이하 {int((x<=-0.10).sum())}번 · +10% 이상 {int((x>=0.10).sum())}번")
a, b = rr[big], rr[~big]
t = (a.mean() - b.mean()) / np.sqrt(a.var() / len(a) + b.var() / len(b))
print(f"   크게 든 날 − 나머지: 하루 {(a.mean()-b.mean())*100:+.3f}%p (t = {t:.1f})")
print(f"   SOXL 이 -10% 이하로 빠진 {int((rr<=-0.10).sum())}일 중 크게 들고 있던 날 {int(((rr<=-0.10)&big).sum())}일 · +10% 이상 오른 {int((rr>=0.10).sum())}일 중 {int(((rr>=0.10)&big).sum())}일")

print("\n▶ 3. 반사실 — 같은 노출을 다른 날에 썼다면 (수수료 제외)")
base = cagr_from(ee * rr)
g = np.random.default_rng(7)
mc = np.array([cagr_from(g.permutation(ee) * rr) for _ in range(3000)])
print(f"   (a) 노출을 무작위로 섞기 3,000번: CAGR 중앙 {np.median(mc)*100:.1f}% · 상위 5% {np.quantile(mc,.95)*100:.1f}% · 최고 {mc.max()*100:.1f}%  ←  실제 {base*100:.1f}% (실제 이상 {int((mc>=base).sum())}번)")
# 블록(20일) 단위로 섞기 — 국면별 노출은 유지, 날짜만 어긋나게
blk = 20
nb = N // blk
mc2 = []
for _ in range(2000):
    out = ee.copy()
    for k in range(nb):
        seg = out[k * blk:(k + 1) * blk]
        out[k * blk:(k + 1) * blk] = np.roll(seg, g.integers(1, blk))
    mc2.append(cagr_from(out * rr))
mc2 = np.array(mc2)
print(f"   (a') 20일 구간 안에서만 날짜를 돌리기 2,000번 (국면별 노출 유지): 중앙 {np.median(mc2)*100:.1f}% · 상위 5% {np.quantile(mc2,.95)*100:.1f}% · 최고 {mc2.max()*100:.1f}% (실제 이상 {int((mc2>=base).sum())}번)")
print("   (b) 노출을 k일 밀기: " + " · ".join(f"{k:+d}일 {cagr_from(np.roll(ee, k)[max(k,0):N+min(k,0)] * rr[max(k,0):N+min(k,0)])*100:.0f}%" for k in (-3, -2, -1, 1, 2, 3, 4, 5)))
eb = ee[big].mean()
alt0 = np.where(np.arange(N) % 2 == 0, eb, 0.0); alt1 = np.where(np.arange(N) % 2 == 1, eb, 0.0)
print(f"   (c) 무조건 하루 걸러 {eb*100:.0f}% 보유: 짝수날 CAGR {cagr_from(alt0*rr)*100:.1f}% (MDD {mdd_from(alt0*rr)*100:.0f}%) · 홀수날 {cagr_from(alt1*rr)*100:.1f}% (MDD {mdd_from(alt1*rr)*100:.0f}%)")
for k in (ee.mean(), 0.5, 1.0):
    print(f"   (d) 매일 {k*100:.0f}% 비중 유지: CAGR {cagr_from(k*rr)*100:.1f}% · MDD {mdd_from(k*rr)*100:.0f}%")

print("\n▶ 4. SOXL 일수익의 구조 — 전날에 따라 다음 날이 다른가")
prev = np.roll(rr, 1); ok = np.arange(N) > 0
print(f"   1일 자기상관 {np.corrcoef(rr[1:], rr[:-1])[0,1]:+.3f} · 2일 {np.corrcoef(rr[2:], rr[:-2])[0,1]:+.3f}")
for nm, m in (("전날 +5% 이상", prev >= 0.05), ("전날 0~+5%", (prev >= 0) & (prev < 0.05)), ("전날 -5~0%", (prev < 0) & (prev > -0.05)), ("전날 -5% 이하", prev <= -0.05)):
    m = m & ok
    print(f"   {nm:12} {int(m.sum()):4}일 · 다음 날 평균 {rr[m].mean()*100:+.3f}% · 오른 날 {(rr[m]>0).mean()*100:.0f}% | 그중 크게 든 날 {big[m].mean()*100:.0f}% (든 날 평균 {rr[m & big].mean()*100:+.3f}% · 쉰 날 평균 {rr[m & ~big].mean()*100:+.3f}%)")

print("\n▶ 5. 모드별 (QQQ 120일선 이격)")
for md in ("바닥", "중간", "천장"):
    m = (D["mode"] == md).values
    if not m.any():
        continue
    contrib = np.log1p(ee[m] * rr[m]).sum() / np.log1p(ee * rr).sum()
    print(f"   {md}: {m.mean()*100:4.1f}% 의 날 · SOXL 평균 {rr[m].mean()*100:+.3f}% (표준편차 {rr[m].std()*100:.1f}%) · 크게 든 날 {big[m].mean()*100:.0f}%"
          f" · 든 날 평균 {rr[m & big].mean()*100:+.3f}% vs 쉰 날 {rr[m & ~big].mean()*100:+.3f}% · 전체 로그수익 기여 {contrib*100:.0f}%"
          f" · 이 모드만의 CAGR 환산: 전략 {(np.exp(np.log1p(ee[m]*rr[m]).sum()/YRS)-1)*100:.0f}% / SOXL 보유 {(np.exp(np.log1p(rr[m]).sum()/YRS)-1)*100:.0f}%")

# ── 6) 쉬는 날의 이유 ──
t1 = pd.Series(False, index=df.index)
for _, x in tr[tr["티어"] == 1].iterrows():
    a_ = pd.Timestamp(x["매수일"]); b_ = pd.Timestamp(x["매도일"]) if pd.notna(x["매도일"]) else df.index[-1] + pd.Timedelta(days=1)
    t1[(t1.index >= a_) & (t1.index < b_)] = True
t1 = t1.reindex(D.index).values                       # 그날 종가에 1티어를 들고 있나
t1_prev = np.roll(t1, 1); big_prev = np.roll(big, 1); r_prev = prev
notbig = ~big
cat = np.full(N, "", dtype=object)
cat[notbig & big_prev] = "교대 (전날 들었음)"
cat[notbig & ~big_prev & ~t1_prev] = "스위치 리셋 (전날 1티어 없음)"
cat[notbig & ~big_prev & t1_prev & (r_prev > 0.04)] = "매수 불발 (전날 급등)"
cat[notbig & ~big_prev & t1_prev & (r_prev <= 0.04)] = "기타"
print("\n▶ 6. 크게 들지 않은 날은 왜 쉬었나 — 그날의 SOXL 수익")
for k in ("교대 (전날 들었음)", "스위치 리셋 (전날 1티어 없음)", "매수 불발 (전날 급등)", "기타"):
    m = cat == k
    if m.any():
        print(f"   {k:22} {int(m.sum()):4}일 ({m.mean()*100:4.1f}%) · SOXL 평균 {rr[m].mean()*100:+.3f}% · 오른 날 {(rr[m]>0).mean()*100:.0f}% · 합계 로그수익 {np.log1p(rr[m]).sum()*100:+.0f}%p · -10% 이하 {int((rr[m]<=-0.10).sum())}번")
runs = []
k = 0
for x in big:
    if x:
        k += 1
    elif k:
        runs.append(k); k = 0
print("   연속으로 크게 든 일수 분포: " + " · ".join(f"{n}일 {runs.count(n)}번" for n in sorted(set(runs))[:6]))
ext = notbig & ~big_prev
print(f"   '교대'가 아닌 추가 휴식 {int(ext.sum())}일의 SOXL 평균 {rr[ext].mean()*100:+.3f}% vs 교대 휴식 {rr[notbig & big_prev].mean()*100:+.3f}% vs 든 날 {rr[big].mean()*100:+.3f}%")
tt = tr[tr["티어"] == 1]
ex = tt["청산"].value_counts().to_dict()
print(f"   1티어(스위치) 매매 {len(tt)}번 — 청산 사유 {ex} · 평균 보유 {tt['보유일'].mean():.1f}일")

print("\n▶ 7. 몰림 — 며칠이 수익을 만들었나")
lg = np.log1p(ee * rr); tot = lg.sum()
order = np.argsort(lg)[::-1]
for n in (10, 20, 50, 100):
    rest = np.delete(ee * rr, order[:n])
    print(f"   상위 {n}일이 전체 로그수익의 {lg[order[:n]].sum()/tot*100:.0f}% · 그 날들을 빼면 CAGR {(np.exp(np.log1p(rest).sum()/YRS)-1)*100:.0f}%")
print("   연도별 — 전략 / SOXL 보유 / 크게 든 날 SOXL 평균 − 쉰 날 평균")
for y in sorted(set(D.index.year)):
    m = (D.index.year == y)
    dv = rr[m & big].mean() - rr[m & ~big].mean() if (m & big).any() and (m & ~big).any() else np.nan
    print(f"     {y}  {(np.exp(np.log1p(ss[m]).sum())-1)*100:+7.0f}% / {(np.exp(np.log1p(rr[m]).sum())-1)*100:+6.0f}% / {dv*100:+.2f}%p")
