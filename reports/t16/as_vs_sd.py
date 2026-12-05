"""이평-2T-as 는 독보적인가 · 표준편차매매 자금 일부를 옮기면 — 비교 분석.

A) 단독 비교: 만능(2T-as·4일·16분할) vs 표준편차 프리셋(+로컬 설정값) — 전체/2016~/연도별/2026 급락
B) 강건성: 파라미터 무작위 ±10% 이웃 30개 — Calmar · 2026 수익 · 급락 구간 MDD 분포
C) 표준편차 + 2T-as 비중별 조합 (연 1회 리밸런싱) + 2T-as 가 이웃 값처럼 나올 때의 조합
2T-as 는 2011-01-03 부터 돌린 경로 (= 가상 선행 계좌가 따르는 경로).
수수료: 인자로 편도 수수료율(예: 0.00023) — 없으면 0. 만능은 엔진 fee, 표준편차는 엔진에 수수료가 없어
        일별 매매대금 x 수수료(+매도 SEC)를 그날 수익률에서 빼는 근사.
만능: 로컬 DB 무조정 종가 · 표준편차: 야후 조정 종가 (각 전략의 앱 기준).
"""
import os, sys, copy, warnings, logging
from dataclasses import replace
sys.stdout.reconfigure(encoding="utf-8", line_buffering=True)
os.chdir(r"D:\04.backtest\02.종가평균매매"); sys.path.insert(0, os.getcwd()); sys.path.insert(0, os.path.join(os.getcwd(), "scripts"))
warnings.filterwarnings("ignore"); logging.disable(logging.CRITICAL)
import numpy as np
import pandas as pd
import stdev_engine as E
from manse_engine import preset_to_params, run_backtest, build_mode_frame, combo_equity
from common.pricedb import load_prices_hybrid
from strategies.manse import _MANSE_PRESETS
from update_preset_stats import load_adjusted, extract_literal

PR = {t: load_prices_hybrid(t) for t in ("SOXL", "QQQ")}
ADJ = load_adjusted("SOXL")[["Close"]]
START = "2011-01-03"
END = min(PR["SOXL"].index[-1], PR["QQQ"].index[-1], ADJ.index[-1])
CR0, CR1 = "2026-10-05", "2026-11-20"          # 급락 구간
FEE = float(sys.argv[1]) if len(sys.argv) > 1 else 0.0
SEC = 2.78e-5


def manse_eq(pre):
    p = replace(preset_to_params(pre, "SOXL", 50000.0), fee=FEE)
    r = run_backtest(PR, p, start=START, end=str(END.date()), mode_frame=build_mode_frame(p, PR))
    df = r["df"]
    if "날짜" in df.columns:
        df = df.set_index("날짜")
    return df["총자산"].astype(float)


def sd_eq(p):
    r = E.run_backtest_stdev(ADJ, START, str(END.date()), sigma_period=int(p["sigma_period"]), k_buy=p["k_buy"],
                             k_sell=p["k_sell"], sell_ratio=p["sell_ratio"], divisions=int(p["divisions"]),
                             renewal=int(p["renewal"]), pcr=1.0, lcr=1.0, initial_capital=50000.0,
                             return_history=FEE > 0, vreg=E.sd_vreg(p.get("vreg", "")))
    v = pd.Series(r["assets"], index=r["dates"]).dropna().astype(float)
    if FEE <= 0:
        return v
    h = r["history"]
    hi = pd.to_datetime(h["날짜"])
    px = pd.to_numeric(h["종가"], errors="coerce").fillna(0.0).values
    bq = pd.to_numeric(h["매수량"], errors="coerce").fillna(0.0).values
    sq = pd.to_numeric(h["매도량"], errors="coerce").fillna(0.0).values
    cost = pd.Series((bq + sq) * px * FEE + sq * px * SEC, index=hi).groupby(level=0).sum().reindex(v.index).fillna(0.0)
    ret = v.pct_change().fillna(0.0) - cost / v.shift(1).fillna(v.iloc[0])
    return v.iloc[0] * (1.0 + ret).cumprod()


def st(v, a=None, b=None):
    if a is not None:
        v = v[v.index >= a]
    if b is not None:
        v = v[v.index <= b]
    yrs = (v.index[-1] - v.index[0]).days / 365.25
    c = (v.iloc[-1] / v.iloc[0]) ** (1 / yrs) - 1
    m = float((v / v.cummax() - 1).min())
    return c, m, c / abs(m)


def yret(v, y):
    """연 수익률 — 전년 말 대비."""
    prev = v[v.index.year < y]; cur = v[v.index.year == y]
    if not len(prev) or not len(cur):
        return np.nan
    return cur.iloc[-1] / prev.iloc[-1] - 1


def ymdd(v, y):
    prev = v[v.index.year < y]
    w = pd.concat([prev.iloc[[-1]], v[v.index.year == y]])
    return float((w / w.cummax() - 1).min())


def win(v, a, b):
    w = v[(v.index >= a) & (v.index <= b)]
    return w.iloc[-1] / w.iloc[0] - 1, float((w / w.cummax() - 1).min())


MP = {x["label"]: x for x in _MANSE_PRESETS}
AS = next(x for x in _MANSE_PRESETS if "2T-as" in x["label"])
SD = {p["label"]: p for p in extract_literal("strategies/stdev.py", "_SD_PRESETS_DB")["SOXL"]}
SD["내 설정(로컬)"] = {"sigma_period": 2, "k_buy": 0.65, "k_sell": 0.45, "sell_ratio": 85.0, "divisions": 5, "renewal": 5}

EQ = {"만능 2T-as": manse_eq(AS),
      "만능 4일": manse_eq(next(x for x in _MANSE_PRESETS if "(4일)" in x["label"])),
      "만능 16분할": manse_eq(next(x for x in _MANSE_PRESETS if "16분할" in x["label"]))}
for k in ("공격형", "균형형", "안정형", "공격형V", "균형형V", "내 설정(로컬)"):
    EQ["표준편차 " + k] = sd_eq(SD[k])
idx = None
for v in EQ.values():
    idx = v.index if idx is None else idx.intersection(v.index)
EQ = {k: v.reindex(idx) for k, v in EQ.items()}

print(f"▶ A. 단독 비교 ({START} ~ {END.date()} · SOXL · 편도 수수료 {FEE*100:.3f}%)")
print("   전략               | 전체 CAGR · MDD · Calmar | 2016~ Calmar | 2022    2023    2024    2025    2026  | 2026 MDD | 급락(10/5~11/20) 수익·MDD | 7/1~ 수익")
for k, v in EQ.items():
    c, m, cal = st(v); c16, m16, cal16 = st(v, "2016-01-01")
    ys = " ".join(f"{yret(v, y)*100:+6.0f}%" for y in (2022, 2023, 2024, 2025, 2026))
    cr, cm = win(v, CR0, CR1); h2, _ = win(v, "2026-07-01", str(END.date()))
    print(f"   {k:16} | {c*100:5.1f}% · {m*100:6.1f}% · {cal:4.2f} | {cal16:4.2f} | {ys} | {ymdd(v, 2026)*100:6.1f}% | {cr*100:+6.1f}% · {cm*100:6.1f}% | {h2*100:+6.1f}%")
bh = ADJ["Close"].reindex(idx)
print(f"   {'SOXL 보유':16} | {st(bh)[0]*100:5.1f}% · {st(bh)[1]*100:6.1f}% · {st(bh)[2]:4.2f} | {st(bh, '2016-01-01')[2]:4.2f} | "
      + " ".join(f"{yret(bh, y)*100:+6.0f}%" for y in (2022, 2023, 2024, 2025, 2026))
      + f" | {ymdd(bh, 2026)*100:6.1f}% | {win(bh, CR0, CR1)[0]*100:+6.1f}% · {win(bh, CR0, CR1)[1]*100:6.1f}% | {win(bh, '2026-07-01', str(END.date()))[0]*100:+6.1f}%")

R = pd.DataFrame({k: v.pct_change() for k, v in EQ.items()}).dropna()
print("\n   일별 수익 상관 (2T-as 와): " + " · ".join(f"{k.replace('표준편차 ', 'SD ')} {R['만능 2T-as'].corr(R[k]):.2f}" for k in EQ if k != "만능 2T-as"))


# ── B) 강건성 ────────────────────────────────────────────────────────────────
def as_neighbor(seed, amp):
    pre = copy.deepcopy(AS)
    g = np.random.default_rng(seed)
    j = lambda x: x * (1 + g.uniform(-amp, amp))
    pre["ma_days"] = int(round(j(pre["ma_days"])))
    pre["ma_low"] = j(pre["ma_low"]); pre["ma_high"] = j(pre["ma_high"])
    pre["profit_comp"] = min(1.0, j(pre["profit_comp"])); pre["loss_comp"] = min(1.0, j(pre["loss_comp"]))
    lv2 = {}
    for name, (s, a, b, c, tiers) in pre["levels"].items():
        t = [list(x) for x in tiers]
        t[0][1] = j(t[0][1]); t[0][2] = j(t[0][2]); t[0][3] = max(2, int(round(j(t[0][3]))))
        t[1][1] = j(t[1][1]); t[1][2] = j(t[1][2])
        lv2[name] = (s, a, b, c, [tuple(x) for x in t])
    pre["levels"] = lv2
    return pre


def sd_neighbor(p, seed, amp):
    g = np.random.default_rng(seed)
    q = dict(p)
    for k in ("k_buy", "k_sell", "sell_ratio"):
        q[k] = p[k] * (1 + g.uniform(-amp, amp))
    q["sell_ratio"] = min(100.0, q["sell_ratio"])
    for k in ("divisions", "renewal"):                 # 정수 값은 ±1 (확률 1/3 씩)
        q[k] = max(2, int(p[k]) + int(g.integers(-1, 2)))
    return q


def robust(name, base_eq, gen, n=30):
    rows = []
    for s in range(n):
        v = gen(s).reindex(idx).dropna()
        c, m, cal = st(v); _, _, cal16 = st(v, "2016-01-01")
        rows.append((cal, cal16, m, yret(v, 2026), win(v, CR0, CR1)[1], ymdd(v, 2026)))
    A = np.array(rows)
    b = (st(base_eq)[2], st(base_eq, "2016-01-01")[2], st(base_eq)[1], yret(base_eq, 2026), win(base_eq, CR0, CR1)[1], ymdd(base_eq, 2026))
    med = np.median(A, axis=0)
    print(f"   {name:16} | Calmar 기준 {b[0]:4.2f} → 이웃 중앙 {med[0]:4.2f} (최저 {A[:,0].min():4.2f}, 기준의 70% 이상 {int((A[:,0] >= 0.7*b[0]).sum())}/{n})"
          f" | 전체 MDD {b[2]*100:5.1f}% → 중앙 {med[2]*100:5.1f}% (최악 {A[:,2].min()*100:5.1f}%)"
          f" | 2026 수익 {b[3]*100:+5.0f}% → 중앙 {med[3]*100:+5.0f}% (최저 {A[:,3].min()*100:+5.0f}%)"
          f" | 급락 MDD {b[4]*100:5.1f}% → 중앙 {med[4]*100:5.1f}% (최악 {A[:,4].min()*100:5.1f}%)")
    return A


print("\n▶ B. 강건성 — 파라미터 무작위 ±10% 이웃 30개 (전체 기간 Calmar · 전체 MDD · 2026 수익 · 급락 10/5~11/20 MDD)")
NB = {}
A_as = robust("만능 2T-as", EQ["만능 2T-as"], lambda s: NB.setdefault(s, manse_eq(as_neighbor(1000 + s, 0.10))))
robust("만능 2T-as ±5%", EQ["만능 2T-as"], lambda s: manse_eq(as_neighbor(2000 + s, 0.05)))
for k in ("공격형", "균형형", "균형형V", "공격형V", "내 설정(로컬)"):
    robust("표준편차 " + k, EQ["표준편차 " + k], lambda s, k=k: sd_eq(sd_neighbor(SD[k], 3000 + s, 0.10)))

# ── C) 조합 ──────────────────────────────────────────────────────────────────
print("\n▶ C. 표준편차 + 2T-as 비중별 (연 1회 리밸런싱) — 전체 CAGR · MDD · Calmar | 2026 수익 · 2026 MDD | 급락 MDD")
for k in ("균형형V", "공격형V", "균형형", "내 설정(로컬)"):
    sd = EQ["표준편차 " + k]
    print(f"  표준편차 {k} : 2T-as")
    for w in (0.0, 0.1, 0.2, 0.3, 0.5, 1.0):
        v = combo_equity({"sd": sd, "as": EQ["만능 2T-as"]}, {"sd": 1 - w, "as": w}, "Y")
        c, m, cal = st(v)
        line = f"     {int((1-w)*100):3}:{int(w*100):<3} {c*100:5.1f}% · {m*100:6.1f}% · {cal:4.2f} | {yret(v, 2026)*100:+6.1f}% · {ymdd(v, 2026)*100:6.1f}% | {win(v, CR0, CR1)[1]*100:6.1f}%"
        if 0 < w < 1:                       # 2T-as 가 이웃 값처럼 나올 때
            cs = []
            for s, nv in NB.items():
                u = combo_equity({"sd": sd, "as": nv.reindex(idx)}, {"sd": 1 - w, "as": w}, "Y")
                cs.append(st(u))
            cs = np.array(cs)
            line += f"   ← 2T-as 가 ±10% 이웃일 때: Calmar 중앙 {np.median(cs[:,2]):4.2f} · 최저 {cs[:,2].min():4.2f} · MDD 최악 {cs[:,1].min()*100:5.1f}%"
        print(line)
