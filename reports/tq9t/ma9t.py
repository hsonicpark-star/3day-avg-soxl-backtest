"""이평선 9T (TQQQ · QQQ SMA250 · -0.5%/8.1%) — 캡처 대조(정액) + 정량 분석·강건성·조합."""
import os, sys, json, copy, random, warnings, logging
sys.stdout.reconfigure(encoding="utf-8", line_buffering=True)
os.chdir(r"D:\04.backtest\02.종가평균매매"); sys.path.insert(0, os.getcwd())
warnings.filterwarnings("ignore"); logging.disable(logging.CRITICAL)
import pandas as pd
from manse_engine import preset_to_params, run_backtest, build_mode_frame, LEVELS
from common.pricedb import load_prices_hybrid
from strategies.manse import _MANSE_PRESETS

SP = os.path.dirname(os.path.abspath(__file__))
B = [(0.14, -0.058, 0.081, 120)] + [(0.10, 0.022, 0.027, 31)] * 7 + [(0.115, 0.087, 0.108, 387)]
M = [(0.09, 0.13, 0.12, 147)] + [(0.10, -0.10, 0.12, 14)] * 7 + [(0.14, 0.005, 0.295, 405)]
C = ([(0.10, -0.014, 0.004, 109)] + [(0.12, 0.026, 0.018, 109)] * 4 + [(0.17, 0.026, 0.018, 109)] * 3
     + [(0.135, 0.006, 0.057, 160)])


def mk_pre(fq):
    return {"label": "이평선9T" + ("(정량)" if fq else "(정액)"), "ticker": "TQQQ", "mode_basis": "이평선",
            "profit_comp": 1.0, "loss_comp": 1.0, "renew_cycle": 1, "extra_range": -0.20,
            "order_type": "추가 주문 건수 고정", "extra_step": 2, "extra_count": 5,
            "ma_ticker": "QQQ", "ma_days": 250, "ma_low": -0.005, "ma_high": 0.081,
            "tier_method": "보유", "min_one_share": bool(fq),
            "levels": {"바닥": (9, fq, False, True, B), "중간": (9, fq, False, True, M), "천장": (9, fq, False, True, C)}}


SHEET = mk_pre(False); NEW = mk_pre(True)
json.dump(NEW, open(os.path.join(SP, "ma9t_preset.json"), "w", encoding="utf-8"), ensure_ascii=False)
PR = {t: load_prices_hybrid(t) for t in ("TQQQ", "QQQ")}
END = str(min(PR[t].index[-1] for t in PR).date())
CAP = 50000.0
MF = {}


def mf(p):
    key = (p.mode_basis, p.ma_days, round(p.ma_low, 6), round(p.ma_high, 6), p.mom_days, round(p.mom_low, 6), round(p.mom_high, 6))
    if key not in MF:
        MF[key] = build_mode_frame(p, PR)
    return MF[key]


def P(pre, zero_sec=False):
    p = preset_to_params(pre, "TQQQ", CAP)
    if zero_sec:
        p.sec_fee = 0.0
    p.fee = 0.0
    return p


def run(p, s, e, light=False):
    return run_backtest(PR, p, start=s, end=e, mode_frame=mf(p), light=light)


def cal(p, s, e):
    m = run(p, s, e, light=True); c = m.get("Calmar")
    return c if c is not None and c == c else -1


def eqs(r):
    df = r["df"]
    return (df.set_index("날짜")["총자산"] if "날짜" in df.columns else df["총자산"]).astype(float)


def yearly(v, cap):
    ye = v.groupby(v.index.year).last(); prev = ye.shift(1); prev.iloc[0] = cap
    return (ye / prev - 1) * 100


# ── 1) 캡처 대조 (정액, SEC 0, 2015-01-01 ~ 2026-07-29) ──
p = P(SHEET, zero_sec=True)
fr = mf(p)
print("이평 지표 첫 유효 주:", fr.dropna(subset=[c for c in fr.columns if "이평" in c or "MA" in c or c == "이격도"]).index[0].date() if len(fr) else None)
r = run(p, "2015-01-01", "2026-07-29"); m = r["metrics"]; t = r["trades"]
print(f"▶ 캡처 대조(정액): 총자산 ${m['최종자산']:,.0f} · CAGR {m['CAGR']*100:.2f}% · MDD {m['MDD']*100:.2f}% · 누적실현 {t['실현손익'].sum():,.0f}")
print("   캡처        : 총자산 $13,167,489 · CAGR 61.83% · MDD -31.44% · 누적실현 15,813,536 · 거래 246/27/958")
print("   구간별 매수:", t.groupby("구간").size().to_dict())
SY = {2015: 40.38, 2016: 53.88, 2017: 82.59, 2018: 22.12, 2019: 84.66, 2020: 121.59, 2021: 74.76, 2022: 10.54,
      2023: 127.27, 2024: 69.77, 2025: 67.41, 2026: 3.90}
print("   연도별 엔진/캡처:", " ".join(f"{y}:{v:.2f}/{SY[y]:.2f}" for y, v in yearly(eqs(r), CAP).items()))

# ── 2) 정량 · 최신까지 · 다른 TQ 프리셋 비교 ──
TQ = {x["label"]: x for x in _MANSE_PRESETS if x.get("ticker") == "TQQQ"}
BASES = {"이평9T(정량)": P(NEW), "이평9T(정액)": P(SHEET)}
for k in ("🛡️ TQ모멘텀9T", "🚀 TQ 모멘텀 5T (TQQQ)", "🧪 TQ 5T 최적화 (실험)"):
    BASES[k[:10]] = P(TQ[k])
print(f"\n▶ TQQQ · $50,000 · 2015-01-02 ~ {END} · 수수료 0 (SEC 기본)")
EQ = {}
for k, p in BASES.items():
    r = run(p, "2015-01-02", END); m = r["metrics"]; EQ[k] = eqs(r)
    dd = EQ[k] / EQ[k].cummax() - 1
    print(f"  {k:12} 최종 ${m['최종자산']:,.0f} · CAGR {m['CAGR']*100:.2f}% · MDD {m['MDD']*100:.2f}% ({dd.idxmin().date()}) · "
          f"Calmar {m['CAGR']/abs(m['MDD']):.2f} · 승률 {m['승률']*100:.1f}% · 거래 {m['거래횟수']} · 손익비 {m['손익비']:.2f}")
print("▶ 연도별 (%)")
print(pd.DataFrame({k: yearly(v, CAP) for k, v in EQ.items()}).round(1).to_string())
print("▶ 2026-08 이후")
for k, v in EQ.items():
    base = v[v.index < "2026-08-01"].iloc[-1]; w = v[v.index >= "2026-08-01"]
    ww = pd.concat([pd.Series([base]), w.reset_index(drop=True)])
    print(f"  {k:12} {(w.iloc[-1]/base-1)*100:+.1f}% · 구간 MDD {(ww/ww.cummax()-1).min()*100:.1f}%")
W = {"2015~현재": ("2015-01-02", END), "2015~2022": ("2015-01-02", "2022-12-30"),
     "2021~현재": ("2021-01-04", END), "2023~현재": ("2023-01-03", END)}
print("▶ 기간별 Calmar")
for wn, (s, e) in W.items():
    print(f"  {wn:10} " + " | ".join(f"{k} {cal(p, s, e):.2f}" for k, p in BASES.items()))
print("▶ 일별 수익 상관 (이평9T 정량 기준):",
      {k: round(EQ["이평9T(정량)"].pct_change().corr(v.pct_change()), 3) for k, v in EQ.items() if k != "이평9T(정량)"})


# ── 3) 조합 (연 1회 리밸런싱) ──
def combo(a, b, w=0.5):
    j = a.index.intersection(b.index); a, b = a[j], b[j]
    ra, rb = a.pct_change().fillna(0), b.pct_change().fillna(0)
    out, va, vb, last = [], w, 1 - w, None
    for i, y in enumerate(a.index.year):
        if last is not None and y != last:
            tot = va + vb; va, vb = tot * w, tot * (1 - w)
        va *= 1 + ra.iloc[i]; vb *= 1 + rb.iloc[i]; last = y; out.append(va + vb)
    return pd.Series(out, index=a.index)


def st(v):
    yrs = (v.index[-1] - v.index[0]).days / 365.25
    c = (v.iloc[-1] / v.iloc[0]) ** (1 / yrs) - 1; dd = (v / v.cummax() - 1).min()
    return c, dd, c / abs(dd)


print("▶ 50:50 조합 (연 1회 리밸런싱, 2015~현재)")
a = EQ["이평9T(정량)"]
for k in ("🛡️ TQ모멘텀", "🚀 TQ 모멘텀 ", "🧪 TQ 5T 최"):
    kk = [x for x in EQ if x.startswith(k[:6])][0]
    c, d, cl = st(combo(a, EQ[kk]))
    v = combo(a, EQ[kk]); base = v[v.index < "2026-08-01"].iloc[-1]
    print(f"  이평9T + {kk:10} CAGR {c*100:.1f}% · MDD {d*100:.1f}% · Calmar {cl:.2f} · 8월~ {(v.iloc[-1]/base-1)*100:+.1f}%")


# ── 4) 강건성 ──
def jitter(p, pct, rnd):
    q = copy.deepcopy(p)
    q.ma_low += rnd.uniform(-pct / 20, pct / 20); q.ma_high += rnd.uniform(-pct / 20, pct / 20)
    q.ma_days = max(20, int(round(q.ma_days * (1 + rnd.uniform(-pct, pct)))))
    for lv in LEVELS:
        for t in q.levels[lv].tiers:
            t.buy_gap += rnd.uniform(-pct / 10, pct / 10)
            t.sell_gap = max(0.001, t.sell_gap * (1 + rnd.uniform(-pct, pct)))
            t.stop_days = max(1, int(round(t.stop_days * (1 + rnd.uniform(-pct, pct)))))
    return q


def jitter_mom(p, pct, rnd):
    q = copy.deepcopy(p)
    q.mom_low += rnd.uniform(-pct / 20, pct / 20); q.mom_high += rnd.uniform(-pct / 20, pct / 20)
    q.mom_days = max(20, int(round(q.mom_days * (1 + rnd.uniform(-pct, pct)))))
    for lv in LEVELS:
        for t in q.levels[lv].tiers:
            t.buy_gap += rnd.uniform(-pct / 10, pct / 10)
            t.sell_gap = max(0.001, t.sell_gap * (1 + rnd.uniform(-pct, pct)))
            t.stop_days = max(1, int(round(t.stop_days * (1 + rnd.uniform(-pct, pct)))))
    return q


print("\n▶ 무작위 이웃 30개 Calmar (원래 → 중앙 · 하위25% · 최저)")
for k in ("이평9T(정량)", "🛡️ TQ모멘텀"):
    kk = [x for x in BASES if x.startswith(k[:6])][0]; base = BASES[kk]
    jf = jitter if base.mode_basis == "이평선" else jitter_mom
    for pct in (0.05, 0.10):
        rnd = random.Random(7); nbs = [jf(base, pct, rnd) for _ in range(30)]
        parts = []
        for wn, (s, e) in W.items():
            b = cal(base, s, e); v = sorted(cal(q, s, e) for q in nbs)
            parts.append(f"{wn} {b:.2f}→{v[15]:.2f}·{v[7]:.2f}·{v[0]:.2f}")
        print(f"  {kk:12} ±{int(pct*100):2}% | " + " | ".join(parts))

base = BASES["이평9T(정량)"]; s0, e0 = W["2015~현재"]
print(f"\n▶ 하나씩 흔들기 (2015~현재, 원래 {cal(base, s0, e0):.2f})")


def one(label, xs, fn):
    vals = []
    for x in xs:
        q = copy.deepcopy(base); fn(q, x); vals.append(cal(q, s0, e0))
    print(f"  {label:24} " + "  ".join(f"{x}:{v:.2f}" for x, v in zip(xs, vals)))


def set_many(lv, idx, field, delta):
    def f(q, x):
        for i in idx:
            t = q.levels[lv].tiers[i]
            setattr(t, field, (getattr(t, field) + x) if delta else x)
    return f


one("이평 일수", [120, 180, 200, 220, 240, 250, 260, 280, 300], lambda q, x: setattr(q, "ma_days", x))
one("바닥 경계 %", [-2.0, -1.5, -1.0, -0.5, 0.0, 0.5, 1.0], lambda q, x: setattr(q, "ma_low", x / 100))
one("천장 경계 %", [6.0, 7.0, 7.5, 8.1, 8.5, 9.0, 10.0], lambda q, x: setattr(q, "ma_high", x / 100))
R = list(range(1, 8))
for lv in LEVELS:
    one(f"{lv} T2-8 매수 ±%p", [-1.0, -0.5, 0, 0.5, 1.0], lambda q, x, lv=lv: set_many(lv, R, "buy_gap", True)(q, x / 100))
    one(f"{lv} T2-8 매도 ±%p", [-1.0, -0.5, 0, 0.5, 1.0], lambda q, x, lv=lv: set_many(lv, R, "sell_gap", True)(q, x / 100))
    sd = base.levels[lv].tiers[1].stop_days
    one(f"{lv} T2-8 손절일 (원 {sd})", [max(1, int(sd * f)) for f in (0.6, 0.8, 1.0, 1.2, 1.5)],
        lambda q, x, lv=lv: set_many(lv, R, "stop_days", False)(q, x))
    one(f"{lv} T1 매수 ±%p", [-1.0, -0.5, 0, 0.5, 1.0], lambda q, x, lv=lv: set_many(lv, [0], "buy_gap", True)(q, x / 100))
    one(f"{lv} T9 매수 ±%p", [-1.0, -0.5, 0, 0.5, 1.0], lambda q, x, lv=lv: set_many(lv, [8], "buy_gap", True)(q, x / 100))
