"""TQ모멘텀-9T 강건성 — 기존 TQ 프리셋과 같은 조건 ($50,000 · 2015-01-02~ · 수수료 0 · SEC 기본)."""
import os, sys, json, copy, random, warnings, logging
sys.stdout.reconfigure(encoding="utf-8", line_buffering=True)
os.chdir(r"D:\04.backtest\02.종가평균매매"); sys.path.insert(0, os.getcwd())
warnings.filterwarnings("ignore"); logging.disable(logging.CRITICAL)
import pandas as pd
from manse_engine import preset_to_params, run_backtest, build_mode_frame, LEVELS
from common.pricedb import load_prices_hybrid
from strategies.manse import _MANSE_PRESETS

SP = os.path.dirname(os.path.abspath(__file__))
NEW = json.load(open(os.path.join(SP, "roc9t_preset.json"), encoding="utf-8"))
PR = {t: load_prices_hybrid(t) for t in ("TQQQ", "QQQ")}
END = str(min(PR[t].index[-1] for t in PR).date())
CAP = 50000.0
TQ = {x["label"]: x for x in _MANSE_PRESETS if x.get("ticker") == "TQQQ"}
BASES = {"9T(시트)": preset_to_params(NEW, "TQQQ", CAP)}
for k, v in TQ.items():
    BASES[k[:12]] = preset_to_params(v, "TQQQ", CAP)
MF = {}


def mf(p):
    key = (p.mom_days, round(p.mom_low, 6), round(p.mom_high, 6))
    if key not in MF:
        MF[key] = build_mode_frame(p, PR)
    return MF[key]


def cal(p, s, e):
    m = run_backtest(PR, p, start=s, end=e, mode_frame=mf(p), light=True)
    c = m.get("Calmar")
    return c if c == c and c is not None else -1


def full(p, s=None, e=None):
    return run_backtest(PR, p, start=s or "2015-01-02", end=e or END, mode_frame=mf(p))


W = {"2015~현재": ("2015-01-02", END), "2015~2022": ("2015-01-02", "2022-12-30"),
     "2021~현재": ("2021-01-04", END), "2023~현재": ("2023-01-03", END)}

# 0) 기본 성과
print(f"▶ 기본 성과 (TQQQ · $50,000 · 2015-01-02 ~ {END} · 수수료 0)")
eqs = {}
for k, p in BASES.items():
    r = full(p); m = r["metrics"]; eqs[k] = r["df"].set_index("날짜")["총자산"] if "날짜" in r["df"] else r["df"]["총자산"]
    print(f"  {k:14} 최종 ${m['최종자산']:,.0f} · CAGR {m['CAGR']*100:.2f}% · MDD {m['MDD']*100:.2f}% · "
          f"Calmar {m['CAGR']/abs(m['MDD']):.2f} · 승률 {m['승률']*100:.1f}% · 거래 {m['거래횟수']} · 손익비 {m['손익비']:.2f}")
print("▶ 연도별 (%)")
yt = {}
for k, v in eqs.items():
    ye = v.groupby(v.index.year).last(); prev = ye.shift(1); prev.iloc[0] = CAP
    yt[k] = ((ye / prev - 1) * 100).round(1)
print(pd.DataFrame(yt).to_string())
print("▶ 2026-08 이후 · 전체 MDD 시점")
for k, v in eqs.items():
    base = v[v.index < "2026-08-01"].iloc[-1]; w = v[v.index >= "2026-08-01"]
    ww = pd.concat([pd.Series([base]), w.reset_index(drop=True)])
    dd = v / v.cummax() - 1
    print(f"  {k:14} 8월~ {(w.iloc[-1]/base-1)*100:+.1f}% (MDD {(ww/ww.cummax()-1).min()*100:.1f}%) · 전체 MDD {dd.min()*100:.1f}% @ {dd.idxmin().date()}")
print("▶ 기간별 Calmar")
for wn, (s, e) in W.items():
    print(f"  {wn:10} " + " | ".join(f"{k} {cal(p, s, e):.2f}" for k, p in BASES.items()))


# 1) 무작위 이웃
def jitter(p, pct, rnd):
    q = copy.deepcopy(p)
    q.mom_low += rnd.uniform(-pct / 20, pct / 20)
    q.mom_high += rnd.uniform(-pct / 20, pct / 20)
    q.mom_days = max(20, int(round(q.mom_days * (1 + rnd.uniform(-pct, pct)))))
    for lv in LEVELS:
        for t in q.levels[lv].tiers:
            t.buy_gap += rnd.uniform(-pct / 10, pct / 10)
            t.sell_gap = max(0.001, t.sell_gap * (1 + rnd.uniform(-pct, pct)))
            t.stop_days = max(1, int(round(t.stop_days * (1 + rnd.uniform(-pct, pct)))))
    return q


print("\n▶ 무작위 이웃 30개 Calmar (원래 → 중앙 · 하위25% · 최저)")
for k, base in BASES.items():
    for pct in (0.05, 0.10):
        rnd = random.Random(7)
        nbs = [jitter(base, pct, rnd) for _ in range(30)]
        parts = []
        for wn, (s, e) in W.items():
            b = cal(base, s, e); v = sorted(cal(q, s, e) for q in nbs)
            parts.append(f"{wn} {b:.2f}→{v[15]:.2f}·{v[7]:.2f}·{v[0]:.2f}")
        print(f"  {k:14} ±{int(pct*100):2}% | " + " | ".join(parts))

# 2) 하나씩
base = BASES["9T(시트)"]; s0, e0 = W["2015~현재"]
print(f"\n▶ 하나씩 흔들기 (2015~현재, 원래 {cal(base, s0, e0):.2f})")


def one(label, xs, fn):
    vals = []
    for x in xs:
        q = copy.deepcopy(base); fn(q, x); vals.append(cal(q, s0, e0))
    print(f"  {label:24} " + "  ".join(f"{x}:{v:.2f}" for x, v in zip(xs, vals)))


def set_many(lv, idx, field, delta=None, val=None):
    def f(q, x):
        for i in idx:
            t = q.levels[lv].tiers[i]
            setattr(t, field, (getattr(t, field) + x) if delta else x)
    return f


one("ROC 기간", [60, 70, 75, 80, 85, 90, 100], lambda q, x: setattr(q, "mom_days", x))
one("바닥 경계 %", [0.5, 0.8, 1.1, 1.5, 2.0, 3.0], lambda q, x: setattr(q, "mom_low", x / 100))
one("천장 경계 %", [7, 8, 8.5, 9, 9.5, 10, 11], lambda q, x: setattr(q, "mom_high", x / 100))
R = list(range(1, 8))
for lv, nm in (("바닥", "바닥"), ("중간", "중간"), ("천장", "천장")):
    one(f"{nm} T2-8 매수 ±%p", [-1.0, -0.5, 0, 0.5, 1.0], lambda q, x, lv=lv: set_many(lv, R, "buy_gap", delta=True)(q, x / 100))
    one(f"{nm} T2-8 매도 ±%p", [-1.0, -0.5, 0, 0.5, 1.0], lambda q, x, lv=lv: set_many(lv, R, "sell_gap", delta=True)(q, x / 100))
    sd = base.levels[lv].tiers[1].stop_days
    one(f"{nm} T2-8 손절일 (원 {sd})", [max(1, int(sd * f)) for f in (0.6, 0.8, 1.0, 1.2, 1.5)],
        lambda q, x, lv=lv: set_many(lv, R, "stop_days", val=True)(q, x))
    one(f"{nm} T1 매수 ±%p", [-1.0, -0.5, 0, 0.5, 1.0], lambda q, x, lv=lv: set_many(lv, [0], "buy_gap", delta=True)(q, x / 100))
    one(f"{nm} T9 매수 ±%p", [-1.0, -0.5, 0, 0.5, 1.0], lambda q, x, lv=lv: set_many(lv, [8], "buy_gap", delta=True)(q, x / 100))
