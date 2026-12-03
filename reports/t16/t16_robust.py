"""16분할 (QQQ 120일 이평 · 16티어 균등) 강건성 — SOXL 프리셋 표와 같은 조건 ($10,000 · 2011-01-03~ · 수수료 0).

출처: 커뮤니티 글 '풀 티어 싫어. moc 싫어. 16분할 파라미터' — 글 성과(2011~2026-10-27 CAGR 57.76% · MDD -30.12%)는
SOXL 로 재현됨 (MDD 값·저점일 일치, 2015~2026 연도별 0.1%p 이내). TQQQ 로는 CAGR 33.8% · MDD -45.9% 로 불일치.
"""
import os, sys, copy, random, warnings, logging
sys.stdout.reconfigure(encoding="utf-8", line_buffering=True)
os.chdir(r"D:\04.backtest\02.종가평균매매"); sys.path.insert(0, os.getcwd())
warnings.filterwarnings("ignore"); logging.disable(logging.CRITICAL)
import pandas as pd
from manse_engine import preset_to_params, run_backtest, build_mode_frame, LEVELS
from common.pricedb import load_prices_hybrid
from strategies.manse import _MANSE_PRESETS


def t16(n=16, bot=(0.08, 0.08, 35), mid=(0.08, 0.08, 15), top=(0.045, 0.025, 24),
        fixed=True, nbs=True, moc=False, **kw):
    pre = {"label": "16분할", "mode_basis": "이평선",
           "profit_comp": 0.94, "loss_comp": 0.46, "renew_cycle": 1, "extra_range": -0.20,
           "order_type": "추가 주문 건수 고정", "extra_step": 2, "extra_count": 4,
           "ma_ticker": "QQQ", "ma_days": 120, "ma_low": -0.045, "ma_high": 0.065, "tier_method": "보유",
           "levels": {lv: (n, fixed, nbs, moc, [(1.0 / n,) + tuple(g)] * n)
                      for lv, g in (("바닥", bot), ("중간", mid), ("천장", top))}}
    pre.update(kw)
    return pre


TK, CAP = "SOXL", 10000.0
PR = {t: load_prices_hybrid(t) for t in (TK, "QQQ")}
END = str(min(PR[t].index[-1] for t in PR).date())
BASE_PRE = t16()
SOX = {x["label"]: x for x in _MANSE_PRESETS if (x.get("ticker") or "SOXL") == TK}
BASES = {"16분할": preset_to_params(BASE_PRE, TK, CAP),
         "📐 이평-2T-as": preset_to_params(SOX["📐 이평-2T-as"], TK, CAP),
         "📈 이평선형4일": preset_to_params([v for k, v in SOX.items() if "4일" in k][0], TK, CAP)}
MF = {}


def mf(p):
    key = (p.ma_days, round(p.ma_low, 6), round(p.ma_high, 6), p.mode_basis)
    if key not in MF:
        MF[key] = build_mode_frame(p, PR)
    return MF[key]


def cal(p, s, e):
    m = run_backtest(PR, p, start=s, end=e, mode_frame=mf(p), light=True)
    c = m.get("Calmar")
    return c if c is not None and c == c else -1


def full(p, s="2011-01-03", e=None):
    p.fee = 0.0
    return run_backtest(PR, p, start=s, end=e or END, mode_frame=mf(p))


for p in BASES.values():
    p.fee = 0.0

W = {"2011~현재": ("2011-01-03", END), "2011~2018": ("2011-01-03", "2018-12-31"),
     "2016~현재": ("2016-01-04", END), "2019~현재": ("2019-01-02", END), "2023~현재": ("2023-01-03", END)}


def eq(r):
    df = r["df"]
    return (df.set_index("날짜")["총자산"] if "날짜" in df.columns else df["총자산"]).astype(float)


# 0) 기본 성과
print(f"▶ 기본 성과 ({TK} · ${CAP:,.0f} · 2011-01-03 ~ {END} · 수수료 0)")
eqs = {}
for k, p in BASES.items():
    r = full(p); m = r["metrics"]; eqs[k] = eq(r)
    print(f"  {k:12} 최종 ${m['최종자산']:,.0f} · CAGR {m['CAGR']*100:.2f}% · MDD {m['MDD']*100:.2f}% · "
          f"Calmar {m['CAGR']/abs(m['MDD']):.2f} · 승률 {m['승률']*100:.1f}% · 거래 {m['거래횟수']} · 손익비 {m['손익비']:.2f}")
print("▶ 연도별 (%)")
yt = {}
for k, v in eqs.items():
    ye = v.groupby(v.index.year).last(); prev = ye.shift(1); prev.iloc[0] = CAP
    yt[k] = ((ye / prev - 1) * 100).round(1)
print(pd.DataFrame(yt).to_string())
print("▶ 낙폭 상위 (16분할)")
v = eqs["16분할"]; dd = v / v.cummax() - 1
seen = []
for d in dd.sort_values().index:
    if all(abs((d - x).days) > 120 for x in seen):
        seen.append(d)
        print(f"  {d.date()} {dd[d]*100:.1f}%")
    if len(seen) >= 5:
        break
print("▶ 기간별 Calmar")
for wn, (s, e) in W.items():
    print(f"  {wn:10} " + " | ".join(f"{k} {cal(p, s, e):.2f}" for k, p in BASES.items()))
print("▶ 일별 수익 상관 (16분할 기준): " + ", ".join(
    f"{k} {eqs['16분할'].pct_change().corr(v.pct_change()):.2f}" for k, v in eqs.items() if k != "16분할"))
for k in ("📐 이평-2T-as", "📈 이평선형4일"):
    a, b = eqs["16분할"], eqs[k]
    idx = a.index.intersection(b.index)
    va, vb = a[idx] / a[idx].iloc[0], b[idx] / b[idx].iloc[0]
    comb, cur, ha, hb = [], None, 0.0, 0.0
    for d in idx:                                  # 연 1회 리밸런싱 50:50
        if cur is None or d.year != cur:
            tot = 1.0 if cur is None else ha * va[d] + hb * vb[d]
            ha, hb, cur = tot * 0.5 / va[d], tot * 0.5 / vb[d], d.year
        comb.append(ha * va[d] + hb * vb[d])
    c = pd.Series(comb, index=idx); yrs = (idx[-1] - idx[0]).days / 365.25
    cg = c.iloc[-1] ** (1 / yrs) - 1; md = (c / c.cummax() - 1).min()
    print(f"  50:50 16분할 + {k}: CAGR {cg*100:.1f}% · MDD {md*100:.1f}% · Calmar {cg/abs(md):.2f}")


# 1) 무작위 이웃
def jitter(p, pct, rnd):
    q = copy.deepcopy(p)
    q.ma_low += rnd.uniform(-pct / 20, pct / 20)
    q.ma_high += rnd.uniform(-pct / 20, pct / 20)
    q.ma_days = max(20, int(round(q.ma_days * (1 + rnd.uniform(-pct, pct)))))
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
            b = cal(base, s, e); vv = sorted(cal(q, s, e) for q in nbs)
            parts.append(f"{wn} {b:.2f}→{vv[15]:.2f}·{vv[7]:.2f}·{vv[0]:.2f}")
        print(f"  {k:12} ±{int(pct*100):2}% | " + " | ".join(parts))

# 2) 하나씩 (전 티어 같은 값이라 레벨 단위로 흔듦)
s0, e0 = W["2011~현재"]; s1, e1 = W["2019~현재"]


def one(label, xs, mk):
    out = []
    for x in xs:
        p = preset_to_params(mk(x), TK, CAP); p.fee = 0.0
        out.append(f"{x}:{cal(p, s0, e0):.2f}/{cal(p, s1, e1):.2f}")
    print(f"  {label:22} " + "  ".join(out))


base0 = cal(BASES["16분할"], s0, e0); base1 = cal(BASES["16분할"], s1, e1)
print(f"\n▶ 하나씩 흔들기 — Calmar 2011~현재 / 2019~현재 (원래 {base0:.2f} / {base1:.2f})")
one("이평 일수", [80, 100, 110, 120, 130, 140, 160, 200], lambda x: t16(ma_days=x))
one("바닥 경계 %", [-6, -5.5, -5, -4.5, -4, -3.5, -3, -2], lambda x: t16(ma_low=x / 100))
one("천장 경계 %", [5, 5.5, 6, 6.5, 7, 7.5, 8, 9], lambda x: t16(ma_high=x / 100))
DEF = {"bot": (0.08, 0.08, 35), "mid": (0.08, 0.08, 15), "top": (0.045, 0.025, 24)}
for key, nm in (("bot", "바닥"), ("mid", "중간"), ("top", "천장")):
    b, s, d = DEF[key]
    one(f"{nm} 매수 %", [round((b + x) * 100, 1) for x in (-0.02, -0.01, -0.005, 0, 0.005, 0.01, 0.02)],
        lambda x, key=key, s=s, d=d: t16(**{key: (x / 100, s, d)}))
    one(f"{nm} 매도 %", [round((s + x) * 100, 1) for x in (-0.02, -0.01, -0.005, 0, 0.005, 0.01, 0.02) if s + x > 0],
        lambda x, key=key, b=b, d=d: t16(**{key: (b, x / 100, d)}))
    one(f"{nm} 손절일 (원 {d})", sorted({max(1, int(round(d * f))) for f in (0.5, 0.7, 0.85, 1, 1.2, 1.5, 2)}),
        lambda x, key=key, b=b, s=s: t16(**{key: (b, s, x)}))
one("분할 수", [8, 10, 12, 14, 16, 18, 20, 24], lambda x: t16(n=x))
one("이익·손실 복리", ["0.94/0.46", "0.67/0.44", "0.8/0.46", "1.0/0.5", "0.94/0.3"],
    lambda x: t16(profit_comp=float(x.split("/")[0]), loss_comp=float(x.split("/")[1])))
one("옵션", ["원본", "정액", "매도날매수O", "MOC날매수O"],
    lambda x: t16(fixed=x != "정액", nbs=x != "매도날매수O", moc=x == "MOC날매수O"))
