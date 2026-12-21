"""
IBS 고점저점형 — SOXL 한 종목에 맞춘 파라미터 탐색 (2026-12-21)

목표: 맞춤 구간(2010-03-11 ~ 2025-12-31) Calmar 를 최대로. 다른 종목 검증은 하지 않는다.
뽑은 뒤 따로 본다: 2026년(12-18 까지) · 합성(^SOX 3배, ~2010-03) · 손잡이 ±20% 흔들기 300회 하위 10% · 수수료 2배.
※ 맞춤 구간 성과는 '고른 결과'라 실전 기대치가 아니다. 흔들기 하위 10% 와 2026 · 합성을 같이 볼 것.

손잡이
  신호  lo_n · hi_n · buy_ibs · sell_ibs
  회차  K(최대 회차) · w1(1차 비중) · g(회차마다 배수) · reset(sell=매도 나오면 1차로 / flat=전량 청산 때만)
  매도  min_sell · loss_r(손실 중 매도 비율 배수)
  크기  size_a(매수금 ÷ v^a, v = ^SOX 20일 변동성 ÷ 최근 3년 중앙값) · ibs_g(IBS 낮을수록 크게) · cap(총 원가 한도)
  위험  vsplit(V1 위험 달 매수금 ÷ vsplit) · sell_a(매도 IBS − sell_a × (v − 1))
  갱신  renew
"""
import os, sys, warnings, importlib.util, time
warnings.filterwarnings("ignore")
HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
R = os.path.join(HERE, "reports")
sys.path.insert(0, HERE)
import numpy as np
import pandas as pd

FEE, SEC = 0.00023, 0.0000278
IS_END = "2025-12-31"
G = {}


def _n15():
    sp = importlib.util.spec_from_file_location("n15", os.path.join(R, "ibs_norm15_2026-12.py"))
    m = importlib.util.module_from_spec(sp)
    sp.loader.exec_module(m)
    return m


class D:
    def __init__(self, d, ix, start_i=5):
        import dss_engine as DE
        self.idx = d.index
        self.H, self.L, self.C = d["High"].values, d["Low"].values, d["Close"].values
        c = d["Close"]
        self.lo = {k: c.rolling(k).min().shift(1).values for k in range(1, 8)}
        self.hi = {k: c.rolling(k).max().shift(1).values for k in range(1, 11)}
        r = ix.pct_change()
        sd = r.rolling(20).std()
        v = (sd / sd.rolling(756, min_periods=250).median()).shift(1)
        self.v = v.reindex(d.index).ffill().fillna(1.0).clip(0.4, 3.0).values
        m = DE.vol_regime_months(ix[ix.index <= d.index[-1]])
        self.risk = np.array([m.get(p) == "위험" for p in d.index.to_period("M")])
        self.i0 = start_i


def sim(d, p, i1=None, fee_mult=1.0, capital=10000.0, eq_out=False, start=None):
    H, L, C, V, RK = d.H, d.L, d.C, d.v, d.risk
    lo, hi = d.lo[int(p["lo_n"])], d.hi[int(p["hi_n"])]
    n = len(C) if i1 is None else i1
    s0 = d.i0 if start is None else start
    fee, sfee = FEE * fee_mult, (FEE + SEC) * fee_mult
    K, w1, g = int(p["K"]), p["w1"], p["g"]
    W = [w1 * g ** k for k in range(K)]
    rs = p["reset"] == "sell"
    ms0, lr, sa, ig, cap, vs, sla = p["min_sell"], p["loss_r"], p["size_a"], p["ibs_g"], p["cap"], p["vsplit"], p["sell_a"]
    bi, si, renew = p["buy_ibs"], p["sell_ibs"], int(p["renew"])
    cash, sh, cost, cyc, pend, nb = capital, 0, 0.0, capital, 0.0, 0
    peak, mdd = capital, 0.0
    eq = np.empty(n - s0) if eq_out else None
    for i in range(s0, n):
        if (i - s0) % renew == 0 and i > s0:
            cyc += pend
            pend = 0.0
        c, l = C[i], L[i]
        rng = H[i] - l
        v = V[i]
        bpx = l + bi * rng
        s_i = si - sla * (v - 1.0) if sla else si
        spx = l + (s_i if s_i > 0.3 else 0.3) * rng
        x = lo[i]
        if x == x and x > bpx:
            bpx = x
        x = hi[i]
        if x == x and x < spx:
            spx = x
        remain = cash if cash < cyc else cyc
        if remain < 0:
            remain = 0.0
        if sh > 0 and c >= spx:
            prog = 1 - remain / cyc if cyc > 0 else 1.0
            ratio = ms0 + (prog if prog > 0 else 0.0) * (1 - ms0)
            if c * sh < cost:
                ratio *= lr
            q = int(sh * ratio + 1e-9)
            if q < 1:
                q = 1
            if q > sh:
                q = sh
            got = q * c * (1 - sfee)
            part = cost * q / sh
            pend += got - part
            cash += got
            cost -= part
            sh -= q
            if sh == 0 or rs:
                nb = 0
        if c <= bpx and remain > 0 and nb < K:
            amt = cyc * W[nb]
            if sa:
                amt /= v ** sa
            if ig:
                z = (c - l) / rng / bi if rng > 0 else 1.0
                amt *= 1 + ig * (1 - 2 * (z if z < 1 else 1.0))
            if vs != 1.0 and RK[i]:
                amt /= vs
            room = cyc * cap - cost
            if amt > room:
                amt = room
            if amt > remain:
                amt = remain
            q = int(amt / (bpx * (1 + fee))) if amt > 0 else 0
            if q >= 1:
                pay = q * c * (1 + fee)
                cash -= pay
                cost += pay
                sh += q
                nb += 1
        e = cash + sh * c
        if e > peak:
            peak = e
        elif e / peak - 1 < mdd:
            mdd = e / peak - 1
        if eq_out:
            eq[i - s0] = e
    yrs = (d.idx[n - 1] - d.idx[s0]).days / 365.0
    cagr = (e / capital) ** (1 / yrs) - 1 if e > 0 else -1.0
    out = (cagr * 100, mdd * 100, cagr / -mdd if mdd < 0 else 0.0)
    return (out, pd.Series(eq, index=d.idx[s0:n])) if eq_out else out


BASE = dict(lo_n=3, hi_n=3, buy_ibs=0.15, sell_ibs=0.80, K=7, w1=0.2, g=1.0, reset="none", min_sell=0.5, loss_r=1.0,
            size_a=0.0, ibs_g=0.0, cap=1.0, vsplit=1.0, sell_a=0.0, renew=10)
CONT = dict(buy_ibs=(0.05, 0.45), sell_ibs=(0.55, 0.97), w1=(0.06, 0.45), g=(0.6, 1.8), min_sell=(0.15, 1.0),
            loss_r=(0.4, 1.0), size_a=(0.0, 2.0), ibs_g=(0.0, 1.0), cap=(0.4, 1.0), sell_a=(-0.15, 0.25))
DISC = dict(lo_n=(1, 2, 3, 4, 5, 6), hi_n=(1, 2, 3, 4, 5, 6, 7, 8), K=(3, 4, 5, 6, 7), reset=("sell", "flat"),
            vsplit=(1.0, 1.0, 1.5, 2.0, 3.0), renew=(5, 10, 20))


def rand_p(rng):
    p = {k: float(rng.uniform(*r)) for k, r in CONT.items()}
    p.update({k: v[int(rng.integers(len(v)))] for k, v in DISC.items()})
    for k in ("size_a", "ibs_g", "sell_a"):          # 절반은 꺼 둔다
        if rng.random() < 0.5:
            p[k] = 0.0
    if rng.random() < 0.4:
        p["loss_r"] = 1.0
    if rng.random() < 0.4:
        p["cap"] = 1.0
    return p


def mutate(p, rng, scale=0.15):
    q = dict(p)
    for k, (a, b) in CONT.items():
        if rng.random() < 0.35:
            q[k] = float(np.clip(q[k] + rng.normal(0, scale) * (b - a), a, b))
    for k, v in DISC.items():
        if rng.random() < 0.12:
            q[k] = v[int(rng.integers(len(v)))]
    return q


def _init():
    N = _n15()
    d = N.load("SOXL")
    ix = N.load("^SOX", "1990-01-01")["Close"]
    G["d"] = D(d, ix)
    G["i1"] = int(d.index.searchsorted(pd.Timestamp(IS_END), side="right"))


def score(r):
    c, m, k = r
    return k if c >= 30.0 else k * (c / 30.0) ** 2 if c > 0 else -1.0      # CAGR 30% 미만은 감점


def _eval(p):
    return sim(G["d"], p, G["i1"])


def jitter(p, rng, amp=0.20):
    q = dict(p)
    for k, (a, b) in CONT.items():
        if q[k] != 0.0 or k in ("buy_ibs", "sell_ibs", "w1", "g", "min_sell"):
            q[k] = float(q[k] * (1 + rng.uniform(-amp, amp)))
    q["sell_ibs"] = min(q["sell_ibs"], 0.99)
    q["min_sell"] = min(q["min_sell"], 1.0)
    q["loss_r"] = min(q["loss_r"], 1.0)
    q["cap"] = min(q["cap"], 1.0)
    for k in ("lo_n", "hi_n"):
        if rng.random() < 0.3:
            q[k] = int(np.clip(q[k] + rng.choice((-1, 1)), 1, max(DISC[k])))
    return q


def _robust(args):
    p, seed = args
    rng = np.random.default_rng(seed)
    ks = [sim(G["d"], jitter(p, rng), G["i1"])[2] for _ in range(300)]
    return float(np.percentile(ks, 10)), float(np.median(ks))


def main():
    from multiprocessing import Pool
    _init()
    rng = np.random.default_rng(20261221)
    t0 = time.time()
    print("기준선 (맞춤 구간):", "%.1f%% / %.1f%% / %.2f" % sim(G["d"], BASE, G["i1"]))
    with Pool(max(os.cpu_count() - 2, 2), initializer=_init) as pool:
        pop = [rand_p(rng) for _ in range(24000)]
        res = pool.map(_eval, pop, chunksize=200)
        allr = list(zip(pop, res))
        for gen in range(8):
            allr.sort(key=lambda t: -score(t[1]))
            top = allr[:300]
            print(f"  세대 {gen}: 1위 %.1f%% / %.1f%% / %.2f   300위 Calmar %.2f   ({time.time() - t0:.0f}s)" % (*top[0][1], top[299][1][2]))
            kids = [mutate(top[int(rng.integers(300))][0], rng, 0.15 * 0.8 ** gen) for _ in range(6000)]
            allr = top + list(zip(kids, pool.map(_eval, kids, chunksize=200)))
        allr.sort(key=lambda t: -score(t[1]))
        # 서로 다른 후보 40개 — 신호 조합(lo_n·hi_n·reset·K)이 겹치면 3개까지만
        pick, seen = [], {}
        for p, r in allr:
            key = (p["lo_n"], p["hi_n"], p["reset"], p["K"])
            if seen.get(key, 0) < 3:
                seen[key] = seen.get(key, 0) + 1
                pick.append((p, r))
            if len(pick) == 40:
                break
        rb = pool.map(_robust, [(p, 1000 + j) for j, (p, _) in enumerate(pick)])
    d, i1 = G["d"], G["i1"]
    N = _n15()
    s = N.synth("^SOX")
    ds = D(s, N.load("^SOX", "1990-01-01")["Close"], start_i=260)
    y0 = int(d.idx.searchsorted(pd.Timestamp("2026-01-01")))
    rows = []
    for (p, r), (p10, med) in zip(pick, rb):
        f2 = sim(d, p, i1, fee_mult=2.0)
        full, eq = sim(d, p, eq_out=True)
        y26 = eq.iloc[-1] / eq[eq.index < "2026-01-01"].iloc[-1] - 1
        e26 = eq[eq.index >= "2025-12-31"]
        dd26 = (e26 / e26.cummax() - 1).min()
        sy = sim(ds, p)
        rows.append(dict(CAGR=r[0], MDD=r[1], Calmar=r[2], 흔들기_하위10=p10, 흔들기_중앙=med, 수수료2배=f2[2],
                         y2026=y26 * 100, dd2026=dd26 * 100, 합성_CAGR=sy[0], 합성_MDD=sy[1], 합성_Calmar=sy[2],
                         전체_Calmar=full[2], **p))
    out = pd.DataFrame(rows)
    out.to_csv(os.path.join(R, "ibs_soxl_fit_top.csv"), index=False, encoding="utf-8-sig")
    pd.set_option("display.width", 320, "display.max_columns", 40, "display.float_format", lambda x: f"{x:.2f}")
    print(out.sort_values("흔들기_하위10", ascending=False).head(25).to_string())
    print(f"({time.time() - t0:.0f}s)")


if __name__ == "__main__":
    main()
