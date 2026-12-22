"""
DSS × 'N일 종가 비교' 반대쪽 — 전부 상승(꼭대기 후보)인 날 매수 줄이기 (2026-12-22)

골짜기 증액(전부 하락인 날 매수 ×1.5)의 반대 방향. 모두 전일 종가까지로 판정, 신규 매수 수량 배율에만 쓴다.
P1 전부 상승(+N)인 날 매수 × m
P2 전부 상승이 k일 이상 이어진 날만 매수 × m   (과열이 길어졌을 때)
P3 전부 상승이 깨진 뒤 d일 동안 매수 × m        (꺾인 직후)
바탕: 공격형V · 공격형V6, 각각 골짜기 증액 끔/켬.
판정: 반기 2개 · 봉인(2024~) · 4년 구간 최소 Calmar 가 모두 바탕 초과.
대조: 같은 비율의 무작위 날에 같은 배율 (30회).
"""
import sys, os, pickle, tempfile, time, warnings
warnings.filterwarnings("ignore")
HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, HERE)
import numpy as np
import pandas as pd
import multiprocessing as mp
from dss_engine import (load_price_data, build_weekly_rsi_series, build_mode_series,
                        run_backtest_fast, DSSParams)

AGG = dict(sf_max_hold=38, sf_buy_pct=0.033, sf_sell_pct=0.018, ag_max_hold=8,
           ag_buy_pct=0.0315, ag_sell_pct=0.0375, initial_capital=10000.0,
           fee_rate=0.0004, renewal_period=10, pcr=0.75, lcr=0.20, vol_regime=True)
PRESETS = {
    "공격형V": dict(AGG, sf_divisions=7, ag_divisions=7),
    "공격형V+골짜기": dict(AGG, sf_divisions=7, ag_divisions=7, dip_n=4),
    "공격형V6": dict(AGG, sf_divisions=6, ag_divisions=6),
    "공격형V6+골짜기": dict(AGG, sf_divisions=6, ag_divisions=6, dip_n=4),
}
START = "2010-03-12"
_D = {}


def up_flag(close, n):
    """전부 상승(+N) 여부 — 전일 종가까지로 계산해 그날 주문에 쓰도록 한 칸 민다."""
    s = np.sign(close - close.shift(n)).rolling(n).sum()
    return (s >= n).shift(1).fillna(False).astype(bool)


def mult_map(item):
    kind, src, n, a, m_ = item
    if kind == "기준":
        return None
    f = _D["up"][(src, n)].reindex(_D["idx"]).fillna(False).values
    idx = _D["idx"]
    if kind == "P1":
        on = f
    elif kind == "P2":
        run, on = 0, np.zeros(len(f), bool)
        for i, v in enumerate(f):
            run = run + 1 if v else 0
            on[i] = run >= a
    elif kind == "P3":
        left, on, prev = 0, np.zeros(len(f), bool), False
        for i, v in enumerate(f):
            if prev and not v:
                left = a
            if v:
                left = 0
            on[i] = left > 0
            left = max(left - 1, 0) if not v else 0
            prev = v
    elif kind == "무작위":
        rng = np.random.default_rng(a)
        on = rng.random(len(f)) < f.mean()
    return {d: (m_ if o else 1.0) for d, o in zip(idx, on)}


def m(p, s, e, bm):
    r = run_backtest_fast(p, _D["soxl"], _D["ms"], s, e, day_buy_mult=bm)
    y = r["total_days"] / 252
    cg = (r["final_asset"] / 1e4) ** (1 / y) - 1
    md = abs(r["mdd"])
    return cg, md, cg / md, r["final_asset"]


def init_worker(pkl):
    with open(pkl, "rb") as f:
        _D.update(pickle.load(f))


def evaluate(job):
    preset, item = job
    p = DSSParams(**PRESETS[preset])
    bm = mult_map(item)
    E = _D["end"]
    f = m(p, START, E, bm)
    kind, src, n, a, m_ = item
    out = dict(preset=preset, kind=kind, src=src or "-", n=n or "-", a=a if a is not None else "-",
               m=m_ if m_ is not None else "-",
               날비율=float(np.mean([v != 1.0 for v in bm.values()])) * 100 if bm else 0.0,
               CAGR=f[0] * 100, MDD=-f[1] * 100, Calmar=f[2])
    if kind == "무작위":
        return out
    h1 = m(p, START, "2018-03-12", bm)
    h2 = m(p, "2018-03-12", E, bm)
    ho = m(p, "2024-01-02", E, bm)
    subs = [m(p, s, e, bm)[2] for s, e in ((START, "2014-03-12"), ("2014-03-12", "2018-03-12"),
                                           ("2018-03-12", "2022-03-12"), ("2022-03-12", E))]
    out.update(H1=h1[2], H2=h2[2], 봉인=ho[2], 구간최소=min(subs))
    return out


def main():
    soxl = load_price_data("SOXL", "2009-06-01", "2026-12-31")
    soxx = load_price_data("SOXX", "2006-12-01", "2026-12-31")["Close"].astype(float)
    qqq = load_price_data("QQQ", "2009-01-01", "2026-12-31")
    ms = build_mode_series(build_weekly_rsi_series(qqq))
    idx = soxl.index
    cl = {"SOXL": soxl["Close"].astype(float), "SOXX": soxx, "QQQ": qqq["Close"].astype(float)}
    NS = (3, 4, 5, 7)
    up = {(s, n): up_flag(c, n) for s, c in cl.items() for n in NS}
    data = dict(soxl=soxl, ms=ms, idx=idx, up=up, end=str(idx[-1].date()))
    tmp = tempfile.NamedTemporaryFile(delete=False, suffix=".pkl")
    pickle.dump(data, tmp)
    tmp.close()

    MS = (0.0, 0.25, 0.5, 0.75, 1.25, 1.5)
    items = [("기준", None, None, None, None)]
    for src in cl:
        for n in NS:
            for mlt in MS:
                items.append(("P1", src, n, None, mlt))
    for n in (3, 4, 5):
        for k in (2, 3, 5):
            for mlt in (0.0, 0.5):
                items.append(("P2", "SOXL", n, k, mlt))
        for d in (1, 2, 3):
            for mlt in (0.0, 0.5):
                items.append(("P3", "SOXL", n, d, mlt))
    for seed in range(30):
        for mlt in (0.0, 0.5):
            items.append(("무작위", "SOXL", 4, seed, mlt))
    jobs = [(pr, it) for pr in PRESETS for it in items]
    t0 = time.time()
    with mp.Pool(max(os.cpu_count() - 2, 2), initializer=init_worker, initargs=(tmp.name,)) as pool:
        df = pd.DataFrame(pool.map(evaluate, jobs, chunksize=4))
    os.unlink(tmp.name)
    ref = df[df["kind"] == "기준"].set_index("preset")
    cols = ["Calmar", "H1", "H2", "봉인", "구간최소"]
    df["통과"] = [k not in ("기준", "무작위") and all(r[c] > ref.loc[r["preset"], c] for c in cols)
                for k, (_, r) in zip(df["kind"], df.iterrows())]
    df.to_csv(os.path.join(HERE, "reports", "dss_4close_peak_grid.csv"), index=False, encoding="utf-8-sig")
    pd.set_option("display.width", 250, "display.max_rows", 500)
    fmt = lambda d: d.round(2).to_string(index=False)
    print(f"{len(jobs)}개 · {time.time() - t0:.0f}초\n")
    print("■ 기준\n", fmt(ref.reset_index()[["preset", "CAGR", "MDD"] + cols]))
    t = df[~df["kind"].isin(["기준", "무작위"])]
    print("\n■ 통과 수 (종류별)\n", t.groupby(["preset", "kind"])["통과"].agg(["sum", "count"]).unstack(0).to_string())
    print("\n■ P1 · SOXL (전부 상승인 날 × m)")
    print(fmt(t[(t.kind == "P1") & (t.src == "SOXL")][["preset", "n", "m", "날비율", "CAGR", "MDD"] + cols + ["통과"]]))
    print("\n■ P1 · SOXX / QQQ, N=4")
    print(fmt(t[(t.kind == "P1") & (t.src != "SOXL") & (t.n == 4)][["preset", "src", "m", "날비율", "CAGR", "MDD", "Calmar", "통과"]]))
    print("\n■ P2 (k일 이상 이어짐) · P3 (깨진 뒤 d일)")
    print(fmt(t[t.kind.isin(["P2", "P3"])][["preset", "kind", "n", "a", "m", "날비율", "CAGR", "MDD"] + cols + ["통과"]]))
    r = df[df.kind == "무작위"]
    print("\n■ 무작위 대조 (N=4 와 같은 비율의 날, 30회)")
    print(r.groupby(["preset", "m"])[["CAGR", "MDD", "Calmar"]].agg(["median", "max"]).round(2).to_string())


if __name__ == "__main__":
    main()
