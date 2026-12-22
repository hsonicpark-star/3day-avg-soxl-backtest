"""
DSS × 'N일 종가 비교' 추세 점수 · 누적 하락 뒤 매수 쉬기 (2026-12-22)

A. N일 종가 비교 점수 (N=4 가 원형)
   최근 N거래일 각각의 종가를 그 N거래일 전 종가와 비교 → 높으면 +1, 낮으면 −1, 합 = 점수 (−N ~ +N).
   점수 = −N : N일 모두 하락 쪽 (골짜기 후보) · +N : N일 모두 상승 쪽.
   모두 전일 종가까지로 계산 (장 시작 전에 확정) — 모드는 건드리지 않고 **신규 매수 수량 배율**에만 쓴다.
   A1 전부 하락(−N)인 날 매수 × m      A2 전부 상승(+N)인 날 매수 × m
   A3 점수 비례: 매수 × (1 + a × 점수/N)   (a > 0 = 오를 때 더, a < 0 = 내릴 때 더)
   A4 전부 하락이 이어지는 구간의 처음 k일은 매수 쉬기 (첫 신호 거르기)
   A5 구간(점수 ≤ −N/2 · 중간 · ≥ +N/2)별 배율 3개
B. 누적 하락 뒤 쉬기: SOXX 일간 등락률의 n일 합 ≤ 문턱이면 다음 날 매수 × m (0 = 쉼)
   ※ 원 아이디어는 '변형한 일일변동률'을 쓰는데 그 식을 몰라 일반 등락률로 대신했다.

바탕: 공격형 · 공격형V · 공격형V6.  판정: 반기 2개 · 봉인(2024~) · 4년 구간 최소 Calmar 가 모두 기준 초과.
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
           fee_rate=0.0004, renewal_period=10, pcr=0.75, lcr=0.20)
PRESETS = {
    "공격형": dict(AGG, sf_divisions=7, ag_divisions=7),
    "공격형V": dict(AGG, sf_divisions=7, ag_divisions=7, vol_regime=True),
    "공격형V6": dict(AGG, sf_divisions=6, ag_divisions=6, vol_regime=True),
}
START = "2010-03-12"
_D = {}


def score_n(close: pd.Series, n: int) -> pd.Series:
    """N일 종가 비교 점수 (당일 종가까지) → 다음 거래일에 쓰도록 shift(1) 해서 반환."""
    s = np.sign(close - close.shift(n)).rolling(n).sum()
    return s.shift(1)


def mult_map(item):
    kind, src, n, a, b = item
    idx = _D["idx"]
    if kind == "기준":
        return None
    if kind == "B":
        cum = _D["soxx_ret"].rolling(n).sum().shift(1).reindex(idx)
        return {d: (b if v <= a else 1.0) for d, v in cum.items() if v == v}
    s = _D["score"][(src, n)].reindex(idx)
    if kind == "A1":
        return {d: (a if v <= -n else 1.0) for d, v in s.items() if v == v}
    if kind == "A2":
        return {d: (a if v >= n else 1.0) for d, v in s.items() if v == v}
    if kind == "A3":
        return {d: max(1 + a * v / n, 0.0) for d, v in s.items() if v == v}
    if kind == "A4":
        out, run = {}, 0
        for d, v in s.items():
            run = run + 1 if (v == v and v <= -n) else 0
            out[d] = 0.0 if 0 < run <= a else 1.0
        return out
    if kind == "A5":
        lo, mid, hi = a
        return {d: (lo if v <= -n / 2 else hi if v >= n / 2 else mid) for d, v in s.items() if v == v}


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
    h1 = m(p, START, "2018-03-12", bm)
    h2 = m(p, "2018-03-12", E, bm)
    ho = m(p, "2024-01-02", E, bm)
    y26 = m(p, "2026-01-02", E, bm)
    subs = [m(p, s, e, bm)[2] for s, e in ((START, "2014-03-12"), ("2014-03-12", "2018-03-12"),
                                           ("2018-03-12", "2022-03-12"), ("2022-03-12", E))]
    kind, src, n, a, b = item
    avg = float(np.mean(list(bm.values()))) if bm else 1.0
    return dict(preset=preset, kind=kind, src=src or "-", n=n or "-", a=str(a) if a is not None else "-",
                b=b if b is not None else "-", 평균배율=avg,
                CAGR=f[0] * 100, MDD=-f[1] * 100, Calmar=f[2], H1=h1[2], H2=h2[2], 봉인=ho[2],
                구간최소=min(subs), y2026=(y26[3] / 1e4 - 1) * 100, mdd2026=-y26[1] * 100)


def main():
    soxl = load_price_data("SOXL", "2009-06-01", "2026-12-31")
    soxx = load_price_data("SOXX", "2006-12-01", "2026-12-31")["Close"].astype(float)
    qqq = load_price_data("QQQ", "2009-01-01", "2026-12-31")
    ms = build_mode_series(build_weekly_rsi_series(qqq))
    idx = soxl.index
    cl = {"SOXL": soxl["Close"].astype(float), "SOXX": soxx, "QQQ": qqq["Close"].astype(float)}
    NS = (3, 4, 5, 7)
    score = {(s, n): score_n(c, n) for s, c in cl.items() for n in NS}
    data = dict(soxl=soxl, ms=ms, idx=idx, score=score, soxx_ret=soxx.pct_change(), end=str(idx[-1].date()))
    tmp = tempfile.NamedTemporaryFile(delete=False, suffix=".pkl")
    pickle.dump(data, tmp)
    tmp.close()

    items = [("기준", None, None, None, None)]
    for src in cl:
        for n in NS:
            for mlt in (0.0, 0.5, 1.5, 2.0):
                items.append(("A1", src, n, mlt, None))
                items.append(("A2", src, n, mlt, None))
            for a in (-0.75, -0.5, -0.25, 0.25, 0.5, 0.75):
                items.append(("A3", src, n, a, None))
            for k in (1, 2, 3):
                items.append(("A4", src, n, k, None))
            for tri in ((0.5, 1, 1), (0.5, 1, 1.5), (1.5, 1, 0.5), (1, 1, 0.5), (1, 1, 1.5), (1.5, 1, 1),
                        (0.5, 1, 0.5), (1.5, 0.5, 1.5), (1.5, 1, 1.5)):
                items.append(("A5", src, n, tri, None))
    for n in (5, 10, 20):
        for th in (-0.02, -0.03, -0.05, -0.08, -0.12):
            for mlt in (0.0, 0.5):
                items.append(("B", "SOXX", n, th, mlt))
    jobs = [(pr, it) for pr in PRESETS for it in items]
    t0 = time.time()
    with mp.Pool(max(os.cpu_count() - 2, 2), initializer=init_worker, initargs=(tmp.name,)) as pool:
        df = pd.DataFrame(pool.map(evaluate, jobs, chunksize=4))
    os.unlink(tmp.name)
    ref = df[df["kind"] == "기준"].set_index("preset")
    for c in ("H1", "H2", "봉인", "구간최소"):
        df["d_" + c] = df[c] - df["preset"].map(ref[c])
    df["통과"] = (df[["d_H1", "d_H2", "d_봉인", "d_구간최소"]] > 0).all(axis=1)
    df.to_csv(os.path.join(HERE, "reports", "dss_4close_grid.csv"), index=False, encoding="utf-8-sig")
    pd.set_option("display.width", 320, "display.max_columns", 40, "display.max_rows", 500,
                  "display.float_format", lambda x: f"{x:.2f}")
    cols = ["kind", "src", "n", "a", "b", "평균배율", "CAGR", "MDD", "Calmar", "H1", "H2", "봉인", "구간최소", "y2026", "mdd2026", "통과"]
    print(f"{len(jobs)}개 · {time.time() - t0:.0f}초 · 데이터 ~{data['end']}")
    for pr in PRESETS:
        sub = df[df["preset"] == pr]
        print(f"\n■ {pr}")
        print(sub[sub["kind"] == "기준"][cols].to_string(index=False))
        x = sub[sub["kind"] != "기준"]
        print("  통과 수 (종류별):", {k: f"{int(g['통과'].sum())}/{len(g)}" for k, g in x.groupby("kind")})
        print("  통과 수 (기준 종목별):", {k: f"{int(g['통과'].sum())}/{len(g)}" for k, g in x.groupby("src")})
        print("  ─ 통과한 것 중 Calmar 상위 12")
        print(x[x["통과"]].sort_values("Calmar", ascending=False).head(12)[cols].to_string(index=False))
        print("  ─ 종류별 Calmar 1위")
        print(x.sort_values("Calmar", ascending=False).groupby("kind").head(1)[cols].to_string(index=False))


if __name__ == "__main__":
    main()
