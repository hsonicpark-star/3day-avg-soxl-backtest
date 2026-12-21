"""
IBS 매매 파라미터 탐색 (2026-12-21) — SOXL · TQQQ × 고점저점형 · 모드형

엔진: ibs_engine.run_hl (고점저점형) · run_mode (모드형, 원본 시트와 오차 0)
수수료: 편도 0.023% + SEC 0.00278% (매도)   자본 $10,000   기간 2010-04-01 ~
앞 구간(IS) ~2018-12-31 · 뒤 구간(OOS) 2019-01-01~ — 각 구간을 따로 새로 시작해 돌린다.

출력: ibs_opt_{hl|mode}_{티커}.csv (전 조합) · 화면 요약
"""
import os, sys, itertools, warnings
warnings.filterwarnings("ignore")
HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
R = os.path.join(HERE, "reports")
sys.path.insert(0, HERE)
import numpy as np
import pandas as pd
import ibs_engine as E

FEE, SEC = 0.00023, 0.0000278
START, SPLIT_D = "2010-04-01", "2019-01-01"
CACHE = os.path.join(R, "_ibs_cache")
TICKERS = ("SOXL", "TQQQ")

HL_GRID = dict(lo_n=(1, 2, 3, 5), hi_n=(2, 3, 5, 7, 10), split=(3, 4, 5, 6, 8, 10), min_sell=(0.25, 0.5, 0.75, 1.0),
               buy_ibs=(0.10, 0.15, 0.20, 0.30), sell_ibs=(0.70, 0.80, 0.90))
MODE_GRID = dict(split=(2, 3, 4, 5, 7), hold=(3, 5, 6, 8, 10), up_buy=(0.15, 0.20, 0.25, 0.30, 0.40), up_sell=(0.70, 0.80, 0.90, 0.95),
                 dn_buy=(0.15, 0.20, 0.30, 0.40), dn_sell=(0.50, 0.60, 0.70, 0.80, 0.90))


def data(tk):
    os.makedirs(CACHE, exist_ok=True)
    f = os.path.join(CACHE, f"{tk}.pkl")
    if not os.path.exists(f):
        E.load_ohlc(tk, "2005-01-01").to_pickle(f)
    return pd.read_pickle(f)


_G = {}


def _init(tk):
    d = data(tk)
    q = data("QQQ")["Close"]
    bull = E.bull_flags(q, 200).shift(1).reindex(d.index).fillna(1.0).values.astype(bool)
    _G.update(H=d["High"].values, L=d["Low"].values, C=d["Close"].values, idx=d.index, bull=bull,
              ibs=E.ibs_of(d["High"].values, d["Low"].values, d["Close"].values),
              i0=int(d.index.searchsorted(pd.Timestamp(START))), i1=int(d.index.searchsorted(pd.Timestamp(SPLIT_D))))


def _m(eq, idx):
    c, m, k = E.metrics(eq, idx, 10000)
    return c * 100, m * 100, k


def _hl(args):
    p = E.HLParams(fee=FEE, sec=SEC, **dict(zip(HL_GRID, args)))
    G = _G
    out = list(args)
    for a, b in ((G["i0"], None), (G["i0"], G["i1"]), (G["i1"], None)):
        eq = E.run_hl(G["H"][:b], G["L"][:b], G["C"][:b], p, 10000, a)
        out += _m(eq, G["idx"][a:b])
    return out


def _mode(args):
    k = dict(zip(MODE_GRID, args))
    p = E.ModeParams(up_split=k["split"], dn_split=k["split"], up_hold=k["hold"], dn_hold=k["hold"],
                     up_buy=k["up_buy"], up_sell=k["up_sell"], dn_buy=k["dn_buy"], dn_sell=k["dn_sell"], fee=FEE, sec=SEC)
    G = _G
    out = list(args)
    for a, b in ((G["i0"], None), (G["i0"], G["i1"]), (G["i1"], None)):
        eq = E.run_mode(G["C"][a:b], G["ibs"][a:b], G["bull"][a:b], p, 10000)
        out += _m(eq, G["idx"][a:b])
    return out


COLS = ["CAGR", "MDD", "Calmar", "앞CAGR", "앞MDD", "앞Calmar", "뒤CAGR", "뒤MDD", "뒤Calmar"]


def summarize(g, keys, name):
    f2 = lambda v: f"{v:.2f}"
    print(f"\n━━━ {name} — {len(g):,}조합")
    print(f"  Calmar 분포: 전체 중앙값 {g['Calmar'].median():.2f} (하위 10% {g['Calmar'].quantile(.1):.2f} · 상위 10% {g['Calmar'].quantile(.9):.2f} · 최고 {g['Calmar'].max():.2f})"
          f" | 앞 {g['앞Calmar'].median():.2f} · 뒤 {g['뒤Calmar'].median():.2f}")
    print(f"  CAGR 중앙값 {g['CAGR'].median():.1f}% · MDD 중앙값 {g['MDD'].median():.1f}%")
    r = np.corrcoef(g["앞Calmar"].rank(), g["뒤Calmar"].rank())[0, 1]
    print(f"  앞·뒤 Calmar 순위 상관 {r:.2f}")
    for label, col in (("앞 구간 Calmar 상위 20개", "앞Calmar"), ("전 기간 Calmar 상위 20개", "Calmar")):
        t = g.nlargest(20, col)
        print(f"  {label}: 뒤 구간 Calmar 중앙값 {t['뒤Calmar'].median():.2f} (전체 조합 중 상위 {100 - (g['뒤Calmar'] < t['뒤Calmar'].median()).mean() * 100:.0f}%) · "
              f"뒤 CAGR {t['뒤CAGR'].median():.1f}% · 뒤 MDD {t['뒤MDD'].median():.1f}%")
    print("  ── 손잡이별 Calmar 중앙값 (전체 / 앞 / 뒤)")
    for k in keys:
        t = g.groupby(k)[["Calmar", "앞Calmar", "뒤Calmar", "CAGR", "MDD"]].median()
        print(f"   {k:9s} " + " | ".join(f"{v}: {a.Calmar:.2f}/{a.앞Calmar:.2f}/{a.뒤Calmar:.2f} ({a.CAGR:.0f}%,{a.MDD:.0f}%)" for v, a in t.iterrows()))
    print("  ── 전 기간 Calmar 상위 8")
    print(g.nlargest(8, "Calmar")[keys + COLS].to_string(index=False, float_format=f2))
    print("  ── 앞 구간 Calmar 상위 8 (그 값의 뒤 구간 성과)")
    print(g.nlargest(8, "앞Calmar")[keys + COLS].to_string(index=False, float_format=f2))
    g2 = g.assign(약한쪽=g[["앞Calmar", "뒤Calmar"]].min(axis=1))
    print("  ── 앞·뒤 중 약한 쪽 Calmar 상위 8")
    print(g2.nlargest(8, "약한쪽")[keys + COLS].to_string(index=False, float_format=f2))


def main():
    from multiprocessing import Pool
    for tk in TICKERS:
        data(tk)
    data("QQQ")
    for tk in TICKERS:
        _init(tk)
        G = _G
        bh = G["C"][G["i0"]:] / G["C"][G["i0"] - 1] * 10000
        b = _m(bh, G["idx"][G["i0"]:])
        print(f"\n████ {tk}  {G['idx'][G['i0']].date()} ~ {G['idx'][-1].date()} · 보유 CAGR {b[0]:.1f}% / MDD {b[1]:.1f}% / Calmar {b[2]:.2f}")
        with Pool(6, initializer=_init, initargs=(tk,)) as pool:
            for name, fn, grid in (("hl", _hl, HL_GRID), ("mode", _mode, MODE_GRID)):
                keys = list(grid)
                rows = pool.map(fn, list(itertools.product(*grid.values())), chunksize=64)
                g = pd.DataFrame(rows, columns=keys + COLS)
                g.to_csv(os.path.join(R, f"ibs_opt_{name}_{tk}.csv"), index=False, encoding="utf-8-sig")
                summarize(g, keys, f"{tk} {'고점저점형' if name == 'hl' else '모드형'}")


if __name__ == "__main__":
    main()
