"""
IBS 고점저점형 + 모드 / 정규화 (2026-12-21)

기준선: 저점 3 · 고점 3 · 5분할 · 최소매도율 50% · 매수 IBS 15% · 매도 IBS 80%
① 모드: 전일 지수 종가 ≥ 200일선 → 상승장 · 아니면 하락장. 손잡이 하나만 모드별로 다르게.
② 정규화: v = 지수 60일 일간수익률 표준편차 ÷ 그 값의 과거 중앙값(전일까지, 미래 정보 없음).
          손잡이 하나만 v^a 로 조절.
판정: SOXL·TQQQ × 앞(~2018)·뒤(2019~) 4칸의 Calmar 가 기준선보다 모두 좋아지는가.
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
BASE = dict(lo_n=3, hi_n=3, split=5.0, min_sell=0.5, buy_ibs=0.15, sell_ibs=0.80)
INDEX_OF = {"SOXL": "SOXX", "TQQQ": "QQQ"}


def load(tk):
    os.makedirs(CACHE, exist_ok=True)
    f = os.path.join(CACHE, f"{tk}.pkl")
    if not os.path.exists(f):
        E.load_ohlc(tk, "2005-01-01").to_pickle(f)
    return pd.read_pickle(f)


def sim(H, L, C, lo, hi, split, min_sell, buy_ibs, sell_ibs, start, end=None, renew=10, capital=10000.0):
    """손잡이를 날짜별 배열로 받는 고점저점형 (ibs_engine.run_hl 과 같은 규칙).
    lo·hi: 그날의 저점·고점 가격 배열(전일까지) · 나머지는 날짜별 값 배열."""
    n = len(C) if end is None else end
    eq = np.empty(n - start)
    cash, sh, cost, cyc, pend = capital, 0, 0.0, capital, 0.0
    for i in range(start, n):
        if (i - start) % renew == 0 and i > start:
            cyc += pend
            pend = 0.0
        c = C[i]
        rng = H[i] - L[i]
        bpx = L[i] + buy_ibs[i] * rng
        spx = L[i] + sell_ibs[i] * rng
        if lo[i] == lo[i] and lo[i] > bpx:
            bpx = lo[i]
        if hi[i] == hi[i] and hi[i] < spx:
            spx = hi[i]
        remain = max(min(cash, cyc), 0.0)
        if sh > 0 and c >= spx:
            ms = min_sell[i]
            prog = min(max(1 - remain / cyc, 0.0), 1.0) if cyc > 0 else 1.0
            q = min(sh, max(int(sh * (ms + prog * (1 - ms)) + 1e-9), 1))
            got = q * c * (1 - FEE - SEC)
            part = cost * q / sh
            pend += got - part
            cash += got
            cost -= part
            sh -= q
        if c <= bpx and remain > 0:
            amt = min(cyc / split[i], remain)
            q = int(amt / (bpx * (1 + FEE))) if bpx > 0 else 0
            if q >= 1:
                pay = q * c * (1 + FEE)
                cash -= pay
                cost += pay
                sh += q
        eq[i - start] = cash + sh * c
    return eq


class T:
    def __init__(self, tk):
        d = load(tk)
        self.tk = tk
        self.H, self.L, self.C, self.idx = d["High"].values, d["Low"].values, d["Close"].values, d.index
        self.n = len(d)
        self.i0 = int(d.index.searchsorted(pd.Timestamp(START)))
        self.i1 = int(d.index.searchsorted(pd.Timestamp(SPLIT_D)))
        c = pd.Series(self.C)
        self.lo = {k: c.rolling(k).min().shift(1).values for k in (1, 2, 3, 4, 5, 7)}
        self.hi = {k: c.rolling(k).max().shift(1).values for k in (2, 3, 4, 5, 7)}
        self.bull, self.v = {}, {}
        for name in ("QQQ", "SOXX", tk):
            x = load(name)["Close"]
            self.bull[name] = E.bull_flags(x, 200).shift(1).reindex(d.index).fillna(1.0).values.astype(bool)
            for w in (20, 60):
                sd = x.pct_change().rolling(w).std()
                ref = sd.expanding(250).median()
                self.v[(name, w)] = (sd / ref).shift(1).reindex(d.index).fillna(1.0).clip(0.4, 2.5).values

    def arr(self, x):
        return x if isinstance(x, np.ndarray) else np.full(self.n, float(x))

    def run(self, lo_n=3, hi_n=3, split=5.0, min_sell=0.5, buy_ibs=0.15, sell_ibs=0.80, lo=None, hi=None):
        lo = self.lo[lo_n] if lo is None else lo
        hi = self.hi[hi_n] if hi is None else hi
        a = (self.H, self.L, self.C, lo, hi, self.arr(split), self.arr(min_sell), self.arr(buy_ibs), self.arr(sell_ibs))
        out = []
        for s, e in ((self.i0, None), (self.i0, self.i1), (self.i1, None)):
            eq = sim(*a, s, e)
            c, m, k = E.metrics(eq, self.idx[s:e], 10000)
            out += [c * 100, m * 100, k]
        return out          # 전체 CAGR MDD Calmar · 앞 … · 뒤 …


def line(tag, rs, base):
    """rs: {티커: 9개 지표}. 4칸(티커×앞뒤) Calmar 개선 수와 전체 지표."""
    wins = sum(rs[tk][j] > base[tk][j] + 1e-9 for tk in rs for j in (5, 8))
    s = " | ".join(f"{tk} {r[0]:5.1f}% {r[1]:6.1f}% {r[2]:4.2f} (앞 {r[5]:4.2f} 뒤 {r[8]:4.2f})" for tk, r in rs.items())
    dk = np.mean([rs[tk][2] - base[tk][2] for tk in rs])
    return f"  {tag:34s} {s}   개선 {wins}/4  ΔCalmar {dk:+.2f}", wins, dk


def main():
    ts = {tk: T(tk) for tk in ("SOXL", "TQQQ")}
    base = {tk: t.run() for tk, t in ts.items()}
    print(line("기준선", base, base)[0])
    rows = []

    def trial(kind, tag, fn):
        rs = {tk: fn(t) for tk, t in ts.items()}
        s, w, dk = line(tag, rs, base)
        rows.append(dict(종류=kind, 설정=tag, 개선=w, dCalmar=dk, **{f"{tk}_{nm}": rs[tk][j] for tk in rs for j, nm in enumerate(
            ("CAGR", "MDD", "Calmar", "앞CAGR", "앞MDD", "앞Calmar", "뒤CAGR", "뒤MDD", "뒤Calmar"))}))
        return s, w, dk

    GR = dict(split=(3, 4, 5, 6, 8, 10, 999), buy_ibs=(0.05, 0.10, 0.15, 0.20, 0.30, 0.40), sell_ibs=(0.60, 0.70, 0.80, 0.90, 0.95),
              min_sell=(0.25, 0.5, 0.75, 1.0), lo_n=(1, 2, 3, 5), hi_n=(2, 3, 5, 7))
    for sig in ("QQQ", "own"):
        print(f"\n━━ ① 모드 (신호: {'QQQ 200일선' if sig == 'QQQ' else '기초지수 200일선 (SOXL=SOXX · TQQQ=QQQ)'}) — 손잡이 하나만 모드별로")
        for k, vals in GR.items():
            out = []
            for u, dn in itertools.product(vals, vals):
                if u == dn or (k == "split" and u == 999):
                    continue

                def fn(t, k=k, u=u, dn=dn):
                    b = t.bull["QQQ" if sig == "QQQ" else INDEX_OF[t.tk]]
                    if k == "lo_n":
                        return t.run(lo=np.where(b, t.lo[u], t.lo[dn]))
                    if k == "hi_n":
                        return t.run(hi=np.where(b, t.hi[u], t.hi[dn]))
                    return t.run(**{k: np.where(b, float(u), float(dn))})
                out.append(trial(f"모드-{sig}", f"{k} 상승 {u} / 하락 {dn}", fn))
            out.sort(key=lambda x: (-x[1], -x[2]))
            print(f" [{k}] 상위 5 (조합 {len(out)}개 중 4/4 개선 {sum(o[1] == 4 for o in out)}개)")
            for o in out[:5]:
                print(o[0])

    print("\n━━ ② 정규화 — 손잡이 하나만 v^a 로 (v = 지수 변동성 ÷ 과거 중앙값)")
    for w in (60, 20):
        for k in ("size", "buy_ibs", "sell_gap", "min_sell"):
            out = []
            for a in (-1.0, -0.5, -0.25, 0.25, 0.5, 1.0):
                def fn(t, k=k, a=a, w=w):
                    f = t.v[(INDEX_OF[t.tk], w)] ** a
                    if k == "size":
                        return t.run(split=np.clip(5.0 / f, 1.5, 50))
                    if k == "buy_ibs":
                        return t.run(buy_ibs=np.clip(0.15 * f, 0.0, 0.6))
                    if k == "sell_gap":
                        return t.run(sell_ibs=np.clip(1 - 0.20 * f, 0.4, 0.99))
                    return t.run(min_sell=np.clip(0.5 * f, 0.1, 1.0))
                out.append(trial(f"정규화-{w}", f"{k} a={a:+.2f} (창 {w})", fn))
            print(f" [{k} · 창 {w}일]")
            for o in out:
                print(o[0])
    pd.DataFrame(rows).to_csv(os.path.join(R, "ibs_mode_norm_single.csv"), index=False, encoding="utf-8-sig")


if __name__ == "__main__":
    main()
