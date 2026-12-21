"""
IBS 고점저점형 + 정규화 15종 중 미시험 항목 (2026-12-21)

기준선: 저점 3 · 고점 3 · 5분할 · 최소매도율 50% · 매수 IBS 15% · 매도 IBS 80%
추가 구조를 하나씩 붙여 6칸(SOXL·TQQQ × 합성 ~2010 · 앞 2010~2018 · 뒤 2019~) Calmar 로 판정.

  08 보유 기한     hold      : 첫 매수(또는 마지막 매수) 후 N거래일째 종가 전량 청산 · 정규화형 N ÷ v²
  09 총 보유 한도  cap       : 투입 원가 ≤ 투자금 × cap ÷ v^a
  02 주문 간격     space     : 직전 매수가 × (1 − k·σ) 이하일 때만 추가 매수
  01 매수 가격     buyline   : 저점 대신 전일 종가 × (1 − k·σ)
  05/06 익절률     tp        : 종가 ≥ 평단 × (1 + k·σ) 이면 매도 주문가를 그 값까지 낮춤
  13 매도선        sellline  : 고점 대신 전일 종가 × (1 + k·σ)
  04 매수금 배분   alloc     : 회당 예산 × (1 − β × 사용률)
  11 재투자율      reinv     : 갱신 때 실현손익의 일부만 투자금에 반영
  10 연속 모드     rsi       : RSI(14) 40~60 을 0~1 로 이어 매도 IBS · 최소매도율 · 매수 크기를 보간

σ = 종목 전일까지 20일 일간수익률 표준편차 · v = 60일 σ ÷ 그 과거 중앙값 (모두 전일까지).
합성 구간: 지수(^SOX · ^NDX) 일간 등락과 장중 고저를 3배로 늘린 가상 주가 (운용보수·금리 미반영).
"""
import os, sys, warnings
warnings.filterwarnings("ignore")
HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
R = os.path.join(HERE, "reports")
sys.path.insert(0, HERE)
import numpy as np
import pandas as pd
import ibs_engine as E

FEE, SEC = 0.00023, 0.0000278
CACHE = os.path.join(R, "_ibs_cache")
INDEX = {"SOXL": "^SOX", "TQQQ": "^NDX"}
BASE = dict(lo_n=3, hi_n=3, split=5.0, min_sell=0.5, buy_ibs=0.15, sell_ibs=0.80)


def load(tk, start="2005-01-01"):
    os.makedirs(CACHE, exist_ok=True)
    f = os.path.join(CACHE, f"{tk.replace('^', '_')}.pkl")
    if not os.path.exists(f):
        E.load_ohlc(tk, start).to_pickle(f)
    return pd.read_pickle(f)


def synth(index_tk, end="2010-03-31", lev=3.0):
    """지수 OHLC → 3배 가상 주가. 종가는 일간 등락 3배 복리, 고가·저가는 전일 종가 대비 등락을 3배."""
    x = load(index_tk, "1990-01-01")
    x = x[x.index <= end]
    r = x["Close"].pct_change().fillna(0.0).clip(lower=-0.33)
    c = 100.0 * (1 + lev * r).cumprod()
    pc = c.shift(1).fillna(100.0)
    xp = x["Close"].shift(1).fillna(x["Close"].iloc[0])
    h = pc * (1 + lev * (x["High"] / xp - 1)).clip(lower=0.01)
    l = pc * (1 + lev * (x["Low"] / xp - 1)).clip(lower=0.01)
    return pd.DataFrame({"High": np.maximum(h, c), "Low": np.minimum(l, c), "Close": c})


def rsi(c, n=14):
    d = c.diff()
    up = d.clip(lower=0).ewm(alpha=1 / n, adjust=False).mean()
    dn = (-d.clip(upper=0)).ewm(alpha=1 / n, adjust=False).mean()
    return 100 - 100 / (1 + up / dn.replace(0, np.nan))


class D:
    """한 구간의 데이터 + 전일까지의 보조 지표."""
    def __init__(self, d, start, end=None):
        d = d if end is None else d[d.index < end]
        self.H, self.L, self.C, self.idx = d["High"].values, d["Low"].values, d["Close"].values, d.index
        self.i0 = int(d.index.searchsorted(pd.Timestamp(start)))
        c = d["Close"]
        ret = c.pct_change()
        self.sig = ret.rolling(20).std().shift(1).bfill().values
        sd = ret.rolling(60).std()
        self.v = (sd / sd.expanding(250).median()).shift(1).fillna(1.0).clip(0.4, 2.5).values
        self.pc = c.shift(1).values
        self.g = ((rsi(c).shift(1) - 40) / 20).clip(0, 1).fillna(0.5).values
        self.lo = {k: c.rolling(k).min().shift(1).values for k in (2, 3, 5)}
        self.hi = {k: c.rolling(k).max().shift(1).values for k in (2, 3, 5)}


def sim(d, lo_n=3, hi_n=3, split=5.0, min_sell=0.5, buy_ibs=0.15, sell_ibs=0.80, renew=10, capital=10000.0,
        hold=None, hold_norm=False, hold_from="first", cap=1.0, cap_a=0.0, space=0.0, buyline=None, tp=None,
        sellline=None, alloc=0.0, reinv=1.0, rsi_sell=None, rsi_ms=None, rsi_size=None, size_a=0.0):
    H, L, C = d.H, d.L, d.C
    n, start = len(C), d.i0
    eq = np.empty(n - start)
    cash, sh, cost, cyc, pend = capital, 0, 0.0, capital, 0.0
    t_first = t_last = -1
    last_px = np.inf
    lo, hi = d.lo[lo_n], d.hi[hi_n]
    for i in range(start, n):
        if (i - start) % renew == 0 and i > start:
            cyc += pend * (reinv if pend > 0 else 1.0)
            pend = 0.0
        c, sg, v, g = C[i], d.sig[i], d.v[i], d.g[i]
        rng = H[i] - L[i]
        s_i = sell_ibs if rsi_sell is None else rsi_sell[0] * (1 - g) + rsi_sell[1] * g
        ms = min_sell if rsi_ms is None else rsi_ms[0] * (1 - g) + rsi_ms[1] * g
        bpx = L[i] + buy_ibs * rng
        spx = L[i] + s_i * rng
        lo_i = lo[i] if buyline is None else d.pc[i] * (1 - buyline * sg)
        hi_i = hi[i] if sellline is None else d.pc[i] * (1 + sellline * sg)
        if lo_i == lo_i and lo_i > bpx:
            bpx = lo_i
        if hi_i == hi_i and hi_i < spx:
            spx = hi_i
        if tp is not None and sh > 0:
            spx = min(spx, cost / sh * (1 + tp * sg))
        remain = max(min(cash, cyc), 0.0)
        if sh > 0:
            t0 = t_first if hold_from == "first" else t_last
            lim = hold if not hold_norm else (min(max(round(hold / (v * v)), 2), hold * 3) if hold else None)
            if lim is not None and i - t0 >= lim:
                q = sh
            elif c >= spx:
                prog = min(max(1 - remain / cyc, 0.0), 1.0) if cyc > 0 else 1.0
                q = min(sh, max(int(sh * (ms + prog * (1 - ms)) + 1e-9), 1))
            else:
                q = 0
            if q:
                got = q * c * (1 - FEE - SEC)
                part = cost * q / sh
                pend += got - part
                cash += got
                cost -= part
                sh -= q
                if sh == 0:
                    last_px = np.inf
        room = cyc * cap / (v ** cap_a) - cost if (cap < 1.0 or cap_a) else np.inf
        if c <= bpx and remain > 0 and room > 0 and (space == 0.0 or c <= last_px * (1 - space * sg)):
            sp = split if rsi_size is None else rsi_size[0] * (1 - g) + rsi_size[1] * g
            amt = cyc / sp * (1 - alloc * min(cost / cyc, 1.0)) / (v ** size_a if size_a else 1.0)
            amt = min(amt, remain, room)
            q = int(amt / (bpx * (1 + FEE))) if bpx > 0 and amt > 0 else 0
            if q >= 1:
                if sh == 0:
                    t_first = i
                t_last = i
                last_px = c
                pay = q * c * (1 + FEE)
                cash -= pay
                cost += pay
                sh += q
        eq[i - start] = cash + sh * c
    cg, m, k = E.metrics(eq, d.idx[start:], capital)
    return cg * 100, m * 100, k


CELLS = []


def setup():
    for tk in ("SOXL", "TQQQ"):
        s = synth(INDEX[tk])
        real = load(tk)
        CELLS.append((f"{tk} 합성", D(s, s.index[260])))
        CELLS.append((f"{tk} 앞", D(real, "2010-04-01", "2019-01-01")))
        CELLS.append((f"{tk} 뒤", D(real, "2019-01-01")))
        CELLS.append((f"{tk} 전체", D(real, "2010-04-01")))


JUDGE = [0, 1, 2, 4, 5, 6]        # 판정에 쓰는 6칸 (전체 칸 제외)
ROWS = []


def trial(tag, base=None, **kw):
    rs = [sim(d, **kw) for _, d in CELLS]
    wins = 0 if base is None else sum(rs[j][2] > base[j][2] + 1e-9 for j in JUDGE)
    dk = 0.0 if base is None else float(np.mean([rs[j][2] - base[j][2] for j in JUDGE]))
    cal = " ".join(f"{rs[j][2]:4.2f}" for j in (0, 1, 2)) + " | " + " ".join(f"{rs[j][2]:4.2f}" for j in (4, 5, 6))
    full = f"SOXL {rs[3][0]:5.1f}% {rs[3][1]:6.1f}% {rs[3][2]:4.2f} · TQQQ {rs[7][0]:5.1f}% {rs[7][1]:6.1f}% {rs[7][2]:4.2f}"
    print(f"  {tag:30s} {cal}   {full}   개선 {wins}/6  Δ {dk:+.2f}")
    ROWS.append(dict(설정=tag, 개선=wins, dCalmar=dk, **{f"{CELLS[j][0]}_{nm}": rs[j][q] for j in range(8) for q, nm in enumerate(("CAGR", "MDD", "Calmar"))}))
    return rs


def main():
    setup()
    for nm, d in CELLS:
        print(f"   {nm}: {d.idx[d.i0].date()} ~ {d.idx[-1].date()}", end="")
    print("\n  (Calmar: SOXL 합성·앞·뒤 | TQQQ 합성·앞·뒤   · 전체 2010-04~ CAGR MDD Calmar)")
    b = trial("기준선")
    print("─ 08 보유 기한")
    for h in (3, 4, 5, 6, 7, 8, 10, 15, 20):
        trial(f"보유 {h}일 (첫 매수 기준)", b, hold=h)
    for h in (3, 5, 8, 10):
        trial(f"보유 {h}일 (마지막 매수 기준)", b, hold=h, hold_from="last")
    for h in (6, 10, 15):
        trial(f"보유 {h}일 ÷ v² (첫 매수)", b, hold=h, hold_norm=True)
    print("─ 09 총 보유 한도")
    for cp, a in ((0.6, 0), (0.8, 0), (1.0, 0.5), (1.0, 1.0), (0.8, 0.5), (0.8, 1.0)):
        trial(f"한도 {cp:.0%} ÷ v^{a}", b, cap=cp, cap_a=a)
    print("─ 02 주문 간격")
    for k in (0.1, 0.25, 0.5, 1.0):
        trial(f"간격 {k}σ", b, space=k)
    print("─ 01 매수 가격 (저점 대신 전일 종가 × (1 − kσ))")
    for k in (0.0, 0.25, 0.5, 0.75, 1.0, 1.5):
        trial(f"매수선 {k}σ", b, buyline=k)
    print("─ 13 매도선 (고점 대신 전일 종가 × (1 + kσ))")
    for k in (0.0, 0.25, 0.5, 0.75, 1.0, 1.5):
        trial(f"매도선 {k}σ", b, sellline=k)
    print("─ 05/06 익절률 (평단 × (1 + kσ))")
    for k in (0.25, 0.5, 1.0, 1.5, 2.0):
        trial(f"익절 {k}σ", b, tp=k)
    print("─ 04 매수금 배분")
    for be in (-1.0, -0.5, 0.3, 0.6):
        trial(f"배분 β={be:+.1f}", b, alloc=be)
    print("─ 11 재투자율")
    for rv in (0.25, 0.5, 0.75):
        trial(f"재투자 {rv:.0%}", b, reinv=rv)
    print("─ 10 RSI 연속 모드 (RSI 40 → 60)")
    for a, z in ((0.7, 0.9), (0.9, 0.7), (0.75, 0.85), (0.85, 0.75)):
        trial(f"매도 IBS {a} → {z}", b, rsi_sell=(a, z))
    for a, z in ((0.25, 1.0), (1.0, 0.25), (0.5, 1.0), (1.0, 0.5)):
        trial(f"최소매도율 {a} → {z}", b, rsi_ms=(a, z))
    for a, z in ((4, 6), (6, 4), (3, 8), (8, 3)):
        trial(f"분할 {a} → {z}", b, rsi_size=(a, z))
    pd.DataFrame(ROWS).to_csv(os.path.join(R, "ibs_norm15_single.csv"), index=False, encoding="utf-8-sig")


if __name__ == "__main__":
    main()
