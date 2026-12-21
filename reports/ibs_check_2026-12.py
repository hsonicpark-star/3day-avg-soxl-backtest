"""
IBS 매매 후보 파라미터 점검 (2026-12-21) — ibs_opt_2026-12.py 의 후속

후보: 고점저점형 공통값 (저점 3 · 고점 3 · 5분할 · 최소매도율 50% · 매수 IBS 15% · 매도 IBS 80%)
     원본값 (저점 2 · 고점 5 · …) · 모드형 원본 시트값
점검: ① 손잡이 하나씩 흔들기 ② 시작일 밀기(갱신 주기 박자) ③ 체결 오차(슬리피지)
     ④ IBS 없이 저점·고점만 / 저점·고점 없이 IBS 만 ⑤ 연도별 ⑥ 모드형 보유기간 민감도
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
START, SPLIT_D = "2010-04-01", "2019-01-01"
CACHE = os.path.join(R, "_ibs_cache")
COMMON = dict(lo_n=3, hi_n=3, split=5, min_sell=0.5, buy_ibs=0.15, sell_ibs=0.80)
ORIG = dict(lo_n=2, hi_n=5, split=5, min_sell=0.5, buy_ibs=0.15, sell_ibs=0.80)


def load(tk):
    return pd.read_pickle(os.path.join(CACHE, f"{tk}.pkl"))


class T:
    def __init__(self, tk):
        d = load(tk)
        self.tk, self.d = tk, d
        self.H, self.L, self.C, self.idx = d["High"].values, d["Low"].values, d["Close"].values, d.index
        self.ibs = E.ibs_of(self.H, self.L, self.C)
        self.bull = E.bull_flags(load("QQQ")["Close"], 200).shift(1).reindex(d.index).fillna(1.0).values.astype(bool)
        self.i0 = int(d.index.searchsorted(pd.Timestamp(START)))
        self.i1 = int(d.index.searchsorted(pd.Timestamp(SPLIT_D)))

    def hl(self, a=None, b=None, slip=0.0, **kw):
        a = self.i0 if a is None else a
        p = E.HLParams(fee=FEE + slip, sec=SEC, **kw)
        return pd.Series(E.run_hl(self.H[:b], self.L[:b], self.C[:b], p, 10000, a), index=self.idx[a:b])

    def mode(self, a=None, b=None, slip=0.0, **kw):
        a = self.i0 if a is None else a
        p = E.ModeParams(fee=FEE + slip, sec=SEC, **kw)
        return pd.Series(E.run_mode(self.C[a:b], self.ibs[a:b], self.bull[a:b], p, 10000), index=self.idx[a:b])


def m(s):
    c, d, k = E.metrics(s.values, s.index, 10000)
    return f"{c * 100:5.1f}% / {d * 100:6.1f}% / {k:4.2f}"


def three(t, fn, **kw):
    return f"전체 {m(fn(**kw))} | 앞 {m(fn(b=t.i1, **kw))} | 뒤 {m(fn(a=t.i1, **kw))}"


def yearly(s):
    ye = s.groupby(s.index.year).last()
    r = ye.pct_change() * 100
    r.iloc[0] = (ye.iloc[0] / 10000 - 1) * 100
    dd = (s / np.maximum(s.cummax(), 10000) - 1).groupby(s.index.year).min() * 100
    return r, dd


def main():
    ys = {}
    for tk in ("SOXL", "TQQQ"):
        t = T(tk)
        print(f"\n████ {tk}  {t.idx[t.i0].date()} ~ {t.idx[-1].date()}   (CAGR / MDD / Calmar)")
        print("  고점저점형 공통값 :", three(t, t.hl, **COMMON))
        print("  고점저점형 원본값 :", three(t, t.hl, **ORIG))
        print("  모드형 원본 시트값:", three(t, t.mode))
        print("  ① 손잡이 하나씩 흔들기 (공통값 기준, 전체 구간)")
        for k, vals in (("lo_n", (1, 2, 3, 4, 5, 7)), ("hi_n", (2, 3, 4, 5, 7)), ("split", (3, 4, 5, 6, 7, 8, 10)), ("min_sell", (0.25, 0.4, 0.5, 0.6, 0.75, 1.0)),
                        ("buy_ibs", (0.05, 0.10, 0.15, 0.20, 0.25, 0.30)), ("sell_ibs", (0.65, 0.70, 0.75, 0.80, 0.85, 0.90)), ("renew", (1, 5, 10, 20, 60))):
            print(f"     {k:9s} " + " | ".join(f"{v}: {m(t.hl(**dict(COMMON, **{k: v})))}" for v in vals))
        print("  ② 시작일을 하루씩 밀기 (0~9일) — 공통값")
        r = [E.metrics(t.hl(a=t.i0 + j, **COMMON).values, t.idx[t.i0 + j:], 10000) for j in range(10)]
        print("     CAGR " + " ".join(f"{x[0] * 100:.1f}" for x in r) + "   MDD " + " ".join(f"{x[1] * 100:.1f}" for x in r))
        r = [E.metrics(t.mode(a=t.i0 + j).values, t.idx[t.i0 + j:], 10000) for j in range(10)]
        print("     모드형 원본값 CAGR " + " ".join(f"{x[0] * 100:.1f}" for x in r) + "   MDD " + " ".join(f"{x[1] * 100:.1f}" for x in r))
        print("  ③ 체결 오차 (편도, 매수는 비싸게·매도는 싸게)")
        for sl in (0.0, 0.0005, 0.001, 0.002):
            print(f"     {sl * 100:.2f}%  공통값 {m(t.hl(slip=sl, **COMMON))}   모드형 원본값 {m(t.mode(slip=sl))}")
        print("  ④ 구성 요소 분해 (공통값)")
        print("     전부 사용          :", three(t, t.hl, **COMMON))
        print("     IBS 없이 저점·고점만:", three(t, t.hl, use_ibs=False, **COMMON), " ← 장 시작 전 주문 가능")
        print("     저점·고점 없이 IBS만:", three(t, t.hl, use_lo=False, use_hi=False, **COMMON))
        print("     매수만 IBS 추가     :", "(생략)" if False else three(t, t.hl, use_hi=True, use_lo=True, **dict(COMMON, sell_ibs=9.9)))
        print("     매도만 IBS 추가     :", three(t, t.hl, **dict(COMMON, buy_ibs=-9.9)))
        print("  ⑥ 모드형 보유기간 민감도 (원본 시트값에서 보유기간만)")
        print("     " + " | ".join(f"{h}일: {m(t.mode(up_hold=h, dn_hold=h))}" for h in (3, 4, 5, 6, 7, 8, 10)))
        print("     분할수 " + " | ".join(f"{h}: {m(t.mode(up_split=h, dn_split=h))}" for h in (2, 3, 4, 5)))
        print("     매수 IBS 를 소수 둘째 자리로 (0.28/0.95/0.37/0.60):", m(t.mode(up_buy=.28, up_sell=.95, dn_buy=.37, dn_sell=.60)))
        s1, s2, s3 = t.hl(**COMMON), t.hl(**ORIG), t.mode()
        _, tr = E.run_hl(t.H, t.L, t.C, E.HLParams(fee=FEE, sec=SEC, **COMMON), 10000, t.i0, detail=True)
        nb = sum(1 for x in tr if x[1] == "매수"); sells = [x for x in tr if x[1] == "매도"]
        print(f"  공통값 거래: 매수 {nb}회 · 매도 {len(sells)}회 (연 {len(tr) / ((t.idx[-1] - t.idx[t.i0]).days / 365):.0f}회) · 매도 승률 {np.mean([x[4] > 0 for x in sells]) * 100:.1f}%")
        for nm, s in (("공통값", s1), ("원본값", s2), ("모드형", s3)):
            r, dd = yearly(s)
            ys[f"{tk} {nm}"] = r
            ys[f"{tk} {nm} 연중낙폭"] = dd
        bh = pd.Series(t.C[t.i0:] / t.C[t.i0 - 1] * 10000, index=t.idx[t.i0:])
        ys[f"{tk} 보유"] = yearly(bh)[0]
    y = pd.DataFrame(ys).round(1)
    y.to_csv(os.path.join(R, "ibs_yearly_candidates.csv"), encoding="utf-8-sig")
    print("\n━━ 연도별 수익률 (%)")
    print(y[[c for c in y.columns if "낙폭" not in c]].T.to_string())
    print("━━ 연중 최대 낙폭 (%)")
    print(y[[c for c in y.columns if "낙폭" in c]].T.to_string())


if __name__ == "__main__":
    main()
