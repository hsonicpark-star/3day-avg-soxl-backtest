"""
IBS 고점저점형 — 기준선을 넘는 구조 찾기 (2026-12-21)

기준선: 저점 3 · 고점 3 · 5분할 · 최소매도율 50% · 매수 IBS 15% · 매도 IBS 80% · 갱신 10일
앞선 두 차례(모드·정규화 292조합 · 정규화 15종 62조합)에서 안 해 본 구조만 하나씩 붙인다.

  A 진입   rk      : 당일 변동폭 대신 최근 k일 고가~저가 범위에서의 위치로 매수가 계산
           down    : 전일 종가보다 내린 날만 매수
           lo_and  : 저점 조건을 OR(MAX) 대신 AND(MIN) 로
  B 청산   ph      : 종가 > 전일 고가면 매도 (추가 조건)
           hi_and  : 고점 조건을 AND(MAX) 로
           pmin    : 평단 × (1 + x) 이상일 때만 매도 · loss_r: 손실 중 매도는 비율을 줄임
  C 크기   tiers   : 회차별 매수금 비중 (뒤로 갈수록 크게 / 작게)
           ibs_g   : IBS 가 낮을수록 크게
           eqbase  : 회당 예산 = 전일 총자산 ÷ 분할 (갱신 주기 대신 매일 복리)
  D 위험   vreg    : 월말 지수 변동성 레짐(V1) 위험 달 — 분할수 × m · 최소매도율 변경
           ddb     : 계좌 낙폭이 thr 넘으면 매수금 × mult
  E 묶음   pool    : SOXL + TQQQ 를 한 계좌(공용 예수금)에서 같이 운용 · 반반 따로 운용

판정 6칸 = SOXL·TQQQ × 합성(지수 3배, ~2010-03) · 앞(2010~2018) · 뒤(2019~) Calmar.
"""
import os, sys, warnings, importlib.util
warnings.filterwarnings("ignore")
HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
R = os.path.join(HERE, "reports")
sys.path.insert(0, HERE)
import numpy as np
import pandas as pd
import ibs_engine as E
import dss_engine as DE

_sp = importlib.util.spec_from_file_location("n15", os.path.join(R, "ibs_norm15_2026-12.py"))
N = importlib.util.module_from_spec(_sp)
_sp.loader.exec_module(N)
FEE, SEC = N.FEE, N.SEC
INDEX = N.INDEX


class D:
    def __init__(self, d, start, end=None, regime_px=None):
        d = d if end is None else d[d.index < end]
        self.H, self.L, self.C, self.idx = d["High"].values, d["Low"].values, d["Close"].values, d.index
        self.i0 = int(d.index.searchsorted(pd.Timestamp(start)))
        c = d["Close"]
        self.pc = c.shift(1).values
        self.ph = d["High"].shift(1).values
        self.lo = {k: c.rolling(k).min().shift(1).values for k in (2, 3, 5)}
        self.hi = {k: c.rolling(k).max().shift(1).values for k in (2, 3, 5)}
        self.Hk = {k: d["High"].rolling(k).max().values for k in (1, 2, 3, 5, 10)}
        self.Lk = {k: d["Low"].rolling(k).min().values for k in (1, 2, 3, 5, 10)}
        self.risk = np.zeros(len(d), bool)
        if regime_px is not None:
            m = DE.vol_regime_months(regime_px[regime_px.index <= d.index[-1]])
            per = d.index.to_period("M")
            self.risk = np.array([m.get(p) == "위험" for p in per])


def sim(d, lo_n=3, hi_n=3, split=5.0, min_sell=0.5, buy_ibs=0.15, sell_ibs=0.80, renew=10, capital=10000.0,
        rk=1, rk_sell=1, down=False, lo_and=False, hi_and=False, ph=False, pmin=None, loss_r=1.0,
        tiers=None, ibs_g=0.0, eqbase=False, vreg_split=1.0, vreg_ms=None, vreg_nobuy=False,
        ddb=None, tier_reset="flat", cashfrac=None, ret_eq=False, util=False):
    H, L, C = d.H, d.L, d.C
    n, start = len(C), d.i0
    eq = np.empty(n - start)
    cash, sh, cost, cyc, pend = capital, 0, 0.0, capital, 0.0
    nb = 0                      # 이번 보유 묶음의 매수 횟수
    peak = prev_eq = capital
    lo, hi = d.lo[lo_n], d.hi[hi_n]
    Hb, Lb, Hs, Ls = d.Hk[rk], d.Lk[rk], d.Hk[rk_sell], d.Lk[rk_sell]
    used = 0.0
    for i in range(start, n):
        if (i - start) % renew == 0 and i > start:
            cyc += pend
            pend = 0.0
        if eqbase:
            cyc = prev_eq
        c = C[i]
        risk = d.risk[i]
        bpx = Lb[i] + buy_ibs * (Hb[i] - Lb[i])
        spx = Ls[i] + sell_ibs * (Hs[i] - Ls[i])
        if lo[i] == lo[i]:
            bpx = min(bpx, lo[i]) if lo_and else max(bpx, lo[i])
        if hi[i] == hi[i]:
            spx = max(spx, hi[i]) if hi_and else min(spx, hi[i])
        if ph and d.ph[i] == d.ph[i]:
            spx = min(spx, d.ph[i] + 0.01)
        remain = max(min(cash, cyc), 0.0)
        if sh > 0 and c >= spx:
            avg = cost / sh
            if pmin is None or c >= avg * (1 + pmin):
                ms = min_sell if not (risk and vreg_ms is not None) else vreg_ms
                prog = min(max(1 - remain / cyc, 0.0), 1.0) if cyc > 0 else 1.0
                ratio = ms + prog * (1 - ms)
                if c < avg:
                    ratio *= loss_r
                q = min(sh, max(int(sh * ratio + 1e-9), 1)) if ratio > 0 else 0
                if q:
                    got = q * c * (1 - FEE - SEC)
                    part = cost * q / sh
                    pend += got - part
                    cash += got
                    cost -= part
                    sh -= q
                    if sh == 0 or tier_reset == "sell":
                        nb = 0
        if c <= bpx and remain > 0 and not (down and c >= d.pc[i]) and not (risk and vreg_nobuy):
            sp = split * (vreg_split if risk else 1.0)
            amt = cyc / sp
            if tiers is not None:
                amt = cyc * tiers[min(nb, len(tiers) - 1)]
            if cashfrac is not None:
                amt = remain / cashfrac
            if ibs_g:
                rng = H[i] - L[i]
                v = (c - L[i]) / rng if rng > 0 else 0.5
                amt *= 1 + ibs_g * (1 - 2 * min(v / max(buy_ibs, 1e-9), 1.0))
            if ddb is not None and prev_eq < peak * (1 - ddb[0]):
                amt *= ddb[1]
            amt = min(amt, remain)
            q = int(amt / (bpx * (1 + FEE))) if bpx > 0 and amt > 0 else 0
            if q >= 1:
                pay = q * c * (1 + FEE)
                cash -= pay
                cost += pay
                sh += q
                nb += 1
        prev_eq = cash + sh * c
        peak = max(peak, prev_eq)
        used += sh * c / prev_eq
        eq[i - start] = prev_eq
    if ret_eq:
        return pd.Series(eq, index=d.idx[start:])
    cg, m, k = E.metrics(eq, d.idx[start:], capital)
    return (cg * 100, m * 100, k) + ((used / (n - start) * 100,) if util else ())


def pool(da, db, split=5.0, lo_n=3, hi_n=3, min_sell=0.5, buy_ibs=0.15, sell_ibs=0.80, renew=10, capital=10000.0,
         per_cap=1.0):
    """두 종목을 한 계좌에서 — 예수금·투자금 공용. 회당 매수 = 투자금 ÷ split (종목마다 따로 주문).
    per_cap: 한 종목 원가 한도 (투자금 대비). 날짜는 두 종목 공통 거래일."""
    idx = da.idx[da.i0:].intersection(db.idx[db.i0:])
    ia, ib = da.idx.get_indexer(idx), db.idx.get_indexer(idx)
    cash, cyc, pend = capital, capital, 0.0
    sh, cost = [0, 0], [0.0, 0.0]
    eq = np.empty(len(idx))
    for t in range(len(idx)):
        if t % renew == 0 and t > 0:
            cyc += pend
            pend = 0.0
        remain0 = max(min(cash, cyc), 0.0)
        prog = min(max(1 - remain0 / cyc, 0.0), 1.0) if cyc > 0 else 1.0
        px = []
        for j, (d, i) in enumerate(((da, ia[t]), (db, ib[t]))):
            c, rng = d.C[i], d.H[i] - d.L[i]
            bpx, spx = d.L[i] + buy_ibs * rng, d.L[i] + sell_ibs * rng
            lo, hi = d.lo[lo_n][i], d.hi[hi_n][i]
            if lo == lo:
                bpx = max(bpx, lo)
            if hi == hi:
                spx = min(spx, hi)
            px.append((c, bpx))
            if sh[j] > 0 and c >= spx:
                q = min(sh[j], max(int(sh[j] * (min_sell + prog * (1 - min_sell)) + 1e-9), 1))
                got = q * c * (1 - FEE - SEC)
                part = cost[j] * q / sh[j]
                pend += got - part
                cash += got
                cost[j] -= part
                sh[j] -= q
        remain = remain0                                   # 매수 한도는 주문 전 예수금 기준 (단일 계좌 규칙과 같게)
        for j, (c, bpx) in enumerate(px):
            if c <= bpx and remain > 0 and cost[j] < cyc * per_cap:
                amt = min(cyc / split, remain, cyc * per_cap - cost[j])
                q = int(amt / (bpx * (1 + FEE))) if bpx > 0 else 0
                if q >= 1:
                    pay = q * c * (1 + FEE)
                    cash -= pay
                    remain -= pay
                    cost[j] += pay
                    sh[j] += q
        eq[t] = cash + sh[0] * px[0][0] + sh[1] * px[1][0]
    cg, m, k = E.metrics(eq, idx, capital)
    return cg * 100, m * 100, k


def half(ea, eb, rebal=None):
    """두 자산 곡선을 반반. rebal='A' 면 매년 초 반반으로 다시 맞춤."""
    idx = ea.index.intersection(eb.index)
    ra, rb = ea[idx].pct_change().fillna(0.0).values, eb[idx].pct_change().fillna(0.0).values
    a = b = 0.5
    out = np.empty(len(idx))
    for t in range(len(idx)):
        if rebal == "A" and t > 0 and idx[t].year != idx[t - 1].year:
            a = b = (a + b) / 2
        a *= 1 + ra[t]
        b *= 1 + rb[t]
        out[t] = a + b
    cg, m, k = E.metrics(out, idx, 1.0)
    return cg * 100, m * 100, k


CELLS, ROWS = [], []
JUDGE = [0, 1, 2, 4, 5, 6]


def setup():
    for tk in ("SOXL", "TQQQ"):
        ix = N.load(INDEX[tk], "1990-01-01")["Close"]
        s = N.synth(INDEX[tk])
        real = N.load(tk)
        CELLS.append((f"{tk} 합성", D(s, s.index[900], regime_px=ix)))
        CELLS.append((f"{tk} 앞", D(real, "2010-04-01", "2019-01-01", regime_px=ix)))
        CELLS.append((f"{tk} 뒤", D(real, "2019-01-01", regime_px=ix)))
        CELLS.append((f"{tk} 전체", D(real, "2010-04-01", regime_px=ix)))


def trial(tag, base=None, **kw):
    rs = [sim(d, **kw) for _, d in CELLS]
    wins = 0 if base is None else sum(rs[j][2] > base[j][2] + 1e-9 for j in JUDGE)
    dk = 0.0 if base is None else float(np.mean([rs[j][2] - base[j][2] for j in JUDGE]))
    cal = " ".join(f"{rs[j][2]:4.2f}" for j in (0, 1, 2)) + " | " + " ".join(f"{rs[j][2]:4.2f}" for j in (4, 5, 6))
    full = f"SOXL {rs[3][0]:5.1f}% {rs[3][1]:6.1f}% {rs[3][2]:4.2f} · TQQQ {rs[7][0]:5.1f}% {rs[7][1]:6.1f}% {rs[7][2]:4.2f}"
    mark = " ★" if wins == 6 else ""
    print(f"  {tag:34s} {cal}   {full}   개선 {wins}/6  Δ {dk:+.2f}{mark}")
    ROWS.append(dict(설정=tag, 개선=wins, dCalmar=dk, **{f"{CELLS[j][0]}_{nm}": rs[j][q] for j in range(8) for q, nm in enumerate(("CAGR", "MDD", "Calmar"))}))
    return rs


def main():
    setup()
    print("  (Calmar: SOXL 합성·앞·뒤 | TQQQ 합성·앞·뒤   · 전체 2010-04~ CAGR MDD Calmar)")
    b = trial("기준선")
    u = [sim(d, util=True)[3] for _, d in CELLS]
    print("  평균 주식 비중(%):", " ".join(f"{CELLS[j][0]} {u[j]:.0f}" for j in range(8)))
    print("  위험 달 비율(%):", " ".join(f"{CELLS[j][0]} {CELLS[j][1].risk[CELLS[j][1].i0:].mean() * 100:.0f}" for j in range(8)))

    print("─ A 진입")
    for k in (2, 3, 5, 10):
        for x in (0.10, 0.15, 0.25):
            trial(f"매수 {k}일 범위 {x:.0%}", b, rk=k, buy_ibs=x)
    trial("내린 날만 매수", b, down=True)
    trial("저점 AND", b, lo_and=True)
    for x in (0.25, 0.35, 0.5):
        trial(f"저점 AND · 매수 IBS {x:.0%}", b, lo_and=True, buy_ibs=x)
    print("─ B 청산")
    for k in (2, 3, 5):
        for x in (0.7, 0.8, 0.9):
            trial(f"매도 {k}일 범위 {x:.0%}", b, rk_sell=k, sell_ibs=x)
    trial("전일 고가 돌파 매도 추가", b, ph=True)
    trial("고점 AND", b, hi_and=True)
    for x in (0.5, 0.6, 0.7):
        trial(f"고점 AND · 매도 IBS {x:.0%}", b, hi_and=True, sell_ibs=x)
    for x in (-0.05, -0.02, 0.0, 0.01, 0.02):
        trial(f"평단 {x:+.0%} 이상만 매도", b, pmin=x)
    for x in (0.0, 0.25, 0.5, 0.75):
        trial(f"손실 중 매도 비율 × {x}", b, loss_r=x)
    print("─ C 크기")
    for nm, w in (("뒤 크게 10·15·20·25·30", (.10, .15, .20, .25, .30)), ("뒤 크게 15·15·20·25·25", (.15, .15, .20, .25, .25)),
                  ("앞 크게 30·25·20·15·10", (.30, .25, .20, .15, .10)), ("첫 회 40·나머지 15", (.40, .15, .15, .15, .15)),
                  ("첫 회 10·나머지 22.5", (.10, .225, .225, .225, .225)), ("6회 10·10·15·20·20·25", (.10, .10, .15, .20, .20, .25))):
        trial(f"회차 비중 {nm}", b, tiers=w)
    for g in (-0.5, 0.5, 1.0):
        trial(f"IBS 낮을수록 크게 g={g:+.1f}", b, ibs_g=g)
    for sp in (4, 5, 6):
        trial(f"총자산 ÷ {sp} (매일 복리)", b, eqbase=True, split=sp)
    for rn in (1, 5, 20, 60):
        trial(f"갱신 {rn}일", b, renew=rn)
    print("─ D 위험 관리")
    for m in (1.5, 2.0, 3.0):
        trial(f"V1 위험 달 분할 × {m}", b, vreg_split=m)
    for ms in (0.25, 1.0):
        trial(f"V1 위험 달 최소매도율 {ms:.0%}", b, vreg_ms=ms)
    trial("V1 위험 달 분할 × 2 · 매도 100%", b, vreg_split=2.0, vreg_ms=1.0)
    trial("V1 위험 달 매수 안 함", b, vreg_nobuy=True)
    for sp in (4, 3):
        for m in (1.5, 2.0, 3.0):
            trial(f"{sp}분할 · V1 위험 달 × {m}", b, split=sp, vreg_split=m)
    for thr in (0.10, 0.15, 0.20):
        for mu in (0.5, 1.5):
            trial(f"낙폭 {thr:.0%} 넘으면 매수 × {mu}", b, ddb=(thr, mu))

    print("─ F 회차 방식 (매도가 나오면 1차로 되돌림) · 남은 예수금 ÷ N")
    W = {"4분할 균등 25×4": (.25,) * 4,
         "7차 10·10·15·15·15·15·20": (.10, .10, .15, .15, .15, .15, .20),
         "7차 8·10·12·14·16·18·22": (.08, .10, .12, .14, .16, .18, .22),
         "7차 5·10·15·15·15·20·20": (.05, .10, .15, .15, .15, .20, .20),
         "7차 20·20·15·15·10·10·10": (.20, .20, .15, .15, .10, .10, .10),
         "7차 25·20·15·15·10·10·5": (.25, .20, .15, .15, .10, .10, .05),
         "7차 균등 14.3": (1 / 7,) * 7,
         "5차 10·15·20·25·30": (.10, .15, .20, .25, .30),
         "5차 30·25·20·15·10": (.30, .25, .20, .15, .10),
         "4차 15·20·30·35": (.15, .20, .30, .35),
         "4차 35·30·20·15": (.35, .30, .20, .15),
         "1차 15 · 이후 25": (.15, .25),
         "1차 35 · 이후 20": (.35, .20),
         "1·2차 15 · 이후 30": (.15, .15, .30)}
    for nm, w in W.items():
        trial(f"회차 {nm}", b, tiers=w, tier_reset="sell")
    for nm in ("7차 10·10·15·15·15·15·20", "7차 20·20·15·15·10·10·10", "1차 15 · 이후 25"):
        trial(f"회차 {nm} · 매도 75%", b, tiers=W[nm], tier_reset="sell", sell_ibs=0.75)
    trial("매도 IBS 75% (회차 없음)", b, sell_ibs=0.75)
    for nf in (2, 3, 4, 5):
        trial(f"남은 예수금 ÷ {nf}", b, cashfrac=nf)
    for nf in (3, 4):
        trial(f"남은 예수금 ÷ {nf} · 매도 100%", b, cashfrac=nf, min_sell=1.0)
    print("─ E 묶음 (SOXL + TQQQ) — 합성 · 앞 · 뒤 · 전체  CAGR / MDD / Calmar")
    pairs = [(CELLS[j][1], CELLS[j + 4][1], CELLS[j][0].split()[1]) for j in range(4)]

    def show(tag, fn):
        rs = [fn(a, c) for a, c, _ in pairs]
        print(f"  {tag:34s} " + "   ".join(f"{nm} {r[0]:5.1f}% {r[1]:6.1f}% {r[2]:4.2f}" for r, (_, _, nm) in zip(rs, pairs)))
        ROWS.append(dict(설정="묶음 " + tag, **{f"묶음 {nm}_{q}": r[z] for r, (_, _, nm) in zip(rs, pairs) for z, q in enumerate(("CAGR", "MDD", "Calmar"))}))

    show("SOXL 단독 (공통 기간)", lambda a, c: half(sim(a, ret_eq=True), sim(a, ret_eq=True)))
    show("TQQQ 단독 (공통 기간)", lambda a, c: half(sim(c, ret_eq=True), sim(c, ret_eq=True)))
    show("반반 따로 (재조정 없음)", lambda a, c: half(sim(a, ret_eq=True), sim(c, ret_eq=True)))
    show("반반 따로 (매년 재조정)", lambda a, c: half(sim(a, ret_eq=True), sim(c, ret_eq=True), "A"))
    for sp in (4, 5, 6, 8, 10):
        show(f"공용 계좌 {sp}분할", lambda a, c, sp=sp: pool(a, c, split=sp))
    for sp in (5, 6, 8):
        for pc in (0.5, 0.6, 0.8):
            show(f"공용 계좌 {sp}분할 · 종목 한도 {pc:.0%}", lambda a, c, sp=sp, pc=pc: pool(a, c, split=sp, per_cap=pc))
    pd.DataFrame(ROWS).to_csv(os.path.join(R, "ibs_beyond_single.csv"), index=False, encoding="utf-8-sig")


if __name__ == "__main__":
    main()
