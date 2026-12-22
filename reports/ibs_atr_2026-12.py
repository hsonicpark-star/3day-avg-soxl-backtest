"""
IBS 고점저점형 × ATR — SOXL 한 종목 (2026-12-22)

ATR(n) = 최근 n일 TR 평균 · TR = MAX(고가−저가, |고가−전일 종가|, |저가−전일 종가|). 모두 전일까지 값(장 시작 전에 안다).

시험 1 · POINT 를 ATR 로
   저점 POINT = 전일 종가 − k×ATR  (원래: n일 최저 종가)   → 매수가 = MAX(IBS 가격, 저점 POINT)
   고점 POINT = 전일 종가 + k×ATR  (원래: m일 최고 종가)   → 매도가 = MIN(IBS 가격, 고점 POINT)
시험 2 · 매수금을 ATR 비율로
   v = ATR% ÷ 최근 3년 ATR% 중앙값 (ATR% = ATR ÷ 전일 종가) · 매수금 × v^(−a)   (a > 0 = 변동성 클수록 작게, 0.4~2.5 배로 제한)
   + 문턱형: v 가 문턱을 넘으면 매수금 ÷ 2

바탕 3종: 기준선 · 버팀형 · 꼭대기형 (ibs_engine.PRESETS). 규칙은 엔진 run_backtest 와 같게 옮겼고, ATR 을 끄면 엔진과 총자산이 일치하는지 먼저 확인한다.
판정 칸 5개: 앞(~2018) · 뒤(2019~2025) Calmar · 2026년 수익 · 합성(^SOX 3배, ~2010-03) Calmar · 맞춤 구간 전체 Calmar.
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

START, IS_END = "2010-04-01", "2025-12-31"
sp = importlib.util.spec_from_file_location("n15", os.path.join(R, "ibs_norm15_2026-12.py"))
N = importlib.util.module_from_spec(sp)
sp.loader.exec_module(N)


class D:
    def __init__(self, d, regime, s0):
        self.idx = d.index
        self.H, self.L, self.C = (d[k].to_numpy(float) for k in ("High", "Low", "Close"))
        c = d["Close"]
        pc = c.shift(1)
        tr = pd.concat([d["High"] - d["Low"], (d["High"] - pc).abs(), (d["Low"] - pc).abs()], axis=1).max(axis=1)
        self.pc = pc.values
        self.atr, self.v = {}, {}
        for n in (5, 10, 14, 20):
            a = tr.rolling(n).mean().shift(1)
            self.atr[n] = a.values
            ap = a / pc
            self.v[n] = (ap / ap.rolling(756, min_periods=60).median()).fillna(1.0).values
        self.lo = {k: c.rolling(k).min().shift(1).values for k in range(1, 8)}
        self.hi = {k: c.rolling(k).max().shift(1).values for k in range(1, 11)}
        self.risk = np.array([regime.get(p) == "위험" for p in d.index.to_period("M")])
        self.s0 = s0


def sim(d, P, lo=None, hi=None, mult=None, capital=10000.0):
    """엔진 run_backtest 와 같은 규칙. lo·hi = POINT 배열(없으면 n일 종가) · mult = 날짜별 매수금 배수."""
    p = dict(E.DEFAULTS)
    p.update(P)
    H, L, C = d.H, d.L, d.C
    lo = d.lo[int(p["lo_n"])] if lo is None else lo
    hi = d.hi[int(p["hi_n"])] if hi is None else hi
    fee, sfee = p["fee"], p["fee"] + p["sec"]
    K, w1, g, dep, cap, vs = int(p["tier_k"]), p["tier_w1"], p["tier_g"], p["depth"], p["cap"], p["vsplit"]
    bi, si, renew, ms, split = p["buy_ibs"], p["sell_ibs"], int(p["renew"]), p["min_sell"], int(p["split"])
    cash, sh, cost, cyc, pend, tier = capital, 0, 0.0, capital, 0.0, 0
    s0, n = d.s0, len(C)
    eq = np.empty(n - s0)
    for i in range(s0, n):
        if (i - s0) % renew == 0 and i > s0:
            cyc += pend
            pend = 0.0
        c, l = C[i], L[i]
        rng = H[i] - l
        bpx, spx = l + bi * rng, l + si * rng
        x = lo[i]
        if x == x and x > bpx:
            bpx = x
        x = hi[i]
        if x == x and x < spx:
            spx = x
        remain = max(min(cash, cyc), 0.0)
        prog = min(max(1 - remain / cyc, 0.0), 1.0) if cyc > 0 else 1.0
        room = cyc * cap - cost if cap < 1.0 else np.inf
        if K:
            base = cyc * w1 * g ** tier if tier < K else 0.0
        else:
            base = cyc / split
        if vs != 1.0 and d.risk[i]:
            base /= vs
        if mult is not None:
            base *= mult[i]
        bq = sq = 0
        if sh > 0 and c >= spx:
            sq = min(sh, max(int(sh * (ms + prog * (1 - ms)) + 1e-9), 1))
            got = sq * c * (1 - sfee)
            part = cost * sq / sh
            pend += got - part
            cash += got
            cost -= part
            sh -= sq
        if c <= bpx and remain > 0 and room > 0 and base > 0:
            f = 1.0
            if dep:
                j = sum(c <= l + bi * rng * (1 - k / 4) for k in (1, 2, 3))
                f = 1.0 + dep * (-0.75 + 0.5 * j)
            amt = min(base * f, remain, room)
            bq = int(amt / (bpx * (1 + fee))) if bpx > 0 else 0
            if bq >= 1:
                pay = bq * c * (1 + fee)
                cash -= pay
                cost += pay
                sh += bq
            else:
                bq = 0
        if K:
            tier = 0 if (sq or sh == 0) else tier + (1 if bq else 0)
        eq[i - s0] = cash + sh * c
    return pd.Series(eq, index=d.idx[s0:])


def cmc(e):
    """(CAGR%, MDD%, Calmar) — 구간 첫날 자산 기준."""
    yrs = (e.index[-1] - e.index[0]).days / 365.0
    cagr = (e.iloc[-1] / e.iloc[0]) ** (1 / yrs) - 1
    mdd = (e / e.cummax() - 1).min()
    return cagr * 100, mdd * 100, cagr / -mdd if mdd < 0 else 0.0


def cells(e, es):
    """맞춤 구간 (CAGR, MDD, Calmar) + 앞·뒤 Calmar · 2026 수익% · 합성 Calmar."""
    fit = e[e.index <= IS_END]
    a = cmc(fit[fit.index <= "2018-12-31"])[2]
    b = cmc(fit[fit.index >= "2018-12-31"])[2]
    y26 = (e.iloc[-1] / fit.iloc[-1] - 1) * 100
    return (*cmc(fit), a, b, y26, cmc(es)[2])


def main():
    soxl = N.load("SOXL")
    reg = E.regime_months(soxl.index[-1].to_period("M"))
    d = D(soxl, reg, int(soxl.index.searchsorted(pd.Timestamp(START))))
    sy = N.synth("^SOX")
    ix = N.load("^SOX", "1990-01-01")["Close"]
    ds = D(sy, DE.vol_regime_months(ix[ix.index <= sy.index[-1]]), 800)

    bases = {"기준선": E.PRESETS["🎯 기준선 (3·3·5분할)"], "버팀형": E.PRESETS["🧱 버팀형 (SOXL · 7회차)"],
             "꼭대기형": E.PRESETS["⛰️ 꼭대기형 (SOXL · 6회차)"]}
    print("■ 엔진 대조 (ATR 끔)")
    for nm, P in bases.items():
        ref = E.run_backtest(soxl, P, start=START, regime=reg)["log"]["총자산"].to_numpy()
        print(f"  {nm}: 엔진과 일치 = {np.allclose(ref, sim(d, P).values)}")

    rows = []

    def add(base, kind, label, **kw):
        P = bases[base]
        P2 = dict(P, **kw.pop("over", {}))
        e = sim(d, P2, **{k: (v[0] if isinstance(v, tuple) else v) for k, v in kw.items()})
        es = sim(ds, P2, **{k: (v[1] if isinstance(v, tuple) else v) for k, v in kw.items()})
        rows.append((base, kind, label, *cells(e, es)))

    for b in bases:
        add(b, "기준", "원래 규칙")
        # ── 시험 1: POINT ─────────────────────────────────────────
        for n in (5, 14, 20):
            for k in (0.0, 0.25, 0.5, 0.75, 1.0, 1.5):
                lo = (d.pc - k * d.atr[n], ds.pc - k * ds.atr[n])
                hi = (d.pc + k * d.atr[n], ds.pc + k * ds.atr[n])
                add(b, "POINT 저점만", f"ATR{n} k={k}", lo=lo)
                add(b, "POINT 고점만", f"ATR{n} k={k}", hi=hi)
                add(b, "POINT 둘 다", f"ATR{n} k={k}", lo=lo, hi=hi)
        for kl in (0.0, 0.25, 0.5, 1.0):                       # 저점 k · 고점 k 를 따로 (ATR14)
            for kh in (0.25, 0.5, 1.0, 1.5, 2.0):
                if kl != kh:
                    add(b, "POINT 둘 다", f"ATR14 저점 k={kl} · 고점 k={kh}",
                        lo=(d.pc - kl * d.atr[14], ds.pc - kl * ds.atr[14]),
                        hi=(d.pc + kh * d.atr[14], ds.pc + kh * ds.atr[14]))
        # ── 시험 2: 매수금 ────────────────────────────────────────
        novs = dict(vsplit=1.0)
        for n in (5, 14, 20):
            for a in (-0.5, 0.5, 1.0, 1.5):
                m = tuple(np.clip(x.v[n] ** -a, 0.4, 2.5) for x in (d, ds))
                add(b, "크기 v^-a", f"ATR{n} a={a}", mult=m)
                if bases[b].get("vsplit", 1.0) != 1.0:
                    add(b, "크기 v^-a (위험 달 규칙 대신)", f"ATR{n} a={a}", mult=m, over=novs)
            for th in (1.2, 1.5, 2.0):
                m = tuple(np.where(x.v[n] > th, 0.5, 1.0) for x in (d, ds))
                add(b, "크기 문턱 ÷2", f"ATR{n} v>{th}", mult=m)
                if bases[b].get("vsplit", 1.0) != 1.0:
                    add(b, "크기 문턱 ÷2 (위험 달 규칙 대신)", f"ATR{n} v>{th}", mult=m, over=novs)
        if bases[b].get("vsplit", 1.0) != 1.0:
            add(b, "기준", "위험 달 규칙 끔", over=novs)

    out = pd.DataFrame(rows, columns=["바탕", "종류", "설정", "CAGR", "MDD", "Calmar", "앞", "뒤", "y2026", "합성"])
    ref = out[(out["종류"] == "기준") & (out["설정"] == "원래 규칙")].set_index("바탕")
    for c in ("Calmar", "앞", "뒤", "y2026", "합성"):
        out["d_" + c] = out[c] - out["바탕"].map(ref[c])
    out["개선칸"] = (out[["d_Calmar", "d_앞", "d_뒤", "d_y2026", "d_합성"]] > 0).sum(axis=1)
    out.to_csv(os.path.join(R, "ibs_atr_result.csv"), index=False, encoding="utf-8-sig")
    pd.set_option("display.width", 300, "display.max_columns", 30, "display.max_rows", 500,
                  "display.float_format", lambda x: f"{x:.2f}")
    cols = ["종류", "설정", "CAGR", "MDD", "Calmar", "앞", "뒤", "y2026", "합성", "개선칸"]
    for b in bases:
        o = out[out["바탕"] == b]
        print(f"\n■ {b} — 기준")
        print(o[o["종류"] == "기준"][cols].to_string(index=False))
        print(f"  개선칸 분포 (5칸 중): {o[o['종류'] != '기준']['개선칸'].value_counts().sort_index().to_dict()}")
        for kind in [k for k in o["종류"].unique() if k != "기준"]:
            print(f"  ─ {kind} · 맞춤 구간 Calmar 상위 4")
            print(o[o["종류"] == kind].sort_values(["개선칸", "Calmar"], ascending=False).head(4)[cols].to_string(index=False))


if __name__ == "__main__":
    main()
