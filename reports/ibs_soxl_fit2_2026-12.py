"""
IBS SOXL 맞춤 2단계 — '흔들어도 버티는' 조합 찾기 (2026-12-21)

1단계(ibs_soxl_fit_2026-12.py) 상위 40개를 씨앗으로, 목표를 맞춤 구간 Calmar 가 아니라
'연속 손잡이 ±20% 흔들기 24회의 하위 25% Calmar' 로 바꿔 다시 진화시킨다. (뾰족한 꼭대기 대신 넓은 언덕)
"""
import os, sys, importlib.util, time
import numpy as np
import pandas as pd
R = os.path.dirname(os.path.abspath(__file__))
_sp = importlib.util.spec_from_file_location("fit1", os.path.join(R, "ibs_soxl_fit_2026-12.py"))
F = importlib.util.module_from_spec(_sp)
_sp.loader.exec_module(F)
KEYS = list(F.CONT) + list(F.DISC)
JIT = np.random.default_rng(7).uniform(-0.20, 0.20, size=(24, len(F.CONT)))


def jit_ps(p):
    out = []
    for row in JIT:
        q = dict(p)
        for (k, (a, b)), z in zip(F.CONT.items(), row):
            q[k] = float(q[k] * (1 + z))
        q["sell_ibs"] = min(q["sell_ibs"], 0.99); q["min_sell"] = min(q["min_sell"], 1.0)
        q["loss_r"] = min(q["loss_r"], 1.0); q["cap"] = min(q["cap"], 1.0)
        out.append(q)
    return out


def _reval(p):
    d, i1 = F.G["d"], F.G["i1"]
    base = F.sim(d, p, i1)
    ks = sorted(F.sim(d, q, i1)[2] for q in jit_ps(p))
    return base, float(np.mean(ks[:6])), float(np.median(ks))


def _init2():
    F._init()


def _robust2(a):
    return F._robust(a)


def rscore(r):
    base, lowq, med = r
    return lowq if base[0] >= 30 else lowq * (base[0] / 30) ** 2


def main():
    from multiprocessing import Pool
    F._init()
    rng = np.random.default_rng(99)
    t0 = time.time()
    seed = pd.read_csv(os.path.join(R, "ibs_soxl_fit_top.csv"))
    pop = [{k: (r[k] if k == "reset" else (int(r[k]) if k in ("lo_n", "hi_n", "K", "renew") else float(r[k]))) for k in KEYS} for _, r in seed.iterrows()]
    pop += [F.mutate(pop[int(rng.integers(len(pop)))], rng, 0.2) for _ in range(900)]
    with Pool(max(os.cpu_count() - 2, 2), initializer=_init2) as pool:
        allr = list(zip(pop, pool.map(_reval, pop, chunksize=20)))
        for gen in range(6):
            allr.sort(key=lambda t: -rscore(t[1]))
            top = allr[:80]
            b = top[0][1]
            print(f"  세대 {gen}: 1위 맞춤 %.1f%% / %.1f%% / %.2f · 흔들기 하위25%% %.2f · 중앙 %.2f  ({time.time() - t0:.0f}s)" % (*b[0], b[1], b[2]), flush=True)
            kids = [F.mutate(top[int(rng.integers(80))][0], rng, 0.12 * 0.8 ** gen) for _ in range(700)]
            allr = top + list(zip(kids, pool.map(_reval, kids, chunksize=20)))
        allr.sort(key=lambda t: -rscore(t[1]))
        pick, seen = [], {}
        for p, r in allr:
            key = (p["lo_n"], p["hi_n"], p["reset"], p["K"])
            if seen.get(key, 0) < 2:
                seen[key] = seen.get(key, 0) + 1
                pick.append((p, r))
            if len(pick) == 15:
                break
        rb = pool.map(_robust2, [(p, 500 + j) for j, (p, _) in enumerate(pick)])
    d, i1 = F.G["d"], F.G["i1"]
    N = F._n15()
    ds = F.D(N.synth("^SOX"), N.load("^SOX", "1990-01-01")["Close"], start_i=260)
    rows, yrs = [], {}
    for j, ((p, r), (p10, med)) in enumerate(zip(pick, rb)):
        full, eq = F.sim(d, p, eq_out=True)
        ye = eq.groupby(eq.index.year).last()
        yr = ye.pct_change() * 100
        yr.iloc[0] = (ye.iloc[0] / 10000 - 1) * 100
        ydd = (eq / eq.cummax() - 1).groupby(eq.index.year).min() * 100
        yrs[j] = (yr, ydd)
        e26 = eq[eq.index >= "2025-12-31"]
        sy = F.sim(ds, p)
        rows.append(dict(CAGR=r[0][0], MDD=r[0][1], Calmar=r[0][2], 연속흔들기_하위25=r[1], 연속흔들기_중앙=r[2],
                         전체흔들기_하위10=p10, 전체흔들기_중앙=med, 수수료2배=F.sim(d, p, i1, fee_mult=2.0)[2],
                         y2026=yr.iloc[-1], dd2026=(e26 / e26.cummax() - 1).min() * 100,
                         합성_CAGR=sy[0], 합성_MDD=sy[1], 합성_Calmar=sy[2], **p))
    out = pd.DataFrame(rows)
    out.to_csv(os.path.join(R, "ibs_soxl_fit2_top.csv"), index=False, encoding="utf-8-sig")
    pd.set_option("display.width", 340, "display.max_columns", 40, "display.float_format", lambda x: f"{x:.2f}")
    print(out.to_string())
    print("연도별 (1위 후보): 수익률 / 연중 낙폭")
    yr, ydd = yrs[0]
    print("  " + "  ".join(f"{y}:{a:+.0f}/{b:.0f}" for y, a, b in zip(yr.index, yr.values, ydd.values)))
    print(f"({time.time() - t0:.0f}s)")


if __name__ == "__main__":
    main()
