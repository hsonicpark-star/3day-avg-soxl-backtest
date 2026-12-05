"""2026 하반기 — (a) 기준 박자(2011-01-03 시작)의 현재 상태, (b) 10/6 시작이 왜 -74% 인가,
(c) 자금을 N번에 나눠 g 거래일 간격으로 투입했을 때 결과 분포 (투입 전 자금은 현금)."""
import os, sys, warnings, logging
sys.stdout.reconfigure(encoding="utf-8", line_buffering=True)
os.chdir(r"D:\04.backtest\02.종가평균매매"); sys.path.insert(0, os.getcwd())
warnings.filterwarnings("ignore"); logging.disable(logging.CRITICAL)
import numpy as np
import pandas as pd
from manse_engine import preset_to_params, run_backtest, build_mode_frame
from common.pricedb import load_prices_hybrid
from strategies.manse import _MANSE_PRESETS

PR = {t: load_prices_hybrid(t) for t in ("SOXL", "QQQ")}
END = str(min(PR[t].index[-1] for t in PR).date())
DAYS = PR["SOXL"].index
PRE = [x for x in _MANSE_PRESETS if "2T-as" in x["label"]][0]
MFR = build_mode_frame(preset_to_params(PRE, "SOXL", 50000.0), PR)
px = PR["SOXL"]["Close"]


def run(start):
    r = run_backtest(PR, preset_to_params(PRE, "SOXL", 50000.0), start=str(pd.Timestamp(start).date()),
                     end=END, mode_frame=MFR)
    df = r["df"]
    if "날짜" in df.columns:
        df = df.set_index("날짜")
    return df, r["trades"]


def sig(tr):
    op = tr[tr["청산"] == "보유중"]
    return [(str(pd.Timestamp(d).date()), int(t), float(p), str(pd.Timestamp(s).date()))
            for d, t, p, s in zip(op["매수일"], op["티어"], op["매수가"], op["손절예정"])]


# (a) 기준 박자
df0, tr0 = run("2011-01-03")
v0 = df0["총자산"].astype(float)
print(f"▶ (a) 기준 박자 (2011-01-03 시작, 프리셋 성과표의 박자) — 현재 보유: {sig(tr0)}")
for s, e in (("2026-07-01", END), ("2026-09-01", END), ("2026-10-05", END)):
    w = v0[v0.index >= s]
    print(f"   {s} ~ {e}: {(w.iloc[-1]/w.iloc[0]-1)*100:+.1f}% · MDD {((w/w.cummax()-1).min())*100:.1f}%")

# (b) 10/6 시작
for st in ("2026-10-06", "2026-07-28"):
    df, tr = run(st)
    print(f"\n▶ (b) {st} 시작 — 10월 매매 (기준 박자와 나란히)")
    t = tr[(tr["매수일"] >= "2026-10-01") & (tr["매수일"] <= "2026-11-06")]
    b = tr0[(tr0["매수일"] >= "2026-10-01") & (tr0["매수일"] <= "2026-11-06")]
    bm = {pd.Timestamp(d): (int(ti), r_) for d, ti, r_ in zip(b["매수일"], b["티어"], b["수익률"])}
    days = sorted(set(pd.to_datetime(t["매수일"])) | set(bm))
    tm = {pd.Timestamp(d): (int(ti), r_) for d, ti, r_ in zip(t["매수일"], t["티어"], t["수익률"])}
    for d in days:
        a = tm.get(d); c = bm.get(d)
        fa = f"{a[0]}티어 {a[1]*100:+6.1f}%" if a else "   —        "
        fc = f"{c[0]}티어 {c[1]*100:+6.1f}%" if c else "   —        "
        print(f"   {d.date()} SOXL {px.pct_change()[d]*100:+6.1f}% | {st[5:]} 시작: {fa} | 기준: {fc}")

# (c) 분할 투입
i0 = DAYS.searchsorted(pd.Timestamp("2026-07-01")); i1 = DAYS.searchsorted(pd.Timestamp("2026-11-27"))
fin = []
for i in range(i0, i1 + 1):
    df, _ = run(DAYS[i])
    v = df["총자산"].astype(float)
    fin.append(v.iloc[-1] / v.iloc[0])
fin = np.array(fin)
print(f"\n▶ (c) 자금 분할 투입 — 첫 투입일 2026-07-01 ~ (가능한 모든 날), 최종 수익 분포 (~{END})")
print("   방식                 최악     하위10%   중앙     최고    손실난 경우")
for n, g in ((1, 0), (2, 1), (3, 1), (3, 5), (5, 5), (5, 10), (10, 5), (10, 10)):
    ks = range(len(fin) - (n - 1) * g)
    r = np.array([np.mean([fin[k + j * g] for j in range(n)]) - 1 for k in ks])
    nm = "한 번에" if n == 1 else f"{n}번 · {g}일 간격 ({(n-1)*g}일에 걸쳐)"
    print(f"   {nm:22} {r.min()*100:+7.1f}% {np.quantile(r, .1)*100:+7.1f}% {np.median(r)*100:+7.1f}% {r.max()*100:+7.1f}%   {int((r < 0).sum())}/{len(r)}")
