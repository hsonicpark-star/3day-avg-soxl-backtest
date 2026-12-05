import os, sys, warnings, logging
sys.stdout.reconfigure(encoding="utf-8")
os.chdir(r"D:\04.backtest\02.종가평균매매"); sys.path.insert(0, os.getcwd())
warnings.filterwarnings("ignore"); logging.disable(50)
import pandas as pd
from manse_engine import preset_to_params, run_backtest, build_mode_frame
from common.pricedb import load_prices_hybrid
from strategies.manse import _MANSE_PRESETS

PR = {t: load_prices_hybrid(t) for t in ("SOXL", "QQQ")}
END = str(min(PR[t].index[-1] for t in PR).date())
DAYS = PR["SOXL"].index
pre = [x for x in _MANSE_PRESETS if "2T-as" in x["label"]][0]
p0 = preset_to_params(pre, "SOXL", 50000.0)
mf = build_mode_frame(p0, PR)
i0 = DAYS.searchsorted(pd.Timestamp("2025-01-02"))
ev = DAYS[i0 + 59]
res = {}
for k in range(40):
    s = DAYS[i0 + k]
    r = run_backtest(PR, preset_to_params(pre, "SOXL", 50000.0), start=str(s.date()), end=END, mode_frame=mf)
    df = r["df"]
    if "날짜" in df.columns:
        df = df.set_index("날짜")
    v = df["총자산"].astype(float); v = v[v.index >= ev]; v = v / v.iloc[0]
    res[s.date()] = (v, df)
    print(s.date(), f"x{v.iloc[-1]:6.2f}  MDD {(v/v.cummax()-1).min()*100:6.1f}%  MDD일 {(v/v.cummax()-1).idxmin().date()}")
# 그룹 대표 2개의 일별 수익 차이가 큰 날
keys = list(res)
fin = {k: res[k][0].iloc[-1] for k in keys}
hi, lo = max(fin, key=fin.get), min(fin, key=fin.get)
a, b = res[hi][0].pct_change().fillna(0), res[lo][0].pct_change().fillna(0)
d = (a - b)
print("최고", hi, "최저", lo)
print("수익 차이 큰 날:")
for dt in d.abs().sort_values(ascending=False).index[:8]:
    da, db = res[hi][1].loc[dt], res[lo][1].loc[dt]
    print(f"  {dt.date()} 최고쪽 {a[dt]*100:+6.1f}% (주식 {da['평가금']/da['총자산']*100:3.0f}%) | 최저쪽 {b[dt]*100:+6.1f}% (주식 {db['평가금']/db['총자산']*100:3.0f}%) | SOXL {PR['SOXL']['Close'].pct_change()[dt]*100:+.1f}%")
# 주식 비중이 서로 달랐던 날 비율
ea = (res[hi][1]["평가금"] / res[hi][1]["총자산"]).reindex(a.index)
eb = (res[lo][1]["평가금"] / res[lo][1]["총자산"]).reindex(a.index)
diff = (ea - eb).abs() > 0.05
print(f"주식 비중이 5%p 넘게 달랐던 날: {diff.mean()*100:.0f}% · 마지막으로 달랐던 날 {diff[diff].index[-1].date() if diff.any() else '-'}")
