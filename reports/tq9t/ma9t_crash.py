import os, sys, json, warnings, logging
sys.stdout.reconfigure(encoding="utf-8")
os.chdir(r"D:\04.backtest\02.종가평균매매"); sys.path.insert(0, os.getcwd())
warnings.filterwarnings("ignore"); logging.disable(50)
import pandas as pd
from manse_engine import preset_to_params, run_backtest, build_mode_frame
from common.pricedb import load_prices_hybrid
from strategies.manse import _MANSE_PRESETS

SP = os.path.dirname(os.path.abspath(__file__))
PR = {t: load_prices_hybrid(t) for t in ("TQQQ", "QQQ")}
A = json.load(open(os.path.join(SP, "ma9t_preset.json"), encoding="utf-8"))
B = [x for x in _MANSE_PRESETS if "TQ모멘텀9T" in x["label"]][0]
tq = PR["TQQQ"]["Close"]
print("TQQQ", round(tq.loc["2026-08-01":].iloc[0], 2), "→ 최고", round(tq.loc["2026-08-01":].max(), 2),
      tq.loc["2026-08-01":].idxmax().date(), "→ 최저", round(tq.loc["2026-08-01":].min(), 2),
      tq.loc["2026-08-01":].idxmin().date(), "→", round(tq.iloc[-1], 2))
for nm, pre in (("이평9T", A), ("모멘텀9T", B)):
    p = preset_to_params(pre, "TQQQ", 50000.0)
    r = run_backtest(PR, p, start="2015-01-02", mode_frame=build_mode_frame(p, PR))
    df = r["df"]
    if "날짜" in df.columns:
        df = df.set_index("날짜")
    w = df[df.index >= "2026-08-01"]
    rows = []
    for _, g in w.groupby(w.index.to_period("W")):
        h = g["보유"].iloc[-1]
        n = len(h) if isinstance(h, (list, tuple)) else h
        rows.append(f"{g.index[-1].strftime('%m/%d')} {g['모드'].iloc[-1]} 보유{n} 주식{g['평가금'].iloc[-1]/g['총자산'].iloc[-1]*100:.0f}%")
    print(nm)
    for i in range(0, len(rows), 6):
        print("   " + " | ".join(rows[i:i + 6]))
