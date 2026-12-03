"""TQ모멘텀-9T 시트 ↔ 엔진 일별 대조 (시트 DB 가격 사용)."""
import os, sys, json, warnings, logging
sys.stdout.reconfigure(encoding="utf-8")
os.chdir(r"D:\04.backtest\02.종가평균매매"); sys.path.insert(0, os.getcwd())
warnings.filterwarnings("ignore"); logging.disable(logging.CRITICAL)
import pandas as pd
from manse_engine import preset_to_params, run_backtest, build_mode_frame
from common.pricedb import load_prices_hybrid

SP = os.path.dirname(os.path.abspath(__file__))
d = json.load(open(os.path.join(SP, "roc9t_sheet.json"), encoding="utf-8"))
X = lambda v: pd.Timestamp("1899-12-30") + pd.Timedelta(days=int(v))


def col(rows, ci, vi):
    out = {}
    for r in rows:
        if len(r) > vi and isinstance(r[ci], (int, float)) and r[ci] > 30000 and isinstance(r[vi], (int, float)):
            out[X(r[ci])] = float(r[vi])
    return pd.Series(out).sort_index()


db = d["db"][4:]
tq = col(db, 4, 5); qq = col(db, 13, 14)
PS = {"TQQQ": pd.DataFrame({"Close": tq}), "QQQ": pd.DataFrame({"Close": qq})}
print("시트 DB: TQQQ", tq.index[0].date(), "~", tq.index[-1].date(), len(tq), "| QQQ", qq.index[0].date(), "~", qq.index[-1].date())

# 파라미터 (시트 G5:P62)
par = d["par"]
def lv(r0):
    flags = par[r0 - 5]
    tiers = [tuple(par[i - 5][1:5]) for i in range(r0 + 2, r0 + 2 + int(flags[4]))]
    return (int(flags[4]), bool(flags[1]), bool(flags[2]), bool(flags[3]), [(float(a), float(b), float(c), int(e)) for a, b, c, e in tiers])
PRE = {"label": "TQ모멘텀-9T", "ticker": "TQQQ", "mode_basis": "모멘텀",
       "profit_comp": 1.0, "loss_comp": 1.0, "renew_cycle": 1, "extra_range": -0.20,
       "order_type": "추가 주문 건수 고정", "extra_step": 2, "extra_count": 5,
       "mom_ticker": "QQQ", "mom_days": 80, "mom_low": 0.011, "mom_high": 0.09,
       "tier_method": "보유", "min_one_share": True,
       "levels": {"바닥": lv(21), "중간": lv(36), "천장": lv(51)}}
for k, v in PRE["levels"].items():
    print(k, v[:4], v[4])
json.dump(PRE, open(os.path.join(SP, "roc9t_preset.json"), "w", encoding="utf-8"), ensure_ascii=False)

p = preset_to_params(PRE, "TQQQ", 50000.0); p.fee = 0.0; p.sec_fee = 0.0
r = run_backtest(PS, p, start="2015-01-01", end="2026-12-02", mode_frame=build_mode_frame(p, PS))
m = r["metrics"]; df = r["df"].copy()
print(f"\n엔진(시트 가격): 총자산 ${m['최종자산']:,.2f} CAGR {m['CAGR']*100:.4f}% MDD {m['MDD']*100:.4f}% 거래 {m['거래횟수']}")
print("시트          : 총자산 $18,824,588.97 CAGR 64.4475% MDD -29.4219% 누적실현 19,434,429.03")
t = r["trades"]
print("엔진 누적실현:", round(t["실현손익"].sum(), 2), "| 구간별 매수:", t.groupby("구간").size().to_dict())

# 일별 대조
rows = d["rows"]
sh = {}
for rr in rows:
    if len(rr) > 35 and isinstance(rr[1], (int, float)) and rr[1] > 30000:
        sh[X(rr[1])] = {"모드": rr[2], "티어": rr[3], "시드": rr[10], "주문가": rr[11], "종가": rr[12],
                        "수량": rr[18] if rr[18] != "" else None, "예수금": rr[34], "총자산": rr[35]}
S = pd.DataFrame(sh).T
E = df.set_index("날짜") if "날짜" in df.columns else df
both = S.index.intersection(E.index)
print("공통 일수", len(both), "| 시트 행", len(S), "| 엔진 행", len(E))
first = None
for dt in both:
    a, b = S.loc[dt], E.loc[dt]
    diffs = []
    if a["모드"] != b["모드"]: diffs.append(f"모드 {a['모드']}≠{b['모드']}")
    if a["티어"] != b["티어"] and not (a["티어"] in ("", None) and pd.isna(b["티어"])): diffs.append(f"티어 {a['티어']}≠{b['티어']}")
    qa = a["수량"] or 0; qb = b["수량"] if pd.notna(b["수량"]) else 0
    if int(qa) != int(qb): diffs.append(f"수량 {qa}≠{qb}")
    if isinstance(a["총자산"], (int, float)) and abs(a["총자산"] - b["총자산"]) > 1: diffs.append(f"총자산 {a['총자산']:.2f}≠{b['총자산']:.2f}")
    if diffs:
        first = dt
        print("첫 차이", dt.date(), diffs, "| 시드", a["시드"], b["1회시드"], "| 주문가", a["주문가"], b["매수주문가"])
        break
if first is None:
    print("✅ 전 구간 일치 (모드·티어·수량·총자산 ±$1)")
else:
    i = list(both).index(first)
    for dt in list(both)[max(0, i - 3): i + 3]:
        a, b = S.loc[dt], E.loc[dt]
        print("  ", dt.date(), "시트", a["모드"], a["티어"], a["시드"], a["주문가"], a["수량"], a["총자산"], "| 엔진", b["모드"], b["티어"],
              round(b["1회시드"], 2) if pd.notna(b["1회시드"]) else None, b["매수주문가"], b["수량"], round(b["총자산"], 2))

# 우리 가격 DB 와 시트 DB 비교
ph = {t: load_prices_hybrid(t)["Close"] for t in ("TQQQ", "QQQ")}
for t, s in (("TQQQ", tq), ("QQQ", qq)):
    j = s.index.intersection(ph[t].index)
    j = j[j >= "2014-06-01"]
    dif = (s[j] - ph[t][j]).abs()
    print(f"가격 비교 {t}: 공통 {len(j)}일, 최대차 {dif.max():.4f} ({dif.idxmax().date()}), 차이>0.005 {int((dif > 0.005).sum())}일 · 우리 끝 {ph[t].index[-1].date()} 시트 끝 {s.index[-1].date()}")
