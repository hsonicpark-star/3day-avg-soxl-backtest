"""TQ모멘텀-9T 시트(1ZD3tAN…) 읽기 전용 덤프 → roc9t_sheet.json"""
import os, sys, json, warnings
sys.stdout.reconfigure(encoding="utf-8")
os.chdir(r"D:\04.backtest\02.종가평균매매"); sys.path.insert(0, os.getcwd())
warnings.filterwarnings("ignore")
from common.config import _get_gspread_client
from common.pricedb import _with_retry

OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "roc9t_sheet.json")
gc = _get_gspread_client()
sh = gc.open_by_key("1ZD3tAN_1BsAplN5EfahpAwj88C6eA6HtYlCGMDXq-eY")
rec = sh.worksheet("RECORD")
db = sh.worksheet("DB")
U = "UNFORMATTED_VALUE"
par, rows, dbv = _with_retry(lambda: rec.batch_get(["G5:P62", "R6:BB6000"], value_render_option=U)), None, None
par, rows = par[0], par[1]
dbv = _with_retry(lambda: db.batch_get(["A1:T5000"], value_render_option=U))[0]
json.dump({"par": par, "rows": rows, "db": dbv}, open(OUT, "w", encoding="utf-8"), ensure_ascii=False)
print("rows", len(rows), "db", len(dbv))
for i, r in enumerate(par):
    print(i + 5, r)
