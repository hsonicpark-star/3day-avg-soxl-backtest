"""
common/pricedb.py — 로컬 파일 기반 종가 DB (야후 파이낸스 장애 대비 백업)

목적
----
yfinance 가 죽거나 레이트리밋(429)에 걸려도 백테스트를 계속 돌릴 수 있도록
과거 확정 종가를 로컬 CSV 로 보관한다.

저장 위치
---------
    <앱루트>/pricedb/{TICKER}.csv     (Date,Close — Date 오름차순, ISO 날짜)

원칙 (B방식 — 과거 기록 불변)
-----------------------------
- 이미 저장된 (날짜, 종가) 는 절대 덮어쓰지 않는다.
- 새 날짜만 뒤에 누적한다.
- overwrite=True 를 명시한 경우에만 기존 값을 갱신한다 (수동 보정용).

사용 예
-------
    from common.pricedb import load_prices, sync_from_yfinance, db_status
    df = load_prices("SOXL")                    # 로컬 DB 조회
    n  = sync_from_yfinance("SOXL")             # 야후에서 신규분만 추가
"""

from __future__ import annotations

import os
import re
import glob
from datetime import datetime, timedelta

import pandas as pd

# ── 경로 ────────────────────────────────────────────────────
_APP_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DB_DIR = os.path.join(_APP_ROOT, "pricedb")


def _path(ticker: str) -> str:
    return os.path.join(DB_DIR, f"{ticker.strip().upper()}.csv")


def ensure_dir():
    os.makedirs(DB_DIR, exist_ok=True)


# ── 조회 ────────────────────────────────────────────────────
def list_tickers() -> list:
    """로컬 DB에 저장된 티커 목록."""
    if not os.path.isdir(DB_DIR):
        return []
    out = []
    for p in glob.glob(os.path.join(DB_DIR, "*.csv")):
        out.append(os.path.splitext(os.path.basename(p))[0].upper())
    return sorted(out)


def has_ticker(ticker: str) -> bool:
    return os.path.exists(_path(ticker))


def load_prices(ticker: str, start=None, end=None) -> pd.DataFrame:
    """로컬 DB에서 종가 시계열 로드. 없으면 빈 DataFrame.

    반환: index=DatetimeIndex(Date), columns=['Close']
    """
    p = _path(ticker)
    if not os.path.exists(p):
        return pd.DataFrame()
    try:
        df = pd.read_csv(p)
    except Exception:
        return pd.DataFrame()
    if df.empty or "Date" not in df.columns or "Close" not in df.columns:
        return pd.DataFrame()
    df["Date"] = pd.to_datetime(df["Date"], errors="coerce")
    df["Close"] = pd.to_numeric(df["Close"], errors="coerce")
    df = df.dropna(subset=["Date", "Close"])
    df = df.drop_duplicates(subset=["Date"], keep="last")
    df = df.set_index("Date").sort_index()[["Close"]]
    if start is not None:
        df = df[df.index >= pd.Timestamp(start)]
    if end is not None:
        df = df[df.index <= pd.Timestamp(end)]
    return df


def db_status() -> pd.DataFrame:
    """DB 전체 현황 (티커 / 행수 / 시작일 / 종료일 / 파일크기)."""
    rows = []
    for tk in list_tickers():
        df = load_prices(tk)
        p = _path(tk)
        rows.append({
            "티커": tk,
            "행수": len(df),
            "시작일": df.index.min().date() if len(df) else None,
            "종료일": df.index.max().date() if len(df) else None,
            "KB": round(os.path.getsize(p) / 1024, 1),
        })
    return pd.DataFrame(rows)


# ── 저장 (B방식 누적) ───────────────────────────────────────
def save_prices(ticker: str, new_df, overwrite: bool = False) -> int:
    """새 종가를 로컬 DB에 병합 저장. 반환값 = 실제로 추가된 행 수.

    new_df: index=Date(또는 'Date' 컬럼) + 'Close' 컬럼
    overwrite=False → 기존 날짜는 유지(불변), 새 날짜만 추가
    """
    if new_df is None or len(new_df) == 0:
        return 0
    ensure_dir()

    nd = new_df.copy()
    if isinstance(nd, pd.Series):
        nd = nd.to_frame("Close")
    if "Date" in nd.columns:
        nd = nd.set_index("Date")
    if "Close" not in nd.columns:
        if nd.shape[1] == 1:
            nd.columns = ["Close"]
        else:
            return 0
    nd.index = pd.to_datetime(nd.index, errors="coerce")
    nd = nd[["Close"]]
    nd["Close"] = pd.to_numeric(nd["Close"], errors="coerce")
    nd = nd[~nd.index.isna()].dropna()
    if nd.empty:
        return 0
    # 시간 성분 제거 (일봉)
    nd.index = pd.DatetimeIndex(nd.index).normalize()
    nd = nd[~nd.index.duplicated(keep="last")].sort_index()

    old = load_prices(ticker)
    if old.empty:
        merged = nd
        added = len(nd)
    elif overwrite:
        merged = pd.concat([old, nd])
        merged = merged[~merged.index.duplicated(keep="last")].sort_index()
        added = len(merged) - len(old)
    else:
        fresh = nd[~nd.index.isin(old.index)]
        added = len(fresh)
        if added == 0:
            return 0
        merged = pd.concat([old, fresh]).sort_index()

    out = merged.reset_index()
    out.columns = ["Date", "Close"]
    out["Date"] = pd.to_datetime(out["Date"]).dt.strftime("%Y-%m-%d")
    out["Close"] = out["Close"].astype(float).round(4)
    out.to_csv(_path(ticker), index=False, encoding="utf-8")
    return added


def delete_ticker(ticker: str) -> bool:
    p = _path(ticker)
    if os.path.exists(p):
        os.remove(p)
        return True
    return False


# ── 야후 동기화 ─────────────────────────────────────────────
def _filter_incomplete_today(df: pd.DataFrame) -> pd.DataFrame:
    """미국 장 마감(16:30 ET) 전이면 '오늘' 행(intraday)을 제거.

    common.data 에도 같은 함수가 있으나, 이 모듈은 streamlit 의존 없이
    cron/스크립트에서도 쓰이므로 자체 구현을 둔다.
    """
    if df is None or df.empty:
        return df
    try:
        now_est = pd.Timestamp.now(tz="America/New_York")
        cutoff = now_est.replace(hour=16, minute=30, second=0, microsecond=0)
        if now_est < cutoff:
            return df[df.index.normalize() < pd.Timestamp(now_est.date())]
    except Exception:
        pass
    return df


def fetch_yfinance(ticker: str, start: str = "2009-01-01", end=None,
                   auto_adjust: bool = False) -> pd.DataFrame:
    """야후에서 종가 시계열을 받아 (Date index, Close) 로 정규화. 실패 시 빈 DF.

    ⚠️ 이 DB 는 **무조정 종가**(원본 시트와 동일)다 → 기본값 auto_adjust=False.
       예전 기본값 True(배당조정)로 로컬 DB 뒤를 이어붙이다가, 배당락일
       (2026-09-21 QQQ · 09-22 SOXL · 09-23 TQQQ) 이전 구간이 일제히 낮아져
       만능 스위치 수량이 원본 시트와 1주씩 어긋났다 (2026-10-26 발견).
    """
    import yfinance as yf

    if end is None:
        end = (datetime.today() + timedelta(days=2)).strftime("%Y-%m-%d")

    raw = None
    try:
        raw = yf.download(ticker, start=start, end=end,
                          progress=False, auto_adjust=auto_adjust)
    except Exception:
        raw = None
    if raw is None or raw.empty:
        try:
            raw = yf.Ticker(ticker).history(start=start, end=end,
                                            auto_adjust=auto_adjust)
        except Exception:
            raw = None
    if raw is None or raw.empty:
        return pd.DataFrame()

    if isinstance(raw.columns, pd.MultiIndex):
        try:
            raw = raw.xs(ticker, axis=1, level="Ticker")
        except Exception:
            raw.columns = raw.columns.droplevel(1)
    if "Close" not in raw.columns:
        return pd.DataFrame()

    df = raw[["Close"]].copy()
    df.index = pd.to_datetime(df.index)
    try:
        df.index = df.index.tz_localize(None)
    except Exception:
        pass
    df.index = pd.DatetimeIndex(df.index).normalize()
    df["Close"] = pd.to_numeric(df["Close"], errors="coerce")
    return _filter_incomplete_today(df.dropna())


def sync_from_yfinance(ticker: str, start: str = "2009-01-01",
                       end=None) -> int:
    """야후에서 받아 로컬 DB에 신규분만 누적. 반환 = 추가된 행 수."""
    return save_prices(ticker, fetch_yfinance(ticker, start, end))


def expected_latest_close_date():
    """현 시각 기준 '종가가 확정됐어야 하는' 최신 미국 거래일. 실패 시 None.

    장 마감(16:30 ET) 전이면 직전 거래일이 기준이다. 이 값보다 데이터가
    뒤처져 있을 때만 '낡음(stale)'으로 판정해야 한다 —
    야후가 새 행을 주지 않았다는 사실만으로 낡았다고 보면
    로컬 DB가 이미 최신인 정상 상태를 오탐한다.
    """
    try:
        from backup_close import expected_latest_trading_date
        return pd.Timestamp(expected_latest_trading_date()).normalize()
    except Exception:
        return None


def _is_stale(last_date) -> bool:
    exp = expected_latest_close_date()
    if exp is None or last_date is None:
        return False
    return pd.Timestamp(last_date).normalize() < exp


def load_prices_hybrid(ticker: str, start=None, end=None,
                       allow_remote: bool = True) -> pd.DataFrame:
    """로컬 DB(과거 확정 종가) + 야후 최신분 이어붙이기.

    만능시트 재현에 필요한 과거 무조정 종가는 로컬 DB 를 그대로 쓰고,
    DB 마지막 날짜 이후 구간만 야후에서 받아 덧붙인다.
    야후분도 무조정 종가(auto_adjust=False)로 받는다 — 조정 종가는 배당락일 이전이
    통째로 낮아져 시트와 어긋난다.

    DB 가 비어 있으면 야후 전체를, 야후가 실패하면 DB 만 반환한다.
    반환 df 의 attrs:
        from_pricedb : 로컬 DB 를 기반으로 사용했는가
        appended     : 야후에서 덧붙인 행 수
        stale        : 최신분을 못 받아 DB 가 그대로인가
    """
    db = load_prices(ticker)
    if db.empty:
        out = fetch_yfinance(ticker) if allow_remote else pd.DataFrame()
        out.attrs.update({"from_pricedb": False, "appended": len(out),
                          "stale": out.empty or _is_stale(
                              out.index[-1] if len(out) else None),
                          "expected": expected_latest_close_date()})
        return _slice(out, start, end)

    appended = 0
    if allow_remote:
        last = db.index[-1]
        tail = fetch_yfinance(
            ticker, start=(last + timedelta(days=1)).strftime("%Y-%m-%d"))
        if not tail.empty:
            tail = tail[tail.index > last]
            if not tail.empty:
                db = pd.concat([db, tail]).sort_index()
                appended = len(tail)
    # 야후가 새 행을 안 줬다 ≠ 낡음. 확정 거래일 기준으로만 판정한다.
    stale = _is_stale(db.index[-1]) if len(db) else True
    db.attrs.update({"from_pricedb": True, "appended": appended,
                     "stale": stale,
                     "expected": expected_latest_close_date()})
    return _slice(db, start, end)


def _slice(df: pd.DataFrame, start, end) -> pd.DataFrame:
    if df is None or df.empty:
        return df if df is not None else pd.DataFrame()
    attrs = dict(df.attrs)
    if start is not None:
        df = df[df.index >= pd.Timestamp(start)]
    if end is not None:
        df = df[df.index <= pd.Timestamp(end)]
    df.attrs.update(attrs)
    return df


# ── 구글시트 CSV(만능시트 DB 탭) 임포트 ──────────────────────
_KDATE = re.compile(r"^\s*(\d{2})\.(\d{2})\.(\d{2})\.?\s*\(.\)\s*$")


def parse_kdate(s):
    """'26.08.28(금)' / '26.08.28.(금)' → Timestamp. 실패 시 None."""
    if s is None:
        return None
    s = str(s).strip()
    if not s:
        return None
    m = _KDATE.match(s)
    if m:
        yy, mm, dd = (int(x) for x in m.groups())
        try:
            return pd.Timestamp(2000 + yy, mm, dd)
        except ValueError:
            return None
    try:
        v = pd.to_datetime(s, errors="coerce")
        return None if pd.isna(v) else v.normalize()
    except Exception:
        return None


def import_pairs_from_csv(csv_path: str, date_col: int, close_col: int,
                          header_rows: int = 4) -> pd.DataFrame:
    """구글시트 export CSV에서 (날짜, 종가) 열 한 쌍을 뽑아 DataFrame 으로.

    만능시트 'DB' 탭은 머리글이 4행이고, 여러 종목의 시계열이
    가로로 나란히 배치되어 있어 열 인덱스를 직접 지정한다.
    """
    import csv as _csv

    rows = []
    with open(csv_path, "r", encoding="utf-8", newline="") as f:
        for i, r in enumerate(_csv.reader(f)):
            if i < header_rows:
                continue
            if len(r) <= max(date_col, close_col):
                continue
            d = parse_kdate(r[date_col])
            if d is None:
                continue
            c = str(r[close_col]).replace("$", "").replace(",", "").strip()
            if not c:
                continue
            try:
                c = float(c)
            except ValueError:
                continue
            rows.append((d, c))
    if not rows:
        return pd.DataFrame()
    df = pd.DataFrame(rows, columns=["Date", "Close"]).set_index("Date")
    df = df[~df.index.duplicated(keep="last")].sort_index()
    return df


# ══════════════════════════════════════════════════════════════
# 구글시트 백업 (야후 장애 + 로컬 파일 소실 대비 3차 방어선)
# ══════════════════════════════════════════════════════════════
# Streamlit Cloud 는 파일시스템이 임시라 pricedb/*.csv 갱신이 재시작 시 사라진다.
# 따라서 클라우드에서 '영구 저장소' 역할은 구글시트가 맡는다.
#
# 조회 우선순위 (load_prices_resilient):
#     1) 로컬 CSV (과거 확정 종가, 가장 빠름)
#     2) + 야후 최신분 이어붙이기
#     3) 야후 실패 & 로컬이 낡음 → 사용자 스프레드시트 pricedb_{TICKER} 탭
#     4) 그래도 없으면 → 원본 만능시트 DB 탭 (읽기 전용)
#
# 기록 (push_to_gsheet): 야후에서 받은 신규 종가를 사용자 시트에 B방식으로 누적.
#
# ⚠️ 이 모듈은 streamlit 을 import 하지 않는다 (GitHub Actions 러너에 미설치).
#    gspread client 는 호출자가 넘기거나 backup_close 의 인증을 재사용한다.

GSHEET_TAB_PREFIX = "pricedb_"

# 원본 만능시트 DB 탭의 티커별 (날짜열, 종가열) — backup_close.BACKUP_SHEET_URL
# ⚠️ 원본 시트는 '티커' 설정을 바꾸면 같은 열에 다른 종목이 들어온다
#    (2026-09 에 QQQ 자리가 TQQQ 로 바뀐 채 폴백이 발동해 QQQ 에 $80 대가 섞였다).
#    그래서 열 위치만 믿지 않고 _source_label_ok() 로 2행 제목을 반드시 확인한다.
SOURCE_DB_COLS = {
    "SOXL": ("E", "F"),
    "QQQ": ("N", "O"),
    "TQQQ": ("E", "F"),   # TQ모멘텀 시트들 (투자 종목=TQQQ) — 제목 검증으로 SOXL 과 구분
}

# 이어붙일 때 허용하는 1거래일 가격 비율 — 이 밖이면 다른 종목/깨진 값으로 본다.
# 실측 최대: SOXL +54.8% (2025-04-09, ×1.55) · −38.6% (2020-03-16, ×0.61),
#            QQQ ±12%. 오염 사례 QQQ→TQQQ 는 ×0.11 이다.
_STEP_MIN, _STEP_MAX = 0.5, 2.0


def _col_index(col: str) -> int:
    """'A'→1, 'N'→14, 'AA'→27"""
    n = 0
    for ch in col.upper():
        n = n * 26 + (ord(ch) - 64)
    return n


def _source_label_ok(ws, ticker: str, date_col: str):
    """원본 시트 DB 탭 2행의 구역 제목이 이 티커의 '일별' 데이터인지 확인.

    제목 셀은 병합돼 있어 날짜열보다 왼쪽에 있을 수 있으므로,
    D열부터 날짜열까지 중 **마지막으로 채워진 제목**을 그 구역의 제목으로 본다.
    반환: (통과 여부, 확인한 제목)
    """
    try:
        row = ws.get_values(f"D2:{date_col}2")
        cells = row[0] if row else []
    except Exception as e:
        return False, f"제목 조회 실패({type(e).__name__})"
    label = next((str(c).strip() for c in reversed(cells) if str(c).strip()), "")
    tk = re.escape(ticker.strip().upper())
    # 앞뒤가 영문이면 다른 티커 (예: 'TQQQ' 안의 'QQQ', 'SOXX' 와 'SOXL')
    word = re.search(rf"(?<![A-Z]){tk}(?![A-Z])", label.upper()) is not None
    return (word and "일별" in label), label


def _jump_ok(prev_close, new_closes) -> tuple:
    """직전 종가에서 이어지는 값들이 1거래일 비율 범위 안인가. (ok, 첫 위반 설명)"""
    seq = [float(prev_close)] + [float(x) for x in new_closes]
    for a, b in zip(seq, seq[1:]):
        if a <= 0 or b <= 0:
            return False, f"0 이하 값 ({a} → {b})"
        r = b / a
        if not (_STEP_MIN <= r <= _STEP_MAX):
            return False, f"{a:,.2f} → {b:,.2f} (×{r:.2f})"
    return True, ""


def gsheet_tab(ticker: str) -> str:
    return f"{GSHEET_TAB_PREFIX}{ticker.strip().upper()}"


def _resolve_gc(gc=None):
    """gspread client 확보. 호출자 → common.config(앱) → backup_close(env/로컬)."""
    if gc is not None:
        return gc
    try:
        from common.config import _get_gspread_client
        return _get_gspread_client()
    except Exception:
        pass
    from backup_close import _default_gspread_client
    return _default_gspread_client()


def _rows_to_df(rows) -> pd.DataFrame:
    """[[날짜, 종가], ...] → DataFrame(index=Date, Close). 한국식 날짜도 허용."""
    dates, closes = [], []
    for r in rows:
        if not r or len(r) < 2:
            continue
        d = parse_kdate(r[0])
        if d is None:
            continue
        c = str(r[1]).replace("$", "").replace(",", "").strip()
        if not c:
            continue
        try:
            closes.append(float(c))
        except ValueError:
            continue
        dates.append(d)
    if not dates:
        return pd.DataFrame()
    df = pd.DataFrame({"Close": closes}, index=pd.DatetimeIndex(dates))
    df.index.name = "Date"
    return df[~df.index.duplicated(keep="last")].sort_index()


def _data_rows(ws) -> list:
    """헤더를 뺀 A:B 데이터 행.

    get_values("A2:B") 는 탭이 1행짜리(헤더만)일 때 'exceeds grid limits' 400 을
    낸다 → push 가 매번 실패해 시트 백업이 한 번도 쌓이지 않았다 (2026-09-23 발견).
    전체를 읽고 헤더만 잘라내면 행 수와 무관하게 동작한다.
    """
    return [r[:2] for r in ws.get_all_values()[1:]]


# 한 실행(프로세스) 안에서 같은 시트·티커를 여러 번 push 하지 않는다
# (같은 사용자의 계좌 2개가 같은 시트를 공유 → 중복 읽기로 429 유발 방지)
_PUSHED: set = set()


def pull_from_gsheet(gs_url: str, ticker: str, gc=None) -> pd.DataFrame:
    """사용자 스프레드시트의 pricedb_{TICKER} 탭에서 종가 로드. 없으면 빈 DF."""
    if not gs_url:
        return pd.DataFrame()
    try:
        gc = _resolve_gc(gc)
        ws = gc.open_by_url(gs_url).worksheet(gsheet_tab(ticker))
        return _rows_to_df(_data_rows(ws))
    except Exception:
        return pd.DataFrame()


def push_to_gsheet(gs_url: str, ticker: str, df: pd.DataFrame = None,
                   gc=None) -> int:
    """종가를 사용자 스프레드시트에 B방식(신규 날짜만 append)으로 기록.

    df 미지정 시 로컬 DB 전체를 기록 대상으로 삼는다.
    반환 = 실제로 추가된 행 수. 탭이 없으면 만든다.
    """
    if not gs_url:
        return 0
    src = df if df is not None else load_prices(ticker)
    if src is None or src.empty:
        return 0

    tab = gsheet_tab(ticker)
    key = (gs_url, tab)
    if key in _PUSHED:
        return 0

    gc = _resolve_gc(gc)
    sh = _with_retry(lambda: gc.open_by_url(gs_url))
    try:
        ws = sh.worksheet(tab)
    except Exception:
        ws = sh.add_worksheet(title=tab, rows=100, cols=2)
        ws.update(range_name="A1", values=[["Date", "Close"]])

    have = _rows_to_df(_with_retry(lambda: _data_rows(ws)))
    fresh = src if have.empty else src[~src.index.isin(have.index)]
    # B방식: 이미 있는 날짜보다 과거는 추가하지 않는다 (순서 뒤섞임 방지)
    if not have.empty:
        fresh = fresh[fresh.index > have.index.max()]
    if fresh.empty:
        _PUSHED.add(key)
        return 0
    rows = [[d.strftime("%Y-%m-%d"), float(round(c, 4))]
            for d, c in fresh["Close"].items()]
    _with_retry(lambda: ws.append_rows(rows, value_input_option="RAW"))
    _PUSHED.add(key)
    return len(rows)


# 원본 만능시트 후보 (앞에서부터 시도, 제목 검증을 통과한 첫 시트를 쓴다).
#   v2.1 시트들은 운용 설정(SOXL/QQQ)과 같아 QQQ 일별이 N:O 에 있다.
#   v1.8 원본은 티커 설정이 SOXX/TQQQ 로 바뀌어 QQQ 는 제목 검증에서 거부된다.
SOURCE_SHEET_KEYS = [
    "1XzJRgjhmJfidhI-mUIN7DyLTnK-G9y0ATCj5CfVIqNQ",   # 쪼꼬야옹 만능 스위치 v2.1_이평-pjh
    "1stIs66YbtEvkzdxXp_Yb3BLTBvGR3u2FyA07D5IyA4U",   # 쪼꼬야옹 만능 스위치 v2.1_중심-pjh
    "1GY1LvAPrqvHEC47Flt-atcikwx1gd8wH-mMnnnFwciM",   # 쪼꼬야옹 만능 스위치 v1.8의 원본
    # TQQQ 용 (E:F = TQQQ 일별). SOXL 요청은 제목 검증에서 거부되어 위 시트로 간다.
    "1OeKUbACxK5H69QeoYCyew7SvANW3P9RgUZblfj7FsZ4",   # v2.1_TQ모멘텀-5T (주문표, 매일 갱신)
]

# 같은 실행에서 계좌·사용자가 여러 번 불러도 시트는 티커당 1번만 읽는다
# (크론이 분당 읽기 한도 429 에 걸려 폴백이 조용히 무력화된 적이 있다)
_SRC_CACHE: dict = {}
_SRC_TTL_SEC = 600


def _with_retry(fn, tries: int = 4):
    """구글 API 429(할당량)·5xx 는 잠시 기다렸다 재시도한다."""
    import time as _t
    delay = 5
    for i in range(tries):
        try:
            return fn()
        except Exception as e:
            msg = str(e)
            transient = ("429" in msg or "Quota" in msg or "503" in msg
                         or "500" in msg or "backendError" in msg)
            if not transient or i == tries - 1:
                raise
            _t.sleep(delay)
            delay = min(delay * 2, 40)


def fetch_from_source_sheet(ticker: str, gc=None) -> pd.DataFrame:
    """원본 만능시트 DB 탭에서 종가 로드 (읽기 전용).

    SOURCE_SHEET_KEYS 를 차례로 열어, 2행 구역 제목이 이 티커의 '일별' 데이터인
    첫 시트를 쓴다. 전부 실패하면 빈 DataFrame 을 돌려주되, attrs['reject'] 에
    시트별 사유를 남긴다 (예전처럼 조용히 삼키지 않는다).
    """
    import time as _t
    tk = ticker.strip().upper()
    cols = SOURCE_DB_COLS.get(tk)
    if not cols:
        return pd.DataFrame()

    hit = _SRC_CACHE.get(tk)
    if hit and _t.time() - hit[0] < _SRC_TTL_SEC:
        return hit[1].copy()

    reasons = []
    try:
        gc = _resolve_gc(gc)
    except Exception as e:
        out = pd.DataFrame()
        out.attrs["reject"] = f"인증 실패({type(e).__name__})"
        return out

    for key in SOURCE_SHEET_KEYS:
        try:
            ws = _with_retry(lambda: gc.open_by_key(key).worksheet("DB"))
            ok, label = _source_label_ok(ws, tk, cols[0])
            if not ok:
                reasons.append(f"{key[:6]}…:'{label}'")
                continue
            df = _rows_to_df(_with_retry(
                lambda: ws.get_values(f"{cols[0]}5:{cols[1]}")))
            if df.empty:
                reasons.append(f"{key[:6]}…:빈 데이터")
                continue
            df.attrs["source_sheet"] = key
            _SRC_CACHE[tk] = (_t.time(), df)
            return df.copy()
        except Exception as e:
            reasons.append(f"{key[:6]}…:{type(e).__name__}")
            continue

    out = pd.DataFrame()
    out.attrs["reject"] = " / ".join(reasons) or "후보 없음"
    return out


def sync_all(ticker: str, gs_url: str = "", gc=None) -> dict:
    """야후 → 로컬 CSV → 구글시트 순으로 신규 종가를 누적한다.

    반환: {"yahoo": 받은 행수, "local": 로컬 추가 행수, "sheet": 시트 추가 행수}
    """
    out = {"yahoo": 0, "local": 0, "sheet": 0, "error": ""}
    try:
        fresh = fetch_yfinance(ticker)
        out["yahoo"] = len(fresh)
        if not fresh.empty:
            out["local"] = save_prices(ticker, fresh)
    except Exception as e:
        out["error"] = f"야후 수집 실패: {e}"
    if gs_url:
        try:
            out["sheet"] = push_to_gsheet(gs_url, ticker, gc=gc)
        except Exception as e:
            out["error"] = (out["error"] + " / " if out["error"] else "") \
                           + f"시트 기록 실패: {e}"
    return out


def load_prices_resilient(ticker: str, gs_url: str = "", gc=None,
                          allow_remote: bool = True,
                          start=None, end=None) -> pd.DataFrame:
    """로컬 CSV + 야후 최신분, 실패 시 구글시트로 폴백하는 최종 로더.

    attrs:
        source   : 사용한 경로 요약 문자열
        appended : 야후에서 이어붙인 행 수
        stale    : 최신분을 확보하지 못했는가
    """
    df = load_prices_hybrid(ticker, allow_remote=allow_remote)
    used = []
    if not df.empty:
        used.append("로컬DB")
        if df.attrs.get("appended"):
            used.append(f"야후+{df.attrs['appended']}행")

    # 야후 최신분을 못 받았거나 로컬이 아예 비어 있으면 시트로 보충
    if df.empty or df.attrs.get("stale"):
        for label, getter in (("사용자시트",
                               lambda: pull_from_gsheet(gs_url, ticker, gc)),
                              ("원본만능시트",
                               lambda: fetch_from_source_sheet(ticker, gc))):
            try:
                sheet_df = getter()
            except Exception:
                sheet_df = pd.DataFrame()
            if sheet_df is None or sheet_df.empty:
                why = getattr(sheet_df, "attrs", {}).get("reject") if sheet_df is not None else None
                if why:
                    used.append(f"{label} 거부({why})")
                continue
            if df.empty:
                # 이어붙일 기준이 없으면 시트 자체의 최근 구간만이라도 점검
                tail = sheet_df["Close"].tail(60)
                ok, why = _jump_ok(tail.iloc[0], tail.iloc[1:]) if len(tail) > 1 else (True, "")
                if not ok:
                    used.append(f"{label} 거부(급변 {why})")
                    continue
                df = sheet_df
                used.append(label)
            else:
                add = sheet_df[sheet_df.index > df.index[-1]]
                if add.empty:
                    continue
                ok, why = _jump_ok(df["Close"].iloc[-1], add["Close"])
                if not ok:
                    # 다른 종목이 섞였을 가능성 — 이 소스는 버리고 다음 소스로
                    used.append(f"{label} 거부(급변 {why})")
                    continue
                df = pd.concat([df, add]).sort_index()
                used.append(f"{label}+{len(add)}행")
            break

    if df is None or df.empty:
        return pd.DataFrame()
    attrs = dict(df.attrs)
    attrs["source"] = " → ".join(used) if used else "없음"
    attrs.setdefault("appended", 0)
    df = df.copy()
    df.attrs.update(attrs)
    return _slice(df, start, end)


# ── OHLC 꼬리 보충 (시가가 필요한 전략용: 듀얼스나이퍼 TQ 등) ─────────
def patch_ohlc_tail(df: pd.DataFrame, ticker: str, gs_url: str = "", gc=None,
                    end=None, backup_loader=None) -> tuple:
    """야후 OHLC 의 '최신 확정 종가' 누락을 만능 스위치와 같은 백업 경로로 보충한다.

    백업 경로는 load_prices_resilient 그대로다
    (로컬 DB → 야후 최신분 → 사용자 시트 pricedb_{TICKER} → 원본 만능시트 DB 탭).
    백업에는 종가만 있으므로 보충한 날은 Open/High/Low 를 종가로 채운다
    → 그날 시가 체결(홀딩 진입·청산)이 있었다면 호출자가 따로 경고해야 한다.

    Args:
        df: DatetimeIndex + Open/High/Low/Close (야후 무조정). 비어 있어도 된다.
        end: 이 날짜 이후는 보충하지 않는다 (백테스트 종료일 등).
        backup_loader: 테스트용 — ticker 를 받아 종가 DataFrame 을 돌려주는 함수.

    Returns: (df, info)
        info = {expected, last, patched: [Timestamp], closes: {날짜: 종가},
                source, stale, msg}
        stale=True  → 보충 후에도 최신 확정 종가가 없다 (주문표가 낡음).
        msg         → 사용자에게 보여 줄 한 줄 설명 (정상 최신이면 None).
    """
    exp = expected_latest_close_date()
    if exp is not None and end is not None:
        exp = min(exp, pd.Timestamp(end).normalize())
    info = {"expected": exp, "last": None, "patched": [], "closes": {},
            "source": "", "stale": False, "msg": None}
    tk = ticker.strip().upper()

    if df is None or df.empty:
        info["stale"] = True
        info["msg"] = (f"⛔ 야후 파이낸스에서 {tk} 시세(시가·종가)를 전혀 받지 못했습니다. "
                       f"이 전략은 시가 이력이 필요해 종가 백업만으로는 계산할 수 없습니다.")
        return df if df is not None else pd.DataFrame(), info

    last = pd.Timestamp(df.index[-1]).normalize()
    info["last"] = last
    if exp is None or last >= exp:
        return df, info

    reason = ""
    add = pd.DataFrame()
    try:
        if backup_loader is not None:
            backup = backup_loader(tk)
        else:
            backup = load_prices_resilient(tk, gs_url=gs_url, gc=gc)
    except Exception as e:
        backup = pd.DataFrame()
        reason = f"백업 조회 실패({type(e).__name__})"
    if backup is not None and not backup.empty:
        info["source"] = str(backup.attrs.get("source", "") or "")
        b = backup["Close"].astype(float)
        b.index = pd.DatetimeIndex(b.index).normalize()
        b = b[(b.index > last) & (b.index <= exp)]
        if not b.empty:
            ok, why = _jump_ok(float(df["Close"].iloc[-1]), b.to_numpy())
            if ok:
                add = pd.DataFrame({c: b.to_numpy() for c in df.columns
                                    if c in ("Open", "High", "Low", "Close")},
                                   index=b.index)
            else:
                reason = f"백업 값이 직전 종가와 너무 달라 버림({why})"
        elif not reason:
            reason = (f"백업 값이 검증에서 거부됨({info['source']})" if "거부" in info["source"]
                      else "백업에도 해당 날짜 종가 없음")
    elif not reason:
        reason = "백업 데이터 없음"

    if not add.empty:
        out = pd.concat([df, add[df.columns.intersection(add.columns)]]).sort_index()
        out = out[~out.index.duplicated(keep="first")]
        info["patched"] = list(add.index)
        info["closes"] = {d: float(add.loc[d, "Close"]) for d in add.index}
        df = out

    new_last = pd.Timestamp(df.index[-1]).normalize()
    info["stale"] = new_last < exp
    src = f" ({info['source']})" if info["source"] else ""
    if info["patched"] and not info["stale"]:
        vals = ", ".join(f"{d.strftime('%m/%d')}=${c:,.2f}" for d, c in info["closes"].items())
        info["msg"] = (f"⚠️ 야후 파이낸스에 {tk} 최신 종가가 없어 백업에서 가져왔습니다{src}: {vals}")
    elif info["stale"]:
        got = (f" 일부만 보충({', '.join(d.strftime('%m/%d') for d in info['patched'])})."
               if info["patched"] else "")
        info["msg"] = (f"⛔ {tk} {exp.date()} 종가를 야후와 백업(로컬 DB·구글시트) 어디에서도 "
                       f"받지 못했습니다 — {reason or '원인 불명'}.{got} "
                       f"마지막 확정 종가는 {new_last.date()} 입니다.")
    return df, info
