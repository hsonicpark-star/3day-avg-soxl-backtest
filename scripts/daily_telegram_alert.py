"""
매일 12:00 KST(03:00 UTC, 월~금)에 GitHub Actions로 실행되는 텔레그램 자동 알림 스크립트.
Google Sheets users 탭의 모든 사용자에게
각자 등록된 ticker_settings 기준으로 ticker별 LOC 주문을 발송.

전략별 발송:
  1. 종가평균매매 (tg_chat_id / tg_token / ticker_settings)
  2. 표준편차매매  (sd_tg_chat_id / sd_tg_token / sd_ticker_settings)
  3. DSS 동파법   (dss_config 내 tg_chat_id / tg_token + 계좌별 발송)
  4. Sigma매매법  (sigma_tg_chat_id / sigma_tg_token / sigma_ticker_settings)
  5. IUO 매매법   (iuo_config 내 tg_chat_id / tg_token + 계좌별 발송)
  6. 듀얼스나이퍼 (dual_sniper_config 내 tg_chat_id / tg_token + 계좌별 발송)
  7. 카마릴라 오버레이 (cam_config 계좌별 — 출처 전략 유휴현금 기반,
                       텔레그램: 계좌 전용 → 출처 전략 순)
  8. 만능 스위치  (ms_tg_chat_id / ms_tg_token + manse_config 종목별)
  9. TQ200        (tq200_config 내 tg_chat_id / tg_token — 매일: 신호일은 주문표, 그 외는 현황)
 10. 듀얼스나이퍼 TQ (dstq_config 내 tg_chat_id / tg_token + account — 매일 주문표/현황)
 11. IBS 매매     (ibs_config 내 tg_chat_id / tg_token + 계좌별 — 장 시작 전 기준값, tg_auto=False 면 끔
                   · gs_url + gs_sheets 가 있으면 계좌별 주문 탭도 갱신, 계산 실패 시 탭에 ERROR 기록)
"""

import os, sys, json, math, time, requests
import pandas as pd
import numpy as np
import yfinance as yf
from datetime import datetime, timedelta
import gspread
from google.oauth2.service_account import Credentials

# dss_engine.py를 import할 수 있도록 경로 추가
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

# ── 기본값 (ticker_settings에 값 없을 때 fallback) ────────────
DEFAULT_A_BUY      = -0.005
DEFAULT_A_SELL     =  0.009
DEFAULT_SELL_RATIO = 100.0
DEFAULT_DIVISIONS  = 5
DEFAULT_CAPITAL    = 10000.0
DEFAULT_OS_START   = "2024-01-01"

SD_DEFAULT_K_BUY      = 0.65
SD_DEFAULT_K_SELL     = 0.65
SD_DEFAULT_SIGMA_PERIOD = 2
SD_DEFAULT_SELL_RATIO = 75.0
SD_DEFAULT_DIVISIONS  = 5
SD_DEFAULT_RENEWAL    = 5
SD_DEFAULT_CAPITAL    = 20000.0

GS_SCOPES = [
    "https://spreadsheets.google.com/feeds",
    "https://www.googleapis.com/auth/drive",
]

# ── Google Sheets 연결 ────────────────────────────────────────
def get_gspread_client():
    sa_json = os.environ.get("GCP_SERVICE_ACCOUNT_JSON", "")
    if not sa_json:
        raise RuntimeError("GCP_SERVICE_ACCOUNT_JSON 환경변수가 없습니다.")
    info = json.loads(sa_json)
    creds = Credentials.from_service_account_info(info, scopes=GS_SCOPES)
    return gspread.authorize(creds)

def get_users(client, sheet_url: str, max_retries: int = 5) -> list:
    """Google Sheets에서 사용자 목록 로드 (503 등 일시 오류 시 재시도)."""
    for attempt in range(1, max_retries + 1):
        try:
            sh = client.open_by_url(sheet_url)
            ws = sh.worksheet("users")
            return ws.get_all_records()
        except gspread.exceptions.APIError as e:
            status = e.response.status_code if hasattr(e, 'response') else 0
            if status in (429, 500, 502, 503) and attempt < max_retries:
                wait = 30 * attempt  # 30초, 60초, 90초, 120초
                print(f"  ⚠️ GSheets API {status} 오류 — {wait}초 후 재시도 ({attempt}/{max_retries})")
                time.sleep(wait)
            else:
                raise


# ── 중복 발송 방지 (외부 cron + 백업 cron 둘 다 도는 경우 대비) ──
_SEND_LOG_TAB = "_send_log"


def already_sent_today(client, sheet_url: str) -> bool:
    """오늘(UTC 날짜) 이미 발송했으면 True. _send_log 탭 A1에 마지막 발송일 기록.

    외부 cron(cron-job.org)이 정시 트리거하고, GitHub 내장 백업 cron이
    수시간 뒤 또 실행될 때 중복 발송을 막는다. FILTER_USER(테스트) 모드는
    가드 무시 (호출 측에서 처리)."""
    from datetime import datetime as _dt
    today = _dt.utcnow().strftime("%Y-%m-%d")
    try:
        sh = client.open_by_url(sheet_url)
        try:
            ws = sh.worksheet(_SEND_LOG_TAB)
        except gspread.exceptions.WorksheetNotFound:
            ws = sh.add_worksheet(title=_SEND_LOG_TAB, rows=10, cols=2)
            ws.update("A1", [["last_sent_date"]])
            return False
        last = str(ws.acell("A2").value or "").strip()
        return last == today
    except Exception as _e:
        print(f"  ⚠️ 발송 로그 확인 실패 (가드 무시하고 진행): {_e}")
        return False


def mark_sent_today(client, sheet_url: str):
    """오늘 발송 완료 기록 (_send_log A2)."""
    from datetime import datetime as _dt
    today = _dt.utcnow().strftime("%Y-%m-%d")
    now_kst = (_dt.utcnow() + timedelta(hours=9)).strftime("%H:%M")
    try:
        sh = client.open_by_url(sheet_url)
        ws = sh.worksheet(_SEND_LOG_TAB)
        ws.update(values=[[today, f"KST {now_kst}"]], range_name="A2:B2")
    except Exception as _e:
        print(f"  ⚠️ 발송 로그 기록 실패: {_e}")


# ── 가격 데이터 ────────────────────────────────────────────────
def _filter_incomplete_today(df: pd.DataFrame) -> pd.DataFrame:
    """미국 장이 아직 종료되지 않은 당일 intraday 데이터 제거."""
    if df is None or df.empty:
        return df
    try:
        now_est = pd.Timestamp.now(tz="America/New_York")
        market_close_buffer = now_est.replace(hour=16, minute=30,
                                              second=0, microsecond=0)
        if now_est < market_close_buffer:
            us_today = pd.Timestamp(now_est.date())
            return df[df.index.normalize() < us_today]
    except Exception:
        pass
    return df


def fetch_prices(ticker: str, start_date: str, auto_adjust: bool = True) -> pd.DataFrame:
    """가격 로드 + 검증 (intraday 필터, SOXL 백업, 중간 구멍 차단).

    auto_adjust: 웹앱의 해당 전략 엔진과 반드시 일치시킬 것.
      - 종가평균/표준편차 (common.data): True (조정 종가)
      - DSS (dss_engine) / 듀얼스나이퍼 (dual_sniper_engine): False (미조정)
        → 불일치 시 배당 발생 시점부터 과거 종가가 밀려 웹과 수량이 어긋남.
    """
    end = datetime.today() + timedelta(days=1)
    df = yf.download(ticker, start=start_date,
                     end=end.strftime("%Y-%m-%d"), progress=False,
                     auto_adjust=auto_adjust)
    if isinstance(df.columns, pd.MultiIndex):
        df.columns = df.columns.get_level_values(0)
    df = df[["Close"]].dropna()
    df["Close"] = df["Close"].astype(float)
    df = _filter_incomplete_today(df)
    # SOXL: yfinance 확정 종가 누락 시 백업 구글시트(DB)로 보충
    # 경고는 df.attrs['data_warning'] → 호출자가 user_warnings에 추가
    # ⛔ 백업까지 실패해 최신 전일 종가가 없으면 raise — 낡은 데이터로
    #    주문표를 만들어 발송하면 안 되므로 해당 발송을 차단한다.
    if ticker.upper() == "SOXL":
        from backup_close import check_and_patch_soxl
        df, _warn, _resolved = check_and_patch_soxl(df, gc=None)  # env 인증 (Actions)
        df.attrs['data_warning'] = _warn
        if _warn:
            print(f"    {_warn}")
        if not _resolved:
            raise RuntimeError(_warn or "⛔ 전일 종가 미확보 (yfinance+백업 모두 실패)")

    # ── 중간 구멍 최종 검증 (전 티커 공통) ──
    # yfinance가 중간 하루를 빼고 반환하면 백테스트가 왜곡되어 잘못된
    # 주문이 발송됨 (2026-08-06: 8/4 누락 → DSS 매수 400주 vs 정상 404주).
    # 마지막 날 검사만으론 못 잡으므로 NYSE 달력으로 최근 30일을 대조,
    # 구멍이 남아 있으면 낡은/불완전 데이터 원칙과 동일하게 발송 차단.
    try:
        from dss_engine import _is_us_trading_day
        _last_d = pd.Timestamp(df.index[-1]).normalize()
        # 요청한 시작일 이전은 원래 받지 않은 구간 → 구멍이 아니다.
        # (시작일이 30일 이내인 새 계좌가 '중간 누락'으로 오판되어 발송이 막히던 문제)
        _chk_from = max(_last_d - timedelta(days=30), pd.Timestamp(start_date).normalize())
        _chk = [d for d in pd.bdate_range(_chk_from, _last_d)
                if _is_us_trading_day(d)]
        _have = {pd.Timestamp(d).normalize() for d in df.index}
        _holes = [d.strftime("%m/%d") for d in _chk if d not in _have]
    except Exception:
        _holes = []
    if _holes:
        raise RuntimeError(f"⛔ 가격 데이터 중간 누락({ticker}): {', '.join(_holes)} "
                           f"— 주문 계산 왜곡 방지를 위해 발송 차단 (yfinance 이상)")
    return df

# ══════════════════════════════════════════════════════════════
# 종가평균매매 관련
# ══════════════════════════════════════════════════════════════
# avg_close_engine 사용 (웹앱과 동일 엔진)
from avg_close_engine import (
    run_portfolio_for_ordersheet as _avg_run_ordersheet,
    buy_limit_price,
)


def _apply_capital_adj(r: dict, cfg: dict) -> float:
    """capital_adj_history를 r["cash"]/r["final_asset"]/r["total_asset"]에 합산.

    웹 ordersheet 화면과 동일하게 자본 조정 이력을 표시값에 반영.
    엔진은 os_capital만 시뮬하므로 사용자 입금/출금 조정은 별도 합산 필요.

    Returns:
        적용된 조정 합계 (float). 변경 없으면 0.0.
    """
    if not r or not cfg:
        return 0.0
    _adj_raw = cfg.get("capital_adj_history", "[]")
    try:
        _adj_list = json.loads(_adj_raw) if isinstance(_adj_raw, str) else _adj_raw
        if not isinstance(_adj_list, list):
            return 0.0
    except Exception:
        return 0.0
    _today_ts = pd.Timestamp(datetime.today().date())
    _adj_total = 0.0
    for _it in _adj_list:
        try:
            _dt = pd.Timestamp(_it.get("날짜"))
            if _dt <= _today_ts:
                _adj_total += float(_it.get("조정금액", 0))
        except Exception:
            continue
    if _adj_total != 0:
        # total_invest도 포함 → 표준편차매매의 1회매수금(daily_invest) 정확화
        # 사용자 입금 시 실제 매수 가능 금액도 증가해야 함
        for _key in ("cash", "final_asset", "total_asset", "total_invest"):
            if _key in r:
                r[_key] = float(r.get(_key, 0)) + _adj_total
    return _adj_total


def _gs_retry(fn, tries: int = 4, base_delay: int = 5):
    """gspread 호출 재시도 — 레이트리밋(429) 등 일시 오류 대비.

    자동발송은 여러 사용자×전략이 같은 시각에 GSheets API를 두드려
    쿼터에 걸리기 쉬움. 원장 읽기가 한 번 실패하면 시뮬 fallback으로
    잘못된 수량이 발송되므로 재시도해 성공률을 높인다.

    구글 Sheets API 쿼터는 '분당 60회(서비스계정 기준)'라 429에 걸리면
    분 경계를 넘길 때까지는 재시도해도 계속 실패한다. 이전 5s/10s 백오프는
    한 분 안에 끝나 소용이 없었음(2026-09-08 와이프 계좌 원장 실패).
    → 5s→15s→40s(누적 60s)로 반드시 다음 분에 재시도."""
    _delays = [5, 15, 40, 60]
    for _i in range(tries):
        try:
            return fn()
        except Exception as _e:
            if _i == tries - 1:
                raise
            _d = _delays[min(_i, len(_delays) - 1)]
            print(f"      ⏳ GSheets 호출 실패 → {_d}s 후 재시도 "
                  f"({_i + 1}/{tries - 1}): {str(_e)[:90]}")
            time.sleep(_d)


def _sum_adj_between(cfg: dict, after_date: str, upto_date: str) -> float:
    """capital_adj_history 중 after_date < 날짜 <= upto_date 구간 합산.
    원장(매매기록) 기반 계산에서 마지막 기록 이후의 입출금만 현금에 반영."""
    _adj_raw = cfg.get("capital_adj_history", "[]")
    try:
        _adj_list = json.loads(_adj_raw) if isinstance(_adj_raw, str) else _adj_raw
        if not isinstance(_adj_list, list):
            return 0.0
    except Exception:
        return 0.0
    total = 0.0
    for _it in _adj_list:
        try:
            # '원장반영' 플래그 = 웹에서 적용 시 원장에 이미 가산됨 → 스킵
            if _it.get("원장반영"):
                continue
            _d = str(pd.Timestamp(_it.get("날짜")).date())
            if after_date < _d <= upto_date:
                total += float(_it.get("조정금액", 0))
        except Exception:
            continue
    return total


_AVG_QQQ_CACHE = {}


def _avg_rsi_mode(mode_cfg, index):
    """종가평균 RSI 모드 설정 → 엔진용 mode dict (꺼져 있으면 None).

    웹(strategies/avg_close._rsi_mode_from_cfg)과 같은 판정: QQQ 주간 RSI(DSS 와 같은 값)가
    전주보다 오르면 이번 주에 상승용 기준. 직전 주 QQQ 종가가 없으면 ValueError →
    호출 측의 기존 오류 경로로 '주문표 미발송' 처리된다 (모드를 추정해서 보내지 않음)."""
    if not mode_cfg or not _flag_on(mode_cfg.get("rsi_mode")):
        return None
    if "qqq" not in _AVG_QQQ_CACHE:
        # DSS 와 같은 기준(무조정 종가)·같은 검증(중간 구멍 차단)으로 로드, 실행당 1회
        _AVG_QQQ_CACHE["qqq"] = fetch_prices("QQQ", "2009-01-01", auto_adjust=False)
    from avg_close_engine import make_rsi_mode
    return make_rsi_mode(
        _AVG_QQQ_CACHE["qqq"], index, datetime.today().date(),
        float(mode_cfg.get("up_a_buy", mode_cfg.get("a_buy", -0.01))),
        float(mode_cfg.get("up_a_sell", mode_cfg.get("a_sell", 0.0275))))


def calc_today_order(ticker: str, os_start: str,
                     a_buy: float, a_sell: float,
                     sell_ratio: float, divisions: int,
                     capital: float, n_days: int = 2, mode_cfg: dict = None) -> dict:
    """종가평균매매 오늘의 주문 계산.
    웹앱(strategies/avg_close.py:run_portfolio_for_ordersheet)과 동일 로직.
    n_days 파라미터 지원 (사용자 설정 그대로 사용).
    mode_cfg: 계좌 설정 dict — rsi_mode 가 켜져 있으면 RSI 모드로 기준을 고른다.
    """
    df = fetch_prices(ticker, os_start)
    # 종가 n_days 개면 첫 주문가를 만들 수 있다 (엔진·웹과 같은 기준 — 그보다 적으면 엔진이 None 반환).
    # 예전엔 n_days+1 을 요구해 새 계좌의 첫날은 웹에 주문이 나와도 텔레그램이 빠졌다.
    if df is None or df.empty or len(df) < n_days:
        return {}

    res = _avg_run_ordersheet(
        price_df=df, start_date=os_start, ticker_name=ticker,
        a_buy=a_buy, a_sell=a_sell,
        sell_ratio=sell_ratio, divisions=divisions,
        initial_capital=capital, n_days=n_days,
        mode=_avg_rsi_mode(mode_cfg, df.index),
    )
    if res is None:
        return {}

    # 자동발송 메시지/GSheet에서 사용하는 필드로 변환
    pending = res.get("pending_buys") or [{}]
    buy_qty = int(pending[0].get("수량", 0)) if pending else 0
    shares = int(res.get("shares", 0))
    sell_qty = math.floor(shares * (sell_ratio / 100.0)) if shares > 0 else 0

    return {
        "p1":       float(res.get("p1_now", 0)),
        "p2":       float(res.get("p2_now", 0)),
        "tb":       round(float(res.get("next_buy_primary", 0)), 2),
        "ts":       round(float(res.get("next_sell_target", 0)), 2),
        "shares":   shares,
        "buy_qty":  buy_qty,
        "sell_qty": sell_qty,
        "cash":     float(res.get("cash", 0)),
        "avg_cost": float(res.get("avg_cost", 0)),
        "total_asset": float(res.get("current_asset", 0)),  # 총자산 표시용
        "rsi_mode": res.get("rsi_mode"),                    # RSI 모드 판정 근거 (미사용이면 None)
        # 확정 종가 맵 (예정 주문 정산용) — intraday 필터 후 데이터라 전부 확정가
        "closes":   {str(row.get("날짜", "")): float(row.get("종가(x)", 0))
                     for row in (res.get("daily_log") or [])},
    }

def _flag_on(v) -> bool:
    """users 시트 컬럼(문자열) / config JSON(bool) 겸용 불리언 파서."""
    if isinstance(v, bool):
        return v
    return str(v).strip().lower() in ("true", "1", "y", "yes", "on")


def build_avg_message(res: dict, ticker: str) -> str:
    today = datetime.today().strftime("%Y-%m-%d")
    lines = [
        f"📋 *종가평균 주문* ({ticker})",
        f"기준일: {today}",
        f"기준가: p1={res['p1']:.2f} / p2={res['p2']:.2f}",
        f"총자산: *${res.get('total_asset', 0):,.0f}*  (현금 ${res.get('cash', 0):,.0f})",
        "",
    ]
    has_order = False
    if res["buy_qty"] > 0:
        lines.append(f"🔴 매수 LOC {res['buy_qty']}주  ${res['tb']:.2f}")
        has_order = True
    if res["shares"] > 0 and res["sell_qty"] > 0:
        lines.append(f"🔵 매도 LOC {res['sell_qty']}주  ${res['ts']:.2f}")
        has_order = True
    if not has_order:
        lines.append("⬜ 오늘은 주문 없음")
    # 퉁치기 안내 (원 주문과 결과가 다를 때만 — 자전거래 거부 증권사용)
    if has_order:
        try:
            from dss_engine import tungchigi_message_lines
            lines.extend(tungchigi_message_lines(build_avg_order_rows(res)))
        except Exception:
            pass
    if res["shares"] > 0:
        lines.append(f"\n📦 보유: {res['shares']}주  |  평단 ${res['avg_cost']:.2f}")
    else:
        lines.append("\n📦 보유 없음 (전량 현금)")
    _rm = res.get("rsi_mode")
    if _rm:
        # 어느 주의 RSI 로 판정했는지 매번 표시 (한 주 밀린 신호를 쓰면 효과가 사라지므로 눈으로 확인)
        lines.append(f"🧭 RSI 모드: {_rm.get('basis_week')} 마감 주 QQQ 주간 RSI {_rm.get('rsi', 0):.1f} "
                     f"(전주 {_rm.get('prev_rsi', 0):.1f}) → {'상승' if _rm.get('up') else '하락'} · "
                     f"이번 주 기준 매수 {_rm.get('a_buy', 0)*100:+.2f}% / 매도 {_rm.get('a_sell', 0)*100:+.2f}%")
    return "\n".join(lines)

def parse_ticker_settings(user: dict) -> dict:
    raw = str(user.get("ticker_settings", "")).strip()
    if raw:
        try:
            ts = json.loads(raw)
            if isinstance(ts, dict) and ts:
                return ts
        except Exception:
            pass
    if user.get("a_buy"):
        return {
            "SOXL": {
                "a_buy":      float(user.get("a_buy",      DEFAULT_A_BUY)),
                "a_sell":     float(user.get("a_sell",     DEFAULT_A_SELL)),
                "sell_ratio": float(user.get("sell_ratio", DEFAULT_SELL_RATIO)),
                "divisions":  int(float(user.get("divisions", DEFAULT_DIVISIONS))),
                "os_start":   str(user.get("os_start",    DEFAULT_OS_START)).strip() or DEFAULT_OS_START,
                "os_capital": float(user.get("os_capital", DEFAULT_CAPITAL)),
            }
        }
    return {}

# ══════════════════════════════════════════════════════════════
# 표준편차매매 관련
# ══════════════════════════════════════════════════════════════

from stdev_engine import run_stdev_ordersheet as _sd_run_ordersheet
from stdev_engine import sd_vreg as _sd_vreg


def _sd_cfg_vreg(cfg):
    """표준편차 계좌 설정 → V(변동성 레짐) 사양 (꺼져 있으면 None)."""
    return _sd_vreg((cfg or {}).get("vreg", ""), (cfg or {}).get("vreg_from", ""))


def calc_sd_today_order(ticker: str, os_start: str,
                        k_buy: float, k_sell: float,
                        sigma_period: int, sell_ratio: float,
                        divisions: int, renewal: int,
                        capital: float,
                        pcr: float = 1.0, lcr: float = 1.0, vreg=None) -> dict | None:
    """표준편차매매 오늘의 주문 계산.

    stdev_engine.run_stdev_ordersheet (웹앱과 동일 엔진) 사용.
    """
    buf_start = (pd.to_datetime(os_start) - pd.DateOffset(days=90)).strftime("%Y-%m-%d")
    df = fetch_prices(ticker, buf_start)
    if df is None or df.empty:
        return None

    res = _sd_run_ordersheet(
        price_df=df, start_date=os_start,
        sigma_period=sigma_period, k_buy=k_buy, k_sell=k_sell,
        sell_ratio=sell_ratio, divisions=divisions, renewal=renewal,
        pcr=pcr, lcr=lcr, initial_capital=capital, vreg=vreg,
    )
    if res is None:
        return None

    # 확정 종가 맵 (예정 주문 정산용) — hist의 날짜→종가
    _closes_sd = {}
    _hist_sd = res.get("hist")
    try:
        if _hist_sd is not None and not _hist_sd.empty:
            for _, _hr in _hist_sd.iterrows():
                _closes_sd[str(_hr["날짜"])] = float(_hr["종가"])
    except Exception:
        _closes_sd = {}

    return {
        "ticker":         ticker,
        "last_close":     float(res.get("last_close", 0)),
        "sigma_next":     float(res.get("sigma_next", 0)),
        "next_buy_loc":   float(res.get("next_buy_loc", 0)),
        "next_sell_loc":  float(res.get("next_sell_loc", 0)),
        "next_tier":      int(res.get("next_tier", 1)),
        "holdings":       int(res.get("holdings", 0)),
        "avg_cost":       float(res.get("avg_cost", 0)),
        "cash":           float(res.get("cash", 0)),
        "est_buy_qty":    int(res.get("est_buy_qty", 0)),
        "est_sell_qty":   int(res.get("est_sell_qty", 0)),
        "total_invest":   float(res.get("total_invest", capital)),
        "total_asset":    float(res.get("final_asset", 0)),  # 총자산 표시용
        "closes":         _closes_sd,
        "vol_regime_on":  bool(res.get("vol_regime_on")),
        "vol_regime":     res.get("vol_regime"),
        "vol_regime_pending": res.get("vol_regime_pending", ""),
    }


def sd_regime_line(r: dict) -> str:
    """주문표 레짐 안내 한 줄 (V 미사용이면 빈 문자열) — 웹 strategies/stdev.py 와 같은 문구."""
    if not r.get("vol_regime_on"):
        return ""
    if r.get("vol_regime_pending"):
        return f"🌋 변동성 레짐(V): {r['vol_regime_pending']}부터 적용 — 그 전까지는 기본 규칙"
    g = r.get("vol_regime")
    if g is None:
        return "🌋 변동성 레짐: 판정 대기 (SOXX 월말 데이터 없음 → 기본 규칙)"
    if g == "위험":
        return "🌋 이번 달 변동성 레짐: 🔴 위험 → 매도 100% · 주식 비중 50% 넘으면 매수 중단"
    return f"🌋 이번 달 변동성 레짐: {'🟡 승부' if g == '승부' else '🟢 안정'} → 기본 규칙"


def build_sd_message(r: dict) -> str:
    today = datetime.today().strftime("%Y-%m-%d")
    pnl   = (r["last_close"] / r["avg_cost"] - 1) * 100 if r["avg_cost"] > 0 else 0
    lines = [
        f"📐 <b>표준편차매매 주문표</b> ({today})",
        f"종목: {r['ticker']}",
        f"직전 종가: ${r['last_close']:,.2f}  |  σ = {r['sigma_next']*100:.3f}%",
        f"총자산: <b>${r.get('total_asset', 0):,.0f}</b>  (현금 ${r['cash']:,.0f})",
        "━━━━━━━━━━━━━━━",
        f"🔴 매수 LOC  ${r['next_buy_loc']:,.2f}  (예상 {r['est_buy_qty']:,}주)",
    ]
    _rg = sd_regime_line(r)
    if _rg:
        lines.insert(4, _rg)
    if r["holdings"] > 0:
        lines.append(f"🔵 매도 LOC  ${r['next_sell_loc']:,.2f}  (예상 {r['est_sell_qty']:,}주)")
        lines += [
            "━━━━━━━━━━━━━━━",
            f"📦 보유: {r['holdings']:,}주  |  평단: ${r['avg_cost']:.2f}",
            f"   현재가: ${r['last_close']:.2f}  ({pnl:+.2f}%)",
        ]
    else:
        lines.append(f"📦 보유주식 없음 (전량 현금)")
    # 퉁치기 안내 (원 주문과 결과가 다를 때만 — 자전거래 거부 증권사용)
    try:
        from dss_engine import tungchigi_message_lines
        lines.extend(tungchigi_message_lines(build_sd_order_rows(r)))
    except Exception:
        pass
    lines.append("※ 종가 LOC 주문 기준입니다.")
    return "\n".join(lines)

def parse_sd_ticker_settings(user: dict) -> dict:
    raw = str(user.get("sd_ticker_settings", "")).strip()
    if raw:
        try:
            ts = json.loads(raw)
            if isinstance(ts, dict) and ts:
                return ts
        except Exception:
            pass
    return {}

# ══════════════════════════════════════════════════════════════
# DSS 동파법 관련
# ══════════════════════════════════════════════════════════════

DSS_DEFAULT_PARAMS = {
    "sf_div": 7, "sf_hold": 36, "sf_buy": 4.91, "sf_sell": 0.9,
    "ag_div": 7, "ag_hold": 8, "ag_buy": 2.77, "ag_sell": 3.06,
    "pcr": 70, "lcr": 20, "renewal_period": 10, "fee_rate": 0.04,
}

def calc_dss_order(acct_data: dict) -> dict | None:
    """DSS 계좌 1개의 주문표 데이터 계산."""
    try:
        from dss_engine import (DSSParams, run_backtest, build_weekly_rsi_series,
                                build_mode_series, get_week_mode_map,
                                get_current_week_mode, next_us_trading_days,
                                parse_tier_weights, order_buy_plan,
                                vol_regime_for, regime_params, regime_active,
                                dip_for, dip_active)
    except ImportError as e:
        print(f"    ⚠️ dss_engine import 실패: {e}")
        return None

    # 파라미터 로드
    ap = acct_data.get("params", {})
    sf_div  = ap.get("sf_div",  DSS_DEFAULT_PARAMS["sf_div"])
    sf_hold = ap.get("sf_hold", DSS_DEFAULT_PARAMS["sf_hold"])
    sf_buy  = ap.get("sf_buy",  DSS_DEFAULT_PARAMS["sf_buy"])
    sf_sell = ap.get("sf_sell", DSS_DEFAULT_PARAMS["sf_sell"])
    ag_div  = ap.get("ag_div",  DSS_DEFAULT_PARAMS["ag_div"])
    ag_hold = ap.get("ag_hold", DSS_DEFAULT_PARAMS["ag_hold"])
    ag_buy  = ap.get("ag_buy",  DSS_DEFAULT_PARAMS["ag_buy"])
    ag_sell = ap.get("ag_sell", DSS_DEFAULT_PARAMS["ag_sell"])
    pcr     = ap.get("pcr",     DSS_DEFAULT_PARAMS["pcr"])
    lcr     = ap.get("lcr",     DSS_DEFAULT_PARAMS["lcr"])
    renew   = ap.get("renewal_period", DSS_DEFAULT_PARAMS["renewal_period"])
    fee     = ap.get("fee_rate", DSS_DEFAULT_PARAMS["fee_rate"])

    os_start  = str(acct_data.get("os_start", "2024-01-01"))
    os_capital = float(acct_data.get("os_capital", 100000))

    # 데이터 로드 — 실패(전일 종가 미확보 포함) 시 예외 전파
    # → main에서 해당 계좌 발송 차단 + 사용자 에러 알림
    # auto_adjust=False: DSS 웹(dss_engine.load_price_data)과 동일한 미조정 종가
    soxl = fetch_prices("SOXL", "2009-06-01", auto_adjust=False)
    qqq  = fetch_prices("QQQ",  "2009-01-01", auto_adjust=False)

    if soxl.empty or qqq.empty:
        raise RuntimeError("가격 데이터 비어있음 (yfinance)")

    # yfinance 이상 → 백업 보충 경고 (fetch_prices가 attrs에 저장)
    _data_warning = soxl.attrs.get('data_warning')

    # RSI/모드 계산
    weekly_rsi_df = build_weekly_rsi_series(qqq)
    mode_series_df = build_mode_series(weekly_rsi_df)

    # 백테스트
    dss_params = DSSParams(
        sf_divisions=sf_div, sf_max_hold=sf_hold,
        sf_buy_pct=sf_buy / 100, sf_sell_pct=sf_sell / 100,
        ag_divisions=ag_div, ag_max_hold=ag_hold,
        ag_buy_pct=ag_buy / 100, ag_sell_pct=ag_sell / 100,
        initial_capital=os_capital,
        fee_rate=fee / 100, renewal_period=renew,
        pcr=pcr / 100, lcr=lcr / 100,
        # 티어별 매수 비중 (W 프리셋) — 웹 주문표와 동일 (빈 값 = 균등)
        sf_tier_weights=parse_tier_weights(ap.get("sf_w", "")),
        ag_tier_weights=parse_tier_weights(ap.get("ag_w", "")),
        # 변동성 레짐(공격형V) — 웹 주문표와 동일 (엔진이 SOXX 를 직접 로드)
        vol_regime=str(ap.get("vreg", "") or "").strip().lower() not in ("", "0", "false", "none"),
        vol_regime_from=str(ap.get("vreg_from", "") or "").strip(),
        # 골짜기 증액 — 웹 주문표와 동일 (4일 종가 비교가 모두 하락인 날 매수 ×1.5)
        dip_n=4 if str(ap.get("dip", "") or "").strip().lower() not in ("", "0", "false", "none") else 0,
        dip_mult=1.5,
        dip_from=str(ap.get("dip_from", "") or "").strip(),
    )

    today_str = datetime.today().strftime("%Y-%m-%d")
    # 자본 조정 이력 추출 (엔진이 백테스트 도중 직접 적용)
    _adj_hist = acct_data.get("capital_adj_history", [])
    if not isinstance(_adj_hist, list):
        _adj_hist = []
    bt_df = run_backtest(dss_params, soxl, mode_series_df, os_start, today_str,
                          capital_adj_history=_adj_hist)

    # 최신 데이터 — 엔진(dss_engine.run_backtest)과 동일하게 round(2) 적용
    # yfinance float32 정밀도 차이로 매수주문가 1¢ 어긋남 방지
    prev_close = round(float(soxl.iloc[-1]['Close']), 2)
    last_date = soxl.index[-1]
    # 다음 거래일(오늘의 주문 적용일) 모드 결정.
    # mode_map에 있으면 그 값, 없으면(새 주 시작) 2주치 RSI로 직접 판정.
    _next_td = next_us_trading_days(last_date, 1)
    _next_date = _next_td[0] if len(_next_td) > 0 else last_date
    # 주의: _next_date는 미래 날짜라 soxl.index에 없음 → 반드시 포함해서 매핑.
    # (soxl.index만 쓰면 항상 fallback으로 빠지고, 진행 중인 주가 mode_series에
    #  이미 있는 경우 get_current_week_mode가 미확정 주 RSI를 '1주 전'으로
    #  오인해 다음 주 모드를 잘못 계산함 — 웹앱과 모드 불일치 버그의 원인)
    mode_map = get_week_mode_map(
        mode_series_df, soxl.index.append(pd.DatetimeIndex([_next_date])))
    if _next_date in mode_map:
        last_mode = mode_map[_next_date]
    else:
        last_mode = get_current_week_mode(mode_series_df)

    # 변동성 레짐(V): 주문 적용일이 위험 레짐 달이면 분할수·보유기간 교체 (엔진과 동일)
    _vreg_on = bool(dss_params.vol_regime)
    _vreg_state = None
    if _vreg_on:
        try:
            _vreg_state = vol_regime_for(_next_date, dss_params)
        except Exception as _ve:
            print(f"    ⚠️ 변동성 레짐 판정 실패 → 기본 규칙: {_ve}")
    order_params = regime_params(dss_params, _vreg_state)
    # 골짜기 증액: 전일 종가까지로 판정 (엔진 dip_for 한 곳)
    _dip_on = int(dss_params.dip_n) > 0
    _dip_live = _dip_on and dip_active(_next_date, dss_params)
    _dip_today = False
    if _dip_live:
        try:
            _dc = soxl["Close"].astype(float)
            _dip_today = bool(dip_for(_next_date, dss_params, _dc[_dc.index <= last_date]))
        except Exception as _de:
            print(f"    ⚠️ 골짜기 신호 판정 실패 → 기본 수량: {_de}")

    cur_buy_pct = (ag_buy if last_mode == "AG" else sf_buy) / 100
    cur_sell_pct = (ag_sell if last_mode == "AG" else sf_sell) / 100
    cur_div = order_params.ag_divisions if last_mode == "AG" else order_params.sf_divisions
    cur_hold = order_params.ag_max_hold if last_mode == "AG" else order_params.sf_max_hold

    # RSI 정보
    latest_rsi = float(weekly_rsi_df.iloc[-1]['rsi']) if len(weekly_rsi_df) > 0 else None
    prev_rsi = float(weekly_rsi_df.iloc[-2]['rsi']) if len(weekly_rsi_df) > 1 else None

    # 백테스트에서 포지션 추출
    open_positions = []
    n_pos = 0
    cash = os_capital
    total_asset = os_capital
    capital = os_capital  # 엔진 현재 투자금 (PCR/LCR로 갱신된 값)
    cum_realized = 0
    sell_count = 0
    holding_value = 0
    engine_last_date = None

    if bt_df is not None and not bt_df.empty:
        last_row = bt_df.iloc[-1]
        cash = float(last_row['예수금'])
        total_asset = float(last_row['총자산'])
        capital = float(last_row['투자금'])  # ← 웹앱 UI와 동일: 엔진 갱신된 투자금
        cum_realized = float(last_row['누적실현'])
        sell_count = int(last_row['누적매도'])
        try:
            engine_last_date = pd.Timestamp(last_row['날짜'])
        except Exception:
            engine_last_date = pd.Timestamp(last_date)

        # 미체결 포지션 수집
        _all_sold = set()
        for _, row in bt_df.iterrows():
            if row['매도내역'] is not None:
                for sr in row['매도내역']:
                    _all_sold.add((pd.Timestamp(sr['buy_date']), sr['buy_price'], sr['qty']))

        for _, row in bt_df.iterrows():
            if row['매수체결'] and row['수량'] > 0:
                key = (pd.Timestamp(row['날짜']), float(row['매수체결']), int(row['수량']))
                if key not in _all_sold:
                    open_positions.append({
                        'buy_date': pd.Timestamp(row['날짜']),
                        'buy_price': float(row['매수체결']),
                        'qty': int(row['수량']),
                        'sell_target': float(row['매도목표가']) if row['매도목표가'] is not None else None,
                        'stop_date': pd.Timestamp(row['손절예정일']) if row['손절예정일'] is not None else None,
                        'mode': row['모드'],
                    })

        n_pos = len(open_positions)
        holding_value = sum(p['qty'] * prev_close for p in open_positions)

    # 자본 조정 합계 (UI 표시용 — 엔진이 이미 적용했으므로 여기서 더하지 않음)
    adj_applied = 0.0
    if isinstance(_adj_hist, list) and engine_last_date is not None:
        for _item in _adj_hist:
            try:
                _dt = pd.Timestamp(_item.get("날짜"))
                if _dt <= engine_last_date:
                    adj_applied += float(_item.get("조정금액", 0))
            except Exception:
                continue

    next_buy_order = math.floor(prev_close * (1 + cur_buy_pct) * 100) / 100
    # 엔진의 capital(투자금)은 PCR 갱신 + 자본 조정 모두 이미 반영된 값.
    # 티어 비중 반영 수량 — 웹 주문표와 같은 엔진 함수 사용 (SSOT)
    buy_qty_est, seed_per_trade = order_buy_plan(
        order_params, last_mode, capital, n_pos, next_buy_order, cash=cash, dip=_dip_today)

    return {
        "prev_close": prev_close, "last_date": last_date, "last_mode": last_mode,
        "n_pos": n_pos, "total_asset": total_asset, "cash": cash,
        "holding_value": holding_value, "cum_realized": cum_realized,
        "sell_count": sell_count, "open_positions": open_positions,
        "next_buy_order": next_buy_order, "seed_per_trade": seed_per_trade,
        "buy_qty_est": buy_qty_est, "cur_divisions": cur_div,
        "cur_buy_pct": cur_buy_pct, "cur_sell_pct": cur_sell_pct,
        "cur_max_hold": cur_hold, "os_capital": os_capital,
        "latest_rsi": latest_rsi, "prev_rsi": prev_rsi,
        "data_warning": _data_warning,
        "vol_regime_on": _vreg_on, "vol_regime": _vreg_state,
        "vol_regime_pending": (dss_params.vol_regime_from
                               if _vreg_on and not regime_active(_next_date, dss_params) else ""),
        "dip_on": _dip_on, "dip_today": _dip_today, "dip_mult": float(dss_params.dip_mult),
        "dip_pending": dss_params.dip_from if _dip_on and not _dip_live else "",
    }


def build_dss_message(os_result: dict, acct_name: str = "") -> str:
    """DSS 주문표 텔레그램 메시지 생성."""
    _o = os_result
    mode_icon = "🟢" if _o["last_mode"] == "AG" else "🔵"
    mode_label = "공세" if _o["last_mode"] == "AG" else "안전"
    _today_str = datetime.today().strftime('%Y-%m-%d')
    _acct_label = f" [{acct_name}]" if acct_name else ""

    lines = [
        f"<b>📋 DSS 동파법 — SOXL 주문표{_acct_label}</b>",
        f"📅 {_today_str}  {mode_icon} {mode_label}모드",
        f"",
        f"전일종가: <b>${_o['prev_close']:,.2f}</b>",
        f"총자산: <b>${_o['total_asset']:,.0f}</b>  (현금 ${_o['cash']:,.0f})",
        f"보유: {_o['n_pos']}/{_o['cur_divisions']}시드",
    ]
    if _o.get("vol_regime_on") and _o.get("vol_regime_pending"):
        lines.append(f"🌋 변동성 레짐(V): {_o['vol_regime_pending']}부터 적용")
    elif _o.get("vol_regime_on"):
        _r = _o.get("vol_regime")
        if _r == "위험":
            lines.append(f"🌋 변동성 레짐: 🔴 위험 → {_o['cur_divisions']}분할 · "
                         f"신규 매수 보유 {_o['cur_max_hold']}일")
        elif _r:
            lines.append(f"🌋 변동성 레짐: {'🟢' if _r == '안정' else '🟡'} {_r} → 기본 규칙")
        else:
            lines.append("🌋 변동성 레짐: 판정 대기 → 기본 규칙")
    if _o.get("dip_on") and _o.get("dip_pending"):
        lines.append(f"🏞️ 골짜기 증액: {_o['dip_pending']}부터 적용")
    elif _o.get("dip_today"):
        lines.append(f"🏞️ 골짜기 신호 → 오늘 매수 수량 ×{_o.get('dip_mult', 1.5):g}")

    _today_ts = pd.Timestamp(datetime.today().date())
    _tdays = pd.DatetimeIndex([])
    try:
        from dss_engine import next_us_trading_days
        _soxl = fetch_prices("SOXL", "2024-01-01")
        _raw_idx = _soxl.index
        # NYSE 휴장일 제외한 미래 60거래일 추가 (Memorial Day 등 제외)
        _extra_bdays = next_us_trading_days(_raw_idx[-1], 60)
        _tdays = _raw_idx.append(_extra_bdays)
    except Exception:
        pass

    # 포지션 데이터 수집
    _pos_data = []
    for i, pos in enumerate(_o['open_positions']):
        if pos['sell_target'] is None:
            continue
        _stop = pos.get('stop_date')
        _is_stop = False
        _remain = None
        _rdate = ""
        if _stop is not None:
            _stop_ts = pd.Timestamp(_stop)
            _is_stop = (_stop_ts <= _today_ts)
            if not _is_stop and len(_tdays) > 0:
                _future = _tdays[(_tdays > _today_ts) & (_tdays <= _stop_ts)]
                _remain = len(_future)
                _before = _tdays[_tdays < _stop_ts]
                if len(_before) > 0:
                    _rdate = _before[-1].strftime('%m/%d').replace('/0', '/').lstrip('0')
        _pos_data.append((pos, i, _is_stop, _remain, _rdate))

    # ★ 마커: 전 거래일 매수 포지션만 (오늘 새로 예약해야 하는 것)
    _latest_td = pd.Timestamp(_o['last_date'])
    def _is_new_buy(pos):
        try:
            return pd.Timestamp(pos.get('buy_date')) == _latest_td
        except Exception:
            return False
    _reserve_tiers = {i + 1 for pos, i, _is_stop, _, _ in _pos_data
                      if not _is_stop and _is_new_buy(pos)}

    # 오늘의 주문 (전체 매도/매수)
    lines.append(f"")
    lines.append(f"── 오늘의 주문 ──")
    for pos, i, _is_stop, _remain, _rdate in _pos_data:
        _tier = i + 1
        _star = "★" if _tier in _reserve_tiers else ""
        if _is_stop:
            lines.append(f"🔴 MOC매도 티어{_tier}: 시장가 × {pos['qty']}주 (손절일)")
        else:
            pnl_pct = (pos['sell_target'] / pos['buy_price'] - 1) * 100
            lines.append(
                f"📈 LOC매도 {_star}티어{_tier}: ${pos['sell_target']:,.2f} "
                f"× {pos['qty']}주 ({pnl_pct:+.1f}%)")
    if _o['n_pos'] < _o['cur_divisions']:
        lines.append(
            f"📉 LOC매수 티어{_o['n_pos']+1}: ${_o['next_buy_order']:,.2f} "
            f"× {_o['buy_qty_est']}주")
    else:
        lines.append(f"⚠️ 전 슬롯 사용 중 — 매수 없음")

    # 오늘 새로 예약할 매도 (전 거래일 매수분만 — 이전 예약은 증권사에 살아있음)
    _reserve_lines = []
    for pos, i, _is_stop, _remain, _rdate in _pos_data:
        if _is_stop:
            continue
        if not _is_new_buy(pos):
            continue  # 전 거래일 매수분만
        _tier = i + 1
        _deadline = f"예약~{_rdate} (잔여 {_remain}일)" if _remain is not None and _rdate else ""
        _reserve_lines.append(f" ★티어{_tier}: ${pos['sell_target']:,.2f} {_deadline}")
    if _reserve_lines:
        lines.append(f"")
        lines.append(f"── 오늘 새로 예약 ──")
        lines.extend(_reserve_lines)

    # ── 퉁치기 주문 (원 주문과 퉁치기 결과가 다른 날에만 표시) ──
    # 판단 기준: LOC 교차 여부가 아니라 '결과가 실제로 달라지는가'.
    # MOC매도+LOC매수 등 예외 조합도 빠짐없이 커버 (상계 발생 = 안내 필요)
    try:
        from dss_engine import build_order_rows, tungchigi_message_lines
        lines.extend(tungchigi_message_lines(build_order_rows(_o)))
    except Exception:
        pass

    if _o.get('latest_rsi'):
        lines.append(f"")
        lines.append(f"QQQ RSI: {_o['latest_rsi']:.1f}")
    return "\n".join(lines)


def parse_dss_config(user: dict) -> dict:
    """users 행에서 dss_config JSON 파싱."""
    raw = str(user.get("dss_config", "")).strip()
    if raw:
        try:
            cfg = json.loads(raw)
            if isinstance(cfg, dict):
                return cfg
        except Exception:
            pass
    return {}


def _parse_sheet_number(val):
    """시트 셀 값에서 숫자 추출 ('$188.56', '1,234', 188.56 등 → float).
    실패 시 None."""
    if val is None:
        return None
    if isinstance(val, (int, float)):
        return float(val)
    s = str(val).strip().replace("$", "").replace(",", "").replace("%", "").strip()
    if not s:
        return None
    try:
        return float(s)
    except Exception:
        return None


def verify_dss_against_board(client, os_result: dict, verify_url: str,
                             verify_sheet: str, acct_name: str = "") -> list:
    """앱 계산 주문표를 알고리C 원본 시트 BOARD 탭과 대조.

    BOARD 탭 고정 셀:
      B3  = 모드 ("공세모드"/"안전모드")
      B7  = 당일 매수가,  C7 = 매수 수량

    매수가/수량은 '$188.56', '343' 등 문자열일 수 있어 _parse_sheet_number로 정규화.

    Returns: 불일치 메시지 리스트 (일치하면 빈 리스트)
    """
    issues = []
    import time as _time
    # 구글 시트 일시 장애(503/429/500) 재시도 — 이상치 오탐 방지
    _last_err = None
    for _attempt in range(3):
        try:
            sh = client.open_by_url(verify_url)
            try:
                ws = sh.worksheet(verify_sheet)
            except gspread.exceptions.WorksheetNotFound:
                return [f"⚠️ 검증시트 탭 '{verify_sheet}' 없음"]

            board_mode_raw = str(ws.cell(3, 2).value or "").strip()
            board_buy_price = _parse_sheet_number(ws.cell(7, 2).value)
            board_buy_qty = _parse_sheet_number(ws.cell(7, 3).value)

            # 모드는 RECORD 일별 모드(L열)를 우선 사용 — BOARD B3는 주간
            # RSI 수동 입력 전까지 지난 주 모드로 남는 lag가 있음
            # (2026-08-11 오탐: RECORD=AG 정상인데 BOARD=안전모드로 불일치 알림)
            record_mode = None
            try:
                import re as _re
                ws_rec = sh.worksheet("RECORD")
                _dates = ws_rec.col_values(9)   # I열 날짜
                _modes = ws_rec.col_values(12)  # L열 모드
                # 아래에서 위로: 날짜가 있고 모드(AG/SF)가 채워진 가장 최근 행
                for _i in range(len(_dates) - 1, -1, -1):
                    if not _re.match(r"\d{2}\.\d{2}\.\d{2}", str(_dates[_i] or "")):
                        continue
                    _m = str(_modes[_i]).strip() if _i < len(_modes) else ""
                    if _m in ("AG", "SF"):
                        record_mode = _m
                        break
            except Exception:
                record_mode = None
            _last_err = None
            break
        except Exception as e:
            _last_err = e
            _es = str(e)
            if _attempt < 2 and any(c in _es for c in
                                    ("503", "429", "500", "unavailable",
                                     "RATE_LIMIT", "Quota exceeded")):
                _time.sleep(4 * (_attempt + 1))
                continue
            break
    if _last_err is not None:
        return [f"검증 실패: {_last_err}"]

    try:
        # 시트 모드: RECORD 일별 모드 우선, 없으면 BOARD B3
        if record_mode in ("AG", "SF"):
            board_mode = record_mode
            board_mode_raw = f"RECORD:{record_mode}"
        else:
            board_mode = ("AG" if "공세" in board_mode_raw
                          else ("SF" if "안전" in board_mode_raw else "?"))
        app_mode = os_result.get("last_mode", "?")

        # 1. 모드 비교
        if board_mode in ("AG", "SF") and app_mode != board_mode:
            issues.append(
                f"모드 불일치: 앱={app_mode} vs 시트={board_mode}({board_mode_raw})")

        # 2. 매수가 비교 (시트에 매수 주문이 있을 때만)
        app_buy = os_result.get("next_buy_order")
        can_buy = os_result.get("n_pos", 0) < os_result.get("cur_divisions", 0)
        if board_buy_price is not None and can_buy and app_buy is not None:
            bp = round(board_buy_price, 2)
            ap = round(float(app_buy), 2)
            if abs(bp - ap) > 0.01:
                issues.append(f"매수가 불일치: 앱=${ap:.2f} vs 시트=${bp:.2f}")

        # 3. 매수 수량 비교
        app_qty = os_result.get("buy_qty_est")
        if board_buy_qty is not None and can_buy and app_qty is not None:
            bq = int(board_buy_qty)
            aq = int(app_qty)
            if bq != aq:
                issues.append(f"매수수량 불일치: 앱={aq}주 vs 시트={bq}주")

    except Exception as e:
        issues.append(f"검증 실패: {e}")
    return issues


def parse_dss_verify_sheets(dss_cfg: dict) -> dict:
    """dss_config에서 계좌별 검증시트 매핑 반환.
    신구조: verify_sheets = {계좌명: {"url": ..., "sheet": ...}}
    레거시: verify_url(공용) + verify_sheets = {계좌명: 탭이름(문자열)}
    Returns: {계좌명: {"url": ..., "sheet": ...}}
    """
    legacy_url = str(dss_cfg.get("verify_url", "")).strip()
    raw = dss_cfg.get("verify_sheets", {})
    if not isinstance(raw, dict):
        return {}
    result = {}
    for acct, val in raw.items():
        if isinstance(val, dict):
            url = str(val.get("url", "")).strip()
            sheet = str(val.get("sheet", "")).strip()
        else:
            # 레거시: 값이 탭이름 문자열 → 공용 url 사용
            url = legacy_url
            sheet = str(val).strip()
        if url and sheet:
            result[acct] = {"url": url, "sheet": sheet}
    return result


# ══════════════════════════════════════════════════════════════
# Sigma매매법 관련
# ══════════════════════════════════════════════════════════════

SIGMA_DEFAULT_PERIOD   = 252
SIGMA_DEFAULT_CAPITAL  = 100000.0
SIGMA_DEFAULT_DIVISIONS = 20

def calc_sigma_order(ticker: str, sigma_period: int = 252) -> dict | None:
    """Sigma매매법 오늘의 주문 데이터 계산."""
    buf_days = sigma_period + 90
    start = (datetime.today() - timedelta(days=int(buf_days * 1.5))).strftime("%Y-%m-%d")
    df = fetch_prices(ticker, start)
    if df is None or df.empty or len(df) < sigma_period + 2:
        return None

    closes = df["Close"].values.astype(float)
    prev_close = float(closes[-1])

    # σ, μ 계산 (전일까지의 period 기간)
    end_idx = len(closes) - 1
    start_idx = max(0, end_idx - sigma_period + 1)
    window = closes[start_idx:end_idx + 1]
    if len(window) < max(10, sigma_period // 4):
        return None
    returns = np.diff(window) / window[:-1]
    if len(returns) < 2:
        return None
    mu = float(np.mean(returns))
    sigma = float(np.std(returns, ddof=0))
    rolling_max = float(np.max(window))

    buy_loc_1 = prev_close * (1 + mu - 1 * sigma)
    buy_loc_2 = prev_close * (1 + mu - 2 * sigma)
    buy_loc_3 = prev_close * (1 + mu - 3 * sigma)

    return {
        "ticker": ticker, "prev_close": prev_close,
        "mu_pct": mu * 100, "sigma_pct": sigma * 100,
        "rolling_max": rolling_max,
        "buy_loc_1": buy_loc_1, "buy_loc_2": buy_loc_2, "buy_loc_3": buy_loc_3,
        "sigma_period": sigma_period,
        "as_of": df.index[-1].strftime("%Y-%m-%d"),
    }


def build_sigma_message(od: dict, capital: float, divisions: int) -> str:
    """Sigma매매법 텔레그램 메시지 생성."""
    today = datetime.today().strftime("%Y-%m-%d")
    amount_per_trade = capital / max(divisions, 1)
    qty1 = math.floor(amount_per_trade / od["buy_loc_1"]) if od["buy_loc_1"] > 0 else 0

    lines = [
        f"📐 <b>Sigma매매 주문표</b> ({od['ticker']})",
        f"📅 {today}  |  기준: {od['as_of']}",
        f"전일종가: <b>${od['prev_close']:.2f}</b>",
        f"μ: {od['mu_pct']:+.4f}%  |  σ: {od['sigma_pct']:.4f}%",
        f"━━━━━━━━━━━━━━━",
        f"🔴 <b>매수 LOC (1σ 기준)</b>",
        f"  <b>${od['buy_loc_1']:.2f}</b>  {qty1}주  (≈${qty1 * od['buy_loc_1']:,.0f})",
        f"  2σ: ${od['buy_loc_2']:.2f}  |  3σ: ${od['buy_loc_3']:.2f}",
        f"ℹ️ σ 계산 기간: {od['sigma_period']}거래일",
    ]
    return "\n".join(lines)


def parse_sigma_ticker_settings(user: dict) -> dict:
    """users 행에서 sigma_ticker_settings JSON 파싱."""
    raw = str(user.get("sigma_ticker_settings", "")).strip()
    if raw:
        try:
            ts = json.loads(raw)
            if isinstance(ts, dict) and ts:
                return ts
        except Exception:
            pass
    return {}


# ══════════════════════════════════════════════════════════════
# IUO 매매법 관련
# ══════════════════════════════════════════════════════════════

IUO_DEFAULT_PARAMS = {
    "first_buy_ratio": 33, "buy0_pct": 0.0, "buy1_pct": -1.8, "buy2_pct": -10.0,
    "sell_pct": 4.3, "moc_days": 18, "max_add_buys": 7, "divisions": 8,
    "fee_rate": 0.0,
}

def calc_iuo_order(acct_data: dict) -> dict | None:
    """IUO 계좌 1개의 주문표 데이터 계산."""
    try:
        from iuo_engine import IUOParams, run_backtest
    except ImportError as e:
        print(f"    ⚠️ iuo_engine import 실패: {e}")
        return None

    ap = acct_data.get("params", {})
    ticker    = str(acct_data.get("ticker", "SOXL"))
    os_start  = str(acct_data.get("os_start", "2024-01-01"))
    os_capital = float(acct_data.get("os_capital", 10000))

    fbr = ap.get("first_buy_ratio", IUO_DEFAULT_PARAMS["first_buy_ratio"]) / 100
    b0  = ap.get("buy0_pct",  IUO_DEFAULT_PARAMS["buy0_pct"]) / 100
    b1  = ap.get("buy1_pct",  IUO_DEFAULT_PARAMS["buy1_pct"]) / 100
    b2  = ap.get("buy2_pct",  IUO_DEFAULT_PARAMS["buy2_pct"]) / 100
    sp  = ap.get("sell_pct",  IUO_DEFAULT_PARAMS["sell_pct"]) / 100
    moc = ap.get("moc_days",  IUO_DEFAULT_PARAMS["moc_days"])
    max_add = ap.get("max_add_buys", IUO_DEFAULT_PARAMS["max_add_buys"])
    div = ap.get("divisions", IUO_DEFAULT_PARAMS["divisions"])
    fee = ap.get("fee_rate",  IUO_DEFAULT_PARAMS["fee_rate"]) / 100

    # 데이터 로드 — 실패(전일 종가 미확보 포함) 시 예외 전파
    # → main에서 해당 발송 차단 + 사용자 에러 알림
    price_df = fetch_prices(ticker, "2009-01-01")
    if price_df.empty:
        raise RuntimeError(f"{ticker} 가격 데이터 비어있음 (yfinance)")

    params = IUOParams(
        initial_capital=os_capital,
        first_buy_ratio=fbr, buy0_pct=b0, buy1_pct=b1, buy2_pct=b2,
        sell_pct=sp, moc_days=moc, max_additional_buys=max_add,
        divisions=div, fee_rate=fee,
    )

    today_str = datetime.today().strftime("%Y-%m-%d")
    result = run_backtest(params, price_df, None, os_start, today_str)
    if not result or not result.get("daily_log"):
        return None

    last_row = result["daily_log"][-1]
    last_close = float(last_row["종가"])
    cur_shares = int(last_row["보유수량"])
    avg_cost   = float(last_row["평단가"])
    last_buy_close = float(last_row.get("마지막매수종가", 0))
    add_count  = int(last_row.get("추가매수횟수", 0))
    cycle_day  = int(last_row.get("진행일", 0))
    cash       = float(last_row["예수금"])
    total_asset = float(last_row["총자산"])
    cum_realized = float(last_row["누적실현손익"])
    cycle_base = float(last_row.get("매수기준액", os_capital))

    buy0_loc = round(last_close * (1 + b0), 2)
    buy1_loc = round(last_close * (1 + b1), 2)
    buy2_loc = round(last_close * (1 + b2), 2)
    sell_loc = round(last_buy_close * (1 + sp), 2) if last_buy_close > 0 else None

    remaining = max_add - add_count

    return {
        "ticker": ticker, "last_close": last_close,
        "cur_shares": cur_shares, "avg_cost": avg_cost,
        "last_buy_close": last_buy_close, "add_count": add_count,
        "cycle_day": cycle_day, "remaining": remaining,
        "cash": cash, "total_asset": total_asset,
        "cum_realized": cum_realized, "cycle_base": cycle_base,
        "buy0_loc": buy0_loc, "buy1_loc": buy1_loc, "buy2_loc": buy2_loc,
        "sell_loc": sell_loc,
        "fbr": fbr, "b0": b0, "b1": b1, "b2": b2, "sp": sp,
        "moc_days": moc, "max_add": max_add, "div": div,
        "sell_count": result["metrics"]["총매도횟수"],
    }


def build_iuo_message(o: dict, acct_name: str = "") -> str:
    """IUO 주문표 텔레그램 메시지 생성."""
    today = datetime.today().strftime("%Y-%m-%d")
    _acct = f" [{acct_name}]" if acct_name else ""

    lines = [
        f"<b>📊 IUO 매매법 — {o['ticker']} 주문표{_acct}</b>",
        f"📅 {today}",
        f"전일종가: <b>${o['last_close']:,.2f}</b>",
        f"총자산: <b>${o['total_asset']:,.0f}</b>  (현금 ${o['cash']:,.0f})",
        f"━━━━━━━━━━━━━━━",
    ]

    if o["cur_shares"] == 0:
        # 첫매수
        first_amt = o["cycle_base"] * o["fbr"]
        qty0 = math.floor(first_amt / o["buy0_loc"]) if o["buy0_loc"] > 0 else 0
        lines.append(f"🟢 첫매수 LOC: <b>${o['buy0_loc']:,.2f}</b>  {qty0:,}주")
        lines.append(f"   매수기준액 ${o['cycle_base']:,.0f} × {o['fbr']*100:.0f}%")
    else:
        # 매도
        if o["sell_loc"]:
            pnl = (o["sell_loc"] / o["avg_cost"] - 1) * 100 if o["avg_cost"] > 0 else 0
            lines.append(
                f"📈 매도 LOC: <b>${o['sell_loc']:,.2f}</b>  "
                f"{o['cur_shares']:,}주 전량 ({pnl:+.1f}%)")
            if o["cycle_day"] >= o["moc_days"]:
                lines.append(f"⚠️ 시간청산 도래 ({o['cycle_day']}일) — MOC 매도 대비")
        # 추가매수
        if o["remaining"] > 0:
            buy_amt = (o["cycle_base"] - o["cash"]) / o["div"] if o["div"] > 0 else 0
            if buy_amt <= 0:
                buy_amt = o["cycle_base"] / o["div"] if o["div"] > 0 else 0
            qty1 = math.floor(buy_amt / o["buy1_loc"]) if o["buy1_loc"] > 0 else 0
            qty2 = math.floor(buy_amt / o["buy2_loc"]) if o["buy2_loc"] > 0 else 0
            lines.append(
                f"🔴 추가매수1 LOC: <b>${o['buy1_loc']:,.2f}</b>  "
                f"{qty1:,}주 ({o['b1']*100:+.1f}%)")
            if o["remaining"] >= 2:
                lines.append(
                    f"🔴 추가매수2 LOC: <b>${o['buy2_loc']:,.2f}</b>  "
                    f"{qty2:,}주 ({o['b2']*100:+.1f}%)")
            lines.append(f"   잔여 {o['remaining']}회 │ 진행일 {o['cycle_day']}일")
        else:
            lines.append(f"⚠️ 추가매수 한도 도달 ({o['max_add']}회)")

    if o["cur_shares"] > 0:
        eval_pnl = (o["last_close"] / o["avg_cost"] - 1) * 100 if o["avg_cost"] > 0 else 0
        lines.append(f"━━━━━━━━━━━━━━━")
        lines.append(
            f"📦 보유: {o['cur_shares']:,}주  |  평단 ${o['avg_cost']:.2f}  "
            f"({eval_pnl:+.1f}%)")

    return "\n".join(lines)


def parse_iuo_config(user: dict) -> dict:
    """users 행에서 iuo_config JSON 파싱."""
    raw = str(user.get("iuo_config", "")).strip()
    if raw:
        try:
            cfg = json.loads(raw)
            if isinstance(cfg, dict):
                return cfg
        except Exception:
            pass
    return {}


# ══════════════════════════════════════════════════════════════
# 🔍 이상치 감지 (Sanity Check) — 모든 전략 공통
# ══════════════════════════════════════════════════════════════

def _check_qty_sanity(qty, label: str = "수량") -> list:
    """수량이 비정상적인지 체크."""
    msgs = []
    try:
        q = int(qty)
        if q < 0:
            msgs.append(f"⚠️ {label}이 음수({q})")
        elif q > 10000:
            msgs.append(f"⚠️ {label} 과다({q:,}주) — 계산 오류 가능성")
    except Exception:
        msgs.append(f"⚠️ {label} 파싱 실패 ({qty})")
    return msgs


def _check_price_sanity(price, prev_close, label: str = "주문가") -> list:
    """가격이 전일종가 대비 ±20% 넘으면 경고."""
    msgs = []
    try:
        p = float(price)
        pc = float(prev_close)
        if pc > 0 and p > 0:
            diff = abs(p / pc - 1)
            if diff > 0.20:
                msgs.append(
                    f"⚠️ {label} ${p:.2f} 가 전일종가 ${pc:.2f} 대비 "
                    f"{diff*100:.0f}% 차이 — 데이터 이상 가능성"
                )
    except Exception:
        pass
    return msgs


def sanity_check_avg(res: dict, tk: str) -> list:
    """종가평균매매 이상치 감지."""
    if not res:
        return []
    issues = []
    issues.extend(_check_qty_sanity(res.get("buy_qty", 0), "매수수량"))
    if res.get("shares", 0) > 0:
        issues.extend(_check_qty_sanity(res.get("sell_qty", 0), "매도수량"))
    issues.extend(_check_price_sanity(res.get("tb", 0), res.get("p1", 0), "매수LOC"))
    issues.extend(_check_price_sanity(res.get("ts", 0), res.get("p1", 0), "매도LOC"))
    return issues


def sanity_check_sd(r: dict, tk: str) -> list:
    """표준편차매매 이상치 감지."""
    if not r:
        return []
    issues = []
    sigma = r.get("sigma_next", 0)
    if sigma is not None:
        try:
            s = float(sigma)
            if s < 0.0005:
                issues.append(f"⚠️ σ 값 비정상 낮음 ({s*100:.4f}%) — 데이터 부족 가능성")
            elif s > 0.20:
                issues.append(f"⚠️ σ 값 비정상 높음 ({s*100:.2f}%) — 극단 변동성")
        except Exception:
            pass
    issues.extend(_check_qty_sanity(r.get("est_buy_qty", 0), "매수수량"))
    issues.extend(_check_qty_sanity(r.get("est_sell_qty", 0), "매도수량"))
    issues.extend(_check_price_sanity(r.get("next_buy_loc", 0),
                                      r.get("last_close", 0), "매수LOC"))
    issues.extend(_check_price_sanity(r.get("next_sell_loc", 0),
                                      r.get("last_close", 0), "매도LOC"))
    return issues


def sanity_check_sigma(od: dict) -> list:
    """Sigma매매법 이상치 감지."""
    if not od:
        return []
    issues = []
    sigma_pct = od.get("sigma_pct", 0)
    try:
        s = float(sigma_pct)
        if s < 0.05:
            issues.append(f"⚠️ σ {s:.3f}% 비정상 낮음 — 데이터 부족 가능성")
        elif s > 20:
            issues.append(f"⚠️ σ {s:.2f}% 비정상 높음 — 극단 변동성")
    except Exception:
        pass
    issues.extend(_check_price_sanity(od.get("buy_loc_1", 0),
                                      od.get("prev_close", 0), "1σ 매수LOC"))
    return issues


def sanity_check_dss(os_result: dict, acct_name: str, acct_data: dict) -> list:
    """DSS 이상치 감지 (가장 중요 — 과거 버그가 많았음)."""
    if not os_result:
        return []
    issues = []

    # 1. last_date 가 오늘이면 intraday 오염 의심
    try:
        last_date = pd.Timestamp(os_result.get("last_date"))
        today = pd.Timestamp(datetime.today().date())
        if last_date >= today:
            # 미국장은 KST 기준 늦게 마감되므로, US 기준 오늘 데이터가 들어오면 이상
            import pytz
            now_est = pd.Timestamp.now(tz='America/New_York').tz_localize(None)
            if now_est.replace(hour=16, minute=30, second=0) > now_est:
                # 장 마감 전인데 오늘 날짜 존재 → intraday 오염
                if last_date.date() >= now_est.date():
                    issues.append(
                        f"⚠️ 엔진 last_date={last_date.date()} 가 오늘 이후 "
                        f"(미국장 마감 전) — intraday 데이터 오염 의심"
                    )
    except Exception:
        pass

    # 2. 자본 조정 미반영 체크 — 가장 중요!
    #    adj_history 있는데 1회시드가 (os_capital / divisions) 와 거의 동일하면 의심
    adj_history = acct_data.get("capital_adj_history", []) or []
    if isinstance(adj_history, list) and adj_history:
        os_cap = float(acct_data.get("os_capital", 0))
        divisions = os_result.get("cur_divisions", 0)
        if os_cap > 0 and divisions > 0:
            expected_no_adj = os_cap / divisions
            actual_seed = float(os_result.get("seed_per_trade", 0))
            if abs(actual_seed - expected_no_adj) < 1.0:
                issues.append(
                    f"⚠️ 자본조정 이력 {len(adj_history)}건 있으나 "
                    f"1회시드 ${actual_seed:,.0f}가 조정 미반영 값과 동일 "
                    f"(${expected_no_adj:,.0f}) — 조정 누락 의심"
                )

    # 3. 매수주문가/매도목표가 sanity
    prev_close = os_result.get("prev_close", 0)
    issues.extend(_check_price_sanity(
        os_result.get("next_buy_order", 0), prev_close, "매수주문가"))
    for i, pos in enumerate(os_result.get("open_positions", []) or []):
        if pos.get("sell_target"):
            issues.extend(_check_price_sanity(
                pos["sell_target"], pos.get("buy_price", prev_close),
                f"티어{i+1} 매도목표"))

    # 4. 수량 sanity
    if os_result.get("n_pos", 0) < os_result.get("cur_divisions", 0):
        issues.extend(_check_qty_sanity(os_result.get("buy_qty_est", 0), "매수수량"))

    # 5. 손절예정일 < 오늘 (workday_offset 버그 재발)
    today = pd.Timestamp(datetime.today().date())
    for i, pos in enumerate(os_result.get("open_positions", []) or []):
        stop = pos.get("stop_date")
        if stop is not None:
            try:
                stop_ts = pd.Timestamp(stop)
                buy_ts = pd.Timestamp(pos.get("buy_date"))
                # 매수일로부터 stop_date가 최소 7일 뒤여야 정상 (AG max_hold=8)
                if (stop_ts - buy_ts).days < 5 and stop_ts.date() != today.date():
                    # 손절일이 매수일과 너무 가까우면 의심 (단, 오늘이 실제 손절일인 경우 제외)
                    issues.append(
                        f"⚠️ 티어{i+1} 손절예정일 {stop_ts.date()} 가 "
                        f"매수일 {buy_ts.date()} 대비 너무 가까움 — "
                        f"workday_offset 버그 재발 가능성"
                    )
            except Exception:
                pass

    return issues


def sanity_check_iuo(o: dict, acct_name: str, acct_data: dict) -> list:
    """IUO 매매법 이상치 감지."""
    if not o:
        return []
    issues = []

    # 1. cycle_day 비정상
    cycle_day = o.get("cycle_day", 0)
    moc_days = o.get("moc_days", 18)
    try:
        cd = int(cycle_day)
        md = int(moc_days)
        if cd < 0:
            issues.append(f"⚠️ 사이클 진행일 음수({cd})")
        elif cd > md + 3:
            issues.append(f"⚠️ 사이클 진행일 {cd} > MOC기한 {md} 초과 — 시간청산 실패 가능성")
    except Exception:
        pass

    # 2. 자본 조정 미반영 체크 (DSS와 동일 패턴)
    adj_raw = acct_data.get("capital_adj_history", "[]")
    try:
        adj_list = json.loads(adj_raw) if isinstance(adj_raw, str) else adj_raw
        if not isinstance(adj_list, list):
            adj_list = []
    except Exception:
        adj_list = []
    # IUO는 cash/total_asset에 조정 반영 체크 — 이미 합산됨이 정답

    # 3. 가격 sanity
    lc = o.get("last_close", 0)
    for k, label in [("buy0_loc", "첫매수LOC"), ("buy1_loc", "추가매수1LOC"),
                     ("buy2_loc", "추가매수2LOC")]:
        v = o.get(k, 0)
        if v:
            issues.extend(_check_price_sanity(v, lc, label))
    if o.get("sell_loc"):
        issues.extend(_check_price_sanity(
            o["sell_loc"], o.get("last_buy_close", lc), "매도LOC"))

    return issues


def build_admin_alert(username: str, warnings: list) -> str:
    """관리자(유저 본인) 알림 메시지 생성."""
    today = datetime.today().strftime("%Y-%m-%d")
    lines = [
        f"<b>🚨 주문표 이상치 감지 — {username}</b>",
        f"📅 {today}",
        f"",
    ]
    for w in warnings:
        lines.append(w)
    lines.append("")
    lines.append("※ 정상이라고 판단되면 무시하세요.")
    lines.append("※ 반복되면 앱 설정 / 자본 조정 이력 / 데이터 로딩을 점검해주세요.")
    return "\n".join(lines)


# ══════════════════════════════════════════════════════════════
# 공통: 텔레그램 발송
# ══════════════════════════════════════════════════════════════

def send_telegram(chat_id: str, token: str, text: str,
                  parse_mode: str = "Markdown"):
    url  = f"https://api.telegram.org/bot{token}/sendMessage"
    resp = requests.post(url, json={
        "chat_id": chat_id, "text": text, "parse_mode": parse_mode,
    }, timeout=10)
    return resp.ok, resp.text


# ══════════════════════════════════════════════════════════════
# 공통: 구글시트에 주문표 기록 (덮어쓰기 방식)
# L4:O13 영역을 clear하고 새 주문표를 L4부터 작성
# 자동매매 프로그램이 이 시트를 읽어 주문 실행
# ══════════════════════════════════════════════════════════════

def write_orders_to_gsheet(client, gs_url: str, gs_sheet: str,
                            rows: list, label: str = "") -> bool:
    """주문표 rows를 구글시트 지정 탭의 L4부터 기록 (완전 덮어쓰기).

    동작 순서:
      1. L4:O30 범위를 batch_clear로 모두 비움 (27행 방어 마진)
      2. L4부터 새 rows만 작성 (나머지는 빈 상태 유지)
    → 이전 발송 기록은 완전히 사라지고, 오늘 발송분만 남음

    Parameters
    ----------
    client    : gspread 클라이언트
    gs_url    : 스프레드시트 URL
    gs_sheet  : 탭(워크시트) 이름
    rows      : 2D 리스트 [[셀1, 셀2, 셀3, 셀4], ...]
    label     : 로그용 라벨 (예: "종가평균/SOXL")

    Returns
    -------
    bool : 성공 여부 (실패해도 텔레그램 발송에 영향 없음 — 로그만 출력)
    """
    if not gs_url or not gs_sheet or not rows:
        return False
    try:
        # 레이트리밋(429) 등 일시 오류로 기록이 실패하면 시트에 '어제 주문'이
        # 그대로 남아 자동매매 봇이 낡은 주문을 읽는 사고 발생 → 재시도 필수
        sh = _gs_retry(lambda: client.open_by_url(gs_url))
        try:
            ws = sh.worksheet(gs_sheet)
        except gspread.exceptions.WorksheetNotFound:
            print(f"      ⚠️ [{label}] 시트 탭 '{gs_sheet}' 없음 — 건너뜀")
            return False

        def _do_write():
            # ① 먼저 넓은 범위를 clear → 이전 기록 완전 제거 (27행 방어 마진)
            # (기존에 쓰던 범위만 사용 — 새 셀 추가 금지. 유저별 시트 템플릿/봇
            #  구성을 모르는 상태에서 임의 셀에 쓰면 기존 운용이 틀어질 수 있음)
            ws.batch_clear(["L4:O30"])
            _ts = pd.Timestamp.now(tz="Asia/Seoul").strftime("%Y-%m-%d %H:%M:%S")
            # ② 주문(L4~) + 갱신시각(B11)을 배치 1회로 기록 — 기록 대상은
            #    기존과 동일, API 호출 수만 감소 (레이트리밋 확률 완화)
            ws.batch_update([
                {"range": "L4", "values": rows},
                {"range": "B11", "values": [[_ts]]},
            ])

        _gs_retry(_do_write)
        print(f"      📊 [{label}] GSheet '{gs_sheet}' L4에 {len(rows)}건 기록 (이전 기록 clear 완료)")
        return True
    except Exception as e:
        print(f"      ⚠️ [{label}] GSheet 기록 실패: {e}")
        return False


def build_avg_order_rows(res: dict) -> list:
    """종가평균매매 주문 rows 생성 (웹앱 _write_orders_to_sheet와 동일 포맷)."""
    rows = []
    if res.get("buy_qty", 0) > 0:
        rows.append(["매수", "LOC", round(res["tb"], 2), int(res["buy_qty"])])
    if res.get("shares", 0) > 0 and res.get("sell_qty", 0) > 0:
        rows.append(["매도", "LOC", round(res["ts"], 2), int(res["sell_qty"])])
    return rows


def build_sd_order_rows(r: dict) -> list:
    """표준편차매매 주문 rows 생성 (웹앱 stdev.py line 2862-2866과 동일 포맷)."""
    rows = []
    if int(r.get("est_buy_qty", 0)) > 0:
        rows.append(["매수", "LOC", round(r["next_buy_loc"], 2), int(r["est_buy_qty"])])
    if r["holdings"] > 0 and int(r.get("est_sell_qty", 0)) > 0:
        rows.append(["매도", "LOC", round(r["next_sell_loc"], 2), int(r["est_sell_qty"])])
    return rows


def build_sigma_order_rows(od: dict, qty: int) -> list:
    """Sigma매매법 주문 rows 생성 (웹앱 sigma.py line 1856-1861과 동일 포맷)."""
    return [
        ["1σ 매수 LOC", round(od["buy_loc_1"], 4), int(qty),
         f"μ:{od['mu_pct']:+.4f}% σ:{od['sigma_pct']:.4f}%"],
        ["2σ 참고", round(od["buy_loc_2"], 4), "", ""],
        ["3σ 참고", round(od["buy_loc_3"], 4), "", ""],
    ]


def build_dss_order_rows(os_result: dict) -> list:
    """DSS 동파법 주문 rows 생성 — dss_engine.build_order_rows 재사용 (SSOT).

    웹앱의 _write_dss_orders_to_sheet 와 완전히 동일한 함수를 사용하므로
    포맷 불일치로 인한 자동매매 실패 방지.
    """
    from dss_engine import build_order_rows
    return build_order_rows(os_result)


def build_no_order_row(strategy_label: str) -> list:
    """오늘 주문 0건일 때 작성하는 sentinel 행.
    자동매매 프로그램은 L4의 "NO_ORDER" 키워드로 "오늘 주문 없음"을 판단.
    """
    today = datetime.today().strftime("%Y-%m-%d")
    return [["NO_ORDER", today, strategy_label, "오늘 주문 없음"]]


def build_error_row(strategy_label: str, reason: str) -> list:
    """계산 실패(데이터 로드 실패 등) 시 작성하는 sentinel 행.
    자동매매 프로그램은 L4의 "ERROR" 키워드로 "주문 실행 보류"를 판단.
    """
    today = datetime.today().strftime("%Y-%m-%d")
    reason_short = (reason or "계산 실패")[:60]
    return [["ERROR", today, strategy_label, reason_short]]


def write_gsheet_with_status(client, gs_url: str, gs_sheet: str,
                              normal_rows: list, strategy_label: str,
                              status: str = "OK", error_reason: str = "") -> bool:
    """주문표 또는 상태 sentinel 행 작성 (구글시트 L4부터 덮어쓰기).

    status:
      - "OK"       : normal_rows가 있으면 그대로 기록, 없으면 NO_ORDER sentinel
      - "NO_ORDER" : 주문 0건 명시 → NO_ORDER sentinel 행 작성
      - "ERROR"    : 계산 실패 → ERROR sentinel 행 작성 (error_reason 포함)
    """
    if not gs_url or not gs_sheet:
        return False
    if status == "ERROR":
        rows = build_error_row(strategy_label, error_reason)
    elif status == "NO_ORDER" or not normal_rows:
        rows = build_no_order_row(strategy_label)
    else:
        rows = normal_rows
    return write_orders_to_gsheet(client, gs_url, gs_sheet, rows, label=strategy_label)


def build_iuo_order_rows(o: dict) -> list:
    """IUO 매매법 주문 rows 생성 (신규 — 첫매수 / 추가매수 / 매도 LOC 4열 포맷)."""
    rows = []
    if o["cur_shares"] == 0:
        # 첫매수
        first_amt = o["cycle_base"] * o["fbr"]
        qty0 = math.floor(first_amt / o["buy0_loc"]) if o["buy0_loc"] > 0 else 0
        rows.append(["첫매수 LOC", round(o["buy0_loc"], 2), int(qty0),
                     f"기준액 ${o['cycle_base']:,.0f}×{o['fbr']*100:.0f}%"])
    else:
        # 매도 LOC
        if o.get("sell_loc"):
            pnl = (o["sell_loc"] / o["avg_cost"] - 1) * 100 if o["avg_cost"] > 0 else 0
            rows.append(["매도 LOC", round(o["sell_loc"], 2), int(o["cur_shares"]),
                         f"{pnl:+.1f}% / 진행{o['cycle_day']}일"])
        # 추가매수 LOC
        if o["remaining"] > 0:
            buy_amt = (o["cycle_base"] - o["cash"]) / o["div"] if o["div"] > 0 else 0
            if buy_amt <= 0:
                buy_amt = o["cycle_base"] / o["div"] if o["div"] > 0 else 0
            qty1 = math.floor(buy_amt / o["buy1_loc"]) if o["buy1_loc"] > 0 else 0
            rows.append(["추가매수1 LOC", round(o["buy1_loc"], 2), int(qty1),
                         f"{o['b1']*100:+.1f}%"])
            if o["remaining"] >= 2:
                qty2 = math.floor(buy_amt / o["buy2_loc"]) if o["buy2_loc"] > 0 else 0
                rows.append(["추가매수2 LOC", round(o["buy2_loc"], 2), int(qty2),
                             f"{o['b2']*100:+.1f}%"])
    return rows

# ══════════════════════════════════════════════════════════════
# 만능 스위치 (Manse) 관련
# ══════════════════════════════════════════════════════════════
# 설정 위치가 다른 전략과 다르다:
#   · 텔레그램  : users 시트의 ms_tg_chat_id / ms_tg_token (표준편차와 동일 방식)
#   · 전략 파라미터 : users 시트의 manse_config JSON — {티커: {params, bt_start,
#                     data_source, gs_sheet}}
#   · gs_url    : 사용자 레벨 공용 컬럼

def parse_manse_config(user: dict) -> dict:
    """users 행에서 manse_config JSON 파싱 → {계좌명: 정규화된 설정}.

    웹앱 v2 는 accounts 구조를 쓰고, 초기 버전은 종목을 최상위 키로 저장했다.
    둘 다 지원하고 아래 공통 스키마로 정규화한다:
        ticker / params / bt_start / os_capital / data_source /
        gs_sheet / capital_adj_history
    """
    raw = str(user.get("manse_config", "")).strip()
    if not raw:
        return {}
    try:
        cfg = json.loads(raw)
    except Exception:
        return {}
    if not isinstance(cfg, dict):
        return {}

    def _norm(name, v):
        tk = str(v.get("ticker") or name).strip().upper()
        return {
            "ticker": tk,
            "params": v.get("params") or {},
            "bt_start": str(v.get("os_start") or v.get("bt_start")
                            or "2011-01-03"),
            "os_capital": float(v.get("os_capital", 0) or 0),
            "data_source": str(v.get("data_source", "")),
            "gs_sheet": str(v.get("gs_sheet") or tk),
            "capital_adj_history": v.get("capital_adj_history") or [],
            # 가상 선행 (0 = 끔) — bt_start 가 합류일, os_capital 이 실제 넣은 돈
            "lead_days": int(v.get("lead_days", 0) or 0),
        }

    accounts = cfg.get("accounts")
    if isinstance(accounts, dict) and accounts:
        return {k: _norm(k, v) for k, v in accounts.items()
                if isinstance(v, dict)}
    # 레거시: 종목이 최상위 키 ('_' 시작 키는 내부용)
    return {k: _norm(k, v) for k, v in cfg.items()
            if not str(k).startswith("_") and isinstance(v, dict)
            and "params" in v}


def manse_load_prices(tickers, data_source: str = "", gs_url: str = "",
                      gc=None, indicator: str = "") -> dict:
    """만능 스위치용 가격 로드 (로컬 DB → 야후 → 구글시트 폴백).

    웹앱과 결과를 맞추기 위해 소스 선택을 그대로 따른다.
      · 로컬 DB 계열 → pricedb.load_prices_resilient
                       (무조정 로컬 DB + 야후 최신분, 실패 시 구글시트)
      · 야후 파이낸스 → fetch_prices(auto_adjust=True)  (common.data 와 동일)

    ⚠️ 원본 시트는 무조정 종가 기준이므로 기본값은 로컬 DB 계열이다.
       (야후 조정종가로 돌리면 과거 구간이 밀려 웹과 수량이 어긋난다.)
    ⚠️ Actions 러너의 pricedb 는 리포지토리 커밋 상태(정적)이고 파일 쓰기는
       휘발된다 → 영구 누적은 구글시트(push_to_gsheet)가 담당한다.

    최신성 검증
      · 매매 종목(SOXL): 마지막 거래일까지 빠짐없이 있어야 한다 (엄격).
      · 모드 지표 종목(indicator, 예: QQQ): 주문일이 속한 주의 모드는 '직전 주'
        판정으로 정해지므로, 직전 주 마지막 거래일까지만 있으면 된다.
        그 뒤(주문 주 안)의 빈 날은 직전 종가로 채워 주봉 행만 유지한다
        (그 주가 통째로 비면 백테스트가 그 주 모드를 못 찾는다).
        채운 날짜는 attrs['ffill_dates'] 에 남겨 시트 백업에서 제외한다.
    """
    from common.pricedb import load_prices_resilient

    use_yahoo_only = str(data_source).startswith("야후")
    out = {}
    for tk in tickers:
        tk = str(tk).strip().upper()
        adjusted = False
        if use_yahoo_only:
            df = fetch_prices(tk, "2009-01-01", auto_adjust=True)
            adjusted = True
        else:
            df = load_prices_resilient(tk, gs_url=gs_url, gc=gc)
            if df is None or df.empty:
                df = fetch_prices(tk, "2009-01-01", auto_adjust=True)
                adjusted = True
            elif df.attrs.get("source"):
                print(f"    📂 {tk} 가격 소스: {df.attrs['source']}")
        if df is None or df.empty:
            raise RuntimeError(f"⛔ {tk} 가격 데이터를 불러오지 못했습니다.")
        # 지표 종목이 매매 종목과 다를 때만 완화 (같으면 매매 기준으로 엄격)
        relaxed = (bool(indicator) and len(set(map(str, tickers))) > 1
                   and tk == str(indicator).strip().upper())

        # 최신성 검증 — 마지막 거래일 종가가 없으면 발송 차단
        try:
            from dss_engine import _is_us_trading_day
            _last = pd.Timestamp(df.index[-1]).normalize()
            _cands = [d for d in pd.bdate_range(_last, datetime.today())
                      if _is_us_trading_day(d)]
            _have = {pd.Timestamp(d).normalize() for d in df.index}
            _today = pd.Timestamp(datetime.today().date())
            _miss = [d for d in _cands if d not in _have and d < _today]
            _filled = []
            if _miss and relaxed:
                # 주문일 = 마지막 거래일 다음 거래일 → 그 주 월요일 이전까지는 필수
                _last_td = max(d for d in _cands if d < _today)
                _nxt = _last_td + pd.Timedelta(days=1)
                while not _is_us_trading_day(_nxt):
                    _nxt += pd.Timedelta(days=1)
                _week_start = _nxt - pd.Timedelta(days=_nxt.weekday())
                _filled = [d for d in _miss if d >= _week_start]
                _miss = [d for d in _miss if d < _week_start]
            if _miss:
                raise RuntimeError(
                    f"⛔ {tk} 최신 종가 누락"
                    f"({', '.join(d.strftime('%m/%d') for d in _miss[:5])}) — "
                    f"낡은 데이터로 주문표를 만들지 않습니다.")
            if _filled:
                _attrs = dict(df.attrs)
                _pad = pd.DataFrame({"Close": float(df["Close"].iloc[-1])},
                                    index=pd.DatetimeIndex(_filled, name=df.index.name))
                df = pd.concat([df[["Close"]], _pad]).sort_index()
                df.attrs.update(_attrs)
                df.attrs["ffill_dates"] = list(_filled)
                print(f"    ⚠️ {tk} 이번 주 종가 누락"
                      f"({', '.join(d.strftime('%m/%d') for d in _filled)}) — "
                      f"모드는 직전 주 판정이라 영향 없음, 직전 종가로 채워 진행")
        except RuntimeError:
            raise
        except Exception:
            pass
        if adjusted:
            df.attrs["adjusted"] = True
        out[tk] = df
    return out


def calc_manse_order(ticker: str, tk_cfg: dict, gs_url: str = "", gc=None):
    """만능 스위치 다음 거래일 주문 계산.

    웹앱 '오늘의 주문표 → 백테스트 결과 이어받기' 와 동일한 경로:
    시작일부터 어제까지 백테스트를 돌려 마지막 상태(투자금·예수금·보유 포지션)를
    복원한 뒤 다음 거래일 주문을 만든다.

    Returns: (plan dict, ManseParams) 또는 (None, None)
    """
    from manse_engine import params_from_dict, run_backtest, build_order_plan

    raw_params = tk_cfg.get("params") or {}
    if not raw_params:
        return None, None
    p = params_from_dict(raw_params)
    p.ticker = str(tk_cfg.get("ticker") or ticker).strip().upper()
    if float(tk_cfg.get("os_capital", 0) or 0) > 0:
        p.principal = float(tk_cfg["os_capital"])

    bt_start = str(tk_cfg.get("bt_start", "2011-01-03")).strip() or "2011-01-03"
    data_source = str(tk_cfg.get("data_source", "")).strip()

    # 자본 조정 이력 → 입출금 (웹 주문표와 동일하게 반영)
    cash_flows = {}
    for h in (tk_cfg.get("capital_adj_history") or []):
        try:
            cash_flows[pd.Timestamp(h["날짜"]).normalize()] = {
                "deposit": float(h.get("조정금액", 0))}
        except Exception:
            continue

    prices = manse_load_prices(p.needed_tickers(), data_source,
                               gs_url=gs_url, gc=gc,
                               indicator=p.indicator_ticker())
    _lead = int(tk_cfg.get("lead_days", 0) or 0)
    if _lead > 0:
        # 가상 선행 — 웹 주문표(build_account_store)와 같은 경로
        from manse_engine import lead_account
        res, plan = lead_account(prices, p, bt_start, float(p.principal), _lead,
                                 cash_flows, end=str(datetime.today().date()))
        if "error" in res:
            raise RuntimeError(res["error"])
    else:
        res = run_backtest(prices, p, start=bt_start,
                           end=str(datetime.today().date()),
                           cash_flows=cash_flows)
        if "error" in res:
            raise RuntimeError(res["error"])
        plan = build_order_plan(prices, p, bt_result=res)
    if "error" in plan:
        raise RuntimeError(plan["error"])
    plan["_metrics"] = res["metrics"]
    plan["_prices"] = prices       # 시트 백업 기록에 재사용
    return plan, p


def record_manse_prices(gs_url: str, prices: dict, gc=None) -> dict:
    """오늘 받은 종가를 사용자 스프레드시트에 B방식으로 누적 (영구 백업).

    클라우드/Actions 는 pricedb 파일이 휘발되므로, 매일 1회 도는 이 크론이
    구글시트에 종가를 쌓아 두는 역할을 한다. 야후가 막히는 날에는
    load_prices_resilient 가 이 시트를 읽어 주문을 계속 만들 수 있다.
    """
    out = {}
    if not gs_url or not prices:
        return out
    from common.pricedb import push_to_gsheet
    for tk, df in prices.items():
        # 야후 조정종가 · 직전 종가로 채운 날은 영구 백업에 넣지 않는다
        if df is None or df.empty or df.attrs.get("adjusted"):
            continue
        fill = df.attrs.get("ffill_dates") or []
        if fill:
            df = df.drop(index=fill, errors="ignore")
        try:
            out[tk] = push_to_gsheet(gs_url, tk, df, gc=gc)
        except Exception as e:
            out[tk] = f"실패: {e}"
    return out


def build_manse_message(plan: dict, p, ticker: str, acct_name: str = "") -> str:
    """만능 스위치 주문표 텔레그램 메시지 (HTML)."""
    _head = f"<b>🎛️ 만능 스위치 — {ticker}</b>"
    if acct_name:
        _head += f"  [{acct_name}]"
    lines = [_head,
             f"주문일: {pd.Timestamp(plan['주문일']).date()}"
             f" / 모드: <b>{plan['모드'] or '-'}</b>"
             f" / 티어: {plan.get('티어', '-')}",
             f"전일({pd.Timestamp(plan['기준일']).date()}) 종가: "
             f"${plan['전일종가']:,.2f}",
             ""]
    if plan.get("1회시드") is not None:
        lines.append(f"1회 시드: ${plan['1회시드']:,.0f}")
    lines += [f"투자금(갱신): ${plan['투자금']:,.0f}",
              f"예수금: ${plan['예수금']:,.0f}", ""]

    orders = plan.get("orders") or []
    if orders:
        lines.append("── 주문 ──")
        for o in orders:
            icon = "🔵" if "매수" in str(o.get("구분", "")) else "🔴"
            qty = o.get("수량")
            px = o.get("주문가")
            # MOC 는 지정가가 없다 → 시장가 표기 + 목표가는 참고로
            if px is None:
                _tgt = o.get("매도목표가")
                lines.append(f" {icon} {o['구분']}: 시장가(MOC)"
                             + (f" × {int(qty):,}주" if qty else "")
                             + (f"  [목표가 ${float(_tgt):,.2f}]" if _tgt else ""))
            else:
                lines.append(f" {icon} {o['구분']}: ${float(px):,.2f}"
                             + (f" × {int(qty):,}주" if qty else ""))
    else:
        lines.append("오늘 주문 없음")

    if plan.get("message"):
        lines += ["", plan["message"]]
    if plan.get("note"):
        lines.append(f"※ {plan['note']}")

    m = plan.get("_metrics") or {}
    if m:
        lines += ["", f"누적: ${m.get('최종자산', 0):,.0f} "
                      f"(CAGR {m.get('CAGR', 0)*100:.1f}%, "
                      f"MDD {m.get('MDD', 0)*100:.1f}%)"]
    # 퉁치기 안내 (원 주문과 결과가 다를 때만 — 자전거래 거부 증권사용)
    try:
        from dss_engine import tungchigi_message_lines
        lines.extend(tungchigi_message_lines(build_manse_order_rows(plan)))
    except Exception:
        pass
    return "\n".join(lines)


def build_manse_order_rows(plan: dict) -> list:
    """만능 스위치 주문 rows (구글시트 4열: 구분 / 거래방법 / 가격 / 수량)."""
    rows = []
    for o in (plan.get("orders") or []):
        px, qty = o.get("주문가"), o.get("수량")
        if not qty:
            continue
        gubun = "매수" if "매수" in str(o.get("구분", "")) else "매도"
        method = "MOC" if "MOC" in str(o.get("구분", "")) else "LOC"
        # MOC 는 가격 칸을 비운다 (자동매매 프로그램이 시장가로 인식)
        if method == "MOC":
            rows.append([gubun, "MOC", "", int(qty)])
        elif px is not None:
            rows.append([gubun, "LOC", round(float(px), 2), int(qty)])
    return rows


def sanity_check_manse(plan: dict, ticker: str, p) -> list:
    """만능 스위치 이상치 감지.

    ⚠️ 공용 _check_qty_sanity 의 '1만주 초과' 절대 기준은 쓰지 않는다.
       만능 스위치는 복리로 계좌가 커지면 수십만 주가 정상이므로,
       수량 대신 **금액이 감당 가능한 범위인지**를 본다.
    """
    if not plan:
        return []
    issues = []
    prev_close = plan.get("전일종가", 0)
    cash = float(plan.get("예수금", 0) or 0)
    seed = plan.get("1회시드")
    held_qty = sum(int(h.get("qty") or 0) for h in (plan.get("보유") or []))

    for o in (plan.get("orders") or []):
        label = str(o.get("구분", "주문"))
        tier = o.get("티어")
        if tier is not None and "티어" not in label:
            label = f"{label}(T{tier})"
        if o.get("주문가") is not None and "·추가" in label:
            # 추가(사다리) 매수는 설계상 본 주문가에서 '추가 매수 범위'(예 -20%)까지
            # 내려간다 → 전일종가 ±20% 대신 [하단가, 본 주문가] 안인지 본다.
            try:
                _bid = float(plan.get("매수주문가") or 0)
                _bot = _bid * (1.0 + float(getattr(p, "extra_range", -0.2))) - 0.01
                if _bid > 0 and not (_bot <= float(o["주문가"]) <= _bid):
                    issues.append(f"⚠️ {label} ${float(o['주문가']):.2f} 가 "
                                  f"추가매수 범위(${_bot:.2f}~${_bid:.2f}) 밖")
            except Exception:
                pass
        elif o.get("주문가") is not None:    # MOC 는 지정가가 없다
            issues.extend(_check_price_sanity(o.get("주문가"), prev_close, label))

        qty = o.get("수량")
        try:
            qty = int(qty) if qty else 0
        except Exception:
            issues.append(f"⚠️ {label} 수량 파싱 실패 ({qty})")
            continue
        if qty < 0:
            issues.append(f"⚠️ {label} 수량 음수({qty})")
            continue
        # MOC 는 체결가를 알 수 없으므로 매도목표가(없으면 전일종가)로 근사
        _px = o.get("주문가")
        if _px is None:
            _px = o.get("매도목표가") or prev_close
        amt = qty * float(_px or 0)

        if "매수" in label:
            # '합류' 매수(가상 선행 첫날)는 모델 보유분을 한 번에 맞추는 주문이라 1회 시드와 무관
            if seed is not None and "합류" not in label and amt > float(seed) * 1.02 + 1:
                issues.append(f"⚠️ {label} 주문금액 ${amt:,.0f} 이 "
                              f"1회 시드 ${float(seed):,.0f} 초과")
            if cash > 0 and amt > cash * 1.02 + 1:
                issues.append(f"⚠️ {label} 주문금액 ${amt:,.0f} 이 "
                              f"예수금 ${cash:,.0f} 초과")
        else:
            if held_qty and qty > held_qty:
                issues.append(f"⚠️ {label} 매도수량 {qty:,}주 > "
                              f"보유 {held_qty:,}주")

    # 모드 미정 — 지표 부족(이평선 워밍업 등) 또는 데이터 이상
    if not plan.get("모드"):
        issues.append("⚠️ 모드 미판정 — 지표 데이터 부족 가능성")

    # 예수금 음수
    try:
        if float(plan.get("예수금", 0)) < 0:
            issues.append(f"⚠️ 예수금 음수(${float(plan['예수금']):,.0f})")
    except Exception:
        pass

    # 기준일이 너무 오래됨 (연휴 감안 5영업일)
    try:
        gap = (pd.Timestamp(datetime.today().date())
               - pd.Timestamp(plan["기준일"]).normalize()).days
        if gap > 7:
            issues.append(f"⚠️ 기준 종가가 {gap}일 전({pd.Timestamp(plan['기준일']).date()}) "
                          f"— 가격 데이터 갱신 필요")
    except Exception:
        pass
    return issues


# ══════════════════════════════════════════════════════════════
# 듀얼스나이퍼 (Dual Sniper Pro) — SOXL 2모드 그리드
# ══════════════════════════════════════════════════════════════

def parse_ds_config(user: dict) -> dict:
    """users 행에서 dual_sniper_config JSON 파싱."""
    raw = str(user.get("dual_sniper_config", "")).strip()
    if raw:
        try:
            cfg = json.loads(raw)
            if isinstance(cfg, dict):
                return cfg
        except Exception:
            pass
    return {}


def _ds_shared_modes(client) -> dict:
    """중앙 공유 시트(모드공유)에서 {적용거래일: 모드}. 실패 시 {}."""
    try:
        share_path = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                                  "dual_sniper_share.json")
        with open(share_path, encoding="utf-8") as f:
            scfg = json.load(f)
        url = str(scfg.get("url", "")).strip()
        tab = str(scfg.get("tab", "모드공유")).strip() or "모드공유"
        if not url:
            return {}
        ws = client.open_by_url(url).worksheet(tab)
        out = {}
        for row in ws.get_all_values()[1:]:
            if len(row) >= 2 and row[0] and row[1] in ("공격", "방어"):
                out[str(row[0]).strip()] = row[1]
        return out
    except Exception:
        return {}


def calc_ds_order(client, acct_data: dict) -> dict:
    """듀얼스나이퍼 오늘의 주문 계산 (헤드리스, 웹앱 _compute_ds_order와 동일 로직).
    ⚠️ 엔진은 auto_adjust=False raw 종가를 써야 하므로 engine.load_price_data 사용 (fetch_prices 아님)."""
    from dual_sniper_engine import (
        DualSniperParams, load_price_data, build_today_orders,
        build_original_mode_map, build_auto_mode_map, next_trading_days)

    ap = acct_data.get("params", {}) or {}
    def g(k, d):
        return ap.get(k, d)
    sf_div = int(g("sf_div", 5))
    try:
        weights = tuple(float(x.strip()) for x in str(g("sf_weights", "6, 13, 20, 27, 34")).split(",") if x.strip())
    except Exception:
        weights = (6, 13, 20, 27, 34)
    if len(weights) != sf_div:
        weights = tuple([6, 13, 20, 27, 34, 40, 46, 52][:sf_div]) or (100.0,)
    p = DualSniperParams(
        ag_divisions=int(g("ag_div", 6)), ag_buy_pct=float(g("ag_buy", 8.0)),
        ag_sell_alpha=float(g("ag_sell_alpha", 0.4)), ag_hold_alpha=float(g("ag_hold_alpha", 2.0)),
        sf_divisions=sf_div, sf_buy_pct1=float(g("sf_buy1", -0.6)), sf_buy_pct2=float(g("sf_buy2", 5.5)),
        sf_sell_pct=float(g("sf_sell", 0.7)), sf_ma_base=int(g("sf_ma_base", 3)), sf_hold=int(g("sf_hold", 8)),
        sf_tier_weights=weights, initial_capital=float(acct_data.get("os_capital", 10000)),
        fee_rate=0.0, sec_fee_rate=0.0, ag_buy_inclusive=False, sf_buy_inclusive=False)
    mode_rule = {"ma_weeks": int(g("ma_weeks", 36)), "peak_thr": float(g("peak_thr", 66.0)),
                 "dn": float(g("dn", 42.0))}

    px = load_price_data("SOXL")
    src = str(acct_data.get("mode_source", "자동"))
    if "원본" in src:
        src = "원본시트"
    elif "공격" in src:
        src = "공격"
    elif "방어" in src:
        src = "방어"
    else:
        src = "자동"

    injections = {}
    try:
        for it in (json.loads(acct_data.get("capital_adj_history", "[]")) or []):
            _d = str(it.get("날짜"))
            injections[_d] = injections.get(_d, 0.0) + float(it.get("조정금액", 0))
    except Exception:
        pass

    shared = _ds_shared_modes(client)
    nd = next_trading_days(px.index[-1], 1)
    apply_d = str((nd[0] if len(nd) else px.index[-1]).date())
    forced = None
    if src in ("공격", "방어"):
        forced = src
    elif src == "원본시트":
        forced = shared.get(apply_d)     # 운영자 역산은 모드공유 Action이 채움

    if src == "자동":
        mode_map = build_auto_mode_map(px, ma_weeks=mode_rule["ma_weeks"],
                                       peak_thr=mode_rule["peak_thr"], dn=mode_rule["dn"])
        _mr = mode_rule
    else:
        extra = dict(shared)
        if forced and src == "원본시트":
            extra[apply_d] = forced
        mode_map = build_original_mode_map(px, extra_modes=extra)
        _mr = None

    return build_today_orders(px, p, mode_map=mode_map,
                              start_date=str(acct_data.get("os_start", "2016-01-04")),
                              mode_rule=_mr, forced_mode=forced,
                              capital_injections=injections or None)


def build_ds_message(r: dict, acct_name: str) -> str:
    od = pd.Timestamp(r["order_date"]).strftime("%Y-%m-%d")
    _cash_ds = r.get('cash', 0)
    lines = [f"<b>🎯 Dual Sniper — {acct_name}</b>",
             f"주문일 {od} · 모드 <b>{r['next_mode']}</b> · 보유 {r['n_pos']}/{r['divisions']}슬롯",
             f"기준종가 ${r['last_close']:.2f}",
             f"총자산 <b>${r['total_asset']:,.0f}</b> (현금 ${_cash_ds:,.0f})"
             + (f" · 손익률 {r.get('return_pct'):+.2f}%" if r.get('return_pct') is not None else ""), ""]
    if r.get("orders"):
        for o in r["orders"]:
            price = "시장가(종가)" if o["가격"] is None else f"${o['가격']:,.2f}"
            tag = "🔴매도" if o["거래방법"] == "MOC" else ("🔵매도" if o["구분"] == "매도" else "🟠매수")
            lines.append(f"{tag} {o['거래방법']} {price} × {o['수량']:,}주 ({o['사유']})")
        # 퉁치기 안내 (원 주문과 결과가 다를 때만 — 자전거래 거부 증권사용)
        try:
            from dss_engine import tungchigi_message_lines
            lines.extend(tungchigi_message_lines(build_ds_order_rows(r)))
        except Exception:
            pass
    else:
        lines.append("⬜ 오늘 주문 없음")
    return "\n".join(lines)


def build_ds_order_rows(r: dict) -> list:
    """듀얼스나이퍼 주문 → 시트 L4 행 [[구분, 거래방법, 가격, 수량], ...]."""
    rows = []
    for o in r.get("orders", []):
        price = "" if o["가격"] is None else round(float(o["가격"]), 2)
        rows.append([o["구분"], o["거래방법"], price, int(o["수량"])])
    return rows


# ══════════════════════════════════════════════════════════════
# 메인
# ══════════════════════════════════════════════════════════════

# ══════════════════════════════════════════════════════════════
# 카마릴라 피봇 돌파 오버레이 관련
# ══════════════════════════════════════════════════════════════

def parse_cam_config(user: dict) -> dict:
    """users 행에서 cam_config JSON 파싱."""
    raw = str(user.get("cam_config", "")).strip()
    if raw:
        try:
            cfg = json.loads(raw)
            if isinstance(cfg, dict):
                return cfg
        except Exception:
            pass
    return {}


def _cam_adj_sum(c) -> float:
    raw = c.get("capital_adj_history", "[]")
    try:
        h = json.loads(raw) if isinstance(raw, str) else (raw or [])
        return float(sum(float(it.get("조정금액", 0)) for it in h))
    except Exception:
        return 0.0


def _cam_fetch_ohlc(ticker: str, start_date: str) -> pd.DataFrame:
    """카마릴라 저항선/변동성용 OHLC.
    ★ 웹앱(strategies/camarilla.py:_get_price)과 동일 소스로 통일 —
      camarilla_engine.load_price_data(auto_adjust=True+intraday필터) + SOXL 백업.
      (이전엔 별도 yfinance라 변동성/수량이 웹과 미세하게 어긋났음)"""
    from camarilla_engine import load_price_data as _cam_load
    df = _cam_load(ticker, "2009-06-01", "2026-12-31")
    if df is not None and len(df) and str(ticker).upper() == "SOXL":
        try:
            from backup_close import check_and_patch_soxl
            df, _w, _r = check_and_patch_soxl(df.copy(), gc=None)  # Actions=env 인증
            for _c in ("Open", "High", "Low"):
                if _c in df.columns:
                    df[_c] = df[_c].fillna(df["Close"])
        except Exception:
            pass
    return df if df is not None else pd.DataFrame()


def _cam_source_state(user: dict, client, strategy: str, account: str):
    """카마릴라 출처 전략·계좌의 현재 예수금/투자금/분할수. 실패 시 None."""
    try:
        if strategy == "DSS":
            accts = parse_dss_config(user).get("accounts", {})
            if account not in accts:
                return None
            r = calc_dss_order(accts[account])
            return {"cash": float(r["cash"]), "capital": float(r["total_asset"]),
                    "div": int(r.get("cur_divisions", 7))} if r else None
        if strategy == "듀얼스나이퍼":
            accts = parse_ds_config(user).get("accounts", {})
            if account not in accts:
                return None
            r = calc_ds_order(client, accts[account])
            return {"cash": float(r["cash"]), "capital": float(r["total_asset"]),
                    "div": int(r.get("divisions", 7))} if r else None
        if strategy == "종가평균":
            c = parse_ticker_settings(user).get(account)
            if not c:
                return None
            r = calc_today_order(
                ticker=account, os_start=str(c.get("os_start", DEFAULT_OS_START)),
                a_buy=float(c.get("a_buy", DEFAULT_A_BUY)), a_sell=float(c.get("a_sell", DEFAULT_A_SELL)),
                sell_ratio=float(c.get("sell_ratio", DEFAULT_SELL_RATIO)),
                divisions=int(float(c.get("divisions", DEFAULT_DIVISIONS))),
                capital=float(c.get("os_capital", DEFAULT_CAPITAL)), n_days=int(float(c.get("n_days", 2))),
                mode_cfg=c)
            if not r:
                return None
            adj = _cam_adj_sum(c)
            return {"cash": float(r["cash"]) + adj,
                    "capital": float(c.get("os_capital", DEFAULT_CAPITAL)) + adj,
                    "div": int(float(c.get("divisions", DEFAULT_DIVISIONS)))}
        if strategy == "표준편차":
            c = parse_sd_ticker_settings(user).get(account)
            if not c:
                return None
            r = calc_sd_today_order(
                ticker=account, os_start=str(c.get("os_start", DEFAULT_OS_START)),
                k_buy=float(c.get("k_buy", SD_DEFAULT_K_BUY)), k_sell=float(c.get("k_sell", SD_DEFAULT_K_SELL)),
                sigma_period=int(float(c.get("sigma_period", SD_DEFAULT_SIGMA_PERIOD))),
                sell_ratio=float(c.get("sell_ratio", SD_DEFAULT_SELL_RATIO)),
                divisions=int(float(c.get("divisions", SD_DEFAULT_DIVISIONS))),
                renewal=int(float(c.get("renewal", SD_DEFAULT_RENEWAL))),
                capital=float(c.get("os_capital", SD_DEFAULT_CAPITAL)),
                vreg=_sd_cfg_vreg(c))
            if not r:
                return None
            adj = _cam_adj_sum(c)
            return {"cash": float(r["cash"]) + adj,
                    "capital": float(r.get("total_invest", 0)) + adj,
                    "div": int(float(c.get("divisions", SD_DEFAULT_DIVISIONS)))}
    except Exception as e:
        print(f"      ⚠️ 출처상태 계산 실패 ({strategy}/{account}): {e}")
    return None


def _cam_src_telegram(user: dict, strategy: str):
    """출처 전략에 설정된 텔레그램 (token, chat_id)."""
    try:
        if strategy == "DSS":
            c = parse_dss_config(user)
            return str(c.get("tg_token", "")).strip(), str(c.get("tg_chat_id", "")).strip()
        if strategy == "듀얼스나이퍼":
            c = parse_ds_config(user)
            return str(c.get("tg_token", "")).strip(), str(c.get("tg_chat_id", "")).strip()
        if strategy == "IUO":
            c = parse_iuo_config(user)
            return str(c.get("tg_token", "")).strip(), str(c.get("tg_chat_id", "")).strip()
        if strategy == "종가평균":
            return str(user.get("tg_token", "")).strip(), str(user.get("tg_chat_id", "")).strip()
        if strategy == "표준편차":
            return str(user.get("sd_tg_token", "")).strip(), str(user.get("sd_tg_chat_id", "")).strip()
        if strategy == "Sigma":
            return str(user.get("sigma_tg_token", "")).strip(), str(user.get("sigma_tg_chat_id", "")).strip()
    except Exception:
        pass
    return "", ""


def calc_cam_overlay(ov_ticker, coef, vol_period, vol_target, reserve_tiers, src,
                     vol_mode="vol", vol3_period=4, vol3_target=0.030):
    """오버레이 오늘 주문 계산: 저항선·변동성비중·차입가능·매수수량.
    vol_mode='vol'=20일 연환산(ddof=1,×√252) | 'vol3'=표준편차매매식 직전 N일 일간σ(ddof=0,비연환산)."""
    _per = int(vol3_period) if vol_mode == "vol3" else int(vol_period)
    px = _cam_fetch_ohlc(ov_ticker, "2024-01-01")
    if px is None or len(px) < max(_per + 2, 25):
        return None
    last = px.iloc[-1]
    H, L, C = float(last["High"]), float(last["Low"]), float(last["Close"])
    resistance = C + (H - L) * coef
    ret = px["Close"].pct_change().dropna()
    if vol_mode == "vol3":
        rv = float(ret.iloc[-_per:].std(ddof=0))            # 일간 σ, 비연환산
        vmult = min(1.0, vol3_target / rv) if rv > 0 else 1.0
    else:
        rv = float(ret.iloc[-_per:].std() * (252 ** 0.5))   # 20일 연환산
        vmult = min(1.0, vol_target / rv) if rv > 0 else 1.0
    tier = (src["capital"] / src["div"]) if src.get("div") else 0.0
    borrowable = max(0.0, float(src["cash"]) - reserve_tiers * tier)
    deployable = borrowable * vmult
    shares = int(deployable / resistance) if resistance > 0 else 0
    return {"resistance": resistance, "vmult": vmult, "borrowable": borrowable,
            "deployable": deployable, "shares": shares, "H": H, "L": L, "C": C,
            "last_date": str(px.index[-1].date())}


def build_cam_message(name, ov_ticker, ov, src_strat, src_acct) -> str:
    today = datetime.today().strftime("%Y-%m-%d")
    lines = [
        f"<b>📋 카마릴라 오버레이 — {name}</b> ({today})",
        f"출처: {src_strat} {src_acct} · 종목: {ov_ticker}",
        f"기준봉 {ov['last_date']} · 종가 ${ov['C']:,.2f} (H ${ov['H']:,.2f}/L ${ov['L']:,.2f})",
        "━━━━━",
    ]
    if ov["shares"] > 0:
        lines.append(f"🎯 자동감시 매수: 현재가 ≥ <b>${ov['resistance']:,.2f}</b> 도달 시 "
                     f"시장가 <b>{ov['shares']:,}주</b>")
        lines.append(f"   투입 ≈ ${ov['deployable']:,.0f} · 변동성비중 {ov['vmult']*100:.0f}% "
                     f"(차입가능 ${ov['borrowable']:,.0f})")
    else:
        lines.append("🎯 매수 없음 (변동성↑로 비중 축소 또는 유휴현금 부족)")
    lines.append("💰 매도: 보유분 있으면 다음날 시가(MOO) 전량")
    lines.append("⭐ 유지기간 당일 1일만 · 매일 갱신")
    return "\n".join(lines)



# ══════════════════════════════════════════════════════════════
# TQ200 (200일선 이격도 매매) — 매일 발송 (신호일 = 주문표, 그 외 = 홀딩/관망 현황)
# ══════════════════════════════════════════════════════════════
#   · 설정/텔레그램/포지션 : users 시트의 tq200_config JSON
#       {"params": {...}, "positions": {티커: {...}}, "tg_chat_id", "tg_token"}
#   · 대상 종목 : positions 에 저장된 티커들 (없으면 TQQQ)
#   · 발송 내용 : tq200_engine.daily_signal() — 백테스트 모델 기준.
#                 '매수 신호'/'매도 신호' 날은 🚨 주문표, 나머지 날은 현황 + 다음 종가 트리거
#   · 가격      : 웹앱과 같은 기준 — 무조정 OHLC (price_mode 가 수정주가면 auto_adjust=True)
_TQ200_PRICE_ADJ = "배당 수정주가"


def parse_tq200_config(user: dict) -> dict:
    """users 행에서 tq200_config JSON 파싱. 실패/미설정이면 {}."""
    raw = str(user.get("tq200_config", "")).strip()
    if not raw:
        return {}
    try:
        cfg = json.loads(raw)
        return cfg if isinstance(cfg, dict) else {}
    except (json.JSONDecodeError, TypeError):
        return {}


def tq200_expected_last_close():
    """지금 시점에 종가가 확정돼 있어야 하는 가장 최근 NYSE 거래일 (date)."""
    from dss_engine import _is_us_trading_day
    now_ny = pd.Timestamp.now(tz="America/New_York")
    d = now_ny.date()
    if (now_ny.hour, now_ny.minute) < (16, 30):
        d -= timedelta(days=1)
    while not _is_us_trading_day(d):
        d -= timedelta(days=1)
    return d


def tq200_next_trading_day(d):
    """d(date) 다음의 첫 NYSE 거래일."""
    from dss_engine import _is_us_trading_day
    d = d + timedelta(days=1)
    while not _is_us_trading_day(d):
        d += timedelta(days=1)
    return d


def tq200_fetch_ohlc(ticker: str, adjusted: bool = False, backup: bool = False,
                     gs_url: str = "", gc=None, cols=("Open", "Close")) -> pd.DataFrame:
    """TQ200 용 OHLC (Open/Close). 낡았거나 구멍 난 데이터면 raise.

    backup=True (듀얼스나이퍼 TQ): 야후에 최신 확정 종가만 빠졌으면 만능 스위치와 같은
    백업 경로(common.pricedb.patch_ohlc_tail)로 종가를 보충한다 (보충한 날은 시가 = 종가).
    보충 내역은 df.attrs["backup_info"]. 백업으로도 못 채우면 아래 검사에서 그대로 raise.

    낡은 데이터로 판단하면 신호가 난 날을 '홀딩 유지/관망'으로 잘못 안내한다
    → 매도 신호를 놓치지 않도록 반드시 실패로 처리한다.
    """
    from dss_engine import _is_us_trading_day
    end = datetime.today() + timedelta(days=2)
    df = None
    for _attempt in range(3):
        try:
            df = yf.download(ticker, start="2009-01-01",
                             end=end.strftime("%Y-%m-%d"), progress=False,
                             auto_adjust=adjusted)
            if df is not None and not df.empty:
                break
        except Exception:
            df = None
        time.sleep(3 + 3 * _attempt)
    if df is None or df.empty:
        raise RuntimeError(f"⛔ {ticker} 가격 데이터를 받지 못했습니다 (yfinance)")
    if isinstance(df.columns, pd.MultiIndex):
        df.columns = df.columns.get_level_values(0)
    df = df[list(cols)].astype(float).dropna()
    df.index = pd.to_datetime(df.index)
    df = _filter_incomplete_today(df)
    if df.empty:
        raise RuntimeError(f"⛔ {ticker} 가격 데이터가 비어 있습니다")

    _binfo = None
    if backup and not adjusted:
        try:
            from common.pricedb import patch_ohlc_tail
            df, _binfo = patch_ohlc_tail(df, ticker, gs_url=gs_url, gc=gc)
            if _binfo.get("msg"):
                print(f"    📂 {_binfo['msg']}")
        except Exception as _e:
            print(f"    ⚠️ {ticker} 백업 종가 보충 실패 (야후 데이터만 사용): {_e}")
            _binfo = None

    _last_d = pd.Timestamp(df.index[-1]).normalize()
    _exp = tq200_expected_last_close()
    if _last_d.date() < _exp:
        raise RuntimeError(f"⛔ {ticker} 전일 종가 미확보: 마지막 {_last_d.date()} "
                           f"(필요 {_exp}) — 신호 판단 불가")
    _chk = [d for d in pd.bdate_range(_last_d - timedelta(days=30), _last_d)
            if _is_us_trading_day(d)]
    _have = {pd.Timestamp(d).normalize() for d in df.index}
    _holes = [d.strftime("%m/%d") for d in _chk if d not in _have]
    if _holes:
        raise RuntimeError(f"⛔ 가격 데이터 중간 누락({ticker}): {', '.join(_holes)} "
                           f"— 신호 왜곡 방지를 위해 발송 차단 (yfinance 이상)")
    if _binfo is not None:
        df.attrs["backup_info"] = _binfo
    return df


def calc_tq200_signal(ticker: str, tq_cfg: dict) -> dict:
    """한 종목의 TQ200 일일 신호. tq200_engine.daily_signal() 결과 dict 반환."""
    from tq200_engine import daily_signal
    params = dict(tq_cfg.get("params", {}) or {})
    adjusted = (params.get("price_mode") == _TQ200_PRICE_ADJ)
    df = tq200_fetch_ohlc(ticker, adjusted=adjusted)
    next_day = tq200_next_trading_day(pd.Timestamp(df.index[-1]).date())
    saved_pos = (tq_cfg.get("positions", {}) or {}).get(ticker)
    return daily_signal(df, params, saved_pos if isinstance(saved_pos, dict) else None,
                        ticker, next_day)


# ══════════════════════════════════════════════════════════════
# 듀얼스나이퍼 TQ (200일선 홀딩 + 듀얼스나이퍼 방어) — 매일 발송
# ══════════════════════════════════════════════════════════════
# IBS 매매 — 장 시작 전 기준값
#   · 설정 : users 시트의 ibs_config JSON (accounts · tg_chat_id · tg_token · tg_auto)
#   · 내용 : 저점·고점 POINT · 회당 매수 예산 · 매도 수량 · 주문가 식 · 미리 걸어 둘 기본 주문
#            (최종 LOC 주문가는 마감 직전 고가·저가로 정해지므로 여기서는 기준값만)
#   · 가격 : 무조정 OHLC — TQ200 과 같은 신선도·구멍 검사. 고가·저가가 필요해 종가 백업 보충은 쓰지 않는다
def parse_ibs_config(user: dict) -> dict:
    """users 행에서 ibs_config JSON 파싱. 실패/미설정이면 {}."""
    raw = str(user.get("ibs_config", "")).strip()
    if not raw:
        return {}
    try:
        cfg = json.loads(raw)
        return cfg if isinstance(cfg, dict) else {}
    except Exception:
        return {}


def calc_ibs_order(acct_name: str, acct: dict) -> dict:
    """한 계좌의 장 시작 전 기준값 메시지. 반환 dict: text · pre · ticker · next_day."""
    from ibs_engine import account_model, build_order_text, ibs_of, plan_today
    ticker = str(acct.get("ticker", "SOXL")).strip().upper() or "SOXL"
    df = tq200_fetch_ohlc(ticker, adjusted=False, cols=("Open", "High", "Low", "Close"))
    next_day = tq200_next_trading_day(pd.Timestamp(df.index[-1]).date())
    try:
        if pd.Timestamp(str(acct.get("os_start"))).date() > next_day:
            return dict(skip=f"시작일({acct.get('os_start')}) 전", ticker=ticker, next_day=next_day)
    except Exception:
        pass
    m = account_model(df, acct)
    pre = plan_today(m["state"], m["P"])
    prev_ibs = float(ibs_of(df["High"].values[-1:], df["Low"].values[-1:], df["Close"].values[-1:])[0])
    text = build_order_text(acct_name, ticker, next_day, pre, m["P"], None, state=m["state"], prev_ibs=prev_ibs)
    return dict(text=text, pre=pre, P=m["P"], ticker=ticker, next_day=next_day)


def write_ibs_sheet(gc, gs_url: str, ws_name: str, acct_name: str, label: str, ib: dict = None, error: str = ""):
    """IBS 주문 탭 갱신 (실패해도 발송 흐름은 계속). 반환: 오류 문구 또는 ""."""
    try:
        from ibs_engine import write_order_sheet
        if error or ib is None:
            write_order_sheet(gc, gs_url, ws_name, acct_name, source="12시 자동", error=error or "계산 실패")
            print(f"    📊 [{label}] '{ws_name}' 탭에 ERROR 기록")
        else:
            n = write_order_sheet(gc, gs_url, ws_name, acct_name, ib["ticker"], ib["next_day"], ib["pre"], ib["P"],
                                  None, source="12시 자동")
            print(f"    📊 [{label}] '{ws_name}' 탭 갱신 (기본 주문 {n}건)")
        return ""
    except Exception as e:
        print(f"    ⚠️ [{label}] 주문 탭 갱신 실패 → {e}")
        return str(e)


# ══════════════════════════════════════════════════════════════
#   · 설정 : users 시트의 dstq_config JSON
#       {"accounts": {계좌명: {ticker, os_start, os_capital, params, capital_adj_history, gs_sheet}},
#        "tg_chat_id", "tg_token", "gs_url", "use_tungchigi_gsheet"}  (예전 단일 "account" 형식도 지원)
#   · 계좌를 등록한 사용자만 대상 · 계좌별 발송 + 시트 탭(gs_sheet) L4 기록. 보유·현금은 시작일부터 굴린 모델 기준 (웹앱과 동일).
#   · 가격 : 무조정 OHLC — TQ200 과 같은 신선도·구멍 검사(tq200_fetch_ohlc) 사용
def parse_dstq_config(user: dict) -> dict:
    """users 행에서 dstq_config JSON 파싱. 실패/미설정이면 {}."""
    raw = str(user.get("dstq_config", "")).strip()
    if not raw:
        return {}
    try:
        cfg = json.loads(raw)
        return cfg if isinstance(cfg, dict) else {}
    except (json.JSONDecodeError, TypeError):
        return {}


def calc_dstq_order(acct_name: str, acct: dict, gs_url: str = "", gc=None) -> dict:
    """듀얼스나이퍼 TQ 계좌 하나의 다음 거래일 주문. {ticker, text, rows, signal, mode} 반환.

    야후에 최신 종가가 빠진 날은 백업 종가로 보충해 계산하고, 메시지 맨 위에 그 사실을 알린다.
    """
    from dstq_engine import (account_params, backfill_open_risk, build_order_html, can_tungchigi,
                             compute_account_orders, order_rows)
    ticker = str(acct.get("ticker", "TQQQ")).strip().upper() or "TQQQ"
    start = str(acct.get("os_start", "")).strip()
    if not start or float(acct.get("os_capital", 0) or 0) <= 0:
        raise RuntimeError("시작일·시작 자본 미설정")
    df = tq200_fetch_ohlc(ticker, adjusted=False, backup=True, gs_url=gs_url, gc=gc)
    binfo = df.attrs.get("backup_info") or {}
    next_day = tq200_next_trading_day(pd.Timestamp(df.index[-1]).date())
    od = compute_account_orders(df, acct, next_day=next_day)
    if od.get("error"):
        raise RuntimeError(od["error"])
    rows = order_rows(od)
    text = build_order_html(ticker, od, next_day, account_params(acct), acct_name)
    if binfo.get("patched"):
        vals = ", ".join(f"{pd.Timestamp(d).strftime('%m/%d')} ${c:,.2f}"
                         for d, c in binfo.get("closes", {}).items())
        head = [f"⚠️ <i>야후에 {ticker} 최신 종가가 없어 백업 종가로 계산했습니다 ({vals})</i>"]
        for _d, _sig in backfill_open_risk(od.get("log"), binfo["patched"]):
            head.append(f"⚠️ <b>{pd.Timestamp(_d).strftime('%m/%d')} 시가 체결분은 시가를 종가로 대신 계산</b> "
                        f"(전일 {_sig}) — 보유수량·예수금을 증권사 잔고와 확인하세요")
        text = "\n".join(head) + "\n\n" + text
    return {"ticker": ticker, "rows": rows, "can_tung": can_tungchigi(rows),
            "text": text, "signal": od["signal"], "mode": od["mode"],
            "backup": bool(binfo.get("patched"))}


def main():
    sheet_url = os.environ.get("ADMIN_SHEET_URL", "")
    if not sheet_url:
        print("❌ ADMIN_SHEET_URL 환경변수가 없습니다.")
        return

    # ── 미국 휴장일 체크: NYSE 휴장이면 발송 스킵 ──
    # (Memorial Day, Independence Day, Thanksgiving, Christmas 등)
    # FORCE_RUN=1 환경변수 설정 시 휴장일에도 발송 (테스트용)
    try:
        from dss_engine import _is_us_trading_day
        from datetime import datetime as _dt
        # GitHub Actions runner는 UTC. trigger time 03:00 UTC = KST 12:00.
        # 이 시점 UTC 날짜 = 오늘의 KST 날짜 = 오늘의 US 시장 개장일
        today_date = _dt.utcnow().date()
        if not _is_us_trading_day(today_date) and not os.environ.get("FORCE_RUN", "").strip():
            print(f"🏖️ {today_date} 는 NYSE 휴장일 — 발송 스킵 (FORCE_RUN=1 로 강제 실행 가능)")
            return
    except Exception as _e:
        # 휴장일 체크 실패해도 발송은 진행 (보수적)
        print(f"⚠️ 휴장일 체크 실패 (계속 진행): {_e}")

    print("👥 사용자 목록 로드 중...")
    client = get_gspread_client()

    filter_user = os.environ.get("FILTER_USER", "").strip()
    force_run = os.environ.get("FORCE_RUN", "").strip()
    ds_only = os.environ.get("DS_ONLY", "").strip()   # 1=듀얼스나이퍼만 발송 (재발송용)
    if ds_only:
        print("🎯 DS_ONLY 모드: 듀얼스나이퍼만 발송 (다른 전략 스킵)")

    # ── 중복 발송 방지 ──
    # 외부 cron(정시)과 GitHub 백업 cron(지연)이 같은 날 둘 다 실행될 때
    # 두 번째 실행은 스킵. 단 테스트(FILTER_USER)/강제(FORCE_RUN)는 통과.
    if not filter_user and not force_run:
        if already_sent_today(client, sheet_url):
            print("✅ 오늘 이미 발송 완료 — 중복 실행 스킵 "
                  "(FORCE_RUN=1 로 강제 재발송 가능)")
            return

    users  = get_users(client, sheet_url)
    print(f"✅ {len(users)}명 로드")

    # 특정 유저만 필터링 (테스트 모드)
    if filter_user:
        _before = len(users)
        users = [u for u in users if str(u.get("username", "")).strip() == filter_user]
        print(f"🎯 필터 적용: '{filter_user}' → {len(users)}/{_before}명 선택")
        if not users:
            print(f"❌ username='{filter_user}' 사용자를 찾을 수 없습니다.")
            return

    ok_count = skip_count = fail_count = 0

    for user in users:
        try:
            username = user.get("username", "")
            # 종가평균/표준편차/Sigma 공용 gs_url (사용자 레벨)
            shared_gs_url = str(user.get("gs_url", "")).strip()
            # 이상치 알림 수집 버킷 (유저별)
            user_warnings = []

            # ── 1. 종가평균매매 발송 ──────────────────────────────
            avg_chat_id = str(user.get("tg_chat_id", "")).strip()
            avg_token   = str(user.get("tg_token",   "")).strip()
            avg_settings = parse_ticker_settings(user)

            if not ds_only and avg_chat_id and avg_token and avg_settings:
                print(f"  👤 {username} [종가평균]: {list(avg_settings.keys())} 처리 중...")
                for tk, cfg in avg_settings.items():
                    a_buy      = float(cfg.get("a_buy",      DEFAULT_A_BUY))
                    a_sell     = float(cfg.get("a_sell",     DEFAULT_A_SELL))
                    sell_ratio = float(cfg.get("sell_ratio", DEFAULT_SELL_RATIO))
                    divisions  = int(float(cfg.get("divisions", DEFAULT_DIVISIONS)))
                    n_days     = int(float(cfg.get("n_days",   2)))   # 사용자 N일 평균 설정
                    capital    = float(cfg.get("os_capital", DEFAULT_CAPITAL))
                    os_start   = str(cfg.get("os_start", DEFAULT_OS_START)).strip() or DEFAULT_OS_START
                    _gs_sheet  = str(cfg.get("gs_sheet", tk)).strip() or tk
                    _label     = f"종가평균/{tk}"

                    try:
                        res = calc_today_order(
                            ticker=tk, os_start=os_start,
                            a_buy=a_buy, a_sell=a_sell,
                            sell_ratio=sell_ratio, divisions=divisions,
                            capital=capital, n_days=n_days,
                            mode_cfg=cfg,
                        )
                    except Exception as e:
                        print(f"    ❌ [{tk}] 계산 오류 → {e}")
                        fail_count += 1
                        user_warnings.append(f"[종가평균/{tk}] ❌ 주문표 미발송: {e}")
                        if shared_gs_url:
                            write_gsheet_with_status(client, shared_gs_url, _gs_sheet, None,
                                                      _label, status="ERROR", error_reason=f"계산 오류: {e}")
                        continue

                    if not res:
                        print(f"    ❌ [{tk}] 데이터 부족")
                        fail_count += 1
                        if shared_gs_url:
                            write_gsheet_with_status(client, shared_gs_url, _gs_sheet, None,
                                                      _label, status="ERROR", error_reason="데이터 부족")
                        continue

                    # 자본 조정 이력 반영 (웹 ordersheet와 동일)
                    _apply_capital_adj(res, cfg)

                    # 예상수량(buy_qty) 재계산 — total_asset(=current_asset+adj) 기준
                    # 엔진의 buy_qty는 시뮬 값 → 조정 없으면 낮게 계산됨
                    try:
                        _div_avg = int(divisions) if divisions > 0 else 1
                        _tb_avg = float(res.get("tb", 0))  # 다음 매수 LOC
                        if _tb_avg > 0:
                            _chunk_avg = float(res.get("total_asset", 0)) / _div_avg
                            _avail_avg = max(0.0, min(_chunk_avg, float(res.get("cash", 0))))
                            res["buy_qty"] = int(math.floor(_avail_avg / _tb_avg + 1e-9))
                    except Exception:
                        pass

                    # ══ 원장(매매기록) 기반 주문 계산 — 기록이 진실 ══
                    # 1) 어제 '예정' 행을 어제 실제 종가로 체결/미체결 정산 (수량 불변)
                    # 2) 정산된 원장의 보유/현금 + 전일종가 → 엔진 룰 그대로 오늘 수량 계산
                    # 시뮬 재계산 값이 주문 수량에 끼어들 틈이 없음 (look-ahead 차단)
                    _ledger_on = False
                    _ws_hist = None
                    _hist_existing_dates = set()
                    _today_str_avg = datetime.today().strftime("%Y-%m-%d")
                    if shared_gs_url:
                        try:
                            from avg_close_engine import (
                                AVG_HIST_COLS, settle_avg_pending_rows,
                                calc_avg_record_state, calc_avg_order_from_state,
                                build_avg_pending_row)
                            _sh_rec = _gs_retry(lambda: client.open_by_url(shared_gs_url))
                            try:
                                _ws_hist = _sh_rec.worksheet(f"{tk}_매매기록")
                            except gspread.exceptions.WorksheetNotFound:
                                _ws_hist = _sh_rec.add_worksheet(
                                    title=f"{tk}_매매기록", rows=5000, cols=25)
                                _ws_hist.append_row(AVG_HIST_COLS)
                            _vals_rec = _gs_retry(_ws_hist.get_all_values)
                            if len(_vals_rec) > 1:
                                _hdr_rec = _vals_rec[0]
                                _rows_rec = [dict(zip(_hdr_rec, rw)) for rw in _vals_rec[1:]]
                                _hist_existing_dates = {str(r0.get("날짜", "")).strip()
                                                         for r0 in _rows_rec}
                                # ── 1) 예정 행 정산 (오늘 이전분만) ──
                                _closes_conf = {d: c for d, c in
                                                (res.get("closes") or {}).items()
                                                if d < _today_str_avg}
                                _chg = settle_avg_pending_rows(_rows_rec, _closes_conf)
                                _n_cols = len(_hdr_rec)
                                _col_end = chr(ord('A') + _n_cols - 1)
                                _batch_avg = []
                                for _ci in _chg:
                                    _rw_out = [str(_rows_rec[_ci].get(c, ""))
                                               for c in _hdr_rec]
                                    _batch_avg.append({
                                        "range": f"A{_ci + 2}:{_col_end}{_ci + 2}",
                                        "values": [_rw_out]})
                                    print(f"      🧾 [종가평균/{tk}] "
                                          f"{_rows_rec[_ci].get('날짜')} 예정 정산 → "
                                          f"{_rows_rec[_ci].get('매매')} "
                                          f"{_rows_rec[_ci].get('거래주수')}주")
                                if _batch_avg:   # API 호출 N회 → 1회 (쿼터 절약) + 재시도
                                    _gs_retry(lambda: _ws_hist.batch_update(
                                        _batch_avg, value_input_option="RAW"))
                                # ── 2) 원장 상태 → 오늘 주문 수량 (엔진 룰) ──
                                _prev_rows = sorted(
                                    [r0 for r0 in _rows_rec
                                     if str(r0.get("날짜", "")).strip() < _today_str_avg],
                                    key=lambda r0: str(r0.get("날짜", "")))
                                _state = calc_avg_record_state(_prev_rows)
                                if _state:
                                    # 마지막 기록 이후 입출금(자본 조정)만 현금에 반영
                                    _extra_adj = _sum_adj_between(
                                        cfg, _state["last_date"], _today_str_avg)
                                    _cash_led = _state["cash"] + _extra_adj
                                    _ord_led = calc_avg_order_from_state(
                                        _state["shares"], _cash_led,
                                        float(res.get("p1", 0)),
                                        float(res.get("tb", 0)),
                                        float(res.get("ts", 0)),
                                        divisions, sell_ratio)
                                    if (_state["shares"] != int(res.get("shares", 0))
                                            or _ord_led["buy_qty"] != int(res.get("buy_qty", 0))):
                                        print(f"      📌 [종가평균/{tk}] 원장 기준 적용: "
                                              f"보유 {res.get('shares')}→{_state['shares']}주 · "
                                              f"매수 {res.get('buy_qty')}→{_ord_led['buy_qty']}주 · "
                                              f"매도 {res.get('sell_qty')}→{_ord_led['sell_qty']}주")
                                    res["shares"]   = _state["shares"]
                                    res["cash"]     = round(_cash_led, 2)
                                    res["buy_qty"]  = _ord_led["buy_qty"]
                                    res["sell_qty"] = _ord_led["sell_qty"]
                                    res["total_asset"] = round(_ord_led["prev_asset"], 2)
                                    if _state["avg_cost"] > 0:
                                        res["avg_cost"] = round(_state["avg_cost"], 4)
                                    _ledger_on = True
                            else:
                                # 원장 비어있음 — 이번 발송분부터 원장 시작 (시뮬 상태 시드)
                                _ledger_on = True
                                print(f"      🆕 [종가평균/{tk}] 원장 신규 시작 (시뮬 상태 시드)")
                        except Exception as _led_err:
                            print(f"      ⚠️ [종가평균/{tk}] 원장 처리 실패 "
                                  f"(시뮬 값으로 발송): {_led_err}")
                            _ledger_on = False

                    # 이상치 감지
                    _issues = sanity_check_avg(res, tk)
                    user_warnings.extend([f"[종가평균/{tk}] {m}" for m in _issues])

                    msg = build_avg_message(res, tk)
                    # 원장 사용자인데 원장 처리 실패 → 시뮬 값 발송임을 크게 경고
                    # (실패를 멀쩡한 주문표처럼 보내면 잘못된 수량으로 주문하게 됨)
                    if shared_gs_url and not _ledger_on:
                        msg = ("🚨 *원장 접근 실패 — 아래는 시뮬 참고값입니다!*\n"
                               "*이 수량으로 주문하지 마세요.* 웹 주문표를 열어 "
                               "원장 기준 수량을 확인한 뒤 주문하세요.\n"
                               "━━━━━━━━━━━━━━━\n" + msg)
                    ok, resp = send_telegram(avg_chat_id, avg_token, msg, parse_mode="Markdown")
                    if ok:
                        print(f"    ✅ [종가평균/{tk}] 발송 성공")
                        ok_count += 1
                    else:
                        print(f"    ❌ [종가평균/{tk}] 발송 실패 → {resp}")
                        fail_count += 1

                    # ── 구글시트 주문표 기록 (텔레그램 결과와 독립) ──
                    # 주문 0건이면 NO_ORDER sentinel 자동 작성
                    if shared_gs_url:
                        _rows = build_avg_order_rows(res)
                        if _flag_on(user.get("avg_use_tungchigi")) and _rows:
                            from dss_engine import rows_to_tungchigi_rows
                            _rows = rows_to_tungchigi_rows(_rows)
                            _label = f"{_label}(퉁치기)"
                        _sheet_ok = write_gsheet_with_status(
                            client, shared_gs_url, _gs_sheet, _rows, _label, status="OK")
                        if not _sheet_ok:
                            # 시트에 어제 주문이 남은 채 방치되면 자동매매 봇이
                            # 낡은 주문을 읽는 사고 발생 → 유저에게 즉시 경고
                            user_warnings.append(
                                f"[종가평균/{tk}] 🚨 구글시트 주문표 기록 실패 — 시트에 "
                                f"어제 주문이 남아있을 수 있습니다. 자동매매 봇 사용 시 "
                                f"B11 갱신시각을 확인하세요!")

                    # ── 오늘 주문을 원장에 '예정' 행으로 저장 (체결 전 상태) ──
                    # 내일 자동발송이 오늘 실제 종가로 체결/미체결 정산.
                    # 수량은 오늘 확정된 그대로 불변 (B방식: 오늘 날짜 있으면 skip).
                    if _ws_hist is not None and ok and _ledger_on \
                            and (res.get("buy_qty", 0) > 0 or res.get("sell_qty", 0) > 0) \
                            and _today_str_avg not in _hist_existing_dates:
                        try:
                            _prow = build_avg_pending_row(
                                _today_str_avg,
                                float(res.get("p1", 0)), float(res.get("p2", 0)),
                                float(res.get("tb", 0)), float(res.get("ts", 0)),
                                int(res.get("buy_qty", 0)), int(res.get("sell_qty", 0)),
                                int(res.get("shares", 0)), float(res.get("cash", 0)))
                            _gs_retry(lambda: _ws_hist.append_row(
                                [str(_prow.get(c, "")) for c in AVG_HIST_COLS],
                                value_input_option="RAW"))
                            print(f"      💾 [종가평균/{tk}] 원장 예정 저장 "
                                  f"(매수 {res.get('buy_qty', 0)}주 / 매도 {res.get('sell_qty', 0)}주)")
                        except Exception as _hist_err:
                            print(f"      ⚠️ [종가평균/{tk}] 원장 예정 저장 실패: {_hist_err}")
            else:
                print(f"  ⏭️  {username} [종가평균]: 미설정 → 건너뜀")
                skip_count += 1

            # ── 2. 표준편차매매 발송 ──────────────────────────────
            sd_chat_id  = str(user.get("sd_tg_chat_id", "")).strip()
            sd_token    = str(user.get("sd_tg_token",   "")).strip()
            sd_settings = parse_sd_ticker_settings(user)

            if not ds_only and sd_chat_id and sd_token and sd_settings:
                print(f"  👤 {username} [표준편차]: {list(sd_settings.keys())} 처리 중...")
                for tk, cfg in sd_settings.items():
                    k_buy        = float(cfg.get("k_buy",        SD_DEFAULT_K_BUY))
                    k_sell       = float(cfg.get("k_sell",       SD_DEFAULT_K_SELL))
                    sigma_period = int(float(cfg.get("sigma_period", SD_DEFAULT_SIGMA_PERIOD)))
                    sell_ratio   = float(cfg.get("sell_ratio",   SD_DEFAULT_SELL_RATIO))
                    divisions    = int(float(cfg.get("divisions",    SD_DEFAULT_DIVISIONS)))
                    renewal      = int(float(cfg.get("renewal",      SD_DEFAULT_RENEWAL)))
                    pcr          = float(cfg.get("pcr",          1.0))
                    lcr          = float(cfg.get("lcr",          1.0))
                    capital      = float(cfg.get("os_capital",   SD_DEFAULT_CAPITAL))
                    os_start     = str(cfg.get("os_start", DEFAULT_OS_START)).strip() or DEFAULT_OS_START
                    _gs_sheet    = str(cfg.get("gs_sheet", tk)).strip() or tk
                    _label       = f"표준편차/{tk}"

                    try:
                        # 계좌 키는 '티커@계좌명' 형식 허용 (동일 종목 다중 계좌).
                        # 시세 조회는 심볼만, 원장 시트명(sd_{tk}_매매기록)은 전체 키 사용.
                        _sd_sym = str(tk).split("@")[0].strip()
                        r = calc_sd_today_order(
                            ticker=_sd_sym, os_start=os_start,
                            k_buy=k_buy, k_sell=k_sell,
                            sigma_period=sigma_period,
                            sell_ratio=sell_ratio,
                            divisions=divisions, renewal=renewal,
                            capital=capital, pcr=pcr, lcr=lcr,
                            vreg=_sd_cfg_vreg(cfg),
                        )
                        if r:
                            r["ticker"] = tk   # 메시지 종목 라벨엔 계좌명 포함 전체 키 표시
                    except Exception as e:
                        print(f"    ❌ [표준편차/{tk}] 계산 오류 → {e}")
                        fail_count += 1
                        user_warnings.append(f"[표준편차/{tk}] ❌ 주문표 미발송: {e}")
                        if shared_gs_url:
                            write_gsheet_with_status(client, shared_gs_url, _gs_sheet, None,
                                                      _label, status="ERROR", error_reason=f"계산 오류: {e}")
                        continue

                    if not r:
                        print(f"    ❌ [표준편차/{tk}] 데이터 부족")
                        fail_count += 1
                        if shared_gs_url:
                            write_gsheet_with_status(client, shared_gs_url, _gs_sheet, None,
                                                      _label, status="ERROR", error_reason="데이터 부족")
                        continue

                    # 자본 조정 이력 반영 (웹 ordersheet와 동일)
                    _apply_capital_adj(r, cfg)

                    # est_buy_qty 재계산 (조정 반영된 total_invest/cash 기준)
                    # 엔진의 est_buy_qty는 시뮬 값 → 조정 없으면 낮게 계산됨
                    try:
                        _div_r = int(divisions) if divisions > 0 else 1
                        _daily_inv_r = float(r.get("total_invest", 0)) / _div_r
                        _avail_r = max(0.0, min(_daily_inv_r, float(r.get("cash", 0))))
                        _nbl_r = float(r.get("next_buy_loc", 0))
                        if _nbl_r > 0:
                            r["est_buy_qty"] = int(math.floor(_avail_r / _nbl_r))
                    except Exception:
                        pass

                    # ══ 원장(매매기록) 기반 주문 계산 — 기록이 진실 ══
                    # 1) 예정 행(종가 빈칸)을 실제 종가로 체결/미체결 정산 (수량 불변, 동시체결)
                    # 2) 정산된 원장 상태(티어/총투자금/보유/현금/누적실현) + 엔진 룰 →
                    #    오늘 주문 수량 계산 (시뮬 재계산 값이 끼어들 틈 없음)
                    _sd_ledger_on = False
                    _ws_hist_sd = None
                    _sd_hist_dates = set()
                    _today_str_sd = datetime.today().strftime("%Y-%m-%d")
                    if shared_gs_url:
                        try:
                            from stdev_engine import (
                                SD_HIST_COLS, settle_sd_pending_rows,
                                calc_sd_record_state, calc_sd_order_from_state,
                                build_sd_pending_row, sd_row_is_pending)
                            _sh_sd = _gs_retry(lambda: client.open_by_url(shared_gs_url))
                            try:
                                _ws_hist_sd = _sh_sd.worksheet(f"sd_{tk}_매매기록")
                            except gspread.exceptions.WorksheetNotFound:
                                _ws_hist_sd = _sh_sd.add_worksheet(
                                    title=f"sd_{tk}_매매기록", rows=5000, cols=25)
                                _ws_hist_sd.append_row(SD_HIST_COLS)
                            _vals_sd = _gs_retry(_ws_hist_sd.get_all_values)
                            if len(_vals_sd) > 1:
                                _hdr_sd = _vals_sd[0]
                                _rows_sd = [dict(zip(_hdr_sd, rw)) for rw in _vals_sd[1:]]
                                _sd_hist_dates = {str(r0.get("날짜", "")).strip() for r0 in _rows_sd}
                                # 1) 예정 정산 (오늘 이전분만)
                                _closes_conf_sd = {d: c for d, c in (r.get("closes") or {}).items()
                                                   if d < _today_str_sd}
                                _chg_sd = settle_sd_pending_rows(_rows_sd, _closes_conf_sd)
                                _cend_sd = chr(ord('A') + len(_hdr_sd) - 1)
                                _batch_sd = []
                                for _ci in _chg_sd:
                                    _batch_sd.append({
                                        "range": f"A{_ci + 2}:{_cend_sd}{_ci + 2}",
                                        "values": [[str(_rows_sd[_ci].get(c, "")) for c in _hdr_sd]]})
                                    print(f"      🧾 [표준편차/{tk}] {_rows_sd[_ci].get('날짜')} 정산 → "
                                          f"매수 {_rows_sd[_ci].get('매수량')} / 매도 {_rows_sd[_ci].get('매도량')}")
                                if _batch_sd:   # API 호출 N회 → 1회 (쿼터 절약) + 재시도
                                    _gs_retry(lambda: _ws_hist_sd.batch_update(
                                        _batch_sd, value_input_option="RAW"))
                                # 2) 원장 상태 → 오늘 주문 (엔진 룰)
                                _prev_sd = sorted([r0 for r0 in _rows_sd
                                                   if str(r0.get("날짜", "")).strip() < _today_str_sd],
                                                  key=lambda r0: str(r0.get("날짜", "")))
                                _st_sd = calc_sd_record_state(_prev_sd)
                                if _st_sd:
                                    # 마지막 기록 이후 입출금(자본 조정)만 현금에 반영
                                    _extra_sd = _sum_adj_between(cfg, _st_sd["last_date"], _today_str_sd)
                                    _st_sd["cash"] += _extra_sd
                                    _o_sd = calc_sd_order_from_state(
                                        _st_sd, float(r.get("next_buy_loc", 0)),
                                        float(r.get("next_sell_loc", 0)),
                                        divisions, sell_ratio, renewal, pcr, lcr,
                                        vreg=_sd_cfg_vreg(cfg), regime=r.get("vol_regime"),
                                        last_close=float(r.get("last_close", 0)))
                                    if (_st_sd["holdings"] != int(r.get("holdings", 0))
                                            or _o_sd["buy_qty"] != int(r.get("est_buy_qty", 0))
                                            or _o_sd["sell_qty"] != int(r.get("est_sell_qty", 0))):
                                        print(f"      📌 [표준편차/{tk}] 원장 기준: "
                                              f"보유 {r.get('holdings')}→{_st_sd['holdings']} · "
                                              f"매수 {r.get('est_buy_qty')}→{_o_sd['buy_qty']} · "
                                              f"매도 {r.get('est_sell_qty')}→{_o_sd['sell_qty']}")
                                    r["holdings"]     = _st_sd["holdings"]
                                    r["cash"]         = round(_st_sd["cash"], 2)
                                    r["avg_cost"]     = round(_st_sd["avg_cost"], 4) if _st_sd["avg_cost"] > 0 else r.get("avg_cost", 0)
                                    r["total_invest"] = round(_o_sd["total_invest"], 2)
                                    r["next_tier"]    = _o_sd["next_tier"]
                                    r["est_buy_qty"]  = _o_sd["buy_qty"]
                                    r["est_sell_qty"] = _o_sd["sell_qty"]
                                    r["_ledger_cum"]  = _st_sd["cum_realized"]
                                    # 총자산도 원장 기준 (시뮬 final_asset 아님) — 메시지 표시용
                                    r["total_asset"]  = round(
                                        _st_sd["cash"] + _st_sd["holdings"]
                                        * float(r.get("last_close", 0)), 2)
                                    # 오늘 예정 행이 이미 있으면(웹 로드 선행 등) 그 행이 오늘
                                    # 주문의 진실 — 수량뿐 아니라 LOC 가격·σ도 고정.
                                    # (2026-09-23: 웹 155.17 vs 텔레그램 155.14 — 시각차로 σ가
                                    #  달라져 같은 날 두 가격이 발송된 사고. 정산은 예정 행의
                                    #  LOC로 판정하므로 발송 가격도 반드시 그 값이어야 함)
                                    _tr_sd = next((r0 for r0 in _rows_sd
                                                   if str(r0.get("날짜", "")).strip() == _today_str_sd), None)
                                    if _tr_sd is not None and sd_row_is_pending(_tr_sd):
                                        try:
                                            _lk_b = float(_tr_sd.get("매수LOC", 0) or 0)
                                            _lk_s = float(_tr_sd.get("매도LOC", 0) or 0)
                                            _lk_sig = float(_tr_sd.get("σ(%)", 0) or 0)
                                            r["est_buy_qty"]  = int(float(_tr_sd.get("매수량", 0) or 0))
                                            r["est_sell_qty"] = int(float(_tr_sd.get("매도량", 0) or 0))
                                            if _lk_b > 0:
                                                r["next_buy_loc"] = _lk_b
                                            if _lk_s > 0:
                                                r["next_sell_loc"] = _lk_s
                                            if _lk_sig > 0:
                                                r["sigma_next"] = _lk_sig / 100.0
                                            print(f"      📎 [표준편차/{tk}] 오늘 예정 행 고정: "
                                                  f"매수 {r['est_buy_qty']}@{_lk_b} / 매도 {r['est_sell_qty']}@{_lk_s}")
                                        except Exception:
                                            pass
                                    _sd_ledger_on = True
                            else:
                                _sd_ledger_on = True
                                print(f"      🆕 [표준편차/{tk}] 원장 신규 시작 (시뮬 상태 시드)")
                        except Exception as _led_sd_err:
                            print(f"      ⚠️ [표준편차/{tk}] 원장 처리 실패 (시뮬 값 발송): {_led_sd_err}")
                            _sd_ledger_on = False

                    # 이상치 감지
                    _issues = sanity_check_sd(r, tk)
                    user_warnings.extend([f"[표준편차/{tk}] {m}" for m in _issues])

                    msg = build_sd_message(r)
                    # 원장 사용자인데 원장 처리 실패 → 시뮬 값 발송임을 크게 경고
                    # (실패를 멀쩡한 주문표처럼 보내면 잘못된 수량으로 주문하게 됨)
                    if shared_gs_url and not _sd_ledger_on:
                        msg = ("🚨 <b>원장 접근 실패 — 아래는 시뮬 참고값입니다!</b>\n"
                               "<b>이 수량으로 주문하지 마세요.</b> 웹 주문표를 열어 "
                               "원장 기준 수량을 확인한 뒤 주문하세요.\n"
                               "━━━━━━━━━━━━━━━\n" + msg)
                    ok, resp = send_telegram(sd_chat_id, sd_token, msg, parse_mode="HTML")
                    if ok:
                        print(f"    ✅ [표준편차/{tk}] 발송 성공")
                        ok_count += 1
                    else:
                        print(f"    ❌ [표준편차/{tk}] 발송 실패 → {resp}")
                        fail_count += 1

                    # ── 구글시트 주문표 기록 (텔레그램 결과와 독립) ──
                    # 주문 0건이면 NO_ORDER sentinel 자동 작성
                    if shared_gs_url:
                        _rows = build_sd_order_rows(r)
                        if _flag_on(user.get("sd_use_tungchigi")) and _rows:
                            from dss_engine import rows_to_tungchigi_rows
                            _rows = rows_to_tungchigi_rows(_rows)
                            _label = f"{_label}(퉁치기)"
                        _sheet_ok = write_gsheet_with_status(
                            client, shared_gs_url, _gs_sheet, _rows, _label, status="OK")
                        if not _sheet_ok:
                            # 시트에 어제 주문이 남은 채 방치되면 자동매매 봇이
                            # 낡은 주문을 읽는 사고 발생 → 유저에게 즉시 경고
                            user_warnings.append(
                                f"[표준편차/{tk}] 🚨 구글시트 주문표 기록 실패 — 시트에 "
                                f"어제 주문이 남아있을 수 있습니다. 자동매매 봇 사용 시 "
                                f"B11 갱신시각을 확인하세요!")

                    # ── 오늘 주문을 원장에 '예정' 행으로 저장 (체결 전 상태, 종가 빈칸) ──
                    # 내일 자동발송이 오늘 실제 종가로 체결/미체결 정산. 수량 불변 (B방식).
                    if _ws_hist_sd is not None and ok and _sd_ledger_on \
                            and (r.get("est_buy_qty", 0) > 0 or r.get("est_sell_qty", 0) > 0) \
                            and _today_str_sd not in _sd_hist_dates:
                        try:
                            from stdev_engine import SD_HIST_COLS, build_sd_pending_row
                            _prow_sd = build_sd_pending_row(
                                _today_str_sd, int(r.get("next_tier", 1)),
                                float(r.get("sigma_next", 0)),
                                float(r.get("next_buy_loc", 0)), float(r.get("next_sell_loc", 0)),
                                int(r.get("est_buy_qty", 0)), int(r.get("est_sell_qty", 0)),
                                float(r.get("total_invest", 0)),
                                int(r.get("holdings", 0)), float(r.get("cash", 0)),
                                float(r.get("avg_cost", 0)), float(r.get("_ledger_cum", 0)),
                                float(r.get("last_close", 0)))
                            _gs_retry(lambda: _ws_hist_sd.append_row(
                                [str(_prow_sd.get(c, "")) for c in SD_HIST_COLS],
                                value_input_option="RAW"))
                            print(f"      💾 [표준편차/{tk}] 원장 예정 저장 "
                                  f"(매수 {r.get('est_buy_qty', 0)} / 매도 {r.get('est_sell_qty', 0)})")
                        except Exception as _hist_err_sd:
                            print(f"      ⚠️ [표준편차/{tk}] 원장 예정 저장 실패: {_hist_err_sd}")
            else:
                print(f"  ⏭️  {username} [표준편차]: 미설정 → 건너뜀")
                skip_count += 1

            # ── 3. DSS 동파법 발송 ──────────────────────────────────
            dss_cfg = parse_dss_config(user)
            dss_chat_id = str(dss_cfg.get("tg_chat_id", "")).strip()
            dss_token   = str(dss_cfg.get("tg_token",   "")).strip()
            dss_accounts = dss_cfg.get("accounts", {})
            dss_gs_url  = str(dss_cfg.get("gs_url", "")).strip()
            # 계좌별 워크시트 매핑 (dss_config["gs_sheets"]) · 없으면 레거시 gs_sheet 필드 fallback
            dss_gs_sheets = dss_cfg.get("gs_sheets", {}) or {}
            if not isinstance(dss_gs_sheets, dict):
                dss_gs_sheets = {}
            dss_gs_sheet_legacy = str(dss_cfg.get("gs_sheet", "")).strip()
            # 퉁치기 전송 설정 (개인설정 체크박스 — 자전거래 거부 증권사용)
            dss_use_tung = bool(dss_cfg.get("use_tungchigi_gsheet", False))
            # 검증용 알고리C 시트 (verify_url + 계좌별 verify_sheets)
            dss_verify = parse_dss_verify_sheets(dss_cfg)

            if not ds_only and dss_chat_id and dss_token and dss_accounts:
                print(f"  👤 {username} [DSS]: {list(dss_accounts.keys())} 처리 중...")
                for acct_name, acct_data in dss_accounts.items():
                    # 계좌별 gs_sheets 매핑 우선 → 레거시 acct_data.gs_sheet → 레거시 dss_config.gs_sheet
                    _gs_sheet_dss = (
                        str(dss_gs_sheets.get(acct_name, "")).strip()
                        or str(acct_data.get("gs_sheet", "")).strip()
                        or dss_gs_sheet_legacy
                    )
                    _label = f"DSS/{acct_name}"

                    try:
                        os_result = calc_dss_order(acct_data)
                    except Exception as e:
                        print(f"    ❌ [DSS/{acct_name}] 계산 오류 → {e}")
                        fail_count += 1
                        user_warnings.append(f"[DSS/{acct_name}] ❌ 주문표 미발송: {e}")
                        if dss_gs_url and _gs_sheet_dss:
                            write_gsheet_with_status(client, dss_gs_url, _gs_sheet_dss, None,
                                                      _label, status="ERROR", error_reason=f"계산 오류: {e}")
                        continue

                    if not os_result:
                        print(f"    ❌ [DSS/{acct_name}] 데이터 부족")
                        fail_count += 1
                        if dss_gs_url and _gs_sheet_dss:
                            write_gsheet_with_status(client, dss_gs_url, _gs_sheet_dss, None,
                                                      _label, status="ERROR", error_reason="데이터 부족")
                        continue

                    # 이상치 감지 (DSS는 중점 체크)
                    _issues = sanity_check_dss(os_result, acct_name, acct_data)
                    user_warnings.extend([f"[DSS/{acct_name}] {m}" for m in _issues])

                    # yfinance 데이터 이상 → 백업 보충 알림 (유저당 1회만)
                    _dw = os_result.get("data_warning")
                    if _dw:
                        _dw_msg = f"[DSS] {_dw} (주문표는 백업 데이터 반영)"
                        if _dw_msg not in user_warnings:
                            user_warnings.append(_dw_msg)

                    # 알고리C 원본 시트(BOARD)와 대조 검증 (계좌별 URL)
                    _vinfo = dss_verify.get(acct_name)
                    if _vinfo:
                        _vissues = verify_dss_against_board(
                            client, os_result, _vinfo["url"], _vinfo["sheet"], acct_name)
                        if _vissues:
                            user_warnings.extend(
                                [f"[DSS/{acct_name}📋시트대조] {m}" for m in _vissues])
                            print(f"    ⚠️ [DSS/{acct_name}] 시트 불일치 {len(_vissues)}건")

                    msg = build_dss_message(os_result, acct_name)
                    ok, resp = send_telegram(dss_chat_id, dss_token, msg, parse_mode="HTML")
                    if ok:
                        print(f"    ✅ [DSS/{acct_name}] 발송 성공")
                        ok_count += 1
                    else:
                        print(f"    ❌ [DSS/{acct_name}] 발송 실패 → {resp}")
                        fail_count += 1

                    # ── 구글시트 주문표 기록 (텔레그램 결과와 독립) ──
                    # 주문 0건(전 슬롯 보유 + 매도목표 없음)이면 NO_ORDER sentinel 자동 작성
                    # 개인설정 '퉁치기 전송' 체크 시 상계 주문으로 전송 (자전거래 회피)
                    if dss_gs_url and _gs_sheet_dss:
                        if dss_use_tung:
                            from dss_engine import build_order_rows_tungchigi
                            _rows = build_order_rows_tungchigi(os_result)
                            _label_gs = f"{_label}(퉁치기)"
                        else:
                            _rows = build_dss_order_rows(os_result)
                            _label_gs = _label
                        write_gsheet_with_status(client, dss_gs_url, _gs_sheet_dss, _rows,
                                                  _label_gs, status="OK")
            else:
                print(f"  ⏭️  {username} [DSS]: 미설정 → 건너뜀")
                skip_count += 1

            # ── 4. Sigma매매법 발송 ──────────────────────────────────
            sg_chat_id  = str(user.get("sigma_tg_chat_id", "")).strip()
            sg_token    = str(user.get("sigma_tg_token",   "")).strip()
            sg_settings = parse_sigma_ticker_settings(user)

            if not ds_only and sg_chat_id and sg_token and sg_settings:
                print(f"  👤 {username} [Sigma]: {list(sg_settings.keys())} 처리 중...")
                for tk, cfg in sg_settings.items():
                    sigma_period = int(float(cfg.get("sigma_period", SIGMA_DEFAULT_PERIOD)))
                    capital      = float(cfg.get("os_capital",   SIGMA_DEFAULT_CAPITAL))
                    divisions    = int(float(cfg.get("divisions",    SIGMA_DEFAULT_DIVISIONS)))
                    _gs_sheet_sg = str(cfg.get("gs_sheet", f"sigma_{tk}")).strip() or f"sigma_{tk}"
                    _label       = f"Sigma/{tk}"

                    try:
                        od = calc_sigma_order(tk, sigma_period)
                    except Exception as e:
                        print(f"    ❌ [Sigma/{tk}] 계산 오류 → {e}")
                        fail_count += 1
                        user_warnings.append(f"[Sigma/{tk}] ❌ 주문표 미발송: {e}")
                        if shared_gs_url:
                            write_gsheet_with_status(client, shared_gs_url, _gs_sheet_sg, None,
                                                      _label, status="ERROR", error_reason=f"계산 오류: {e}")
                        continue

                    if not od:
                        print(f"    ❌ [Sigma/{tk}] 데이터 부족")
                        fail_count += 1
                        if shared_gs_url:
                            write_gsheet_with_status(client, shared_gs_url, _gs_sheet_sg, None,
                                                      _label, status="ERROR", error_reason="데이터 부족")
                        continue

                    # 자본 조정 이력 반영 (웹 ordersheet와 동일)
                    _apply_capital_adj(od, cfg)

                    # 이상치 감지
                    _issues = sanity_check_sigma(od)
                    user_warnings.extend([f"[Sigma/{tk}] {m}" for m in _issues])

                    msg = build_sigma_message(od, capital, divisions)
                    ok, resp = send_telegram(sg_chat_id, sg_token, msg, parse_mode="HTML")
                    if ok:
                        print(f"    ✅ [Sigma/{tk}] 발송 성공")
                        ok_count += 1
                    else:
                        print(f"    ❌ [Sigma/{tk}] 발송 실패 → {resp}")
                        fail_count += 1

                    # ── 구글시트 주문표 기록 (텔레그램 결과와 독립) ──
                    # Sigma는 1σ/2σ/3σ 참고 포함 항상 3행 → NO_ORDER 거의 없음
                    if shared_gs_url:
                        amount_per_trade = capital / max(divisions, 1)
                        qty1 = math.floor(amount_per_trade / od["buy_loc_1"]) if od["buy_loc_1"] > 0 else 0
                        _rows = build_sigma_order_rows(od, qty1)
                        write_gsheet_with_status(client, shared_gs_url, _gs_sheet_sg, _rows,
                                                  _label, status="OK")
            else:
                print(f"  ⏭️  {username} [Sigma]: 미설정 → 건너뜀")
                skip_count += 1

            # ── 5. IUO 매매법 발송 ──────────────────────────────────
            iuo_cfg = parse_iuo_config(user)
            iuo_chat_id  = str(iuo_cfg.get("tg_chat_id", "")).strip()
            iuo_token    = str(iuo_cfg.get("tg_token",   "")).strip()
            iuo_accounts = iuo_cfg.get("accounts", {})
            iuo_gs_url   = str(iuo_cfg.get("gs_url", "")).strip()

            if not ds_only and iuo_chat_id and iuo_token and iuo_accounts:
                print(f"  👤 {username} [IUO]: {list(iuo_accounts.keys())} 처리 중...")
                for acct_name, acct_data in iuo_accounts.items():
                    # IUO 시트명: iuo_config["gs_sheet_{ticker}"] 플랫 키 우선 → acct 내 → 기본
                    _iuo_tk_hint = str(acct_data.get("ticker", "")).strip()
                    _gs_sheet_iuo = str(
                        iuo_cfg.get(f"gs_sheet_{_iuo_tk_hint}", "")
                        or acct_data.get("gs_sheet", "")
                        or f"iuo_{acct_name}"
                    ).strip()
                    _label = f"IUO/{acct_name}"

                    try:
                        iuo_result = calc_iuo_order(acct_data)
                    except Exception as e:
                        print(f"    ❌ [IUO/{acct_name}] 계산 오류 → {e}")
                        fail_count += 1
                        user_warnings.append(f"[IUO/{acct_name}] ❌ 주문표 미발송: {e}")
                        if iuo_gs_url and _gs_sheet_iuo:
                            write_gsheet_with_status(client, iuo_gs_url, _gs_sheet_iuo, None,
                                                      _label, status="ERROR", error_reason=f"계산 오류: {e}")
                        continue

                    if not iuo_result:
                        print(f"    ❌ [IUO/{acct_name}] 데이터 부족")
                        fail_count += 1
                        if iuo_gs_url and _gs_sheet_iuo:
                            write_gsheet_with_status(client, iuo_gs_url, _gs_sheet_iuo, None,
                                                      _label, status="ERROR", error_reason="데이터 부족")
                        continue

                    # 자본 조정 이력 반영 (웹 ordersheet와 동일)
                    _apply_capital_adj(iuo_result, acct_data)

                    # 이상치 감지
                    _issues = sanity_check_iuo(iuo_result, acct_name, acct_data)
                    user_warnings.extend([f"[IUO/{acct_name}] {m}" for m in _issues])

                    msg = build_iuo_message(iuo_result, acct_name)
                    ok, resp = send_telegram(iuo_chat_id, iuo_token, msg, parse_mode="HTML")
                    if ok:
                        print(f"    ✅ [IUO/{acct_name}] 발송 성공")
                        ok_count += 1
                    else:
                        print(f"    ❌ [IUO/{acct_name}] 발송 실패 → {resp}")
                        fail_count += 1

                    # ── 구글시트 주문표 기록 (텔레그램 결과와 독립) ──
                    # iuo_result가 확정되면 ticker 기반 시트명 재계산 (acct_data보다 우선)
                    _iuo_tk = iuo_result.get("ticker", _iuo_tk_hint)
                    _gs_sheet_iuo_final = str(
                        iuo_cfg.get(f"gs_sheet_{_iuo_tk}", "")
                        or _gs_sheet_iuo
                    ).strip()
                    # 주문 0건이면 NO_ORDER sentinel 자동 작성
                    if iuo_gs_url and _gs_sheet_iuo_final:
                        _rows = build_iuo_order_rows(iuo_result)
                        write_gsheet_with_status(client, iuo_gs_url, _gs_sheet_iuo_final, _rows,
                                                  _label, status="OK")
            else:
                print(f"  ⏭️  {username} [IUO]: 미설정 → 건너뜀")
                skip_count += 1

            # ── 6. 듀얼스나이퍼 발송 ─────────────────────────────────
            ds_cfg = parse_ds_config(user)
            ds_chat_id = str(ds_cfg.get("tg_chat_id", "")).strip()
            ds_token   = str(ds_cfg.get("tg_token",   "")).strip()
            ds_accounts = ds_cfg.get("accounts", {}) or {}
            ds_gs_url  = str(ds_cfg.get("gs_url", "")).strip()

            if ds_chat_id and ds_token and ds_accounts:
                print(f"  👤 {username} [DualSniper]: {list(ds_accounts.keys())} 처리 중...")
                for acct_name, acct_data in ds_accounts.items():
                    _gs_sheet_ds = str(acct_data.get("gs_sheet", "") or acct_name).strip()
                    _label = f"DualSniper/{acct_name}"
                    try:
                        r_ds = calc_ds_order(client, acct_data)
                    except Exception as e:
                        print(f"    ❌ [DualSniper/{acct_name}] 계산 오류 → {e}")
                        fail_count += 1
                        user_warnings.append(f"[DualSniper/{acct_name}] ❌ 주문표 미발송: {e}")
                        if ds_gs_url and _gs_sheet_ds:
                            write_gsheet_with_status(client, ds_gs_url, _gs_sheet_ds, None,
                                                      _label, status="ERROR", error_reason=f"계산 오류: {e}")
                        continue
                    if not r_ds:
                        print(f"    ❌ [DualSniper/{acct_name}] 데이터 부족")
                        fail_count += 1
                        if ds_gs_url and _gs_sheet_ds:
                            write_gsheet_with_status(client, ds_gs_url, _gs_sheet_ds, None,
                                                      _label, status="ERROR", error_reason="데이터 부족")
                        continue

                    # 자본 조정 이력 반영 (웹 ordersheet와 동일)
                    _apply_capital_adj(r_ds, acct_data)

                    msg = build_ds_message(r_ds, acct_name)
                    ok, resp = send_telegram(ds_chat_id, ds_token, msg, parse_mode="HTML")
                    if ok:
                        print(f"    ✅ [DualSniper/{acct_name}] 발송 성공")
                        ok_count += 1
                    else:
                        print(f"    ❌ [DualSniper/{acct_name}] 발송 실패 → {resp}")
                        fail_count += 1

                    if ds_gs_url and _gs_sheet_ds:
                        _rows = build_ds_order_rows(r_ds)
                        if _flag_on(ds_cfg.get("use_tungchigi_gsheet")) and _rows:
                            from dss_engine import rows_to_tungchigi_rows
                            _rows = rows_to_tungchigi_rows(_rows)
                            _label = f"{_label}(퉁치기)"
                        write_gsheet_with_status(client, ds_gs_url, _gs_sheet_ds, _rows,
                                                  _label, status="OK")
            else:
                print(f"  ⏭️  {username} [DualSniper]: 미설정 → 건너뜀")
                skip_count += 1

            # ── 6.5 카마릴라 오버레이 발송 (출처 전략 유휴현금 기반) ──
            cam_accounts = parse_cam_config(user).get("accounts", {}) or {}
            if cam_accounts:
                print(f"  👤 {username} [카마릴라]: {list(cam_accounts.keys())} 처리 중...")
                for c_name, c_acct in cam_accounts.items():
                    c_src = c_acct.get("source_strategy", "")
                    c_sacct = c_acct.get("source_account", "")
                    if not c_src:   # 레거시 source="dss:NAME"
                        _old = str(c_acct.get("source", ""))
                        if _old.startswith("dss:"):
                            c_src, c_sacct = "DSS", _old[4:]
                    _label = f"카마릴라/{c_name}"

                    # 텔레그램: 계좌 전용 → 출처 전략
                    c_tok = str(c_acct.get("tg_token", "")).strip()
                    c_chat = str(c_acct.get("tg_chat_id", "")).strip()
                    if not (c_tok and c_chat):
                        c_tok, c_chat = _cam_src_telegram(user, c_src)
                    if not (c_tok and c_chat):
                        print(f"    ⏭️  [{_label}] 텔레그램 미설정 → 스킵")
                        skip_count += 1
                        continue

                    try:
                        if c_src == "직접 입력":
                            _src = {"cash": float(c_acct.get("cash", 0)),
                                    "capital": float(c_acct.get("capital", 0)),
                                    "div": int(c_acct.get("div", 7))}
                        else:
                            _src = _cam_source_state(user, client, c_src, c_sacct)
                        if not _src:
                            raise RuntimeError(f"출처 {c_src}/{c_sacct} 상태 산출 실패")
                        _ov = calc_cam_overlay(
                            (c_acct.get("ov_ticker", "SOXL") or "SOXL").upper(),
                            float(c_acct.get("coef", 0.70)), int(c_acct.get("vol_period", 20)),
                            float(c_acct.get("vol_target", 0.70)), int(c_acct.get("reserve_tiers", 1)), _src,
                            vol_mode=c_acct.get("vol_mode", "vol"),
                            vol3_period=int(c_acct.get("vol3_period", 4)),
                            vol3_target=float(c_acct.get("vol3_target", 0.030)))
                        if not _ov:
                            raise RuntimeError("오버레이 계산 실패(데이터 부족)")
                    except Exception as e:
                        print(f"    ❌ [{_label}] 계산 오류 → {e}")
                        fail_count += 1
                        user_warnings.append(f"[{_label}] ❌ 오버레이 미발송: {e}")
                        continue

                    msg = build_cam_message(c_name, (c_acct.get("ov_ticker", "SOXL") or "SOXL").upper(),
                                            _ov, c_src, c_sacct)
                    ok, resp = send_telegram(c_chat, c_tok, msg, parse_mode="HTML")
                    if ok:
                        print(f"    ✅ [{_label}] 발송 성공")
                        ok_count += 1
                    else:
                        print(f"    ❌ [{_label}] 발송 실패 → {resp}")
                        fail_count += 1

            # ── 6.8 만능 스위치 발송 ────────────────────────────────
            ms_chat_id = str(user.get("ms_tg_chat_id", "")).strip()
            ms_token   = str(user.get("ms_tg_token",   "")).strip()
            ms_settings = parse_manse_config(user)

            if not ds_only and ms_chat_id and ms_token and ms_settings:
                print(f"  👤 {username} [만능스위치]: {list(ms_settings.keys())} 처리 중...")
                # 여러 계좌를 한 증권계좌에서 굴리는 경우 → 주문을 합쳐 한 탭에 기록
                _ms_merge = str(user.get("ms_merge_tungchigi", "")).strip().lower() \
                    in ("true", "1", "y", "yes", "on")
                _ms_merge_sheet = str(user.get("ms_merge_sheet", "")).strip() or "manse_통합"
                _merge_items = []   # (계좌, 종목, 계좌탭, rows, 라벨) — 합산 모드에서 모아둠
                for acct_name, tk_cfg in ms_settings.items():
                    tk = tk_cfg.get("ticker", acct_name)
                    _gs_sheet_ms = str(tk_cfg.get("gs_sheet", tk)).strip() or tk
                    _label = (f"만능스위치/{acct_name}"
                              if acct_name != tk else f"만능스위치/{tk}")

                    try:
                        ms_plan, ms_p = calc_manse_order(
                            tk, tk_cfg, gs_url=shared_gs_url, gc=client)
                    except Exception as e:
                        print(f"    ❌ [{_label}] 계산 오류 → {e}")
                        fail_count += 1
                        user_warnings.append(f"[{_label}] ❌ 주문표 미발송: {e}")
                        if shared_gs_url:
                            write_gsheet_with_status(client, shared_gs_url, _gs_sheet_ms,
                                                      None, _label, status="ERROR",
                                                      error_reason=f"계산 오류: {e}")
                        continue

                    if not ms_plan:
                        print(f"    ⏭️  [{_label}] 저장된 파라미터 없음 → 건너뜀")
                        skip_count += 1
                        continue

                    # 이상치 감지
                    _issues = sanity_check_manse(ms_plan, tk, ms_p)
                    user_warnings.extend([f"[{_label}] {m}" for m in _issues])

                    msg = build_manse_message(ms_plan, ms_p, tk,
                                              acct_name if acct_name != tk else "")
                    ok, resp = send_telegram(ms_chat_id, ms_token, msg,
                                             parse_mode="HTML")
                    if ok:
                        print(f"    ✅ [{_label}] 발송 성공")
                        ok_count += 1
                    else:
                        print(f"    ❌ [{_label}] 발송 실패 → {resp}")
                        fail_count += 1

                    # ── 종가 영구 백업: 오늘 받은 종가를 시트에 누적 ──
                    # (클라우드/Actions 는 pricedb 파일이 휘발 → 시트가 저장소)
                    if shared_gs_url and ms_plan.get("_prices"):
                        try:
                            _rec = record_manse_prices(
                                shared_gs_url, ms_plan["_prices"], gc=client)
                            _added = {k: v for k, v in _rec.items() if v}
                            if _added:
                                print(f"    💾 [{_label}] 종가 시트 백업: {_added}")
                        except Exception as _re:
                            print(f"    ⚠️ [{_label}] 종가 시트 백업 실패: {_re}")

                    # ── 구글시트 주문표 기록 (텔레그램 결과와 독립) ──
                    if shared_gs_url:
                        _rows = build_manse_order_rows(ms_plan)
                        if _ms_merge:
                            # 합산 모드 — 계좌별 탭에 쓰지 않고 모아뒀다가 종목별로 한 번에
                            # (같은 주문을 두 번 넣는 것을 막기 위해)
                            _merge_items.append((acct_name, str(tk).upper(), _gs_sheet_ms,
                                                 _rows or [], _label))
                            print(f"    🔗 [{_label}] 합산 대기 ({len(_rows or [])}건)")
                        else:
                            _tg = str(user.get("ms_use_tungchigi", "")).strip().lower()
                            if _rows and _tg in ("true", "1", "y", "yes", "on"):
                                try:
                                    from dss_engine import rows_to_tungchigi_rows
                                    _rows = rows_to_tungchigi_rows(_rows)
                                except Exception as _te:
                                    print(f"    ⚠️ [{_label}] 퉁치기 변환 실패 (원 주문 사용): {_te}")
                            write_gsheet_with_status(client, shared_gs_url, _gs_sheet_ms,
                                                     _rows, _label, status="OK")

                # ── 계좌 합산 퉁치기 전송 (계좌 루프 종료 후, 종목별로) ──
                #   퉁치기는 같은 종목끼리만 상계된다 (SOXL 과 TQQQ 는 합칠 수 없고
                #   서로 자전거래도 아니다). 그래서
                #     · 같은 종목 계좌 2개 이상 → 합쳐서 통합 탭 (종목이 여럿이면 _티커 접미사)
                #     · 종목에 계좌 1개뿐     → 그 계좌 탭에 따로 기록 (합산 모드 아닐 때와 동일)
                if _ms_merge and shared_gs_url and _merge_items:
                    from collections import OrderedDict
                    _groups = OrderedDict()
                    for _it in _merge_items:
                        _groups.setdefault(_it[1], []).append(_it)
                    _multi = [t for t, g in _groups.items() if len(g) > 1]
                    _tg_on = (str(user.get("ms_use_tungchigi", "")).strip().lower()
                              in ("true", "1", "y", "yes", "on"))
                    for _gtk, _items in _groups.items():
                        if len(_items) == 1:
                            _an1, _, _sheet1, _rows1, _lab1 = _items[0]
                            if _rows1 and _tg_on:
                                try:
                                    from dss_engine import rows_to_tungchigi_rows
                                    _rows1 = rows_to_tungchigi_rows(_rows1)
                                except Exception as _te:
                                    print(f"    ⚠️ [{_lab1}] 퉁치기 변환 실패 (원 주문 사용): {_te}")
                            print(f"    ↪️  [{_lab1}] {_gtk} 계좌가 하나뿐 → 계좌 탭 '{_sheet1}' 에 기록")
                            write_gsheet_with_status(client, shared_gs_url, _sheet1,
                                                     _rows1, _lab1, status="OK")
                            continue
                        _msheet = (_ms_merge_sheet if len(_multi) == 1
                                   else f"{_ms_merge_sheet}_{_gtk}")
                        _mlabel = f"만능스위치/통합({_msheet})"
                        _mraw = [r for _it in _items for r in _it[3]]
                        if _mraw:
                            try:
                                from dss_engine import rows_to_tungchigi_rows
                                _mrows = rows_to_tungchigi_rows(_mraw)
                            except Exception as _te:
                                print(f"    ⚠️ [{_mlabel}] 퉁치기 변환 실패 (원 주문 사용): {_te}")
                                _mrows = _mraw
                            write_gsheet_with_status(client, shared_gs_url, _msheet,
                                                     _mrows, _mlabel, status="OK")
                            print(f"    ✅ [{_mlabel}] {_gtk} {len(_items)}계좌 합산 "
                                  f"{len(_mraw)}건 → 퉁치기 {len(_mrows)}건 기록")
                        else:
                            write_gsheet_with_status(client, shared_gs_url, _msheet,
                                                     [], _mlabel, status="OK")
                            print(f"    ⏭️  [{_mlabel}] 합산할 주문 없음")
            else:
                print(f"  ⏭️  {username} [만능스위치]: 미설정 → 건너뜀")
                skip_count += 1

            # ── 6.9 TQ200 발송 (매일 — 신호일은 주문표, 그 외는 현황) ──
            tq_cfg = parse_tq200_config(user)
            tq_chat_id = str(tq_cfg.get("tg_chat_id", "")).strip()
            tq_token   = str(tq_cfg.get("tg_token",   "")).strip()

            if not ds_only and tq_chat_id and tq_token:
                _tq_pos = tq_cfg.get("positions", {})
                _tq_tickers = [str(t).strip().upper()
                               for t in (_tq_pos if isinstance(_tq_pos, dict) else {})
                               if str(t).strip()] or ["TQQQ"]
                print(f"  👤 {username} [TQ200]: {_tq_tickers} 처리 중...")
                for tk in _tq_tickers:
                    _label = f"TQ200/{tk}"
                    try:
                        _tq = calc_tq200_signal(tk, tq_cfg)
                    except Exception as e:
                        print(f"    ❌ [{_label}] 계산 오류 → {e}")
                        fail_count += 1
                        user_warnings.append(f"[{_label}] ❌ 신호 확인 실패: {e}")
                        continue
                    if not _tq.get("send"):
                        print(f"    ⏭️  [{_label}] {_tq.get('reason', '발송 불가')} → 발송 안 함")
                        user_warnings.append(
                            f"[{_label}] ⚠️ 오늘 메시지를 만들지 못했습니다: "
                            f"{_tq.get('reason', '원인 불명')}")
                        continue
                    ok, resp = send_telegram(tq_chat_id, tq_token, _tq["text"],
                                             parse_mode="HTML")
                    if ok:
                        print(f"    ✅ [{_label}] "
                              + (f"{_tq['action']} 신호 주문표" if _tq.get("action")
                                 else f"일일 현황({_tq.get('status')})")
                              + " 발송 성공")
                        ok_count += 1
                    else:
                        print(f"    ❌ [{_label}] 발송 실패 → {resp}")
                        fail_count += 1
            else:
                print(f"  ⏭️  {username} [TQ200]: 미설정 → 건너뜀")
                skip_count += 1

            # ── 6.95 듀얼스나이퍼 TQ 발송 (매일 · 계좌별 — 주문표 또는 현황) ──
            dq_cfg = parse_dstq_config(user)
            dq_chat_id = str(dq_cfg.get("tg_chat_id", "")).strip()
            dq_token   = str(dq_cfg.get("tg_token",   "")).strip()
            dq_gs_url  = str(dq_cfg.get("gs_url", "")).strip()
            try:
                from dstq_engine import normalize_accounts as _dq_norm
                dq_accounts = _dq_norm(dq_cfg)
            except Exception:
                dq_accounts = {}

            if not ds_only and dq_chat_id and dq_token and dq_accounts:
                print(f"  👤 {username} [듀얼스나이퍼TQ]: {list(dq_accounts.keys())} 처리 중...")
                for _dq_name, _dq_acct in dq_accounts.items():
                    _label = f"DSTQ/{_dq_name}"
                    # 주문 시트(L4)는 탭 이름을 저장한 계좌만 기록 (예전 단일 계좌 형식은 탭 정보 없음)
                    _dq_sheet = str(_dq_acct.get("gs_sheet", "")).strip()
                    try:
                        _dq = calc_dstq_order(_dq_name, _dq_acct, gs_url=dq_gs_url, gc=client)
                    except Exception as e:
                        print(f"    ❌ [{_label}] 계산 오류 → {e}")
                        fail_count += 1
                        user_warnings.append(f"[{_label}] ❌ 주문표 미발송: {e}")
                        if dq_gs_url and _dq_sheet:
                            write_gsheet_with_status(client, dq_gs_url, _dq_sheet, None, _label,
                                                     status="ERROR", error_reason=f"계산 오류: {e}")
                        continue
                    ok, resp = send_telegram(dq_chat_id, dq_token, _dq["text"], parse_mode="HTML")
                    if ok:
                        print(f"    ✅ [{_label}] {_dq['mode']} · 주문 {len(_dq['rows'])}건"
                              + (f" · {_dq['signal']} 신호" if _dq["signal"] else "") + " 발송 성공")
                        ok_count += 1
                    else:
                        print(f"    ❌ [{_label}] 발송 실패 → {resp}")
                        fail_count += 1
                    if dq_gs_url and _dq_sheet:
                        _rows = _dq["rows"]
                        if _flag_on(dq_cfg.get("use_tungchigi_gsheet")) and _dq["can_tung"]:
                            from dss_engine import rows_to_tungchigi_rows
                            _rows = rows_to_tungchigi_rows(_rows)
                            _label = f"{_label}(퉁치기)"
                        write_gsheet_with_status(client, dq_gs_url, _dq_sheet, _rows, _label,
                                                 status="OK")
            else:
                print(f"  ⏭️  {username} [듀얼스나이퍼TQ]: 미설정 → 건너뜀")
                skip_count += 1

            # ── 6.97 IBS 매매 발송 (매일 · 계좌별 — 장 시작 전 기준값) ──
            ib_cfg = parse_ibs_config(user)
            ib_chat_id = str(ib_cfg.get("tg_chat_id", "")).strip()
            ib_token   = str(ib_cfg.get("tg_token",   "")).strip()
            ib_accounts = ib_cfg.get("accounts", {})
            ib_accounts = ib_accounts if isinstance(ib_accounts, dict) else {}
            ib_auto = ib_cfg.get("tg_auto", True) not in (False, 0, "0", "false", "False", "")
            ib_gs_url = str(ib_cfg.get("gs_url", "")).strip()
            ib_sheets = ib_cfg.get("gs_sheets", {})
            ib_sheets = ib_sheets if isinstance(ib_sheets, dict) else {}

            _ib_tg = bool(ib_chat_id and ib_token and ib_auto)                    # 텔레그램 기준값 발송
            _ib_gs = bool(ib_gs_url and any(str(v).strip() for v in ib_sheets.values()))   # 주문 탭 갱신
            if not ds_only and ib_accounts and (_ib_tg or _ib_gs):
                print(f"  👤 {username} [IBS]: {list(ib_accounts.keys())} 처리 중...")
                for _ib_name, _ib_acct in ib_accounts.items():
                    _label = f"IBS/{_ib_name}"
                    _ib_sheet = str(ib_sheets.get(_ib_name, "")).strip()
                    try:
                        _ib = calc_ibs_order(_ib_name, _ib_acct if isinstance(_ib_acct, dict) else {})
                    except Exception as e:
                        print(f"    ❌ [{_label}] 계산 오류 → {e}")
                        fail_count += 1
                        user_warnings.append(f"[{_label}] ❌ 기준값 미발송: {e}")
                        if ib_gs_url and _ib_sheet:
                            write_ibs_sheet(client, ib_gs_url, _ib_sheet, _ib_name, _label, error=f"계산 오류: {e}")
                        continue
                    if _ib.get("skip"):
                        print(f"    ⏭️  [{_label}] {_ib['skip']} → 발송 안 함")
                        continue
                    if _ib_tg:
                        ok, resp = send_telegram(ib_chat_id, ib_token, _ib["text"], parse_mode="HTML")
                        if ok:
                            print(f"    ✅ [{_label}] {_ib['ticker']} 기준값 발송 성공")
                            ok_count += 1
                        else:
                            print(f"    ❌ [{_label}] 발송 실패 → {resp}")
                            fail_count += 1
                    if ib_gs_url and _ib_sheet:
                        _gs_err = write_ibs_sheet(client, ib_gs_url, _ib_sheet, _ib_name, _label, _ib)
                        if _gs_err:
                            user_warnings.append(f"[{_label}] ⚠️ 주문 탭('{_ib_sheet}') 갱신 실패: {_gs_err}")
            else:
                print(f"  ⏭️  {username} [IBS]: 미설정 → 건너뜀")
                skip_count += 1

            # ── 7. 이상치 알림 (유저 본인에게 발송) ─────────────────
            if user_warnings:
                # 텔레그램 채널: 등록된 전략 중 하나 선택
                # 우선순위: 종가평균 → 표준편차 → DSS → Sigma → IUO → 듀얼 → 만능 → TQ200
                _candidates = [
                    (avg_chat_id, avg_token),
                    (sd_chat_id, sd_token),
                    (dss_chat_id, dss_token),
                    (sg_chat_id, sg_token),
                    (iuo_chat_id, iuo_token),
                    (ds_chat_id, ds_token),
                    (ms_chat_id, ms_token),
                    (tq_chat_id, tq_token),
                    (dq_chat_id, dq_token),
                    (ib_chat_id, ib_token),
                ]
                _alert_chat_id = ""
                _alert_token = ""
                for _cid, _tok in _candidates:
                    if _cid and _tok:
                        _alert_chat_id = _cid
                        _alert_token = _tok
                        break
                if _alert_chat_id and _alert_token:
                    _alert_msg = build_admin_alert(username, user_warnings)
                    ok, resp = send_telegram(_alert_chat_id, _alert_token,
                                             _alert_msg, parse_mode="HTML")
                    if ok:
                        print(f"  🚨 {username} 이상치 {len(user_warnings)}건 알림 발송 성공")
                    else:
                        print(f"  ❌ {username} 이상치 알림 발송 실패 → {resp}")
                else:
                    print(f"  ⚠️ {username} 이상치 {len(user_warnings)}건이나 텔레그램 채널 없음:")
                    for w in user_warnings:
                        print(f"     - {w}")

        except Exception as _user_err:
            # 한 사용자 처리 중 예외가 나도 나머지 사용자 발송은 계속한다.
            # (이전: 루프 전체가 죽어 뒤 순번 사용자 전원이 미발송되는 사고)
            import traceback
            fail_count += 1
            print(f"  💥 사용자 '{user.get('username', '?')}' 처리 중 예외 — "
                  f"다음 사용자로 계속: {_user_err}")
            traceback.print_exc()
            continue
    print(f"\n🏁 완료: 성공 {ok_count}건 / 건너뜀 {skip_count}명 / 실패 {fail_count}건")

    # 발송 완료 기록 (중복 실행 방지용). 테스트/강제 모드는 기록 안 함.
    if not filter_user and not force_run and ok_count > 0:
        mark_sent_today(client, sheet_url)
        print("📝 오늘 발송 완료 기록됨 (_send_log)")

if __name__ == "__main__":
    main()
