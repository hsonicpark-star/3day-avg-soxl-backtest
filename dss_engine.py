"""
DSS 동파법(동적파도타기법) 백테스트 엔진
- QQQ 주간 RSI 기반 모드 전환 (AG/SF)
- SOXL LOC 매수/매도
- 시드분할, 손절, 투자금갱신(복리)
"""

import math
from dataclasses import dataclass, field
from typing import Optional
import pandas as pd
import numpy as np
import yfinance as yf


# ──────────────────────────────────────────────
# 0. 데이터 로드
# ──────────────────────────────────────────────

def load_price_data(ticker: str, start: str = "2009-01-01",
                    end: str = "2026-12-31",
                    gspread_client=None) -> pd.DataFrame:
    """yfinance에서 미조정(unadjusted) 종가 로드.
    - 미국장이 종료되지 않은 당일 intraday 데이터는 제외
    - Close NaN 행 제거 (yfinance 오류 방어)
    - SOXL: 확정 거래일 종가 누락 시 백업 구글시트(DB)로 보충
      → 보충/실패 경고는 df.attrs['data_warning'] 에 저장
    """
    df = yf.download(ticker, start=start, end=end, auto_adjust=False)
    if isinstance(df.columns, pd.MultiIndex):
        df.columns = df.columns.get_level_values(0)
    df.index = pd.to_datetime(df.index)
    # Close가 NaN인 행 제거 — yfinance가 장 마감 직후 마지막 행을
    # NaN으로 반환하는 경우가 있어, 엔진에 들어가면 prev_close가 NaN으로
    # 전파되어 math.floor(NaN) ValueError 발생 (2026-06-08 Cloud 크래시)
    if 'Close' in df.columns:
        df = df[df['Close'].notna()]
    # US 장 마감(16:30 ET) 이전이면 당일 intraday 데이터 제거
    try:
        now_est = pd.Timestamp.now(tz="America/New_York")
        market_close_buffer = now_est.replace(hour=16, minute=30,
                                              second=0, microsecond=0)
        if now_est < market_close_buffer:
            us_today = pd.Timestamp(now_est.date())
            df = df[df.index.normalize() < us_today]
    except Exception:
        pass
    # SOXL: yfinance 누락 시 백업 시트로 보충 (지연 import — 순환 방지)
    data_warning = None
    data_stale = False  # True = 최신 전일 종가 미확보 → 주문표 생성 금지
    if ticker.upper() == "SOXL":
        try:
            from backup_close import check_and_patch_soxl
            df, data_warning, _resolved = check_and_patch_soxl(df, gc=gspread_client)
            data_stale = not _resolved
        except Exception:
            pass
    df.attrs['data_warning'] = data_warning
    df.attrs['data_stale'] = data_stale
    return df


# ──────────────────────────────────────────────
# 주문 시트 rows 생성 (공통 — 웹앱 + 자동 발송 스크립트 모두 사용)
# ──────────────────────────────────────────────

def build_order_rows(os_result: dict, today=None) -> list:
    """DSS 주문표를 L/M/N/O 4열 포맷 rows로 변환.

    컬럼 순서: [구분(매수/매도), 거래방법(LOC/MOC), 가격($, 숫자), 수량(주, 정수)]
    MOC 매도(손절일 도래)는 가격 공란.

    Args:
        os_result: `_build_os_result_from_backtest()` 반환값 또는 유사 dict.
                   required keys: open_positions, n_pos, cur_divisions,
                                  next_buy_order, buy_qty_est
        today: 기준일(Timestamp). None이면 오늘 날짜 사용.

    Returns:
        list of 4-element rows, 시트 L4:O{N}에 기록될 포맷.
    """
    from datetime import datetime as _dt
    if today is None:
        today_ts = pd.Timestamp(_dt.today().date())
    else:
        today_ts = pd.Timestamp(today)

    rows = []
    # 매도 주문 (보유 포지션별)
    for pos in os_result.get("open_positions", []) or []:
        if pos.get("sell_target") is None:
            continue
        _stop = pos.get("stop_date")
        _is_moc = False
        if _stop is not None:
            try:
                _stop_ts = pd.Timestamp(_stop)
                _is_moc = (_stop_ts <= today_ts)
            except Exception:
                _is_moc = False
        if _is_moc:
            rows.append(["매도", "MOC", "", int(pos.get("qty", 0))])
        else:
            rows.append(["매도", "LOC", round(float(pos["sell_target"]), 2),
                         int(pos.get("qty", 0))])

    # 매수 주문 (빈 슬롯 있을 때만)
    if os_result.get("n_pos", 0) < os_result.get("cur_divisions", 0):
        rows.append(["매수", "LOC",
                     round(float(os_result.get("next_buy_order", 0)), 2),
                     int(os_result.get("buy_qty_est", 0))])
    return rows


# ──────────────────────────────────────────────
# 퉁치기 주문 변환 (자전거래 회피 — 질풍님 시트 로직 이식)
# ──────────────────────────────────────────────

def build_tungchigi_orders(orders: list) -> list:
    """LOC 매수/매도 주문을 가격 레벨별로 상계(netting)한 주문으로 변환.

    배경: 일부 증권사는 LOC매도가 < LOC매수가(교차) 주문을 자전거래로
    거부한다. 퉁치기는 어떤 종가에서도 원래 주문 조합과 '순 체결량'이
    완전히 동일하면서 매수/매도 가격이 교차하지 않는 주문 세트로 변환.

    Args:
        orders: [[구분, 방법, 가격, 수량], ...]
            구분: '매수' | '매도',  방법: 'LOC' | 'MOC'
            MOC 매도는 가격 무관 (내부적으로 0.01로 치환해 최우선 상계)

    Returns:
        [{'구분','방법','가격','수량'}, ...] — 가격 내림차순.
        MOC 매도는 {'방법':'MOC','가격':0.01}로 표시됨 (시장가 종가 매도).
        주문 없으면 빈 리스트.
    """
    valid = [o for o in orders
             if o and len(o) >= 4 and float(o[3] or 0) > 0
             and (str(o[1]).upper() == 'MOC' or float(o[2] or 0) > 0)]
    if not valid:
        return []

    n_rows = max(100, len(valid) * 4)
    g = np.zeros(n_rows)          # 매수 가격
    h = np.zeros(n_rows)          # 매수 수량
    i_p = np.zeros(n_rows)        # 매도 가격
    j = np.zeros(n_rows)          # 매도 수량
    k = np.array([False] * n_rows)  # MOC 플래그

    for idx, o in enumerate(valid):
        side, method, price, qty = str(o[0]), str(o[1]).upper(), float(o[2] or 0), float(o[3])
        if side == '매수':
            g[idx], h[idx] = round(price, 2), qty
        else:
            i_p[idx], j[idx] = round(price, 2), qty
            if method == 'MOC':
                k[idx] = True

    # 유니크 가격 병합 (MOC 매도는 0.01로 치환 — 어떤 가격보다 우선 상계)
    u_g = np.unique(g[g > 0])
    adj_sell = np.where(k, 0.01, i_p)
    u_i = np.unique(adj_sell[adj_sell > 0])
    m_prices = sorted(np.concatenate([u_g, u_i]), reverse=True)

    m_col = np.full(n_rows, np.nan)
    for idx, val in enumerate(m_prices):
        m_col[idx] = val

    # N(매수합) / O(매도합, 음수)
    n_col, o_col = np.zeros(n_rows), np.zeros(n_rows)
    for idx in range(n_rows):
        if pd.isna(m_col[idx]):
            continue
        count_m = list(m_col[:idx + 1]).count(m_col[idx])
        if count_m > 1:
            n_col[idx] = 0
        else:
            n_col[idx] = h[g == m_col[idx]].sum()
        if n_col[idx] > 0:
            o_col[idx] = 0
        elif m_col[idx] == 0.01:
            o_col[idx] = -j[k].sum()
        else:
            o_col[idx] = -j[(~k) & (i_p == m_col[idx])].sum()

    # P(매수 누적-지연) / Q(매도 역누적) / R(상계 합산)
    p_col = np.zeros(n_rows)
    p_col[1:] = np.cumsum(n_col)[:-1]
    q_col = np.zeros(n_rows)
    q_col[:n_rows - 1] = np.cumsum(o_col[:n_rows - 1][::-1])[::-1]
    r_col = p_col + q_col

    # S: 폭포수 상계 → 구간별 순수량
    s_col = np.zeros(n_rows)
    for idx in range(n_rows):
        curr = r_col[idx]
        prev = r_col[idx - 1] if idx > 0 else 0
        nxt = r_col[idx + 1] if idx < n_rows - 1 else 0
        if curr == 0:
            s_col[idx] = 0
        elif curr < 0:
            s_col[idx] = (curr - nxt) if nxt < 0 else curr
        else:
            s_col[idx] = curr if prev < 0 else (curr - prev)

    # Y/Z: 가격 조정 (교차 방지용 ±0.01)
    y_raw, z_raw = [], []
    for idx in range(n_rows - 1):
        mv = m_col[idx]
        if pd.isna(mv):
            continue
        y_raw.append(mv - 0.01 if o_col[idx] < 0 else mv)
        z_raw.append(mv + 0.01 if n_col[idx] > 0 else mv)
    y_sorted = sorted(y_raw, reverse=True)
    z_sorted = sorted(z_raw, reverse=True)
    y_final = np.full(n_rows, np.nan)
    z_final = np.full(n_rows, np.nan)
    for idx, val in enumerate(z_sorted):
        z_final[idx] = val
    for idx, val in enumerate(y_sorted):
        if idx + 1 < n_rows:
            y_final[idx + 1] = val

    # 최종 집계
    results = []
    for idx in range(n_rows):
        s = s_col[idx]
        if s == 0:
            continue
        side = "매수" if s > 0 else "매도"
        price = y_final[idx] if s > 0 else z_final[idx]
        if pd.isna(price) or price <= 0:
            continue
        method = "MOC" if (price == 0.01 and side == "매도") else "LOC"
        results.append({'구분': side, '방법': method,
                        '가격': round(float(price), 2), '수량': int(round(abs(s)))})

    if not results:
        return []
    df_res = pd.DataFrame(results)
    df_res = (df_res.groupby(['구분', '방법', '가격'])['수량'].sum()
              .reset_index().sort_values('가격', ascending=False))
    return df_res.to_dict('records')


def has_price_cross(orders: list) -> bool:
    """주문 리스트에 LOC매도가 < LOC매수가 교차(자전거래 위험)가 있는지.
    orders: [[구분, 방법, 가격, 수량], ...] (build_order_rows 출력 형식)
    NOTE: LOC끼리만 비교 — MOC 포함 케이스는 orders_differ()로 판단할 것."""
    sell_locs = [float(o[2]) for o in orders
                 if o[0] == "매도" and str(o[1]).upper() == "LOC" and o[2]]
    buy_locs = [float(o[2]) for o in orders
                if o[0] == "매수" and str(o[1]).upper() == "LOC" and o[2]]
    return bool(sell_locs and buy_locs and min(sell_locs) < max(buy_locs))


def orders_differ(raw_orders: list, tung_orders: list) -> bool:
    """원 주문과 퉁치기 결과가 실질적으로 다른지 비교.

    '퉁치기 안내가 필요한가'의 판단 기준. LOC 교차 여부만으로 판단하면
    MOC매도+LOC매수 같은 예외 조합을 놓치므로, 정규화한 주문 집합을
    직접 비교한다 (같으면 상계 발생 없음 → 안내 불필요).

    Args:
        raw_orders: [[구분, 방법, 가격, 수량], ...] (build_order_rows 형식)
        tung_orders: [{'구분','방법','가격','수량'}, ...] (build_tungchigi_orders 형식)
    """
    def _normalize(items):
        agg = {}
        for o in items:
            if isinstance(o, dict):
                side, method, price, qty = o["구분"], o["방법"], o["가격"], o["수량"]
            else:
                side, method, price, qty = o[0], o[1], o[2], o[3]
            method = str(method).upper()
            # MOC는 가격 무관(빈 문자열/0.01 혼재) → 0.01로 통일
            price = 0.01 if method == "MOC" else round(float(price or 0), 2)
            qty = int(round(float(qty or 0)))
            if qty <= 0:
                continue
            key = (str(side), method, price)
            agg[key] = agg.get(key, 0) + qty
        return sorted(agg.items())
    return _normalize(raw_orders) != _normalize(tung_orders)


def build_order_rows_tungchigi(os_result: dict, today=None) -> list:
    """퉁치기 상계 주문을 GSheet L/M/N/O 포맷 rows로 반환.

    build_order_rows와 동일한 4열 포맷:
      [구분(매수/매도), 거래방법(LOC/MOC), 가격(숫자, MOC는 공란), 수량(정수)]
    자전거래 거부 증권사용 — 어떤 종가에도 순 체결은 원 주문과 동일."""
    raw = build_order_rows(os_result, today=today)
    return rows_to_tungchigi_rows(raw)


def rows_to_tungchigi_rows(rows: list) -> list:
    """4열 주문 rows → 퉁치기 적용 4열 rows. 전 전략(종가평균/표준편차/DS 등) 공용.

    입력/출력 포맷 동일: [[구분, 거래방법, 가격(MOC는 공란), 수량], ...]
    상계가 발생하지 않는 조합이면 결과가 원 주문과 사실상 동일하다."""
    tung = build_tungchigi_orders(rows)
    out = []
    for t in tung:
        is_moc = (t["방법"] == "MOC")
        out.append([t["구분"], "MOC" if is_moc else "LOC",
                    "" if is_moc else round(float(t["가격"]), 2),
                    int(t["수량"])])
    return out


def tungchigi_message_lines(rows: list) -> list:
    """주문 rows에 대한 텔레그램용 퉁치기 안내 문구 리스트. 전 전략 공용.

    원 주문과 퉁치기 결과가 실질적으로 다를 때만 문구를 반환하고,
    같으면(상계 없음) 빈 리스트를 반환한다 → 그대로 lines.extend() 가능."""
    try:
        tung = build_tungchigi_orders(rows)
    except Exception:
        return []
    if not tung or not orders_differ(rows, tung):
        return []
    lines = ["", "── 🔄 퉁치기 주문 (자전거래 거부 증권사용) ──"]
    for t in tung:
        if t["방법"] == "MOC":
            lines.append(f" 🔴 MOC매도: 시장가 × {t['수량']}주")
        elif t["구분"] == "매도":
            lines.append(f" 📈 LOC매도: ${t['가격']:,.2f} × {t['수량']}주")
        else:
            lines.append(f" 📉 LOC매수: ${t['가격']:,.2f} × {t['수량']}주")
    lines.append(" ※ 순 체결 결과는 위 주문과 동일 (자전거래 회피)")
    return lines


# ──────────────────────────────────────────────
# 1. 주간 RSI 계산 (KB증권 단순평균 방식, 14주)
# ──────────────────────────────────────────────

def get_weekly_closes(daily_data: pd.DataFrame) -> pd.DataFrame:
    """일봉 → 주봉 종가 변환. 금요일(또는 해당 주 마지막 거래일) 종가 사용."""
    df = daily_data.copy()
    df.index = pd.to_datetime(df.index)
    # 주 단위 리샘플링: 금요일 기준, 마지막 종가
    weekly = df['Close'].resample('W-FRI').last().dropna()
    return weekly


def calc_weekly_rsi(weekly_closes: pd.Series, date: pd.Timestamp) -> Optional[float]:
    """
    KB증권 단순평균 방식 14주 RSI 계산.
    date: 해당 주의 마지막 거래일(금요일)
    weekly_closes: 주봉 종가 시리즈 (index=금요일 날짜)

    수식:
      Change[i] = Close[i] - Close[i+1]  (최근→과거)
      AvgUp = sum(Change > 0) / 14
      AvgDn = -sum(Change < 0) / 14
      RS = AvgUp / AvgDn
      RSI = RS / (1+RS) * 100
    """
    # date 이전의 주봉 종가 15개 필요 (14개 변화량)
    available = weekly_closes[weekly_closes.index <= date]
    if len(available) < 15:
        return None

    # 최근 15개 종가 (내림차순 = 최근→과거)
    closes_15 = available.iloc[-15:].values[::-1]  # [newest, ..., oldest]

    # 14개 변화량 계산
    changes = closes_15[:-1] - closes_15[1:]  # close[i] - close[i+1]

    ups = changes[changes > 0]
    downs = changes[changes < 0]

    avg_up = ups.sum() / 14 if len(ups) > 0 else 0
    avg_dn = -downs.sum() / 14 if len(downs) > 0 else 0

    if avg_dn == 0:
        return 100.0 if avg_up > 0 else 50.0

    rs = avg_up / avg_dn
    rsi = rs / (1 + rs) * 100
    return round(rsi, 8)


def build_weekly_rsi_series(qqq_daily: pd.DataFrame) -> pd.DataFrame:
    """QQQ 일봉 데이터로 주간 RSI 시리즈 생성."""
    weekly_closes = get_weekly_closes(qqq_daily)
    records = []
    for i in range(len(weekly_closes)):
        date = weekly_closes.index[i]
        rsi = calc_weekly_rsi(weekly_closes, date)
        if rsi is not None:
            records.append({'week_end': date, 'close': weekly_closes.iloc[i], 'rsi': rsi})
    return pd.DataFrame(records)


# ──────────────────────────────────────────────
# 2. 모드 전환 로직
# ──────────────────────────────────────────────

def determine_mode(rr: float, r: float, prev_mode: str) -> str:
    """
    모드 전환 규칙.
    rr: 2주 전 RSI
    r:  1주 전 RSI
    prev_mode: 직전 모드 ("AG" or "SF")
    """
    if rr <= 35 and rr < r:
        return "AG"   # RSI ≤35에서 상승
    elif rr >= 40 and rr < 50 and rr > r:
        return "SF"   # RSI 40~50에서 하락
    elif rr <= 50 and r > 50:
        return "AG"   # 50 상향돌파
    elif rr >= 50 and r < 50:
        return "SF"   # 50 하향돌파
    elif rr >= 50 and rr < 60 and rr < r:
        return "AG"   # RSI 50~60에서 상승
    elif rr > 65 and rr > r:
        return "SF"   # RSI >65에서 하락
    else:
        return prev_mode  # 유지


def build_mode_series(weekly_rsi_df: pd.DataFrame, initial_mode: str = "AG") -> pd.DataFrame:
    """주간 RSI 시리즈에서 모드 전환 시리즈 생성."""
    df = weekly_rsi_df.copy()
    modes = []
    for i in range(len(df)):
        if i < 2:
            modes.append(initial_mode)
        else:
            rr = df.iloc[i - 2]['rsi']  # 2주 전
            r = df.iloc[i - 1]['rsi']   # 1주 전
            prev = modes[i - 1]
            modes.append(determine_mode(rr, r, prev))
    df['mode'] = modes
    return df


# ──────────────────────────────────────────────
# 3. 거래일/영업일 유틸리티
# ──────────────────────────────────────────────

def get_trading_days(daily_data: pd.DataFrame) -> pd.DatetimeIndex:
    """일봉 데이터에서 실제 거래일 추출."""
    return pd.to_datetime(daily_data.index)


def _nth_weekday_of_month(year: int, month: int, weekday: int, n: int):
    """year/month의 n번째 weekday(0=월요일)를 반환."""
    from datetime import date as _d, timedelta as _td
    first = _d(year, month, 1)
    offset = (weekday - first.weekday()) % 7
    return first + _td(days=offset + 7 * (n - 1))


def _last_weekday_of_month(year: int, month: int, weekday: int):
    """year/month의 마지막 weekday를 반환."""
    from datetime import date as _d, timedelta as _td
    if month == 12:
        last = _d(year + 1, 1, 1) - _td(days=1)
    else:
        last = _d(year, month + 1, 1) - _td(days=1)
    offset = (last.weekday() - weekday) % 7
    return last - _td(days=offset)


def _easter_date(year: int):
    """Anonymous Gregorian algorithm으로 부활절 일자 반환."""
    from datetime import date as _d
    a = year % 19
    b, c = divmod(year, 100)
    d, e = divmod(b, 4)
    f = (b + 8) // 25
    g = (b - f + 1) // 3
    h = (19 * a + b - d - g + 15) % 30
    i, k = divmod(c, 4)
    l = (32 + 2 * e + 2 * i - h - k) % 7
    m = (a + 11 * h + 22 * l) // 451
    month, day = divmod(h + l - 7 * m + 114, 31)
    return _d(year, month, day + 1)


def _us_market_holidays_year(year: int):
    """해당 연도의 NYSE 휴장일 집합 반환."""
    from datetime import date as _d, timedelta as _td
    hs = set()
    hs.add(_d(year, 1, 1))                              # New Year's Day
    hs.add(_nth_weekday_of_month(year, 1, 0, 3))        # MLK Day (1월 셋째 월)
    hs.add(_nth_weekday_of_month(year, 2, 0, 3))        # Presidents' Day (2월 셋째 월)
    hs.add(_easter_date(year) - _td(days=2))            # Good Friday
    hs.add(_last_weekday_of_month(year, 5, 0))          # Memorial Day (5월 마지막 월)
    hs.add(_d(year, 6, 19))                              # Juneteenth
    hs.add(_d(year, 7, 4))                               # Independence Day
    hs.add(_nth_weekday_of_month(year, 9, 0, 1))        # Labor Day (9월 첫째 월)
    hs.add(_nth_weekday_of_month(year, 11, 3, 4))       # Thanksgiving (11월 넷째 목)
    hs.add(_d(year, 12, 25))                             # Christmas
    # 주말과 겹치는 휴일의 observed 처리
    observed = set()
    for h in hs:
        if h.weekday() == 5:    # 토요일 → 금요일
            observed.add(h - _td(days=1))
        elif h.weekday() == 6:  # 일요일 → 월요일
            observed.add(h + _td(days=1))
    return hs | observed


def _is_us_trading_day(d) -> bool:
    """주말/NYSE 휴장일이 아닌 거래일이면 True."""
    d = d.date() if hasattr(d, 'date') else d
    if d.weekday() >= 5:  # 주말
        return False
    return d not in _us_market_holidays_year(d.year)


def next_us_trading_days(start_date, n_days: int) -> pd.DatetimeIndex:
    """start_date 다음 영업일부터 n개의 NYSE 거래일 반환.
    Memorial Day, Good Friday 등 NYSE 휴장일 자동 제외.

    Args:
        start_date: 기준일 (이 날짜 다음부터 카운트 시작)
        n_days: 반환할 거래일 개수
    """
    result = []
    current = pd.Timestamp(start_date) + pd.Timedelta(days=1)
    safety = 0
    while len(result) < n_days and safety < n_days * 3 + 30:
        if _is_us_trading_day(current):
            result.append(current)
        current += pd.Timedelta(days=1)
        safety += 1
    return pd.DatetimeIndex(result)


def workday_offset(start_date: pd.Timestamp, n_days: int,
                   trading_days: pd.DatetimeIndex) -> pd.Timestamp:
    """start_date로부터 n_days 거래일 이후의 날짜 반환.
    데이터 범위를 넘어서면 NYSE 휴장일을 제외한 거래일 계산으로 보정.
    (Memorial Day, Good Friday 등 휴장일을 정확히 처리)"""
    future = trading_days[trading_days > start_date]
    if len(future) >= n_days:
        return future[n_days - 1]
    # 데이터 부족 시: 마지막 known 거래일부터 NYSE 거래일 기준 day-by-day 진행
    covered = len(future)
    remaining = n_days - covered
    last_known = future[-1] if covered > 0 else start_date

    current = pd.Timestamp(last_known) + pd.Timedelta(days=1)
    count = 0
    while count < remaining:
        if _is_us_trading_day(current):
            count += 1
            if count == remaining:
                return current
        current += pd.Timedelta(days=1)
        # 안전장치: 무한루프 방지 (1년 이상 가면 중단)
        if (current - pd.Timestamp(last_known)).days > 400:
            break
    return current


# ──────────────────────────────────────────────
# 4. 매매 시뮬레이션 엔진
# ──────────────────────────────────────────────

@dataclass
class Position:
    buy_date: pd.Timestamp
    buy_price: float
    qty: int
    buy_order_price: float
    sell_target: float
    stop_date: pd.Timestamp
    mode: str
    buy_amount: float = 0.0
    buy_fee: float = 0.0


@dataclass
class DSSParams:
    # 안전모드
    sf_divisions: int = 7
    sf_max_hold: int = 30
    sf_buy_pct: float = 0.03      # 3%
    sf_sell_pct: float = 0.002    # 0.2%
    # 공세모드
    ag_divisions: int = 7
    ag_max_hold: int = 7
    ag_buy_pct: float = 0.05     # 5%
    ag_sell_pct: float = 0.025   # 2.5%
    # 공통
    initial_capital: float = 10000.0
    fee_rate: float = 0.0004     # 0.04%
    sec_fee_rate: float = 0.0000278  # SEC fee (매도 시에만)
    renewal_period: int = 10     # 투자금갱신주기
    pcr: float = 0.80            # 이익복리율
    lcr: float = 0.30            # 손실복리율
    # 티어별 매수 비중 (티어 k = 장 시작(주문 시점) 보유 수 + 1 — 주문표는 장 전에
    # 나가므로 당일 매도 체결과 무관하게 이 티어 수량으로 매수). 비어 있으면 균등.
    # 길이가 분할수와 다르면 균등으로 처리. 0 = 보초병(1주 매수).
    tier_weights: tuple = ()
    # "norm": 비중 합 = 투자금 100% (상대 비중)
    # "raw":  티어 시드 = 투자금/분할수 × 비중 (만능스위치 seed_w 방식,
    #         합이 분할수를 넘으면 투자금 이상 매수 — 예수금 한도 내)
    tier_weight_mode: str = "norm"
    # 모드별 비중 (지정 시 tier_weights보다 우선). 매수 시점 모드 기준.
    sf_tier_weights: tuple = ()
    ag_tier_weights: tuple = ()
    # 추세 필터 (실험): 장 시작 전 정보(전일 종가 vs 전일 이동평균)로 하락 추세를
    # 판정해 신규 티어 매수를 줄이거나 멈춤. 매도·손절은 그대로. trend_ma=0이면 꺼짐.
    trend_ma: int = 0             # 이동평균 기간 (거래일)
    trend_src: str = "soxl"       # "soxl" | "qqq" (qqq는 trend_prices 인자로 종가 전달)
    trend_mult: float = 0.0       # 하락 추세 시 매수 수량 배율 (0 = 매수 중단)
    trend_rsi: bool = False       # True면 '주간 RSI 하락(R < RR)'도 함께 만족할 때만 발동
    # 변동성 레짐 (공격형V, 2026-11): 월말 SOXX 20일 변동성이 직전 월말보다 오르고
    # 3년(756거래일) 백분위 ≥ vol_risk_pct 이면 다음 달 = '위험'.
    # 위험 달에는 분할수 risk_divisions (1회시드 = 투자금÷분할수, 예수금 한도) +
    # 그 달 신규 매수의 최대보유기간 단축(0 = 모드 기본값 유지).
    # 위험 달이 끝나면 원래 분할수로 복귀 → 보유 수가 분할수 미만이 될 때까지 매수 대기.
    vol_regime: bool = False
    vol_risk_pct: float = 0.70
    risk_divisions: int = 12
    risk_ag_hold: int = 5
    risk_sf_hold: int = 0
    # V 적용 시작일 (YYYY-MM-DD, 빈 값 = 처음부터). 공격형 → 공격형V 처럼 기존 계좌를
    # 전환할 때, 시작일 이전은 기존 규칙 그대로 재현 → 보유 내역이 실계좌와 일치.
    vol_regime_from: str = ""
    # 골짜기 증액 (2026-12): 최근 dip_n 거래일 각각의 종가가 그 dip_n 거래일 전 종가보다
    # 모두 낮으면(전일 종가까지로 판정) 그날 신규 매수 수량 × dip_mult. 티어는 1칸 그대로,
    # 예수금 한도는 그대로 적용. dip_n = 0 이면 꺼짐. dip_from = 적용 시작일 (빈 값 = 처음부터).
    dip_n: int = 0
    dip_mult: float = 1.5
    dip_from: str = ""


def tier_seed(capital: float, divisions: int, tier: int, weights,
              mode: str = "norm") -> float:
    """티어(1-based)의 1회시드. weights가 없거나 분할수와 길이가 다르면 균등."""
    if not weights or len(weights) != divisions:
        return capital / divisions
    if mode == "raw":
        return capital / divisions * float(weights[tier - 1])
    total = float(sum(weights))
    if total <= 0:
        return capital / divisions
    return capital * float(weights[tier - 1]) / total


def parse_tier_weights(s) -> tuple:
    """'0,4,1.25,...' 문자열/리스트 → float 튜플. 빈 값·오류는 () (= 균등)."""
    if s is None:
        return ()
    if isinstance(s, (list, tuple)):
        items = s
    else:
        items = [x for x in str(s).replace(" ", "").split(",") if x != ""]
    try:
        w = tuple(float(x) for x in items)
    except (TypeError, ValueError):
        return ()
    return w if w and all(x >= 0 for x in w) and sum(w) > 0 else ()


def mode_tier_weights(params, mode: str) -> tuple:
    """해당 모드의 티어 비중 (모드별 지정 > 공통 > 균등)."""
    w = params.ag_tier_weights if mode == "AG" else params.sf_tier_weights
    return tuple(w or params.tier_weights or ())


def cash_capped_qty(qty: int, cash: float, buy_order: float, fee_rate: float) -> int:
    """예수금 상한: 주문 시점 예수금으로 살 수 있는 수량을 넘지 않게 (수수료 포함).

    알고리C 시트 규칙(1회시드 = MIN(투자금/분할수, 전일 예수금))과 같은 취지.
    증권사가 주문가 × 수량 + 수수료를 예수금에서 잡으므로 수수료까지 포함한다."""
    if buy_order <= 0:
        return 0
    cap = int(max(0.0, cash) / (buy_order * (1 + fee_rate)))
    return min(qty, cap)


# ──────────────────────────────────────────────
# 변동성 레짐 (공격형V) — 웹·텔레그램·백테스트 공용 (SSOT)
# ──────────────────────────────────────────────
REGIME_TICKER = "SOXX"
REGIME_START = "2006-12-01"
_REGIME_PX = {"s": None}
_REGIME_MONTHS = {}


def load_regime_prices():
    """SOXX 미조정 종가 (확정 종가만, 모듈 캐시)."""
    s = _REGIME_PX["s"]
    if s is not None and len(s):
        return s
    df = load_price_data(REGIME_TICKER, REGIME_START, "2100-01-01")
    s = df["Close"].astype(float).dropna()
    s.index = pd.to_datetime(s.index)
    if len(s):
        _REGIME_PX["s"] = s
    return s


def vol_regime_table(soxx: pd.Series, risk_pct: float = 0.70, safe_pct: float = 0.50,
                     vol_win: int = 20, pct_win: int = 756) -> pd.DataFrame:
    """월말 판정 내역 DataFrame [판정일, 변동성, 백분위, 방향, 적용월, 레짐].
    변동성 = 20일 일간수익률 표준편차 × √252, 백분위 = 최근 756거래일 중 자기보다 낮은 비율,
    방향 = 직전 월말 변동성 대비 상승/하락. 판정은 다음 달에 적용 (장 전 확정 정보만)."""
    key = ("T", len(soxx), soxx.index[-1] if len(soxx) else None,
           float(soxx.iloc[-1]) if len(soxx) else None, risk_pct, safe_pct, vol_win, pct_win)
    hit = _REGIME_MONTHS.get(key)
    if hit is not None:
        return hit
    vol = (soxx.pct_change().rolling(vol_win).std() * np.sqrt(252)).dropna()
    v = vol.values
    pct = pd.Series([np.mean(v[max(0, i - pct_win + 1): i + 1] < v[i]) for i in range(len(v))],
                    index=vol.index)
    ends = vol.groupby(vol.index.to_period("M")).tail(1)
    # 마지막 달이 아직 진행 중이면(마지막 데이터가 그 달 마지막 거래일이 아님) 판정 보류
    if len(ends):
        _last = ends.index[-1]
        try:
            _nxt = next_us_trading_days(_last, 1)
            if len(_nxt) and _nxt[0].to_period("M") == _last.to_period("M"):
                ends = ends.iloc[:-1]
        except Exception:
            pass
    rows, prev = [], None
    for d, val in ends.items():
        if prev is not None:
            up, pc = val > prev, float(pct[d])
            r = "위험" if (up and pc >= risk_pct) else ("안정" if ((not up) and pc < safe_pct) else "승부")
            rows.append({"판정일": d, "변동성": float(val), "백분위": pc,
                         "방향": "상승" if up else "하락", "적용월": d.to_period("M") + 1, "레짐": r})
        prev = val
    out = pd.DataFrame(rows, columns=["판정일", "변동성", "백분위", "방향", "적용월", "레짐"])
    if len(_REGIME_MONTHS) > 32:
        _REGIME_MONTHS.clear()
    _REGIME_MONTHS[key] = out
    return out


def vol_regime_months(soxx: pd.Series, risk_pct: float = 0.70, safe_pct: float = 0.50,
                      vol_win: int = 20, pct_win: int = 756) -> dict:
    """{적용 월 Period: '위험'|'안정'|'승부'} — vol_regime_table 의 월 맵."""
    key = ("M", len(soxx), soxx.index[-1] if len(soxx) else None,
           float(soxx.iloc[-1]) if len(soxx) else None, risk_pct, safe_pct, vol_win, pct_win)
    hit = _REGIME_MONTHS.get(key)
    if hit is not None:
        return hit
    t = vol_regime_table(soxx, risk_pct, safe_pct, vol_win, pct_win)
    out = dict(zip(t["적용월"], t["레짐"]))
    _REGIME_MONTHS[key] = out
    return out


def _regime_months_for(params, regime_prices, need_period):
    """레짐 월 맵. 캐시 데이터가 need_period 판정 전(직전 월말 종가 없음)이면 한 번 새로 받는다."""
    px = regime_prices if regime_prices is not None else load_regime_prices()
    months = vol_regime_months(px, params.vol_risk_pct)
    if regime_prices is None and need_period is not None and need_period not in months:
        _REGIME_PX["s"] = None
        months = vol_regime_months(load_regime_prices(), params.vol_risk_pct)
    return months


def regime_day_map(dates, params, regime_prices=None) -> dict:
    """거래일 → 레짐. params.vol_regime 이 꺼져 있으면 {}."""
    if not getattr(params, "vol_regime", False) or len(dates) == 0:
        return {}
    months = _regime_months_for(params, regime_prices, pd.Timestamp(dates[-1]).to_period("M"))
    _from = _regime_from(params)
    return {d: months[pd.Timestamp(d).to_period("M")] for d in dates
            if pd.Timestamp(d).to_period("M") in months
            and (_from is None or pd.Timestamp(d) >= _from)}


def _regime_from(params):
    """V 적용 시작일 Timestamp (없거나 형식 오류면 None)."""
    v = str(getattr(params, "vol_regime_from", "") or "").strip()
    if not v:
        return None
    try:
        return pd.Timestamp(v).normalize()
    except Exception:
        return None


def regime_active(date, params) -> bool:
    """이 날짜에 V 규칙이 켜져 있는지 (vol_regime + 시작일 경과)."""
    if not getattr(params, "vol_regime", False):
        return False
    f = _regime_from(params)
    return f is None or pd.Timestamp(date).normalize() >= f


def vol_regime_for(date, params, regime_prices=None):
    """주문 적용일(다음 거래일)의 레짐 — 판정 불가/미사용이면 None."""
    if not regime_active(date, params):
        return None
    per = pd.Timestamp(date).to_period("M")
    return _regime_months_for(params, regime_prices, per).get(per)


def regime_params(params, regime):
    """레짐 반영 파라미터 (주문표용). 위험이면 분할수·보유기간 교체, 아니면 그대로."""
    if regime != "위험" or not getattr(params, "vol_regime", False):
        return params
    from dataclasses import replace
    kw = dict(sf_divisions=params.risk_divisions, ag_divisions=params.risk_divisions)
    if params.risk_ag_hold:
        kw["ag_max_hold"] = params.risk_ag_hold
    if params.risk_sf_hold:
        kw["sf_max_hold"] = params.risk_sf_hold
    return replace(params, **kw)


def dip_flags(close: pd.Series, n: int) -> pd.Series:
    """날짜 → 골짜기 신호 (그날 주문에 쓰는 값 = 전일 종가까지로 판정).
    최근 n 거래일 각각의 종가 < 그 n 거래일 전 종가 가 모두 참이면 True."""
    c = pd.Series(close).astype(float)
    down = (c < c.shift(n)).astype(float)          # 비교 대상이 없으면(NaN) 0
    sig = (down.rolling(n).sum() >= n).to_numpy()
    out = np.zeros(len(c), dtype=bool)
    out[1:] = sig[:-1]
    return pd.Series(out, index=c.index)


def dip_next(close: pd.Series, n: int) -> bool:
    """마지막 종가 다음 거래일의 골짜기 신호 (주문표용)."""
    c = pd.Series(close).astype(float).dropna()
    if n <= 0 or len(c) < 2 * n:
        return False
    v = c.values
    return bool(all(v[-1 - k] < v[-1 - k - n] for k in range(n)))


def _dip_from(params):
    v = str(getattr(params, "dip_from", "") or "").strip()
    if not v:
        return None
    try:
        return pd.Timestamp(v).normalize()
    except Exception:
        return None


def dip_active(date, params) -> bool:
    """이 날짜에 골짜기 증액이 켜져 있는지 (dip_n > 0 + 시작일 경과)."""
    if int(getattr(params, "dip_n", 0) or 0) <= 0:
        return False
    f = _dip_from(params)
    return f is None or pd.Timestamp(date).normalize() >= f


def dip_day_map(soxl_daily, dates, params) -> dict:
    """거래일 → True (골짜기 증액이 적용되는 날만). 꺼져 있으면 {}."""
    n = int(getattr(params, "dip_n", 0) or 0)
    if n <= 0 or len(dates) == 0:
        return {}
    c = soxl_daily["Close"].astype(float)
    c.index = pd.to_datetime(c.index)
    fl = dip_flags(c.sort_index(), n)
    _from = _dip_from(params)
    return {d: True for d in dates
            if bool(fl.get(d, False)) and (_from is None or pd.Timestamp(d) >= _from)}


def dip_for(date, params, close: pd.Series) -> bool:
    """주문 적용일(다음 거래일)의 골짜기 신호 — close = 전일까지의 SOXL 종가."""
    return dip_active(date, params) and dip_next(close, int(params.dip_n))


def dip_qty(qty: int, params, dip: bool) -> int:
    """골짜기 증액 수량 (예수금 한도 적용 전). 엔진·주문표 공용."""
    return int(qty * float(params.dip_mult)) if dip and qty > 0 else qty


def order_buy_plan(params, mode: str, capital: float, n_pos: int,
                   buy_order: float, cash: float = None, dip: bool = False) -> tuple:
    """주문표용 다음 티어 매수 (수량, 1회시드). 웹·텔레그램 공용 (SSOT).

    엔진 백테스트의 매수 수량 규칙과 동일: 티어 = 보유 수 + 1,
    비중이 분할수와 길이가 맞으면 비중 시드(보초병 최소 1주), 아니면 균등.
    cash(주문 시점 예수금)를 주면 예수금 상한을 적용한다."""
    div = params.ag_divisions if mode == "AG" else params.sf_divisions
    w = mode_tier_weights(params, mode)
    if w and len(w) == div and n_pos < div:
        seed = tier_seed(capital, div, n_pos + 1, w, params.tier_weight_mode)
        qty = tier_buy_qty(seed, buy_order, w)
    else:
        seed = capital / div
        qty = int(seed / buy_order) if buy_order > 0 else 0
    if dip:                                  # 골짜기 증액 — 엔진과 같은 순서 (증액 → 예수금 한도)
        qty = dip_qty(qty, params, True)
        seed = seed * float(params.dip_mult)
    if cash is not None:
        qty = cash_capped_qty(qty, cash, buy_order, params.fee_rate)
        seed = min(seed, max(0.0, cash))
    return qty, seed


def tier_buy_qty(seed: float, buy_order: float, weights) -> int:
    """매수 수량. 비중이 지정된 경우 최소 1주(보초병)를 보장한다."""
    qty = int(seed / buy_order) if buy_order > 0 else 0
    if weights and qty < 1:
        qty = 1
    return qty


def get_mode_for_date(date: pd.Timestamp, mode_series: pd.DataFrame) -> str:
    """특정 날짜가 속한 주의 모드를 반환."""
    # date 이전의 가장 최근 주 모드
    before = mode_series[mode_series['week_end'] <= date + pd.Timedelta(days=6)]
    if len(before) == 0:
        return "AG"
    # date가 속한 주의 금요일 찾기
    # date의 주 시작(월요일) ~ 종료(금요일) 범위에 맞는 주봉 찾기
    week_friday = date + pd.Timedelta(days=(4 - date.weekday()) % 7)
    if date.weekday() > 4:  # 주말
        week_friday = date + pd.Timedelta(days=(4 - date.weekday()) % 7)

    # 해당 주 또는 그 이전 주의 모드
    mask = mode_series['week_end'] >= date - pd.Timedelta(days=6)
    mask &= mode_series['week_end'] <= date + pd.Timedelta(days=6)
    if mask.any():
        return mode_series.loc[mask].iloc[0]['mode']

    # fallback: 가장 최근 모드
    past = mode_series[mode_series['week_end'] <= date]
    if len(past) > 0:
        return past.iloc[-1]['mode']
    return "AG"


def get_week_mode_map(mode_series: pd.DataFrame, trading_days: pd.DatetimeIndex) -> dict:
    """
    각 거래일에 대해 해당 주의 모드를 매핑.
    mode_series의 week_end(금요일)를 기준으로 해당 주 월~금에 모드 할당.
    """
    mode_map = {}
    for _, row in mode_series.iterrows():
        friday = pd.Timestamp(row['week_end'])
        monday = friday - pd.Timedelta(days=4)
        mode = row['mode']
        # 해당 주의 모든 거래일에 모드 할당
        week_days = trading_days[(trading_days >= monday) & (trading_days <= friday)]
        for d in week_days:
            mode_map[d] = mode
    return mode_map


def get_current_week_mode(mode_series: pd.DataFrame) -> str:
    """진행 중인 주(아직 RSI 미확정 주)에 적용할 모드를 계산.

    모드 판정은 '2주 전(RR)'과 '1주 전(R)' RSI로 결정되며, 이 두 값은
    이미 확정된 과거값이므로 진행 중인 주의 RSI 없이도 판정 가능.

    예: 6/8주 모드 = RR(5/29) + R(6/5) + 직전주(6/5주) 모드 로 determine_mode.
    주문표가 '다음 거래일' 모드를 정확히 계산하기 위해 사용.
    """
    if mode_series is None or len(mode_series) < 2:
        return mode_series.iloc[-1]['mode'] if len(mode_series) > 0 else "AG"
    rr = float(mode_series.iloc[-2]['rsi'])   # 2주 전
    r = float(mode_series.iloc[-1]['rsi'])    # 1주 전 (가장 최근 확정 주)
    prev_mode = mode_series.iloc[-1]['mode']  # 직전 주 모드
    return determine_mode(rr, r, prev_mode)


_TREND_CACHE = []


def _week_rsi_falling_map(mode_series, idx) -> dict:
    """거래일 → 그 주에 적용되는 'R(1주 전) < RR(2주 전)' 여부 (모드 판정과 같은 확정 정보)."""
    out = {}
    rsi = list(mode_series["rsi"].astype(float))
    ends = [pd.Timestamp(x) for x in mode_series["week_end"]]
    for i, fri in enumerate(ends):
        if i < 2:
            continue
        falling = rsi[i - 1] < rsi[i - 2]
        mon = fri - pd.Timedelta(days=4)
        for d in idx[(idx >= mon) & (idx <= fri)]:
            out[d] = falling
    if len(ends) >= 2:   # 아직 행이 없는 진행 중 주: 최근 두 확정 주로 판정
        falling = rsi[-1] < rsi[-2]
        for d in idx[idx > ends[-1]]:
            out[d] = falling
    return out


def trend_flags(params, soxl_daily, mode_series, trend_prices=None) -> dict:
    """거래일 → 하락 추세 필터 발동 여부. 전일 종가 < 전일 이동평균 (장 전 확정 정보)."""
    if not params.trend_ma or params.trend_ma <= 0:
        return {}
    src = trend_prices if (params.trend_src == "qqq" and trend_prices is not None) \
        else soxl_daily["Close"]
    key = (id(src), id(mode_series), id(soxl_daily.index), int(params.trend_ma),
           params.trend_src, bool(params.trend_rsi))
    for k, v, _refs in _TREND_CACHE:
        if k == key:
            return v
    px = pd.Series(np.asarray(src, dtype=float).ravel(), index=pd.to_datetime(src.index)).sort_index()
    ma = px.rolling(int(params.trend_ma)).mean()
    below_prev = (px < ma).shift(1).fillna(False)      # 전일 기준 → 당일 장 전에 확정
    idx = pd.to_datetime(soxl_daily.index)
    below = below_prev.reindex(idx).fillna(False)
    flags = dict(zip(idx, below.values.astype(bool)))
    if params.trend_rsi:
        fall = _week_rsi_falling_map(mode_series, idx)
        flags = {d: bool(f and fall.get(d, False)) for d, f in flags.items()}
    _TREND_CACHE.append((key, flags, (src, mode_series, soxl_daily.index)))
    del _TREND_CACHE[:-8]
    return flags


def apply_trend(buy_qty: int, active: bool, mult: float) -> int:
    """하락 추세면 매수 수량에 배율 적용 (0 = 매수 안 함)."""
    if not active:
        return buy_qty
    return int(buy_qty * mult) if mult > 0 else 0


def run_backtest(params: DSSParams,
                 soxl_daily: pd.DataFrame,
                 mode_series: pd.DataFrame,
                 start_date: str = "2024-01-02",
                 end_date: str = "2026-04-10",
                 capital_adj_history: list = None,
                 trend_prices=None,
                 day_modes: dict = None,
                 day_buy_mult: dict = None,
                 day_divisions: dict = None,
                 day_hold: dict = None,
                 split_mode: str = None,
                 regime_prices=None) -> pd.DataFrame:
    """
    DSS 동파법 백테스트 실행.

    Args:
        capital_adj_history: 자본 조정 이력 [{날짜, 조정금액, ...}, ...]
            - 백테스트 도중 해당 날짜에 capital/cash 에 즉시 합산
            - 다음 거래일부터 시드/매수수량에 반영됨
            - 시트 동작과 일치: 조정 발생 다음 거래일부터 새 시드 적용

    Returns: DataFrame with daily trading log.
    """
    soxl = soxl_daily.copy()
    soxl.index = pd.to_datetime(soxl.index)
    soxl = soxl.sort_index()

    start = pd.Timestamp(start_date)
    end = pd.Timestamp(end_date)

    all_trading_days = soxl.index  # 전체 거래일 (손절일 계산용)

    # 시작일 이전 종가를 prev_close로 사용
    before_start = soxl[soxl.index < start]
    prev_close = float(before_start.iloc[-1]['Close']) if len(before_start) > 0 else None

    soxl = soxl[(soxl.index >= start) & (soxl.index <= end)]
    trading_days = soxl.index

    # 모드 맵 생성
    mode_map = get_week_mode_map(mode_series, all_trading_days)
    _tflags = trend_flags(params, soxl_daily, mode_series, trend_prices)
    _vr_map = regime_day_map(trading_days, params, regime_prices)   # 공격형V
    _dip_map = dip_day_map(soxl_daily, trading_days, params)        # 골짜기 증액

    # 자본 조정 이력 정렬 (날짜 오름차순)
    pending_adjs = []
    if capital_adj_history:
        for _adj in capital_adj_history:
            try:
                _dt = pd.Timestamp(_adj.get("날짜"))
                _amt = float(_adj.get("조정금액", 0))
                if _amt != 0:
                    pending_adjs.append((_dt, _amt))
            except Exception:
                continue
        pending_adjs.sort(key=lambda x: x[0])
    _adj_idx = 0  # 다음 적용 대기 중인 조정의 인덱스

    # 상태 변수
    capital = params.initial_capital          # 현재 투자금 (갱신 대상)
    cash = params.initial_capital             # 예수금
    positions: list[Position] = []            # 보유 포지션
    sell_count = 0                            # 누적 매도 건수
    days_since_renewal = 0                    # 갱신 이후 거래일수 (10거래일마다 갱신)
    realized_pnl_since_renewal: list[float] = []  # 갱신 주기 내 실현손익
    cumulative_realized = 0.0                 # 누적 실현손익

    # 백테스트 시작일 이전 발생 조정은 시작 전에 적용 (초기 자본에 반영)
    if len(trading_days) > 0:
        first_td = trading_days[0]
        while _adj_idx < len(pending_adjs) and pending_adjs[_adj_idx][0] < first_td:
            _, _amt = pending_adjs[_adj_idx]
            capital += _amt
            cash += _amt
            _adj_idx += 1

    records = []

    for date in trading_days:
        close = soxl.loc[date, 'Close']
        if isinstance(close, pd.Series):
            close = close.iloc[0]
        close = round(float(close), 2)  # yfinance float32 정밀도 보정

        mode = mode_map.get(date, "AG")
        if day_modes:   # 실험용 외부 모드 (장 전 확정 정보로 만든 날짜별 모드)
            mode = day_modes.get(date, mode)

        # 모드별 파라미터
        if mode == "AG":
            divisions = params.ag_divisions
            buy_pct = params.ag_buy_pct
            sell_pct = params.ag_sell_pct
            max_hold = params.ag_max_hold
        else:
            divisions = params.sf_divisions
            buy_pct = params.sf_buy_pct
            sell_pct = params.sf_sell_pct
            max_hold = params.sf_max_hold

        if _vr_map and _vr_map.get(date) == "위험":   # 변동성 위험 레짐 달
            divisions = params.risk_divisions
            if mode == "AG":
                if params.risk_ag_hold:
                    max_hold = params.risk_ag_hold
            elif params.risk_sf_hold:
                max_hold = params.risk_sf_hold
        if day_divisions and date in day_divisions:   # 실험용 날짜별 분할수
            divisions = int(day_divisions[date])
        if day_hold and date in day_hold:             # 실험용 날짜별 최대보유기간
            max_hold = int(day_hold[date])
        seed_per_trade = capital / divisions
        if split_mode and day_divisions and date in day_divisions:
            # 실험: 남은 금액 ÷ 남은 칸 (capital_left = 투자금 - 보유 매수금, cash_left = 예수금)
            _left_slots = max(1, divisions - len(positions))
            if split_mode == "capital_left":
                _left = capital - sum(p.buy_amount for p in positions)
            else:
                _left = cash
            seed_per_trade = max(0.0, _left) / _left_slots

        # 당일 시작(전일 마감) 시점 보유 수 — 매수 주문 존재 여부의 기준.
        # 주문표는 전일 마감 상태로 생성되므로, 풀매수 상태에서 당일
        # 매도(MOC 손절/익절)로 비워진 슬롯을 같은 날 재매수하면 안 됨.
        # (2026-09-02 사고: 7/7 풀매수 날 MOC 손절 → 엔진이 당일 재매수
        #  → 실계좌엔 없는 유령 티어7 생성. 새 매수는 다음 날 주문부터)
        n_pos_at_open = len(positions)
        cash_at_open = cash   # 주문표 작성 시점 예수금 (매수 수량 상한)

        # ── 매도 처리 ──
        sold_positions = []
        daily_realized = 0.0
        remaining_positions = []

        for pos in positions:
            sell = False
            # 1) 매도목표가 도달
            if close >= pos.sell_target:
                sell = True
            # 2) 손절일 도래
            elif date >= pos.stop_date:
                sell = True

            if sell:
                sell_amount = pos.qty * close
                sell_fee = sell_amount * (params.fee_rate + params.sec_fee_rate)
                net_sell = sell_amount - sell_fee
                net_buy = pos.buy_amount + pos.buy_fee
                pnl = net_sell - net_buy

                sold_positions.append({
                    'buy_date': pos.buy_date,
                    'buy_price': pos.buy_price,
                    'qty': pos.qty,
                    'sell_date': date,
                    'sell_price': close,
                    'sell_target': pos.sell_target,
                    'stop_date': pos.stop_date,
                    'pnl': pnl,
                    'mode': pos.mode,
                })

                cash += net_sell
                daily_realized += pnl
                cumulative_realized += pnl
                sell_count += 1
                realized_pnl_since_renewal.append(pnl)
            else:
                remaining_positions.append(pos)

        positions = remaining_positions

        # ── 투자금 갱신 (복리) — 매 N 거래일마다 ──
        # (시트 RECORD 검증: 거래일수 10일째에 갱신, 매도 횟수와 무관)
        days_since_renewal += 1
        renewal_happened = False
        renewal_amount = 0.0
        if days_since_renewal >= params.renewal_period:
            # 직전 N거래일 동안의 실현손익 합산 (매도 0회면 갱신 0)
            total_pnl = sum(realized_pnl_since_renewal) if realized_pnl_since_renewal else 0.0
            if total_pnl > 0:
                renewal_amount = total_pnl * params.pcr
            elif total_pnl < 0:
                renewal_amount = total_pnl * params.lcr
            # else: total_pnl == 0 → renewal_amount = 0 (그래도 카운터 리셋)
            if renewal_amount != 0:
                capital += renewal_amount
                renewal_happened = True
            days_since_renewal = 0
            realized_pnl_since_renewal = []

        # ── 매수 처리 ──
        bought = False
        buy_order_price = None
        buy_qty = 0

        if prev_close is not None and n_pos_at_open < divisions and len(positions) < divisions:
            buy_order_price = math.floor(prev_close * (1 + buy_pct) * 100) / 100  # ROUNDDOWN 2자리

            if close <= buy_order_price:
                _tw = tuple((params.ag_tier_weights if mode == "AG"
                             else params.sf_tier_weights) or params.tier_weights or ())
                if _tw and len(_tw) == divisions:
                    buy_qty = tier_buy_qty(
                        tier_seed(seed_per_trade * divisions, divisions, n_pos_at_open + 1, _tw,
                                  params.tier_weight_mode),
                        buy_order_price, _tw)
                else:
                    buy_qty = int(seed_per_trade / buy_order_price)
                buy_qty = apply_trend(buy_qty, _tflags.get(date, False), params.trend_mult)
                if day_buy_mult:
                    buy_qty = int(buy_qty * day_buy_mult.get(date, 1.0))
                if _dip_map:
                    buy_qty = dip_qty(buy_qty, params, date in _dip_map)
                buy_qty = cash_capped_qty(buy_qty, cash_at_open, buy_order_price, params.fee_rate)
                if buy_qty > 0:
                    buy_amount = buy_qty * close
                    buy_fee = buy_amount * params.fee_rate
                    if cash >= buy_amount + buy_fee:
                        cash -= (buy_amount + buy_fee)

                        sell_target = round(close * (1 + sell_pct), 2)
                        stop_date = workday_offset(date, max_hold, all_trading_days)

                        pos = Position(
                            buy_date=date,
                            buy_price=close,
                            qty=buy_qty,
                            buy_order_price=buy_order_price,
                            sell_target=sell_target,
                            stop_date=stop_date,
                            mode=mode,
                            buy_amount=buy_amount,
                            buy_fee=buy_fee,
                        )
                        positions.append(pos)
                        bought = True

        # ── 평가 ──
        holding_value = sum(p.qty * close for p in positions)
        total_asset = cash + holding_value
        eval_pnl = sum(p.qty * close - p.buy_amount - p.buy_fee for p in positions)

        # ── 자본 조정 적용 (당일 날짜의 조정을 일중 매매 처리 후 반영) ──
        # 시트 동작: 4/17 시드증액 → 4/17 매매는 옛 시드 사용, 4/20 첫 매수부터 새 시드
        # 우리 엔진: 4/17 매매 후 (records.append 전에) 조정 적용 → 다음 날 자동 반영
        # 또한 백테스트 마지막 날이 adj_date 인 경우도 정상 반영
        _adj_today = 0.0
        while _adj_idx < len(pending_adjs) and pending_adjs[_adj_idx][0] <= date:
            _, _amt = pending_adjs[_adj_idx]
            capital += _amt
            cash += _amt
            _adj_today += _amt
            _adj_idx += 1
        # capital/cash/total_asset 모두 조정 반영된 값으로 기록
        if _adj_today != 0:
            total_asset += _adj_today

        records.append({
            '날짜': date,
            '종가': close,
            '모드': mode,
            '매수주문가': buy_order_price,
            '매수체결': close if bought else None,
            '수량': buy_qty if bought else 0,
            '매도목표가': positions[-1].sell_target if bought else None,
            '손절예정일': positions[-1].stop_date if bought else None,
            '보유포지션수': len(positions),
            '분할수': divisions,
            '1회시드': seed_per_trade,
            '투자금': capital,
            '예수금': cash,
            '평가금': holding_value,
            '총자산': total_asset,
            '평가손익': eval_pnl,
            '당일실현': daily_realized,
            '누적실현': cumulative_realized,
            '갱신': renewal_happened,
            '갱신금액': renewal_amount if renewal_happened else 0,
            '누적매도': sell_count,
            '매도내역': sold_positions if sold_positions else None,
            '자본조정': _adj_today if _adj_today != 0 else 0,
        })

        prev_close = close

    return pd.DataFrame(records)


# ──────────────────────────────────────────────
# 5. 최적화 전용 경량 백테스트
# ──────────────────────────────────────────────

# 최적화 반복 호출 시 get_week_mode_map(전체 실행시간의 ~70%)을 매번 다시
# 만들지 않도록, 같은 mode_series/index 객체에 대한 결과를 보관한다.
# 객체 참조를 함께 보관하므로 id 재사용으로 잘못된 맵을 돌려줄 일은 없다
# (데이터를 제자리 수정하지 않는다는 전제).
_FAST_MAP_CACHE = []


def _fast_lookup_maps(mode_series, idx):
    for ms, ix, mm, d2i in _FAST_MAP_CACHE:
        if ms is mode_series and ix is idx:
            return mm, d2i
    mm = get_week_mode_map(mode_series, idx)
    d2i = {d: i for i, d in enumerate(idx)}
    _FAST_MAP_CACHE.append((mode_series, idx, mm, d2i))
    del _FAST_MAP_CACHE[:-4]
    return mm, d2i


def run_backtest_fast(params: DSSParams,
                      soxl_daily: pd.DataFrame,
                      mode_series: pd.DataFrame,
                      start_date: str = "2024-01-02",
                      end_date: str = "2026-04-10",
                      capital_adj_history: list = None,
                      trend_prices=None,
                      day_modes: dict = None,
                      day_buy_mult: dict = None,
                      day_divisions: dict = None,
                      day_hold: dict = None,
                      split_mode: str = None,
                      regime_prices=None) -> dict:
    """
    최적화 전용 경량 백테스트.
    UI 출력용 데이터를 생성하지 않고, 핵심 지표만 반환.
    run_backtest 대비 2~3배 빠름.

    Args:
        capital_adj_history: 자본 조정 이력 (run_backtest와 동일)

    Returns: dict with 핵심 지표 or None
    """
    idx = soxl_daily.index
    start_ts = pd.Timestamp(start_date)
    end_ts = pd.Timestamp(end_date)

    # 시작일 이전 종가
    before_idx = idx[idx < start_ts]
    if len(before_idx) > 0:
        prev_close = round(float(soxl_daily.loc[before_idx[-1], 'Close']), 2)
    else:
        prev_close = None

    # 거래일 범위 내 종가 배열 (numpy)
    range_mask = (idx >= start_ts) & (idx <= end_ts)
    trade_dates = idx[range_mask]
    n_days = len(trade_dates)
    if n_days == 0:
        return None

    # 종가를 numpy 배열로 사전 추출 (핵심 최적화)
    close_col = soxl_daily.columns.get_loc('Close')
    mask_bool = np.asarray(range_mask)
    closes = np.round(
        soxl_daily.values[mask_bool, close_col].astype(np.float64), 2
    )

    # 모드 맵(0=SF, 1=AG) / 거래일→인덱스 룩업 — 같은 데이터 객체면 재사용
    mode_map, date_to_idx = _fast_lookup_maps(mode_series, idx)
    _tflags = trend_flags(params, soxl_daily, mode_series, trend_prices)
    _tmult = params.trend_mult
    _vr_map = regime_day_map(trade_dates, params, regime_prices)   # 공격형V
    _dip_map = dip_day_map(soxl_daily, trade_dates, params)        # 골짜기 증액
    mode_arr = np.array(
        [1 if (day_modes.get(d) if day_modes and d in day_modes
               else mode_map.get(d, "AG")) == "AG" else 0 for d in trade_dates],
        dtype=np.int8
    )
    n_all = len(idx)

    # 파라미터 로컬 변수화 (속성 접근 오버헤드 제거)
    sf_div = params.sf_divisions
    sf_hold = params.sf_max_hold
    sf_buy = params.sf_buy_pct
    sf_sell = params.sf_sell_pct
    ag_div = params.ag_divisions
    ag_hold = params.ag_max_hold
    ag_buy = params.ag_buy_pct
    ag_sell = params.ag_sell_pct
    fee_r = params.fee_rate
    sec_fee = params.sec_fee_rate
    renew_period = params.renewal_period
    pcr_val = params.pcr
    lcr_val = params.lcr
    init_cap = params.initial_capital
    tier_w_base = tuple(params.tier_weights or ())
    tier_w_sf = tuple(params.sf_tier_weights or ()) or tier_w_base
    tier_w_ag = tuple(params.ag_tier_weights or ()) or tier_w_base
    tier_mode = params.tier_weight_mode

    # 포지션: 리스트 of [sell_target, stop_idx, qty, buy_amt, buy_fee]
    positions = []

    capital = init_cap
    cash = init_cap
    sell_count = 0
    days_since_renew = 0  # 거래일수 카운터 (10거래일마다 갱신)
    pnl_since_renew = []
    cum_realized = 0.0

    # 자본 조정 이력 정렬
    pending_adjs = []
    if capital_adj_history:
        for _adj in capital_adj_history:
            try:
                _dt = pd.Timestamp(_adj.get("날짜"))
                _amt = float(_adj.get("조정금액", 0))
                if _amt != 0:
                    pending_adjs.append((_dt, _amt))
            except Exception:
                continue
        pending_adjs.sort(key=lambda x: x[0])
    _adj_idx = 0

    # 백테스트 시작일 이전 발생 조정은 미리 반영
    if n_days > 0:
        first_td = trade_dates[0]
        while _adj_idx < len(pending_adjs) and pending_adjs[_adj_idx][0] < first_td:
            _, _amt = pending_adjs[_adj_idx]
            capital += _amt
            cash += _amt
            _adj_idx += 1

    # MDD 계산용
    peak_asset = init_cap
    max_dd = 0.0
    final_asset = init_cap

    for i in range(n_days):
        cur_date = trade_dates[i]
        close = closes[i]
        is_ag = mode_arr[i]

        if is_ag:
            divisions = ag_div
            buy_pct = ag_buy
            sell_pct = ag_sell
            max_hold = ag_hold
        else:
            divisions = sf_div
            buy_pct = sf_buy
            sell_pct = sf_sell
            max_hold = sf_hold

        if _vr_map and _vr_map.get(cur_date) == "위험":   # 변동성 위험 레짐 달
            divisions = params.risk_divisions
            if is_ag:
                if params.risk_ag_hold:
                    max_hold = params.risk_ag_hold
            elif params.risk_sf_hold:
                max_hold = params.risk_sf_hold
        if day_divisions and cur_date in day_divisions:   # 실험용 날짜별 분할수
            divisions = int(day_divisions[cur_date])
        if day_hold and cur_date in day_hold:             # 실험용 날짜별 최대보유기간
            max_hold = int(day_hold[cur_date])
        seed = capital / divisions
        if split_mode and day_divisions and cur_date in day_divisions:
            _left_slots = max(1, divisions - len(positions))
            if split_mode == "capital_left":
                _left = capital - sum(p[3] for p in positions)
            else:
                _left = cash
            seed = max(0.0, _left) / _left_slots
        tier_w = tier_w_ag if is_ag else tier_w_sf
        cur_idx = date_to_idx.get(trade_dates[i])

        # 당일 시작 보유 수 — 당일 매도로 빈 슬롯의 같은 날 재매수 금지
        n_pos_at_open = len(positions)
        cash_at_open = cash   # 주문표 작성 시점 예수금 (매수 수량 상한)

        # ── 매도 처리 ──
        new_pos = []
        for pos in positions:
            if close >= pos[0] or (cur_idx is not None and cur_idx >= pos[1]):
                sell_amt = pos[2] * close
                pnl = (sell_amt - sell_amt * (fee_r + sec_fee)) - (pos[3] + pos[4])
                cash += sell_amt - sell_amt * (fee_r + sec_fee)
                cum_realized += pnl
                sell_count += 1
                pnl_since_renew.append(pnl)
            else:
                new_pos.append(pos)
        positions = new_pos

        # ── 투자금 갱신 (매 N 거래일마다, 매도 횟수 무관) ──
        days_since_renew += 1
        if days_since_renew >= renew_period:
            total_pnl = sum(pnl_since_renew) if pnl_since_renew else 0.0
            if total_pnl != 0:
                capital += total_pnl * (pcr_val if total_pnl > 0 else lcr_val)
            days_since_renew = 0
            pnl_since_renew = []

        # ── 매수 처리 ──
        if prev_close is not None and n_pos_at_open < divisions and len(positions) < divisions:
            buy_order = math.floor(prev_close * (1 + buy_pct) * 100) / 100
            if close <= buy_order:
                if tier_w and len(tier_w) == divisions:
                    buy_qty = tier_buy_qty(
                        tier_seed(seed * divisions, divisions, n_pos_at_open + 1, tier_w, tier_mode),
                        buy_order, tier_w)
                else:
                    buy_qty = int(seed / buy_order)
                if _tflags:
                    buy_qty = apply_trend(buy_qty, _tflags.get(cur_date, False), _tmult)
                if day_buy_mult:
                    buy_qty = int(buy_qty * day_buy_mult.get(cur_date, 1.0))
                if _dip_map:
                    buy_qty = dip_qty(buy_qty, params, cur_date in _dip_map)
                buy_qty = cash_capped_qty(buy_qty, cash_at_open, buy_order, fee_r)
                if buy_qty > 0:
                    buy_amt = buy_qty * close
                    buy_fee = buy_amt * fee_r
                    if cash >= buy_amt + buy_fee:
                        cash -= (buy_amt + buy_fee)
                        sell_tgt = round(close * (1 + sell_pct), 2)
                        if cur_idx is not None and cur_idx + max_hold < n_all:
                            stop_idx = cur_idx + max_hold
                        else:
                            stop_idx = n_all - 1
                        positions.append([sell_tgt, stop_idx, buy_qty, buy_amt, buy_fee])

        # ── 총자산 & MDD ──
        holding = sum(p[2] * close for p in positions)
        total = cash + holding

        # ── 당일 자본 조정 (매매 후 반영) ──
        while _adj_idx < len(pending_adjs) and pending_adjs[_adj_idx][0] <= cur_date:
            _, _amt = pending_adjs[_adj_idx]
            capital += _amt
            cash += _amt
            total += _amt
            _adj_idx += 1

        if total > peak_asset:
            peak_asset = total
        dd = (total - peak_asset) / peak_asset if peak_asset > 0 else 0
        if dd < max_dd:
            max_dd = dd
        final_asset = total
        prev_close = close

    return {
        'final_asset': final_asset,
        'total_days': n_days,
        'mdd': max_dd,        # 음수 (예: -0.15 = -15%)
        'sell_count': sell_count,
        'cum_realized': cum_realized,
    }
