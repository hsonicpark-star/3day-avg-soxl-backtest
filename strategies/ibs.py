"""
IBS 매매 (고점저점형) — UI (6탭, DSS 동파법 화면 구성과 같은 틀)

IBS = (종가 − 저가) ÷ (고가 − 저가). 마감 직전에 그날 고가·저가로 LOC 주문가를 정한다.
  매수가 = MAX(저가 + 매수IBS × (고가 − 저가), 최근 n일 최저 종가)
  매도가 = MIN(저가 + 매도IBS × (고가 − 저가), 최근 m일 최고 종가)
  매도 수량 = 보유 × (최소매도율 + 진행률 × (1 − 최소매도율))

- 엔진: ibs_engine.py (run_backtest · run_hl · plan_today)
- 설정 저장: Cloud = users.ibs_config JSON 컬럼 / 로컬 = ~/.ibs/config.json
- 가격: 야후 무조정 OHLC (auto_adjust=False) + 장중 미확정 봉 제외
- 주문표의 보유 수량·예수금은 시작일부터 규칙대로 매매한 모델 값 (실제 값으로 바꿔 계산 가능)
"""
from __future__ import annotations

import io as _io
import itertools
import json
import os
import time
from datetime import date, datetime, timedelta

import numpy as np
import pandas as pd
import plotly.graph_objects as go
import streamlit as st
import yfinance as yf
from plotly.subplots import make_subplots

import ibs_engine as E
from common.analysis import monthly_perf_table, recalc_adj_history
from common.config import _IS_CLOUD
from common.data import filter_incomplete_today, next_trading_date
from common.telegram import _send_telegram, render_telegram_help_popover
from ibs_engine import DEFAULTS, plan_today, run_backtest

_CFG_DIR = os.path.join(os.path.expanduser("~"), ".ibs")
_CFG_PATH = os.path.join(_CFG_DIR, "config.json")
_CFG_COL = "ibs_config"
_TICKERS = ["SOXL", "TQQQ"]
_BKEYS = ("lo_n", "hi_n", "split", "min_sell", "buy_ibs", "sell_ibs", "renew", "fee")
_XKEYS = E.EXT_KEYS            # 확장 규칙: tier_k · tier_w1 · tier_g · depth · cap · vsplit
_PKEYS = _BKEYS + _XKEYS
_PCT = ("min_sell", "buy_ibs", "sell_ibs", "fee", "tier_w1", "cap")      # 화면에서 % 로 입력하는 값
_INT = ("lo_n", "hi_n", "split", "renew", "tier_k")
_GREEN, _RED, _BLUE = "#2E7D32", "#C62828", "#1565C0"

# 프리셋 (비율은 0~1, 수수료는 편도 비율)
_PRESETS = [
    {"label": "🎯 기준선", "lo_n": 3, "hi_n": 3, "split": 5, "min_sell": 0.5, "buy_ibs": 0.15, "sell_ibs": 0.80,
     "renew": 10, "fee": 0.00023,
     "help": "SOXL·TQQQ 공통 기준값\nSOXL CAGR 36.5% | MDD -31.2% | Calmar 1.17\nTQQQ CAGR 25.6% | MDD -22.9% | Calmar 1.12"},
    {"label": "🔥 4분할", "lo_n": 3, "hi_n": 3, "split": 4, "min_sell": 0.5, "buy_ibs": 0.15, "sell_ibs": 0.80,
     "renew": 10, "fee": 0.00023,
     "help": "회당 매수 금액을 키운 값 (수익 ↑ · 낙폭 ↑)\nSOXL CAGR 42.6% | MDD -34.9% | Calmar 1.22"},
    {"label": "🛡️ 8분할", "lo_n": 3, "hi_n": 3, "split": 8, "min_sell": 0.5, "buy_ibs": 0.15, "sell_ibs": 0.80,
     "renew": 10, "fee": 0.00023,
     "help": "회당 매수 금액을 줄인 값 (수익 ↓ · 낙폭 ↓)\nSOXL CAGR 24.9% | MDD -22.0% | Calmar 1.13"},
    {"label": "📜 원본값", "lo_n": 2, "hi_n": 5, "split": 5, "min_sell": 0.5, "buy_ibs": 0.15, "sell_ibs": 0.80,
     "renew": 10, "fee": 0.00023,
     "help": "원본 성과표의 값 (저점 2일 · 고점 5일)\nSOXL CAGR 40.7% | MDD -37.6% | Calmar 1.08"},
    {"label": "🧱 버팀형", "lo_n": 3, "hi_n": 2, "split": 5, "min_sell": 0.30, "buy_ibs": 0.30, "sell_ibs": 0.80,
     "renew": 5, "fee": 0.00023, "tier_k": 7, "tier_w1": 0.11, "tier_g": 1.4, "depth": 0.6, "cap": 0.9, "vsplit": 2.0,
     "help": "SOXL 전용 · 7회차(11%에서 회마다 1.4배) · 깊이 가중 · 위험 달 매수 절반\n"
             "손잡이를 흔들어도 성과가 덜 변하는 쪽\nSOXL CAGR 32.3% | MDD -23.4% | Calmar 1.38"},
    {"label": "⛰️ 꼭대기형", "lo_n": 3, "hi_n": 2, "split": 5, "min_sell": 0.55, "buy_ibs": 0.30, "sell_ibs": 0.90,
     "renew": 10, "fee": 0.00023, "tier_k": 6, "tier_w1": 0.12, "tier_g": 1.4, "depth": 0.6, "cap": 1.0, "vsplit": 2.0,
     "help": "SOXL 전용 · 6회차(12%에서 회마다 1.4배) · 깊이 가중 · 위험 달 매수 절반\n"
             "과거 구간에 가장 잘 맞춘 값 (손잡이에 민감)\nSOXL CAGR 37.5% | MDD -19.3% | Calmar 1.94"},
]
for _pr in _PRESETS:
    for _k in _XKEYS:
        _pr.setdefault(_k, DEFAULTS[_k])


def _to_ui(k, v):
    return int(v) if k in _INT else (float(v) * 100 if k in _PCT else float(v))


# ──────────────────────────────────────────────
# 설정 저장
# ──────────────────────────────────────────────
def _load_cfg() -> dict:
    if _IS_CLOUD and st.session_state.get("logged_in"):
        raw = st.session_state.get("user_settings", {}).get(_CFG_COL, "")
        if raw:
            try:
                cfg = json.loads(raw) if isinstance(raw, str) else raw
                return cfg if isinstance(cfg, dict) else {}
            except Exception:
                pass
        return {}
    try:
        with open(_CFG_PATH, encoding="utf-8") as f:
            cfg = json.load(f)
            return cfg if isinstance(cfg, dict) else {}
    except Exception:
        return {}


def _save_cfg(cfg: dict):
    if _IS_CLOUD and st.session_state.get("logged_in"):
        try:
            cfg_json = json.dumps(cfg, ensure_ascii=False)
            st.session_state.setdefault("user_settings", {})
            st.session_state.user_settings[_CFG_COL] = cfg_json
            from common.auth import _save_user_settings_to_sheet
            _save_user_settings_to_sheet(st.session_state.username, {_CFG_COL: cfg_json})
        except Exception as e:
            st.warning(f"⚠️ Cloud 저장 실패: {e}")
        return
    try:
        os.makedirs(_CFG_DIR, exist_ok=True)
        with open(_CFG_PATH, "w", encoding="utf-8") as f:
            json.dump(cfg, f, ensure_ascii=False, indent=2)
    except Exception as e:
        st.warning(f"⚠️ 로컬 저장 실패: {e}")


# ──────────────────────────────────────────────
# 일별 매매 기록 (B방식: 과거 기록 불변, 새 날짜만 누적) + 구글시트
# ──────────────────────────────────────────────
_ORDER_MARK = E.ORDER_MARK


def _fl(v) -> float:
    """매수 주문가: 센트 내림 (야후 가격의 부동소수 꼬리는 먼저 정리)."""
    return float(np.floor(round(float(v), 4) * 100 + 1e-6) / 100)


def _ce(v) -> float:
    """매도 주문가: 센트 올림."""
    return float(np.ceil(round(float(v), 4) * 100 - 1e-6) / 100)


def _safe(name: str) -> str:
    return (name or "기본계좌").replace(" ", "_").replace("/", "_").replace("\\", "_")


def _history_path(tk: str, acct_name: str) -> str:
    # Cloud 는 여러 사용자가 같은 임시 폴더를 쓰므로 아이디로 구분
    user = f"{_safe(st.session_state.get('username', ''))}_" if (_IS_CLOUD and st.session_state.get("logged_in")) else ""
    return os.path.join(_CFG_DIR, f"history_{user}{tk}_{_safe(acct_name)}.csv")


def _hist_ws_name(acct_name: str) -> str:
    return f"ibs_{_safe(acct_name)}_매매기록"


def _gs_client():
    from common.config import _get_gspread_client
    return _get_gspread_client()


def _load_history(tk: str, acct_name: str, cfg: dict = None) -> pd.DataFrame:
    """누적 기록. 로컬 파일이 없으면(Cloud 재시작 등) 구글시트의 매매기록 탭에서 되살린다."""
    path = _history_path(tk, acct_name)
    if os.path.exists(path):
        try:
            return pd.read_csv(path, encoding="utf-8-sig", dtype=str).fillna("-")
        except Exception:
            return pd.DataFrame()
    gs_url = (cfg or {}).get("gs_url", "")
    if gs_url:
        try:
            vals = _gs_client().open_by_url(gs_url).worksheet(_hist_ws_name(acct_name)).get_all_values()
            if len(vals) > 1 and "날짜" in vals[0]:
                df = pd.DataFrame(vals[1:], columns=vals[0])
                os.makedirs(_CFG_DIR, exist_ok=True)
                df.to_csv(path, index=False, encoding="utf-8-sig")
                return df
        except Exception:
            pass
    return pd.DataFrame()


def _save_history(log: pd.DataFrame, tk: str, acct_name: str, cfg: dict):
    """새 날짜만 덧붙인다 (기존 날짜의 줄은 건드리지 않음). 구글시트 URL 이 있으면 매매기록 탭에도 누적."""
    if log is None or not len(log):
        return
    df_new = _daily_table(log)
    old = _load_history(tk, acct_name, cfg)
    try:
        if len(old) and "날짜" in old.columns:
            add = df_new[~df_new["날짜"].astype(str).isin(set(old["날짜"].astype(str)))]
            if len(add):
                os.makedirs(_CFG_DIR, exist_ok=True)
                pd.concat([old, add.astype(str)], ignore_index=True).to_csv(
                    _history_path(tk, acct_name), index=False, encoding="utf-8-sig")
        else:
            os.makedirs(_CFG_DIR, exist_ok=True)
            df_new.to_csv(_history_path(tk, acct_name), index=False, encoding="utf-8-sig")
    except Exception as e:
        st.warning(f"⚠️ 매매 기록 저장 실패 [{acct_name}]: {e}")

    gs_url = cfg.get("gs_url", "")
    if not gs_url:
        return
    try:
        import gspread
        ws_name = _hist_ws_name(acct_name)
        sh = _gs_client().open_by_url(gs_url)
        created = False
        try:
            ws = sh.worksheet(ws_name)
            vals = ws.get_all_values()
            have = set()
            if len(vals) > 1 and "날짜" in vals[0]:
                di = vals[0].index("날짜")
                have = {r[di] for r in vals[1:] if len(r) > di}
            elif not vals:
                ws.append_row(df_new.columns.tolist())
            add = df_new[~df_new["날짜"].astype(str).isin(have)]
        except gspread.WorksheetNotFound:
            ws = sh.add_worksheet(title=ws_name, rows=5000, cols=20)
            ws.append_row(df_new.columns.tolist())
            add, created = df_new, True
        if len(add):
            ws.append_rows([[str(v) for v in r] for r in add.values.tolist()], value_input_option="RAW")
            st.toast(f"📊 '{ws_name}' " + ("시트 신규 생성 + " if created else "에 ") + f"{len(add)}건 " +
                     ("동기화" if created else "추가"), icon="✅")
    except Exception as e:
        st.warning(f"⚠️ GSheets 동기화 실패 [{acct_name}]: {e}")


def _write_orders_to_sheet(gs_url: str, ws_name: str, acct_name: str, tk: str, order_day, pre: dict, P: dict,
                           pl: dict = None) -> int:
    """주문 기준값(+ 고가·저가를 넣었으면 최종 LOC 주문)을 계좌 전용 탭에 기록 — ibs_engine.write_order_sheet 한 곳."""
    return E.write_order_sheet(_gs_client(), gs_url, ws_name, acct_name, tk, order_day, pre, P, pl, source="웹")


# ──────────────────────────────────────────────
# 데이터
# ──────────────────────────────────────────────
def _fetch(ticker: str, **kw) -> pd.DataFrame:
    for attempt in range(3):
        try:
            raw = yf.download(ticker, progress=False, auto_adjust=False, **kw)
            if raw is not None and not raw.empty:
                if isinstance(raw.columns, pd.MultiIndex):
                    try:
                        raw = raw.xs(ticker, axis=1, level="Ticker")
                    except Exception:
                        raw.columns = raw.columns.droplevel(1)
                df = raw[["Open", "High", "Low", "Close"]].copy()
                df.index = pd.to_datetime(df.index)
                try:
                    df.index = df.index.tz_localize(None)
                except Exception:
                    pass
                return df.apply(pd.to_numeric, errors="coerce").dropna()
        except Exception:
            pass
        if attempt < 2:
            time.sleep(2 + 2 * attempt)
    return pd.DataFrame()


@st.cache_data(show_spinner=False, ttl=600)
def _load_ohlc(ticker: str, end_str: str) -> pd.DataFrame:
    """상장 이후 전체 무조정 OHLC — 확정 봉만."""
    end = pd.to_datetime(end_str).date()
    df = _fetch(ticker, start="2009-01-01", end=end + timedelta(days=2))
    if df.empty:
        return df
    df = filter_incomplete_today(df)
    return df[df.index <= pd.Timestamp(end)]


@st.cache_data(show_spinner=False, ttl=60)
def _live_hl(ticker: str) -> dict:
    """장중 현재까지의 당일 고가·저가·현재가 (확정 전 봉). 오늘 봉이 없으면 {}."""
    df = _fetch(ticker, period="5d")
    if df.empty:
        return {}
    today_ny = pd.Timestamp.now(tz="America/New_York").date()
    last = df.index[-1].date()
    if last != today_ny:
        return {}
    r = df.iloc[-1]
    return dict(date=last, high=float(r["High"]), low=float(r["Low"]), last=float(r["Close"]),
                at=pd.Timestamp.now(tz="Asia/Seoul").strftime("%H:%M:%S"))


def _ep(p: dict) -> dict:
    """화면/계좌 파라미터 → 엔진 파라미터."""
    d = {k: p.get(k, DEFAULTS[k]) for k in _PKEYS}
    d["sec"] = DEFAULTS["sec"]
    return d


def _fast(df: pd.DataFrame, P: dict, capital: float, start, end=None):
    """빠른 평가 (총자산만) → (CAGR%, MDD%, Calmar)."""
    d = df if end is None else df[df.index <= pd.Timestamp(end)]
    i0 = int(d.index.searchsorted(pd.Timestamp(start)))
    if len(d) - i0 < 30:
        return np.nan, np.nan, np.nan
    if E.is_ext(P):
        lg = run_backtest(d, P, capital, start=str(pd.Timestamp(start).date()))["log"]
        c, m, k = E.metrics(lg["총자산"].to_numpy(float), pd.DatetimeIndex(lg["날짜"]), capital)
        return c * 100, m * 100, k
    eq = E.run_hl(d["High"].to_numpy(float), d["Low"].to_numpy(float), d["Close"].to_numpy(float),
                  E._hlp(P), capital, i0)
    c, m, k = E.metrics(eq, d.index[i0:], capital)
    return c * 100, m * 100, k


def _card(label, value, sub="", vcolor="#333", scolor="#888", bg="#FAFAFA", flex="1"):
    sub_html = f'<div style="font-size:0.68em;color:{scolor};font-weight:600">{sub}</div>' if sub else ""
    return (f'<div style="flex:{flex};background:{bg};border:1px solid #EEE;border-radius:10px;'
            f'padding:14px 18px;text-align:center">'
            f'<div style="font-size:0.72em;color:#888;margin-bottom:2px">{label}</div>'
            f'<div style="font-size:1.15em;font-weight:700;color:{vcolor}">{value}</div>{sub_html}</div>')


def _cards(*cards) -> None:
    st.markdown('<div style="display:flex;gap:10px;margin-bottom:10px;flex-wrap:wrap">' + "".join(cards) + "</div>",
                unsafe_allow_html=True)


def _pn(v) -> str:
    return _GREEN if v >= 0 else _RED


def _pdesc(p: dict) -> str:
    x = {k: p.get(k, DEFAULTS[k]) for k in _XKEYS}
    size = (f"{int(x['tier_k'])}회차({x['tier_w1'] * 100:g}%×{x['tier_g']:g}배)" if int(x["tier_k"]) else f"{int(p['split'])}분할")
    ext = ""
    if x["depth"]:
        ext += f" · 깊이 가중 {x['depth']:g}"
    if x["cap"] < 1:
        ext += f" · 원가 한도 {x['cap'] * 100:g}%"
    if x["vsplit"] != 1:
        ext += f" · 위험 달 매수 ÷{x['vsplit']:g}"
    return (f"저점 {int(p['lo_n'])}일 · 고점 {int(p['hi_n'])}일 · {size} · 최소매도율 {p['min_sell'] * 100:g}% · "
            f"매수 IBS {p['buy_ibs'] * 100:g}% · 매도 IBS {p['sell_ibs'] * 100:g}%{ext}")


def _match_preset(p: dict):
    for pr in _PRESETS:
        if all(abs(float(p.get(k, DEFAULTS[k])) - float(pr[k])) < 1e-9 for k in _PKEYS):
            return pr["label"]
    return None


# ══════════════════════════════════════════════
# 사이드바
# ══════════════════════════════════════════════
def render_sidebar() -> dict:
    ss = st.session_state
    for k, v in (("ibs_lo_n", 3), ("ibs_hi_n", 3), ("ibs_split", 5), ("ibs_min_sell", 50.0), ("ibs_buy_ibs", 15.0),
                 ("ibs_sell_ibs", 80.0), ("ibs_renew", 10), ("ibs_fee", 0.023), ("ibs_start", date(2010, 4, 1)),
                 ("ibs_end", date.today()), ("ibs_capital", 10000)):
        ss.setdefault(k, v)
    for k in _XKEYS:
        ss.setdefault(f"ibs_{k}", _to_ui(k, DEFAULTS[k]))

    st.markdown("### 📌 종목")
    ticker = st.selectbox("종목", _TICKERS, key="ibs_ticker", label_visibility="collapsed")

    st.markdown("### 🟦 매수 조건")
    c1, c2, c3 = st.columns(3)
    lo_n = c1.number_input("저점\n(일)", 1, 20, key="ibs_lo_n", help="전일까지 n일 최저 종가 — 매수 주문가의 하한")
    buy_ibs = c2.number_input("매수IBS\n(%)", 0.0, 100.0, step=1.0, key="ibs_buy_ibs")
    split = c3.number_input("분할수", 1, 40, key="ibs_split")

    st.markdown("### 🟥 매도 조건")
    c1, c2, c3 = st.columns(3)
    hi_n = c1.number_input("고점\n(일)", 1, 20, key="ibs_hi_n", help="전일까지 m일 최고 종가 — 매도 주문가의 상한")
    sell_ibs = c2.number_input("매도IBS\n(%)", 0.0, 100.0, step=1.0, key="ibs_sell_ibs")
    min_sell = c3.number_input("최소매도\n(%)", 1.0, 100.0, step=5.0, key="ibs_min_sell")

    st.markdown("### ⚙️ 백테스트 설정")
    c1, c2, c3 = st.columns(3)
    capital = c1.number_input("초기투자금", min_value=1000, max_value=10000000, step=1000, key="ibs_capital")
    fee = c2.number_input("수수료(%)", 0.0, 1.0, step=0.001, format="%.3f", key="ibs_fee")
    renew = c3.number_input("갱신주기\n(일)", 1, 250, key="ibs_renew", help="이 거래일마다 실현손익을 투자금에 반영")
    d1, d2 = st.columns(2)
    start = d1.date_input("투자시작일", key="ibs_start", min_value=date(2010, 3, 18))
    end = d2.date_input("투자종료일", key="ibs_end")

    def _apply(i):
        for k in _BKEYS + _XKEYS:
            ss[f"ibs_{k}"] = _to_ui(k, _PRESETS[i][k])

    st.markdown("### 🧩 확장 규칙")
    with st.expander("회차 · 깊이 · 위험 달", expanded=bool(ss["ibs_tier_k"] or ss["ibs_depth"] or ss["ibs_vsplit"] != 1.0)):
        st.caption("프리셋 값 채우기")
        st.button("🧱 버팀형", on_click=_apply, args=(4,), use_container_width=True, key="ibs_sb_p4", help=_PRESETS[4]["help"])
        st.button("⛰️ 꼭대기형", on_click=_apply, args=(5,), use_container_width=True, key="ibs_sb_p5", help=_PRESETS[5]["help"])
        st.button("🎯 기준선 (확장 끔)", on_click=_apply, args=(0,), use_container_width=True, key="ibs_sb_p0")
        c1, c2, c3 = st.columns(3)
        c1.number_input("최대 회차", 0, 12, key="ibs_tier_k",
                        help="0 = 끔(투자금 ÷ 분할수). 켜면 회차 n 의 매수금 = 투자금 × 1차 비중 × 배수^(n−1), "
                             "매도가 체결되면 다음 거래일부터 1차로 되돌아갑니다.")
        c2.number_input("1차 비중\n(%)", 1.0, 100.0, step=1.0, key="ibs_tier_w1")
        c3.number_input("회차 배수", 0.5, 3.0, step=0.1, key="ibs_tier_g")
        c1, c2, c3 = st.columns(3)
        c1.number_input("깊이 가중", 0.0, 1.0, step=0.1, key="ibs_depth",
                        help="0 = 끔. 종가가 매수 IBS 가격보다 깊이 내려갈수록 더 삽니다 (4칸: ×(1−0.75d) ~ ×(1+0.75d)). "
                             "실제 주문은 같은 날 LOC 매수 최대 4줄.")
        c2.number_input("원가 한도\n(%)", 10.0, 100.0, step=5.0, key="ibs_cap", help="총 매수 원가 ÷ 투자금의 상한 (100 = 끔)")
        c3.number_input("위험 달\n매수 ÷", 1.0, 5.0, step=0.5, key="ibs_vsplit",
                        help="1 = 끔. 변동성 레짐(월말 SOXX 변동성)이 '위험'인 달에는 매수금을 이 값으로 나눕니다.")
    xv = {k: (int(ss[f"ibs_{k}"]) if k in _INT else (ss[f"ibs_{k}"] / 100 if k in _PCT else float(ss[f"ibs_{k}"]))) for k in _XKEYS}

    return dict(xv, bt_ticker=ticker, bt_start_date=start, bt_end_date=end, bt_initial_capital=float(capital),
                ticker=ticker, start_date=start, end_date=end, initial_capital=float(capital),
                lo_n=int(lo_n), hi_n=int(hi_n), split=int(split), min_sell=min_sell / 100, buy_ibs=buy_ibs / 100,
                sell_ibs=sell_ibs / 100, renew=int(renew), fee=fee / 100)


# ══════════════════════════════════════════════
# 탭 1: 백테스트
# ══════════════════════════════════════════════
def _sell_stats(trades: pd.DataFrame):
    s = trades[trades["구분"] == "매도"]
    if s.empty:
        return 0, 0.0, 0.0
    return len(s), float((s["실현손익"] > 0).mean() * 100), float(s["실현손익"].mean())


def render_backtest_tab(params):
    p = params
    st.subheader("📊 IBS 매매 백테스트")
    st.caption(f"{p['ticker']} · {_pdesc(p)} · 수수료 {p['fee'] * 100:.3f}% · 마감 직전 LOC 주문이 그대로 체결된다고 가정")

    if st.button("▶ 백테스트 실행", type="primary", key="ibs_bt_run"):
        with st.spinner("백테스트 실행 중..."):
            df = _load_ohlc(p["ticker"], str(p["end_date"]))
            if df.empty:
                st.error("⚠️ 가격 데이터 로드 실패 — 잠시 후 다시 시도해주세요.")
                return
            r = run_backtest(df, _ep(p), p["initial_capital"], start=str(p["start_date"]), end=str(p["end_date"]))
        if len(r["log"]):
            st.session_state["ibs_bt_result"] = dict(r, capital=p["initial_capital"], ticker=p["ticker"])
        else:
            st.warning("결과가 없습니다. 날짜 범위를 확인하세요.")

    res = st.session_state.get("ibs_bt_result")
    if not res:
        st.info("👆 '백테스트 실행' 버튼을 클릭하세요.")
        return
    log, trades, cap, tk = res["log"], res["trades"], res["capital"], res["ticker"]

    final = float(log["총자산"].iloc[-1])
    days = len(log)
    cagr, mdd, calmar = (x for x in E.metrics(log["총자산"].to_numpy(float), pd.DatetimeIndex(log["날짜"]), cap))
    years = (pd.Timestamp(log["날짜"].iloc[-1]) - pd.Timestamp(log["날짜"].iloc[0])).days / 365
    n_sell, win, avg_pnl = _sell_stats(trades)

    c1, c2, c3, c4, c5, c6 = st.columns(6)
    c1.metric("총자산", f"${final:,.0f}")
    c2.metric("총수익률", f"{(final / cap - 1) * 100:,.1f}%")
    c3.metric("CAGR", f"{cagr * 100:.1f}%")
    c4.metric("MDD", f"{mdd * 100:.1f}%")
    c5.metric("승률", f"{win:.1f}%")
    c6.metric("매도횟수", f"{n_sell:,}회")
    c7, c8, c9, c10 = st.columns(4)
    c7.metric("누적실현손익", f"${float(log['누적실현'].iloc[-1]):,.0f}")
    c8.metric("평균손익/건", f"${avg_pnl:,.1f}")
    c9.metric("거래일수", f"{days:,}일")
    c10.metric("투자기간", f"{years:.1f}년")

    fig = make_subplots(rows=3, cols=1, shared_xaxes=True, vertical_spacing=0.05, row_heights=[0.5, 0.25, 0.25],
                        subplot_titles=("총자산 추이", f"{tk} 종가 (▲ 매수 · ▼ 매도)", "일별 실현손익"))
    fig.add_trace(go.Scatter(x=log["날짜"], y=log["총자산"], name="총자산", fill="tozeroy",
                             fillcolor="rgba(0,100,200,0.1)", line=dict(color="royalblue", width=1.5)), row=1, col=1)
    fig.add_trace(go.Scatter(x=log["날짜"], y=log["종가"], name="종가", line=dict(color="#999", width=1)), row=2, col=1)
    b, s = log[log["매수수량"] > 0], log[log["매도수량"] > 0]
    fig.add_trace(go.Scatter(x=b["날짜"], y=b["종가"], mode="markers", name="매수",
                             marker=dict(color="red", size=4, symbol="triangle-up")), row=2, col=1)
    fig.add_trace(go.Scatter(x=s["날짜"], y=s["종가"], mode="markers", name="매도",
                             marker=dict(color="blue", size=4, symbol="triangle-down")), row=2, col=1)
    dp = log[log["실현손익"] != 0]
    fig.add_trace(go.Bar(x=dp["날짜"], y=dp["실현손익"], name="일별 실현",
                         marker_color=["green" if x > 0 else "red" for x in dp["실현손익"]]), row=3, col=1)
    fig.update_layout(height=800, showlegend=True, legend=dict(orientation="h", y=1.02))
    fig.update_xaxes(rangeslider_visible=False)
    st.plotly_chart(fig, use_container_width=True, key="ibs_bt_chart")

    with st.expander("매매 기록 상세"):
        d = log.copy()
        d["날짜"] = pd.to_datetime(d["날짜"]).dt.strftime("%Y-%m-%d")
        st.dataframe(d.drop(columns=["입출금"]).round(4), use_container_width=True, height=500)
    sells = trades[trades["구분"] == "매도"]
    if len(sells):
        with st.expander(f"매도 내역 ({len(sells):,}건)"):
            t = sells.copy()
            t["날짜"] = pd.to_datetime(t["날짜"]).dt.strftime("%Y-%m-%d")
            t["손익률(%)"] = (t["가격"] / t["평단"] - 1) * 100
            t = t[["날짜", "평단", "가격", "수량", "매도비율", "금액", "실현손익", "손익률(%)"]]
            t.columns = ["매도일", "평단", "매도가", "수량", "매도비율(%)", "매도금액", "손익", "손익률(%)"]
            st.dataframe(t.round(2), use_container_width=True, height=400)


# ══════════════════════════════════════════════
# 탭 2: 파라미터 최적화
# ══════════════════════════════════════════════
_OPT = [  # (키, 이름, 기본 후보, 배율)
    ("lo_n", "저점 (일)", "2, 3, 5", 1), ("hi_n", "고점 (일)", "3, 5, 7", 1),
    ("split", "분할수", "4, 5, 8", 1), ("min_sell", "최소매도율 (%)", "50, 100", 0.01),
    ("buy_ibs", "매수 IBS (%)", "10, 15, 20", 0.01), ("sell_ibs", "매도 IBS (%)", "70, 80, 90", 0.01),
]


def _parse_vals(text: str, scale: float, as_int: bool):
    out = []
    for t in str(text).replace(";", ",").split(","):
        t = t.strip()
        if not t:
            continue
        try:
            v = float(t) * scale
            out.append(int(round(v)) if as_int else round(v, 6))
        except Exception:
            pass
    return sorted(set(out))


def _show_opt_results(res: pd.DataFrame, sort_col: str):
    top = res.sort_values(sort_col, ascending=False).head(20).reset_index(drop=True)
    st.subheader(f"상위 20개 결과 ({sort_col} 기준)")
    fmt = {c: "{:.2f}" for c in res.columns if c not in ("저점", "고점", "분할수")}
    st.dataframe(top.style.format(fmt), use_container_width=True, hide_index=True, height=min(38 + 35 * len(top), 740))
    st.subheader("리스크-수익 분포 (CAGR vs MDD)")
    fig = go.Figure(go.Scatter(x=res["MDD(%)"], y=res["CAGR(%)"], mode="markers",
                               marker=dict(size=6, color=res["Calmar"], colorscale="Viridis", showscale=True,
                                           colorbar=dict(title="Calmar")),
                               text=[f"저점 {a} · 고점 {b} · {c}분할 · 최소매도 {d:g}% · 매수 {e:g}% · 매도 {f:g}%"
                                     for a, b, c, d, e, f in zip(res["저점"], res["고점"], res["분할수"], res["최소매도(%)"],
                                                                 res["매수IBS(%)"], res["매도IBS(%)"])],
                               hovertemplate="%{text}<br>CAGR %{y:.1f}% · MDD %{x:.1f}%<extra></extra>"))
    fig.update_layout(height=450, xaxis_title="MDD (%)", yaxis_title="CAGR (%)", margin=dict(l=60, r=20, t=30, b=40))
    st.plotly_chart(fig, use_container_width=True, key="ibs_opt_scatter")
    if "뒤 Calmar" in res.columns:
        r = np.corrcoef(res["앞 Calmar"].rank(), res["뒤 Calmar"].rank())[0, 1]
        t20 = res.nlargest(20, "앞 Calmar")
        st.info(f"**앞·뒤 구간 점검** — 앞 구간 Calmar 순위와 뒤 구간 순위의 상관 **{r:.2f}** · "
                f"앞 구간 상위 20개의 뒤 구간 Calmar 중앙값 **{t20['뒤 Calmar'].median():.2f}** "
                f"(전체 조합 중앙값 {res['뒤 Calmar'].median():.2f}). 상관이 낮으면 1등 값을 고르는 의미가 작습니다.")


def render_optimization_tab(params):
    p = params
    st.subheader("🔍 파라미터 최적화")
    st.caption("후보 값을 쉼표로 적으면 모든 조합을 돌립니다. 한 조합만 뾰족하게 좋은 값보다 주변이 고르게 좋은 값을 고르세요.")

    with st.expander("파라미터 범위 설정", expanded=True):
        cols = st.columns(3)
        texts = {}
        for i, (k, nm, dv, _) in enumerate(_OPT):
            texts[k] = cols[i % 3].text_input(nm, value=dv, key=f"ibs_opt_{k}")
        o1, o2, o3 = st.columns(3)
        sort_col = o1.selectbox("정렬 기준", ["Calmar", "CAGR(%)", "MDD(%)"], key="ibs_opt_sort")
        use_split = o2.checkbox("앞·뒤 구간 따로 평가", value=True, key="ibs_opt_isoos",
                                help="기간을 둘로 나눠 각 구간을 새로 시작해 평가합니다 (과최적화 점검)")
        split_date = o3.date_input("구간 나눔 날짜", value=date(2019, 1, 1), key="ibs_opt_splitdate")
    grids = {k: _parse_vals(texts[k], sc, k in ("lo_n", "hi_n", "split")) for k, _, _, sc in _OPT}
    n = int(np.prod([max(len(v), 1) for v in grids.values()]))
    st.caption(f"조합 수: **{n:,}개**" + (" — 3,000개를 넘으면 실행하지 않습니다." if n > 3000 else ""))

    if st.button("▶ 최적화 실행", type="primary", key="ibs_opt_run", disabled=(n == 0 or n > 3000)):
        df = _load_ohlc(p["ticker"], str(p["end_date"]))
        if df.empty:
            st.error("⚠️ 가격 데이터 로드 실패")
            return
        bar = st.progress(0.0, text="최적화 실행 중...")
        rows, keys = [], [k for k, *_ in _OPT]
        combos = list(itertools.product(*[grids[k] for k in keys]))
        for j, combo in enumerate(combos):
            P = dict(_ep(p), **dict(zip(keys, combo)))
            c, m, k = _fast(df, P, p["initial_capital"], p["start_date"], p["end_date"])
            row = [P["lo_n"], P["hi_n"], P["split"], P["min_sell"] * 100, P["buy_ibs"] * 100, P["sell_ibs"] * 100, c, m, k]
            if use_split:
                a = _fast(df, P, p["initial_capital"], p["start_date"], pd.Timestamp(split_date) - pd.Timedelta(days=1))
                z = _fast(df, P, p["initial_capital"], split_date, p["end_date"])
                row += [a[2], z[2]]
            rows.append(row)
            if j % 20 == 0:
                bar.progress((j + 1) / len(combos), text=f"최적화 실행 중... {j + 1:,}/{len(combos):,}")
        bar.empty()
        colnames = ["저점", "고점", "분할수", "최소매도(%)", "매수IBS(%)", "매도IBS(%)", "CAGR(%)", "MDD(%)", "Calmar"]
        if use_split:
            colnames += ["앞 Calmar", "뒤 Calmar"]
        st.session_state["ibs_opt_res"] = pd.DataFrame(rows, columns=colnames).dropna(subset=["Calmar"])
        st.session_state["ibs_opt_label"] = f"{p['ticker']} · {p['start_date']} ~ {p['end_date']}"

    res = st.session_state.get("ibs_opt_res")
    if res is not None and len(res):
        st.caption(f"📌 {st.session_state.get('ibs_opt_label', '')} · {len(res):,}조합")
        _show_opt_results(res, sort_col)
        st.download_button("📥 전체 결과 CSV", res.to_csv(index=False).encode("utf-8-sig"),
                           file_name="IBS_opt.csv", mime="text/csv", key="ibs_opt_dl")
    else:
        st.info("👆 범위를 정하고 '최적화 실행' 버튼을 클릭하세요.")


# ══════════════════════════════════════════════
# 탭 3: 오늘의 주문표
# ══════════════════════════════════════════════
def _adj_pairs(acct: dict):
    out = []
    for it in acct.get("capital_adj_history", []) or []:
        try:
            out.append((str(pd.Timestamp(it.get("날짜")).date()), float(it.get("조정금액", 0))))
        except Exception:
            continue
    return out


def _size_txt(ap: dict) -> str:
    if int(ap.get("tier_k", 0) or 0):
        return f"{int(ap['tier_k'])}회차 · 투자금 × {ap['tier_w1'] * 100:g}% × {ap['tier_g']:g}배씩"
    return f"투자금 ÷ {int(ap['split'])}"


def _ext_txt(ap: dict) -> str:
    out = []
    if int(ap.get("tier_k", 0) or 0):
        w = [ap["tier_w1"] * ap["tier_g"] ** i * 100 for i in range(int(ap["tier_k"]))]
        out.append("회차별 매수금(투자금 대비) " + " · ".join(f"{v:.0f}%" for v in w) + " — 매도가 체결되면 다음 거래일부터 1차")
    if ap.get("depth"):
        d = ap["depth"]
        out.append(f"깊이 가중 {d:g} (매수금 ×{1 - .75 * d:.2f} → ×{1 + .75 * d:.2f}, LOC 최대 4줄)")
    if ap.get("cap", 1) < 1:
        out.append(f"총 매수 원가 한도 = 투자금의 {ap['cap'] * 100:g}%")
    if ap.get("vsplit", 1) != 1:
        out.append(f"변동성 위험 달에는 매수금 ÷ {ap['vsplit']:g}")
    return " / ".join(out)


def _order_rows(pl: dict) -> list:
    rows = []
    if pl.get("buy_qty"):
        src = "저점 POINT" if pl["buy_px"] > pl["buy_ibs_px"] + 1e-9 else "IBS 가격"
        rows.append({"구분": "🔴 매수", "주문": "LOC", "주문가": f"${_fl(pl['buy_px']):,.2f}",
                     "수량": f"{pl['buy_qty']:,}주", "금액": f"${pl['buy_qty'] * pl['buy_px']:,.0f}",
                     "비고": f"{src} 적용 · IBS 가격 ${pl['buy_ibs_px']:,.2f} / 저점 ${pl['lo_point']:,.2f}"})
        for j, (px, q) in enumerate((pl.get("ladder") or [])[1:], 1):
            rows.append({"구분": "🔴 매수 (깊이)", "주문": "LOC", "주문가": f"${_fl(px):,.2f}",
                         "수량": f"{q:,}주", "금액": f"${q * px:,.0f}", "비고": "더 깊이 내리면 추가 체결"})
    if pl.get("sell_qty"):
        src = "고점 POINT" if pl["sell_px"] < pl["sell_ibs_px"] - 1e-9 else "IBS 가격"
        rows.append({"구분": "🔵 매도", "주문": "LOC", "주문가": f"${_ce(pl['sell_px']):,.2f}",
                     "수량": f"{pl['sell_qty']:,}주", "금액": f"${pl['sell_qty'] * pl['sell_px']:,.0f}",
                     "비고": f"{src} 적용 · IBS 가격 ${pl['sell_ibs_px']:,.2f} / 고점 ${pl['hi_point']:,.2f} · "
                             f"보유의 {pl['sell_ratio'] * 100:.0f}%"})
    return rows


def _daily_table(log: pd.DataFrame) -> pd.DataFrame:
    rows = []
    for r in log.itertuples(index=False):
        act = []
        if r.매도수량 > 0:
            act.append(f"SELL {int(r.매도수량):,}주")
        if r.매수수량 > 0:
            act.append(f"BUY {int(r.매수수량):,}주")
        rows.append({
            "날짜": pd.Timestamp(r.날짜).strftime("%Y-%m-%d"), "종가": f"${r.종가:,.2f}", "IBS": f"{r.IBS:.2f}",
            "매수주문가": f"${r.매수주문가:,.2f}", "매도주문가": f"${r.매도주문가:,.2f}",
            "매매": " / ".join(act) if act else "-",
            "보유수량": f"{int(r.보유수량):,}", "평단": f"${r.평단:,.2f}" if r.평단 == r.평단 else "-",
            "예수금($)": f"{r.예수금:,.0f}", "평가금($)": f"{r.평가금:,.0f}", "총자산($)": f"{r.총자산:,.0f}",
            "투자금($)": f"{r.투자금:,.0f}", "진행률": f"{r.진행률:.0f}%",
            "실현손익($)": (f"{r.실현손익:+,.2f}" if r.실현손익 else "-"),
            "입출금($)": (f"{r.입출금:+,.0f}" if r.입출금 else "-"),
        })
    return pd.DataFrame(rows)


def _render_account(acct_name: str, acct: dict, cfg: dict, p: dict, idx: int):
    sfx = f"a{idx}"
    ap = dict({k: DEFAULTS[k] for k in _PKEYS}, **(acct.get("params") or {}))
    tk = acct.get("ticker", "SOXL")

    # ── 파라미터 표 ──
    preset = _match_preset(ap)
    with st.container(border=True):
        if preset:
            st.markdown(f'<div style="margin-bottom:8px"><span style="display:inline-block;'
                        f'background:linear-gradient(90deg,#FFF3E0,#FFE0B2);color:#E65100;border:1px solid #FFB74D;'
                        f'border-radius:14px;padding:3px 14px;font-size:0.9em;font-weight:700">🏷️ {preset} 프리셋 적용 중'
                        f'</span></div>', unsafe_allow_html=True)
        else:
            st.markdown('<div style="margin-bottom:8px"><span style="display:inline-block;background:#ECEFF1;'
                        'color:#546E7A;border:1px solid #B0BEC5;border-radius:14px;padding:3px 14px;font-size:0.9em;'
                        'font-weight:700">🛠️ 커스텀 파라미터</span></div>', unsafe_allow_html=True)
        th = 'style="text-align:center; padding:6px 8px; color:#888; font-weight:500;"'
        td = 'style="text-align:center; padding:8px;"'
        st.markdown(f"""
            <table style="width:100%; border-collapse:collapse; font-size:14px;">
            <tr style="border-bottom:1px solid #eee;">
                <th style="text-align:left; padding:6px 10px; color:#888; font-weight:500; width:12%;">구분</th>
                <th {th}>기준 종가</th><th {th}>IBS 기준</th><th {th}>수량</th>
                <th {th}>종목</th><th {th}>갱신주기</th><th {th}>수수료</th>
            </tr>
            <tr style="border-bottom:1px solid #f0f0f0;">
                <td style="padding:8px 10px; font-weight:600; white-space:nowrap; color:{_RED};">🔴 매수</td>
                <td {td}>저점 {int(ap['lo_n'])}일</td><td {td}>{ap['buy_ibs'] * 100:g}%</td>
                <td {td}>{_size_txt(ap)}</td>
                <td {td} rowspan="2">{tk}</td><td {td} rowspan="2">{int(ap['renew'])}일</td>
                <td {td} rowspan="2">{ap['fee'] * 100:.3f}%</td>
            </tr>
            <tr>
                <td style="padding:8px 10px; font-weight:600; white-space:nowrap; color:{_BLUE};">🔵 매도</td>
                <td {td}>고점 {int(ap['hi_n'])}일</td><td {td}>{ap['sell_ibs'] * 100:g}%</td>
                <td {td}>보유 × ({ap['min_sell'] * 100:g}% ~ 100%)</td>
            </tr>
            </table>""", unsafe_allow_html=True)
        if E.is_ext(ap):
            st.caption("🧩 확장 규칙 — " + _ext_txt(ap))

        with st.expander("✏️ 파라미터 수정"):
            st.caption("💡 추천 프리셋")
            pcols = st.columns(len(_PRESETS))
            for i, pr in enumerate(_PRESETS):
                if pcols[i].button(pr["label"], key=f"ibs_{sfx}_preset_{i}", help=pr["help"], use_container_width=True):
                    for k in _PKEYS:
                        st.session_state[f"ibs_{sfx}_e_{k}"] = _to_ui(k, pr[k])
                    st.rerun()
            for k in _PKEYS:
                st.session_state.setdefault(f"ibs_{sfx}_e_{k}", _to_ui(k, ap[k]))
            st.markdown("**매수**")
            e1, e2, e3 = st.columns(3)
            e_lo = e1.number_input("저점 (일)", 1, 20, key=f"ibs_{sfx}_e_lo_n")
            e_bi = e2.number_input("매수 IBS (%)", 0.0, 100.0, step=1.0, key=f"ibs_{sfx}_e_buy_ibs")
            e_sp = e3.number_input("분할수", 1, 40, key=f"ibs_{sfx}_e_split")
            st.markdown("**매도**")
            e4, e5, e6 = st.columns(3)
            e_hi = e4.number_input("고점 (일)", 1, 20, key=f"ibs_{sfx}_e_hi_n")
            e_si = e5.number_input("매도 IBS (%)", 0.0, 100.0, step=1.0, key=f"ibs_{sfx}_e_sell_ibs")
            e_ms = e6.number_input("최소 매도율 (%)", 1.0, 100.0, step=5.0, key=f"ibs_{sfx}_e_min_sell")
            st.markdown("**공통**")
            e7, e8, _ = st.columns(3)
            e_rn = e7.number_input("갱신주기 (일)", 1, 250, key=f"ibs_{sfx}_e_renew")
            e_fe = e8.number_input("수수료 (%)", 0.0, 1.0, step=0.001, format="%.3f", key=f"ibs_{sfx}_e_fee")
            st.markdown("**확장 규칙** (회차 · 깊이 · 위험 달)")
            x1, x2, x3 = st.columns(3)
            e_tk = x1.number_input("최대 회차 (0 = 끔)", 0, 12, key=f"ibs_{sfx}_e_tier_k",
                                   help="켜면 분할수 대신 회차 비중으로 삽니다. 매도가 체결되면 다음 거래일부터 1차.")
            e_tw = x2.number_input("1차 비중 (%)", 1.0, 100.0, step=1.0, key=f"ibs_{sfx}_e_tier_w1")
            e_tg = x3.number_input("회차 배수", 0.5, 3.0, step=0.1, key=f"ibs_{sfx}_e_tier_g")
            x4, x5, x6 = st.columns(3)
            e_dp = x4.number_input("깊이 가중 (0 = 끔)", 0.0, 1.0, step=0.1, key=f"ibs_{sfx}_e_depth")
            e_cp = x5.number_input("원가 한도 (%)", 10.0, 100.0, step=5.0, key=f"ibs_{sfx}_e_cap")
            e_vs = x6.number_input("위험 달 매수 ÷ (1 = 끔)", 1.0, 5.0, step=0.5, key=f"ibs_{sfx}_e_vsplit")
            st.warning("⚠️ 매매 중인 계좌의 파라미터를 바꾸면 시작일부터 다시 계산되어 모델 보유 내역이 실계좌와 달라집니다. "
                       "새 계좌이거나 보유가 없을 때만 바꾸세요.")
            if st.button("💾 파라미터 저장", type="primary", key=f"ibs_{sfx}_save_params"):
                acct["params"] = dict(lo_n=int(e_lo), hi_n=int(e_hi), split=int(e_sp), min_sell=e_ms / 100,
                                      buy_ibs=e_bi / 100, sell_ibs=e_si / 100, renew=int(e_rn), fee=e_fe / 100,
                                      tier_k=int(e_tk), tier_w1=e_tw / 100, tier_g=float(e_tg), depth=float(e_dp),
                                      cap=e_cp / 100, vsplit=float(e_vs))
                cfg["accounts"][acct_name] = acct
                _save_cfg(cfg)
                st.session_state.pop(f"ibs_{sfx}_result", None)
                st.success("✅ 파라미터가 저장되었습니다!")
                st.rerun()

    # ── 계좌 관리 (이름 변경 / 삭제) ──
    m1, m2, _ = st.columns([1, 1, 4])
    if m1.button("✏️ 이름 변경", key=f"ibs_{sfx}_rename_btn"):
        st.session_state[f"ibs_{sfx}_renaming"] = True
    if m2.button("🗑️ 계좌 삭제", key=f"ibs_{sfx}_del"):
        st.session_state[f"ibs_{sfx}_del_confirm"] = True
    if st.session_state.get(f"ibs_{sfx}_renaming"):
        r1, r2, r3, _ = st.columns([2, 1, 1, 3])
        new_nm = r1.text_input("새 계좌 이름", value=acct_name, key=f"ibs_{sfx}_new_name")
        if r2.button("✅ 변경", key=f"ibs_{sfx}_rename_ok", type="primary"):
            nm = new_nm.strip()
            accounts = cfg.get("accounts", {})
            if not nm:
                st.warning("계좌 이름을 입력하세요.")
            elif nm != acct_name and nm in accounts:
                st.warning(f"'{nm}' 계좌가 이미 존재합니다.")
            else:
                cfg["accounts"] = {(nm if k == acct_name else k): v for k, v in accounts.items()}
                if nm != acct_name and acct_name in (cfg.get("gs_sheets") or {}):
                    cfg["gs_sheets"][nm] = cfg["gs_sheets"].pop(acct_name)
                _save_cfg(cfg)
                old_hp, new_hp = _history_path(tk, acct_name), _history_path(tk, nm)
                if nm != acct_name and os.path.exists(old_hp) and not os.path.exists(new_hp):
                    os.rename(old_hp, new_hp)
                st.session_state.pop(f"ibs_{sfx}_renaming", None)
                st.session_state.pop(f"ibs_{sfx}_result", None)
                st.rerun()
        if r3.button("❌ 취소", key=f"ibs_{sfx}_rename_cancel"):
            st.session_state[f"ibs_{sfx}_renaming"] = False
            st.rerun()
    if st.session_state.get(f"ibs_{sfx}_del_confirm"):
        st.warning(f"⚠️ **{acct_name}** 계좌를 삭제하시겠습니까? 저장된 설정 및 매매 히스토리가 모두 삭제됩니다.")
        d1, d2, _ = st.columns([1, 1, 4])
        if d1.button("✅ 삭제", key=f"ibs_{sfx}_del_ok", type="primary"):
            cfg.get("accounts", {}).pop(acct_name, None)
            (cfg.get("gs_sheets") or {}).pop(acct_name, None)
            _save_cfg(cfg)
            if os.path.exists(_history_path(tk, acct_name)):
                os.remove(_history_path(tk, acct_name))
            st.session_state.pop(f"ibs_{sfx}_del_confirm", None)
            st.session_state.pop(f"ibs_{sfx}_result", None)
            st.rerun()
        if d2.button("❌ 취소", key=f"ibs_{sfx}_del_cancel"):
            st.session_state[f"ibs_{sfx}_del_confirm"] = False
            st.rerun()

    # ── 시작일 / 시작 자본 ──
    try:
        start_val = datetime.strptime(str(acct.get("os_start")), "%Y-%m-%d").date()
    except Exception:
        start_val = next_trading_date()
    cap_val = float(acct.get("os_capital", 10000.0) or 10000.0)
    o1, o2, o3 = st.columns([2, 2, 1])
    os_start = o1.date_input("시작일 (첫 주문일)", value=start_val, min_value=date(2010, 3, 18), key=f"ibs_{sfx}_start")
    os_capital = o2.number_input("시작 자본 ($)", value=cap_val, step=1000.0, key=f"ibs_{sfx}_capital")
    o3.markdown("<div style='height:28px'></div>", unsafe_allow_html=True)
    if o3.button("💾 계좌 저장", key=f"ibs_{sfx}_save_acct", use_container_width=True):
        acct["os_start"], acct["os_capital"] = str(os_start), float(os_capital)
        cfg["accounts"][acct_name] = acct
        _save_cfg(cfg)
        st.success(f"✅ {acct_name} 저장 완료 (시작일: {os_start}, 자본: ${os_capital:,.0f})")
        st.rerun()

    # ── 자본 조정 ──
    with st.expander("💰 자본 조정 (증액 / 감액)"):
        st.caption("현재 자본금에 추가하거나 차감할 금액을 입력하세요. 그 날짜 주문 전에 예수금과 투자금에 반영됩니다.")
        hist = acct.get("capital_adj_history", [])
        hist = hist if isinstance(hist, list) else []
        cur_total = cap_val + sum(float(it.get("조정금액", 0)) for it in hist)
        a1, a2 = st.columns([2, 1])
        adj_date = a1.date_input("적용 날짜", value=next_trading_date(), key=f"ibs_{sfx}_adj_date",
                                 help="입금/출금이 반영되는 주문일")
        adj_amt = a1.number_input("조정 금액 ($)", value=0.0, step=500.0, help="증액: 양수 · 감액: 음수",
                                  key=f"ibs_{sfx}_adj_amount")
        a1.caption(f"현재 자본금: **${cur_total:,.0f}** → 적용 후: **${cur_total + adj_amt:,.0f}**")
        adj_memo = a1.text_input("메모 (선택)", placeholder="예: 3월 추가 입금", key=f"ibs_{sfx}_adj_memo")
        if a2.button("💰 적용", use_container_width=True, key=f"ibs_{sfx}_apply_adj", disabled=(adj_amt == 0)):
            if cur_total + adj_amt <= 0:
                st.error("자본금은 0보다 커야 합니다.")
            else:
                hist.append({"날짜": adj_date.strftime("%Y-%m-%d"), "조정금액": float(adj_amt), "누적자본금": 0.0,
                             "메모": adj_memo or ("증액" if adj_amt > 0 else "감액")})
                hist, final_cap = recalc_adj_history(hist, cap_val)       # os_capital(base) 은 그대로
                acct["capital_adj_history"] = hist
                cfg["accounts"][acct_name] = acct
                _save_cfg(cfg)
                st.session_state.pop(f"ibs_{sfx}_result", None)
                st.success(f"✅ {adj_date} 자본 조정 완료. 현재 자본금: **${final_cap:,.0f}**")
                st.rerun()
        if hist:
            st.markdown("---")
            st.markdown("**📋 자본 조정 이력**")
            st.dataframe(pd.DataFrame(hist)[["날짜", "조정금액", "누적자본금", "메모"]], hide_index=True,
                         use_container_width=True)
            if st.button("↩️ 마지막 항목 삭제", key=f"ibs_{sfx}_adj_undo"):
                hist = sorted(hist, key=lambda x: str(x.get("날짜", "")))[:-1]
                hist, _ = recalc_adj_history(hist, cap_val)
                acct["capital_adj_history"] = hist
                cfg["accounts"][acct_name] = acct
                _save_cfg(cfg)
                st.session_state.pop(f"ibs_{sfx}_result", None)
                st.rerun()
        else:
            st.info("아직 자본 조정 이력이 없습니다.")

    # ── 주문표 로드 ──
    ss_key = f"ibs_{sfx}_result"
    if st.button("🔄 새로고침" if st.session_state.get(ss_key) else "📋 주문표 로드", type="primary", key=f"ibs_{sfx}_run_os"):
        _load_ohlc.clear()
        with st.spinner("포트폴리오 시뮬레이션 중..."):
            df = _load_ohlc(tk, str(date.today()))
        if df.empty:
            st.error("⚠️ 가격 데이터 로드 실패 — 잠시 후 다시 시도해주세요.")
        else:
            order_day = next_trading_date()
            last_day = df.index[-1].date()
            if int(np.busday_count(last_day, order_day)) > 1:
                st.error(f"⛔ 전일 종가 미확보 — 최신 종가가 {last_day} 까지만 있습니다 (주문일 {order_day}). "
                         "낡은 데이터 기준의 잘못된 주문을 막기 위해 **주문표를 생성하지 않습니다.** 잠시 후 다시 시도해주세요.")
            else:
                m = E.account_model(df, dict(acct, params=ap, os_start=str(os_start), os_capital=float(os_capital)))
                r, state, P = m, m["state"], m["P"]
                if m["fresh"]:
                    st.info("ℹ️ 시작일이 최근이어서 매매 내역은 없지만, 현재 시장 데이터 기반으로 주문표를 생성했습니다.")
                _save_history(r["log"], tk, acct_name, cfg)
                st.session_state[ss_key] = dict(log=r["log"], trades=r["trades"], state=state, P=P, ticker=tk,
                                                order_day=order_day, os_capital=float(os_capital), os_start=os_start,
                                                prev_ibs=float(E.ibs_of(df["High"].values[-1:], df["Low"].values[-1:],
                                                                        df["Close"].values[-1:])[0]))

    res = st.session_state.get(ss_key)
    if res is None:
        return
    log, trades, state, P, order_day = res["log"], res["trades"], res["state"], res["P"], res["order_day"]
    last_close = state["last_close"]
    st.markdown(f"<div style='font-size:0.82em;color:#888;margin-bottom:4px'>데이터 기준: "
                f"<b>{pd.Timestamp(state['last_date']).strftime('%Y-%m-%d')}</b></div>", unsafe_allow_html=True)

    pre = plan_today(state, P)
    holding = state["shares"] > 0
    stat_bg, stat_fg, stat_txt = (("#E8F5E9", _GREEN, f"📦 보유 중 ({state['shares']:,}주)") if holding
                                  else ("#E3F2FD", _BLUE, "💤 전량 현금 (매수 대기)"))
    _cards(_card("현재 상태", stat_txt, vcolor=stat_fg, bg=stat_bg, flex="1.2"),
           _card("전일 IBS", f"{res['prev_ibs']:.2f}", sub=f"전일 종가 ${last_close:,.2f}"),
           _card("진행률 / 매도 비율", f"{pre['progress'] * 100:.0f}% / {pre['sell_ratio'] * 100:.0f}%"),
           _card("매수 / 매도 IBS", f"{P['buy_ibs'] * 100:g}% / {P['sell_ibs'] * 100:g}%"))

    adj_sum = float(log["입출금"].sum()) if len(log) else 0.0
    total = state["cash"] + state["shares"] * last_close
    base_cap = res["os_capital"]
    ret_pct = ((total - adj_sum) / base_cap - 1) * 100 if base_cap > 0 else 0.0
    avg = state["cost"] / state["shares"] if holding else 0.0
    ev_pnl = state["shares"] * last_close - state["cost"] if holding else 0.0
    cum_real = float(state.get("cum_realized", 0.0))
    n_sell = int((trades["구분"] == "매도").sum()) if len(trades) else 0
    _cards(_card("시작 자본", f"${base_cap:,.0f}", sub=(f"+ 조정 ${adj_sum:+,.0f}" if abs(adj_sum) > 0.01 else ""),
                 scolor="#0B7A3E"),
           _card("총자산", f"${total:,.0f}", sub=f"{ret_pct:+.1f}%", scolor=_pn(ret_pct)),
           _card("평가손익", f"${ev_pnl:+,.0f}", vcolor=_pn(ev_pnl)),
           _card("누적실현손익", f"${cum_real:+,.0f}", sub=f"매도 {n_sell}회", vcolor=_pn(cum_real)),
           _card("예수금", f"${state['cash']:,.0f}", sub=f"사이클 투자금 ${state['cyc']:,.0f}"))

    # ── 오늘의 주문 ──
    st.divider()
    st.subheader(f"📑 오늘의 주문  ({order_day})")
    st.markdown(f"<div style='font-size:0.85em;color:#888;margin-bottom:8px'>"
                f"저점 POINT = <b>${pre['lo_point']:,.2f}</b>&ensp;·&ensp;고점 POINT = <b>${pre['hi_point']:,.2f}</b>"
                f"&ensp;·&ensp;회당 매수 예산 = <b>${pre['budget']:,.0f}</b>&ensp;·&ensp;"
                f"매도 수량 = <b>{pre['sell_qty']:,}주</b> (보유의 {pre['sell_ratio'] * 100:.0f}%)"
                + (f"&ensp;·&ensp;오늘 매수 회차 = <b>{pre['tier']}차</b> / {pre['tier_k']}"
                   + ("" if pre["tier"] <= pre["tier_k"] else " (회차 소진 — 매수 없음)") if pre.get("tier") else "")
                + ("&ensp;·&ensp;<b style='color:#C62828'>⚠️ 변동성 위험 달 — 매수금 축소</b>" if pre.get("risk") else "")
                + "</div>", unsafe_allow_html=True)

    use_real = st.toggle("실제 보유 수량·예수금으로 계산", key=f"ibs_{sfx}_real",
                         help="실제 체결이 모델과 달라졌을 때 사용합니다. 저점·고점·사이클 투자금은 모델 값을 씁니다.")
    sh_in = ca_in = None
    if use_real:
        u1, u2 = st.columns(2)
        sh_in = int(u1.number_input("실제 보유 수량", min_value=0, value=int(state["shares"]), key=f"ibs_{sfx}_rsh"))
        ca_in = float(u2.number_input("실제 예수금 ($)", min_value=0.0, value=float(round(state["cash"], 2)),
                                      key=f"ibs_{sfx}_rca"))
        pre = plan_today(state, P, shares=sh_in, cash=ca_in)

    t1, t2, t3 = st.tabs(["🕓 마감 직전 주문 (고가·저가 입력)", "🌅 장 시작 전 기본 주문", "🧮 시나리오표"])
    pl_final = None
    with t1:
        st.caption("마감 10~15분 전의 당일 고가·저가를 넣으면 LOC 주문가와 수량이 계산됩니다.")
        st.markdown(f"- 매수 주문가 = `MAX(저가 + {P['buy_ibs'] * 100:g}% × (고가 − 저가), {pre['lo_point']:,.2f})` — 종가가 이 값 이하면 체결\n"
                    f"- 매도 주문가 = `MIN(저가 + {P['sell_ibs'] * 100:g}% × (고가 − 저가), {pre['hi_point']:,.2f})` — 종가가 이 값 이상이면 체결")
        hk, lk, mk = f"ibs_{sfx}_h", f"ibs_{sfx}_l", f"ibs_{sfx}_lvmsg"
        st.session_state.setdefault(hk, 0.0)
        st.session_state.setdefault(lk, 0.0)
        b1, b2 = st.columns([1, 3])
        if b1.button("📡 현재 고가·저가 불러오기", key=f"ibs_{sfx}_live", use_container_width=True):
            lv = _live_hl(tk)
            if lv:
                st.session_state[hk], st.session_state[lk] = round(lv["high"], 4), round(lv["low"], 4)
                st.session_state[mk] = (f"{lv['date']} 장중 값 · 현재가 ${lv['last']:,.2f} · {lv['at']} KST 조회 "
                                        "(야후 시세, 지연될 수 있음)")
            else:
                st.session_state[mk] = "오늘 장중 봉이 아직 없습니다 (장 시작 전이거나 휴장)."
        if st.session_state.get(mk):
            b2.caption(st.session_state[mk])
        h1, h2 = st.columns(2)
        hi = h1.number_input("당일 고가 ($)", min_value=0.0, step=0.01, format="%.4f", key=hk)
        lo = h2.number_input("당일 저가 ($)", min_value=0.0, step=0.01, format="%.4f", key=lk)
        if hi > 0 and lo > 0 and hi >= lo:
            pl_final = plan_today(state, P, high=hi, low=lo, shares=sh_in, cash=ca_in)
            rows = _order_rows(pl_final)
            if rows:
                st.dataframe(pd.DataFrame(rows), use_container_width=True, hide_index=True, height=38 + 35 * len(rows))
            else:
                st.info("오늘 주문이 없습니다 (보유 없음 · 예수금 없음).")
            if not pl_final.get("buy_qty"):
                st.info("💤 예수금 한도가 없어 매수 주문 없음")
            st.info("💡 주문가는 매수 내림 · 매도 올림(센트)으로 표시합니다. 입력 뒤 고가·저가가 더 벌어지면 주문가가 달라지므로 "
                    "마감에 최대한 가깝게 계산하세요. 매수·매도가 같은 날 모두 체결될 수도 있습니다.")
        elif hi > 0 or lo > 0:
            st.warning("고가는 저가보다 크거나 같아야 합니다.")
        else:
            st.info("👆 당일 고가·저가를 입력하거나 '현재 고가·저가 불러오기'를 누르세요.")
    with t2:
        st.caption("고가·저가를 몰라도 미리 걸어 둘 수 있는 주문입니다. 최종 매수가는 저점 POINT 이상, "
                   "최종 매도가는 고점 POINT 이하이므로 이 주문은 규칙 안에 항상 들어갑니다.")
        rows = []
        if pre["budget"] > 0:
            q = int(pre["budget"] / (pre["lo_point"] * (1 + P["fee"])))
            rows.append({"구분": "🔴 매수", "주문": "LOC", "주문가": f"${_fl(pre['lo_point']):,.2f}",
                         "수량": f"{q:,}주", "비고": "종가 ≤ 저점 POINT 면 체결 (IBS 가격이 더 높으면 마감 직전에 올려서 정정)"})
        if pre["sell_qty"] > 0:
            rows.append({"구분": "🔵 매도", "주문": "LOC", "주문가": f"${_ce(pre['hi_point']):,.2f}",
                         "수량": f"{pre['sell_qty']:,}주", "비고": "종가 ≥ 고점 POINT 면 체결 (IBS 가격이 더 낮으면 마감 직전에 내려서 정정)"})
        if rows:
            st.dataframe(pd.DataFrame(rows), use_container_width=True, hide_index=True, height=38 + 35 * len(rows))
        else:
            st.info("기본 주문이 없습니다.")
        st.warning("⚠️ 기본 주문만으로는 전략 성과가 나오지 않습니다 (IBS 를 빼면 Calmar 가 절반 수준). "
                   "마감 직전 정정을 못 하는 날의 대비용으로만 쓰세요.")
    with t3:
        st.caption("당일 변동폭(고가 − 저가)에 따라 주문가가 어떻게 달라지는지 보는 표입니다. 저가를 전일 종가 대비 등락으로 가정합니다.")
        rows = []
        for lo_chg in (-8, -5, -3, -1, 0):
            for rng in (3, 6, 10):
                lo_v = last_close * (1 + lo_chg / 100)
                hi_v = lo_v * (1 + rng / 100)
                x = plan_today(state, P, high=hi_v, low=lo_v, shares=sh_in, cash=ca_in)
                rows.append({"저가 (전일 대비)": f"{lo_chg:+d}%", "변동폭": f"{rng}%", "저가": f"${lo_v:,.2f}",
                             "고가": f"${hi_v:,.2f}", "매수 주문가": f"${x['buy_px']:,.2f}",
                             "매수 수량": f"{x['buy_qty']:,}주" if x["buy_qty"] else "-",
                             "매도 주문가": f"${x['sell_px']:,.2f}" if x["sell_qty"] else "-",
                             "매도 수량": f"{x['sell_qty']:,}주" if x["sell_qty"] else "-"})
        st.dataframe(pd.DataFrame(rows), use_container_width=True, hide_index=True, height=38 + 35 * len(rows))

    st.session_state[f"ibs_{sfx}_plan"] = (pre, pl_final)
    tg1, tg2, _ = st.columns([1, 1, 3])
    if tg2.button("📊 주문 시트 전송", key=f"ibs_{sfx}_gs", use_container_width=True,
                  help="개인 설정 탭에서 지정한 구글시트 탭에 주문 기준값(고가·저가를 넣었으면 최종 LOC 주문 포함)을 기록합니다."):
        ws_nm = (cfg.get("gs_sheets") or {}).get(acct_name, "").strip()
        if not cfg.get("gs_url") or not ws_nm:
            st.warning("개인 설정 탭에서 스프레드시트 URL 과 이 계좌의 워크시트 이름을 먼저 저장하세요.")
        else:
            try:
                n = _write_orders_to_sheet(cfg["gs_url"], ws_nm, acct_name, tk, order_day, pre, P, pl_final)
                st.success(f"✅ '{ws_nm}' 탭에 기준값 + 주문 {n}건 전송 완료")
            except Exception as e:
                st.error(f"❌ 전송 실패: {e}")
    if tg1.button("📨 텔레그램 발송", key=f"ibs_{sfx}_tg", use_container_width=True):
        if not cfg.get("tg_chat_id") or not cfg.get("tg_token"):
            st.warning("개인 설정 탭에서 텔레그램 Chat ID · Bot Token 을 먼저 저장하세요.")
        else:
            out = _send_telegram(cfg["tg_token"], cfg["tg_chat_id"],
                                 E.build_order_text(acct_name, tk, order_day, pre, P, pl_final, state=state,
                                                    prev_ibs=res["prev_ibs"]))
            (st.success if out.get("ok") else st.error)("✅ 발송 성공" if out.get("ok") else f"발송 실패: {out.get('description')}")

    # ── 현재 보유 ──
    st.divider()
    st.subheader("📦 현재 보유")
    if holding:
        last_buy = trades[trades["구분"] == "매수"]["날짜"].max() if len(trades) else None
        n_buy_open = 0
        if len(log):
            flat = log.index[log["보유수량"] == 0]
            since = log.loc[(flat.max() + 1) if len(flat) else log.index[0]:]
            n_buy_open = int((since["매수수량"] > 0).sum())
            first_buy = pd.Timestamp(since["날짜"].iloc[0]).strftime("%Y-%m-%d")
        else:
            first_buy = "-"
        ev_pct = (last_close / avg - 1) * 100 if avg > 0 else 0.0
        pos = pd.DataFrame([{"종목": tk, "첫 매수일": first_buy,
                             "마지막 매수일": pd.Timestamp(last_buy).strftime("%Y-%m-%d") if last_buy is not None else "-",
                             "매수 횟수": f"{n_buy_open}회", "수량": f"{state['shares']:,}주", "평단": f"${avg:,.2f}",
                             "매수금액": f"${state['cost']:,.2f}",
                             "다음 매도 수량": f"{pre['sell_qty']:,}주 ({pre['sell_ratio'] * 100:.0f}%)",
                             "평가손익": f"${ev_pnl:+,.0f} ({ev_pct:+.1f}%)"}])

        def _style_pnl_pos(val):
            s = str(val)
            return (f"color: {_BLUE}; font-weight: bold" if s.startswith("$+") or s.startswith("$0")
                    else f"color: {_RED}; font-weight: bold" if s.startswith("$-") else "")
        st.dataframe(pos.style.map(_style_pnl_pos, subset=["평가손익"]), use_container_width=True, hide_index=True)
        _cards(_card("총 보유주수", f"{state['shares']:,}주"), _card("평균매수가", f"${avg:,.2f}"),
               _card("현재가 (종가)", f"${last_close:,.2f}"), _card("평가금액", f"${state['shares'] * last_close:,.0f}"),
               _card("평가손익", f"${ev_pnl:+,.0f}", sub=f"{ev_pct:+.2f}%", vcolor=_pn(ev_pnl), scolor=_pn(ev_pnl)),
               _card("보유현금", f"${state['cash']:,.0f}"))
    else:
        ev_pct = 0.0
        st.info("현재 보유 없음 (전량 현금)")
        _cards(_card("보유현금", f"${state['cash']:,.0f}"))

    # ── 성과 ──
    st.subheader("성과")
    base_tot = base_cap + adj_sum
    period_pnl = cum_real + ev_pnl
    cur_dd = mdd = None
    if len(log) >= 2:
        ta, fl = log["총자산"].to_numpy(float), log["입출금"].to_numpy(float)
        r = np.zeros(len(ta))
        r[1:] = np.where(ta[:-1] > 0, (ta[1:] - ta[:-1] - fl[1:]) / ta[:-1], 0.0)
        r[0] = (ta[0] - fl[0]) / base_cap - 1 if base_cap > 0 else 0.0
        ix = np.cumprod(1 + r)
        dd = ix / np.maximum(np.maximum.accumulate(ix), 1.0) - 1
        cur_dd, mdd = float(dd[-1]) * 100, float(dd.min()) * 100
    try:
        from dateutil.relativedelta import relativedelta
        rd = relativedelta(date.today(), res["os_start"])
        period_txt = ((f"{rd.years}년 " if rd.years else "") + f"{rd.months}개월 {rd.days}일").strip()
    except Exception:
        period_txt = f"{(date.today() - res['os_start']).days}일"
    _cards(_card("기간 손익", f"${period_pnl:+,.0f}", sub=(f"{period_pnl / base_tot * 100:+.2f}%" if base_tot > 0 else ""),
                 vcolor=_pn(period_pnl), scolor=_pn(period_pnl)),
           _card("기간 실현손익", f"${cum_real:+,.0f}", sub=(f"{cum_real / base_tot * 100:+.2f}%" if base_tot > 0 else ""),
                 vcolor=_pn(cum_real), scolor=_pn(cum_real)),
           _card("미실현손익", f"${ev_pnl:+,.0f}", sub=f"{ev_pct:+.2f}%", vcolor=_pn(ev_pnl), scolor=_pn(ev_pnl)),
           _card("현재 DD", f"{cur_dd:.2f}%" if cur_dd is not None else "-",
                 vcolor=_RED if (cur_dd is not None and cur_dd < -0.005) else "#333"),
           _card("MDD", f"{mdd:.2f}%" if mdd is not None else "-",
                 vcolor=_RED if (mdd is not None and mdd < -0.005) else "#333"),
           _card("운용 기간", period_txt))
    st.caption("성과는 모델 총자산 기준 · DD/MDD는 자본조정(입출금) 영향을 제거한 수익 곡선으로 계산합니다.")

    # ── 최근 매도 기록 ──
    st.divider()
    with st.expander("📊 최근 매도 기록 (최근 20건)"):
        sells = trades[trades["구분"] == "매도"] if len(trades) else pd.DataFrame()
        if len(sells):
            t = sells.tail(20).iloc[::-1]
            show = pd.DataFrame({
                "매도일": pd.to_datetime(t["날짜"]).dt.strftime("%Y-%m-%d"), "평단": t["평단"].map("${:,.2f}".format),
                "매도가": t["가격"].map("${:,.2f}".format), "수량": t["수량"].map("{:,.0f}주".format),
                "매도비율": t["매도비율"].map("{:.0f}%".format),
                "손익": t["실현손익"].map("${:+,.2f}".format),
                "손익률": ((t["가격"] / t["평단"] - 1) * 100).map("{:+.2f}%".format),
                "결과": np.where(t["실현손익"] >= 0, "✅ 익절", "❌ 손절")})

            def _style_res(val):
                return (f"color: {_BLUE}; font-weight: bold" if "익절" in str(val)
                        else f"color: {_RED}; font-weight: bold" if "손절" in str(val) else "")
            st.dataframe(show.style.map(_style_res, subset=["결과"]), use_container_width=True, hide_index=True,
                         height=min(38 + 35 * len(show), 600))
            win = int((sells["실현손익"] >= 0).sum())
            s1, s2, s3 = st.columns(3)
            s1.metric("총 매도", f"{len(sells)}회")
            s2.metric("익절", f"{win}회 ({win / len(sells) * 100:.0f}%)")
            s3.metric("손절", f"{len(sells) - win}회 ({(len(sells) - win) / len(sells) * 100:.0f}%)")
        else:
            st.info("매도 기록이 없습니다.")

    # ── 일별 매매 상세표 ──
    st.divider()
    st.subheader("📋 일별 매매 상세표")
    full = _load_history(tk, acct_name, cfg)
    if len(full) and "매매" in full.columns:
        act = full["매매"].astype(str)
        nb, ns = int(act.str.contains("BUY").sum()), int(act.str.contains("SELL").sum())
        st.markdown(f"기록 {full['날짜'].iloc[0]} ~ {full['날짜'].iloc[-1]} | "
                    f"총 **{nb + ns}건** (매수 {nb}회 · 매도 {ns}회)")
        st.info("📌 이 기록은 실제 주문표 로드 시점에 누적 저장된 데이터입니다 (과거 줄은 바뀌지 않고 새 날짜만 추가)."
                + (f" 구글시트 `{_hist_ws_name(acct_name)}` 탭에도 함께 쌓입니다." if cfg.get("gs_url") else ""))
        if len(log):
            model = _daily_table(log).set_index("날짜")["총자산($)"]
            saved = full.set_index("날짜")["총자산($)"].astype(str)
            common = [d for d in saved.index if d in model.index]
            if common and saved[common[-1]] != model[common[-1]]:
                st.warning("⚠️ 저장된 기록과 현재 모델 값이 다릅니다 (파라미터·시작일·과거 자본 조정을 바꾼 경우). "
                           "기록은 그대로 두고 새 날짜만 덧붙입니다 — 위 요약 카드는 현재 모델 기준입니다.")
        show = full.iloc[::-1].reset_index(drop=True)

        def _style_row(row):
            a = str(row.get("매매", ""))
            if a.startswith("BUY"):
                return ["background-color: #FFF0F0"] * len(row)
            if a.startswith("SELL"):
                return ["background-color: #F0FFF4"] * len(row)
            return [""] * len(row)

        def _style_action(val):
            s = str(val)
            return (f"color: {_RED}; font-weight: bold" if s.startswith("BUY")
                    else f"color: {_BLUE}; font-weight: bold" if s.startswith("SELL") else "color: #999")

        def _style_pnl(val):
            s = str(val)
            return (f"color: {_BLUE}; font-weight: bold" if s.startswith("+")
                    else f"color: {_RED}; font-weight: bold" if (s.startswith("-") and s != "-") else "color: #999")
        st.dataframe(show.head(500).style.apply(_style_row, axis=1).map(_style_action, subset=["매매"])
                     .map(_style_pnl, subset=["실현손익($)"]),
                     hide_index=True, use_container_width=True, height=min(38 + 35 * min(len(show), 500), 600))
        dl1, dl2, _ = st.columns([1, 1, 3])
        today_dl = pd.Timestamp.today().strftime("%Y%m%d")
        dl1.download_button("📥 CSV 다운로드", data=full.to_csv(index=False).encode("utf-8-sig"),
                            file_name=f"IBS_{acct_name}_{today_dl}.csv", mime="text/csv", key=f"ibs_{sfx}_dl_csv",
                            use_container_width=True)
        buf = _io.BytesIO()
        with pd.ExcelWriter(buf, engine="openpyxl") as w:
            full.to_excel(w, index=False, sheet_name="일별매매상세")
        dl2.download_button("📥 엑셀 다운로드", data=buf.getvalue(), file_name=f"IBS_{acct_name}_{today_dl}.xlsx",
                            mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                            key=f"ibs_{sfx}_dl_xlsx", use_container_width=True)
    else:
        st.info("아직 저장된 매매 기록이 없습니다. '주문표 로드' 버튼을 클릭하면 기록이 시작됩니다.")


def render_ordersheet_tab(params):
    p = params
    st.subheader(f"📋 오늘의 주문표  ({next_trading_date().strftime('%Y-%m-%d')})")
    st.caption("계좌별 포트폴리오를 추적하여 현황과 오늘의 LOC 주문을 표시합니다. "
               "IBS 매매는 **마감 10~15분 전**에 그날 고가·저가로 주문가를 정합니다 (낮 12시에는 저점·고점 POINT 등 장 시작 전 기준값이 텔레그램으로 자동 발송됩니다).")
    cfg = _load_cfg()
    accounts = cfg.get("accounts", {})
    accounts = accounts if isinstance(accounts, dict) else {}

    with st.expander("❓ 사용 순서 — 처음이라면 펼쳐 보세요"):
        g1, g2 = st.columns([3, 2])
        with g1:
            st.markdown("""
**IBS 매매는 그날 장의 고가·저가가 있어야 주문가가 나옵니다.** 장이 열리기 전에는 '마감 직전 주문' 칸이 비어 있는 것이 정상입니다.

1. **낮** — `📋 주문표 로드` 로 오늘의 기준값(저점·고점 POINT · 회당 매수 예산 · 매도 수량)을 확인합니다. 이 값은 하루 동안 바뀌지 않습니다.
2. **미리 걸어 두려면** — `🌅 장 시작 전 기본 주문` 탭의 주문을 넣어 둡니다. 마감 직전에 화면을 못 볼 날의 대비용입니다.
3. **마감 10~15분 전** (한국 시간 새벽 5시 45분경 · 서머타임 기간은 4시 45분경) — `📡 현재 고가·저가 불러오기` 를 누르거나 증권사 화면의 고가·저가를 직접 넣습니다. 바로 아래에 LOC 주문 표가 뜹니다.
4. **그 표대로 증권사에 LOC 주문**을 넣습니다. 2번에서 미리 건 주문이 있으면 이 가격으로 정정합니다.
5. **다음 날** 다시 `주문표 로드` — 어제 체결이 반영된 보유·예수금과 새 기준값이 나옵니다.
            """)
        with g2:
            st.info("""
**주문가 예시** (매수 IBS 15% · 회당 예산 $2,000)

오늘 고가 $46.50 · 저가 $43.20 이라면
매수가 = 43.20 + 15% × 3.30 = **$43.69**
수량 = 2,000 ÷ 43.69 = **45주**

종가가 $43.69 이하(하루 변동폭의 아래쪽 15% 안)로
끝나면 종가에 매수되고, 그 위에서 끝나면 체결되지 않습니다.
            """)
            st.caption("· 매도 주문은 보유가 생긴 다음 날부터 함께 나옵니다.\n"
                       "· 화면의 보유·예수금은 규칙대로 모두 체결됐다고 본 모델 값입니다. 실제와 다르면 "
                       "'실제 보유 수량·예수금으로 계산' 을 켜세요.\n"
                       "· 고가·저가 칸은 저장되지 않으니 아무 값이나 넣어 미리 연습해 봐도 됩니다. "
                       "`🧮 시나리오표` 탭에서 여러 경우를 한눈에 볼 수 있습니다.\n"
                       "· 텔레그램을 설정하면 평일 낮 12시에 1번의 기준값이 자동으로 옵니다.")

    with st.expander("➕ 계좌 추가", expanded=not accounts):
        a1, a2, a3, a4 = st.columns([2, 1, 1, 1])
        new_name = a1.text_input("계좌 이름", placeholder="예: 메인, ISA, 추가계좌", key="ibs_new_acct_name")
        new_tk = a2.selectbox("종목", _TICKERS, key="ibs_new_acct_ticker")
        new_start = a3.date_input("시작일 (첫 주문일)", value=next_trading_date(), key="ibs_new_acct_start")
        new_cap = a4.number_input("시작 자본 ($)", value=10000.0, step=1000.0, key="ibs_new_acct_capital")
        labels = [pr["label"] for pr in _PRESETS]
        pi = st.selectbox("파라미터 프리셋", range(len(_PRESETS)), format_func=lambda i: labels[i], index=0,
                          key="ibs_new_acct_preset")
        st.caption(_PRESETS[pi]["help"].replace("\n", " · "))
        if st.button("✅ 계좌 등록", type="primary", key="ibs_add_account_btn", use_container_width=True):
            nm = new_name.strip()
            if not nm:
                st.warning("계좌 이름을 입력하세요.")
            elif nm in accounts:
                st.warning(f"'{nm}' 계좌가 이미 존재합니다.")
            else:
                accounts[nm] = {"ticker": new_tk, "os_start": str(new_start), "os_capital": float(new_cap),
                                "capital_adj_history": [], "params": {k: _PRESETS[pi][k] for k in _PKEYS}}
                cfg["accounts"] = accounts
                _save_cfg(cfg)
                st.success(f"✅ '{nm}' 계좌가 등록되었습니다. (프리셋: {labels[pi]})")
                st.rerun()

    names = list(accounts.keys())
    if not names:
        st.info("등록된 계좌가 없습니다. 위에서 계좌를 추가하세요.")
        return
    for i, (nm, tab) in enumerate(zip(names, st.tabs([f"📊 {n}" for n in names]))):
        with tab:
            _render_account(nm, accounts[nm], cfg, p, i)


# ══════════════════════════════════════════════
# 탭 4: 전략 소개 & 성과
# ══════════════════════════════════════════════
def _episodes(dates, dd, thr=-10.0) -> pd.DataFrame:
    """낙폭이 thr% 이하로 내려간 에피소드 (고점일 · 저점일 · 회복일)."""
    rows, i, n = [], 0, len(dd)
    while i < n:
        if dd[i] < 0:
            j = i
            while j < n and dd[j] < 0:
                j += 1
            seg = dd[i:j]
            if seg.min() <= thr:
                k = i + int(np.argmin(seg))
                rows.append({"고점일": dates[max(i - 1, 0)].strftime("%Y-%m-%d"), "저점일": dates[k].strftime("%Y-%m-%d"),
                             "최대 낙폭(%)": float(seg.min()), "하락 기간(거래일)": k - i + 1,
                             "회복일": dates[j].strftime("%Y-%m-%d") if j < n else "미회복",
                             "회복 기간(거래일)": (j - k) if j < n else np.nan})
            i = j
        else:
            i += 1
    return pd.DataFrame(rows)


def _render_perf(res: dict, P: dict, df: pd.DataFrame):
    log, trades, cap, tk = res["log"], res["trades"], res["capital"], res["ticker"]
    dates = pd.DatetimeIndex(log["날짜"])
    assets = log["총자산"].to_numpy(float)
    px = log["종가"].to_numpy(float)
    cagr, mdd, calmar = E.metrics(assets, dates, cap)
    rets = np.diff(assets) / assets[:-1]
    sharpe = np.mean(rets) / np.std(rets) * np.sqrt(252) if np.std(rets) > 0 else 0.0
    neg = rets[rets < 0]
    sortino = np.mean(rets) / np.std(neg) * np.sqrt(252) if len(neg) and np.std(neg) > 0 else 0.0
    tot = assets[-1] / cap - 1
    dd = assets / np.maximum(np.maximum.accumulate(assets), cap) - 1

    _cards(_card("CAGR", f"{cagr * 100:.2f}%"), _card("총 수익률", f"{tot * 100:+,.1f}%", vcolor=_pn(tot)),
           _card("최대 MDD", f"{mdd * 100:.2f}%", vcolor=_RED), _card("Calmar Ratio", f"{calmar:.3f}"),
           _card("Sharpe Ratio", f"{sharpe:.3f}"), _card("Sortino Ratio", f"{sortino:.3f}"))
    st.divider()

    # ── 연도별 성과 ──
    st.subheader("📅 연도별 성과")
    y = E.yearly_returns(log, cap).rename(columns={"수익률(%)": "연간수익률(%)", "연중 낙폭(%)": "MDD(%)",
                                                    "보유 수익률(%)": f"{tk} 보유(%)"})

    def _color(val):
        if isinstance(val, (int, float)):
            return (f"color: {_GREEN}; font-weight:bold" if val > 0 else f"color: {_RED}; font-weight:bold" if val < 0 else "")
        return ""
    st.dataframe(y.style.map(_color, subset=["연간수익률(%)", f"{tk} 보유(%)"])
                 .format({"연간수익률(%)": "{:+.2f}%", "MDD(%)": "{:.2f}%", f"{tk} 보유(%)": "{:+.2f}%"}),
                 hide_index=True, use_container_width=True, height=min(38 + 35 * len(y), 680))
    st.caption("연간 수익률은 전년 말(첫 해는 시작 자본) 대비 · MDD 는 그 해 안에서의 최대 낙폭입니다.")
    st.divider()

    # ── 월별 히트맵 ──
    st.subheader("🗓️ 월별 수익률 히트맵")
    st.markdown(monthly_perf_table(pd.Series(assets, index=dates), card=True), unsafe_allow_html=True)
    st.divider()

    # ── 총자산 & 낙폭 ──
    st.subheader("📈 총자산 추이 & 낙폭")
    fig = make_subplots(rows=2, cols=1, shared_xaxes=True, row_heights=[0.7, 0.3], vertical_spacing=0.05)
    fig.add_trace(go.Scatter(x=dates, y=assets, mode="lines", name="총자산", line=dict(color=_BLUE, width=1.5)), row=1, col=1)
    fig.add_trace(go.Scatter(x=dates, y=dd * 100, mode="lines", name="낙폭(%)", fill="tozeroy",
                             fillcolor="rgba(198,40,40,0.15)", line=dict(color=_RED, width=1)), row=2, col=1)
    fig.update_layout(height=500, showlegend=True, legend=dict(orientation="h", y=1.02), margin=dict(l=60, r=20, t=40, b=30))
    fig.update_yaxes(title_text="총자산 ($)", type="log", row=1, col=1)
    fig.update_yaxes(title_text="낙폭 (%)", row=2, col=1)
    st.plotly_chart(fig, use_container_width=True, key="ibs_pf_asset")
    st.divider()

    # ── 승률 & 손익비 ──
    st.subheader("🎯 승률 & 손익비 분석")
    sells = trades[trades["구분"] == "매도"].copy()
    if len(sells):
        sells["pct"] = (sells["가격"] / sells["평단"] - 1) * 100
        w, l = sells[sells["실현손익"] > 0], sells[sells["실현손익"] <= 0]
        avg_w = float(w["pct"].mean()) if len(w) else 0.0
        avg_l = float(l["pct"].mean()) if len(l) else 0.0
        pf = float(w["실현손익"].sum() / abs(l["실현손익"].sum())) if len(l) and l["실현손익"].sum() != 0 else np.inf
        _cards(_card("총 매도", f"{len(sells):,}회"), _card("승률", f"{len(w) / len(sells) * 100:.1f}%"),
               _card("평균 수익 (이긴 매도)", f"{avg_w:+.2f}%", vcolor=_GREEN),
               _card("평균 손실 (진 매도)", f"{avg_l:+.2f}%", vcolor=_RED),
               _card("손익비", f"{abs(avg_w / avg_l):.2f}" if avg_l else "-"),
               _card("Profit Factor", f"{pf:.2f}" if np.isfinite(pf) else "∞"))
        st.caption("손익률은 매도가 ÷ 매도 시점 평단 − 1 입니다. 승률이 높고 한 번의 손실이 큰 구조라 손익비는 1보다 작게 나옵니다.")
    st.divider()

    # ── vs Buy & Hold ──
    st.subheader(f"📉 IBS 매매 vs {tk} Buy & Hold 비교")
    bh = px / px[0] * cap
    b_c, b_m, b_k = E.metrics(bh, dates, cap)
    cmp_df = pd.DataFrame({"지표": ["CAGR", "MDD", "Calmar", "최종 자산"],
                           "IBS 매매": [f"{cagr * 100:.2f}%", f"{mdd * 100:.2f}%", f"{calmar:.2f}", f"${assets[-1]:,.0f}"],
                           f"{tk} 보유": [f"{b_c * 100:.2f}%", f"{b_m * 100:.2f}%", f"{b_k:.2f}", f"${bh[-1]:,.0f}"]})
    c1, c2 = st.columns([1, 2])
    c1.dataframe(cmp_df, hide_index=True, use_container_width=True)
    fig = go.Figure()
    fig.add_trace(go.Scatter(x=dates, y=assets, name="IBS 매매", line=dict(color=_BLUE, width=1.6)))
    fig.add_trace(go.Scatter(x=dates, y=bh, name=f"{tk} 보유", line=dict(color="#999", width=1.2)))
    fig.update_layout(height=340, yaxis_type="log", legend=dict(orientation="h", y=1.1), margin=dict(l=50, r=20, t=30, b=30))
    c2.plotly_chart(fig, use_container_width=True, key="ibs_pf_bh")
    st.divider()

    # ── 회복력 ──
    st.subheader("🛡️ 회복력 분석 (10% 이상 하락 에피소드)")
    ep = _episodes(dates, dd * 100, -10.0)
    if len(ep):
        rec = ep["회복 기간(거래일)"].dropna()
        _cards(_card("에피소드 수", f"{len(ep)}회"), _card("평균 낙폭", f"{ep['최대 낙폭(%)'].mean():.1f}%", vcolor=_RED),
               _card("평균 회복 기간", f"{rec.mean():.0f}거래일" if len(rec) else "-"),
               _card("최장 회복 기간", f"{rec.max():.0f}거래일" if len(rec) else "-"),
               _card("미회복", f"{int(ep['회복 기간(거래일)'].isna().sum())}건"))
        st.dataframe(ep.sort_values("최대 낙폭(%)").style.format({"최대 낙폭(%)": "{:.1f}%", "회복 기간(거래일)": "{:.0f}"}, na_rep="-"),
                     hide_index=True, use_container_width=True, height=min(38 + 35 * len(ep), 420))
    else:
        st.info("10% 이상 하락한 구간이 없습니다.")
    st.divider()

    # ── 언더워터 ──
    st.subheader("🌊 드로다운 (Underwater) 분석")
    bh_dd = px / np.maximum.accumulate(px) - 1
    under = int((dd < -0.0001).sum())
    _cards(_card("물에 잠긴 날", f"{under / len(dd) * 100:.0f}%", sub=f"{under:,} / {len(dd):,}거래일"),
           _card("−10% 이하인 날", f"{(dd <= -0.10).mean() * 100:.1f}%"), _card("−20% 이하인 날", f"{(dd <= -0.20).mean() * 100:.1f}%"),
           _card("현재 낙폭", f"{dd[-1] * 100:.1f}%", vcolor=_RED if dd[-1] < -0.005 else "#333"))
    fig = go.Figure()
    fig.add_trace(go.Scatter(x=dates, y=bh_dd * 100, name=f"{tk} 보유", line=dict(color="#BBB", width=1)))
    fig.add_trace(go.Scatter(x=dates, y=dd * 100, name="IBS 매매", fill="tozeroy", fillcolor="rgba(198,40,40,0.2)",
                             line=dict(color=_RED, width=1)))
    fig.update_layout(height=320, legend=dict(orientation="h", y=1.1), margin=dict(l=50, r=20, t=30, b=30), yaxis_title="낙폭 (%)")
    st.plotly_chart(fig, use_container_width=True, key="ibs_pf_uw")
    st.divider()

    # ── 롤링 ──
    st.subheader("📉 롤링 성과 분석")
    s = pd.Series(assets, index=dates)
    roll = (s / s.shift(252) - 1) * 100
    roll_bh = (pd.Series(px, index=dates) / pd.Series(px, index=dates).shift(252) - 1) * 100
    rv = roll.dropna()
    if len(rv):
        _cards(_card("1년 수익률 중앙값", f"{rv.median():+.1f}%"), _card("최고 1년", f"{rv.max():+.1f}%", vcolor=_GREEN),
               _card("최악 1년", f"{rv.min():+.1f}%", vcolor=_RED), _card("1년 수익이 플러스인 비율", f"{(rv > 0).mean() * 100:.0f}%"))
        fig = go.Figure()
        fig.add_trace(go.Scatter(x=roll_bh.index, y=roll_bh, name=f"{tk} 보유", line=dict(color="#BBB", width=1)))
        fig.add_trace(go.Scatter(x=roll.index, y=roll, name="IBS 매매", line=dict(color=_BLUE, width=1.4)))
        fig.add_hline(y=0, line_color="#888", line_width=1)
        fig.update_layout(height=320, legend=dict(orientation="h", y=1.1), margin=dict(l=50, r=20, t=30, b=30),
                          yaxis_title="직전 252거래일 수익률 (%)")
        st.plotly_chart(fig, use_container_width=True, key="ibs_pf_roll")
    st.divider()

    # ── 매도 손익률 분포 ──
    st.subheader("📊 매도 손익률 분포")
    if len(sells):
        fig = go.Figure(go.Histogram(x=sells["pct"].clip(-30, 30), nbinsx=60, marker_color=_BLUE))
        fig.add_vline(x=0, line_color=_RED, line_width=1)
        fig.update_layout(height=300, margin=dict(l=50, r=20, t=20, b=40), xaxis_title="매도 손익률 (%, ±30 에서 자름)", yaxis_title="횟수")
        st.plotly_chart(fig, use_container_width=True, key="ibs_pf_hist")
        st.caption(f"중앙값 {sells['pct'].median():+.2f}% · 하위 5% {sells['pct'].quantile(.05):+.2f}% · 최악 {sells['pct'].min():+.2f}%")
    st.divider()

    # ── 현금 활용률 ──
    st.subheader("💵 현금 활용률 & 매매 타이밍 패턴")
    w = (log["평가금"] / log["총자산"]).to_numpy(float) * 100
    _cards(_card("평균 주식 비중", f"{w.mean():.0f}%"), _card("보유 중인 날", f"{(log['보유수량'] > 0).mean() * 100:.0f}%"),
           _card("주식 비중 80% 이상인 날", f"{(w >= 80).mean() * 100:.0f}%"),
           _card("매수한 날", f"{(log['매수수량'] > 0).mean() * 100:.0f}%"), _card("매도한 날", f"{(log['매도수량'] > 0).mean() * 100:.0f}%"))
    c1, c2 = st.columns(2)
    fig = go.Figure(go.Scatter(x=dates, y=w, line=dict(color=_BLUE, width=1), fill="tozeroy", fillcolor="rgba(21,101,192,0.15)"))
    fig.update_layout(height=280, margin=dict(l=50, r=20, t=30, b=30), title="주식 비중 (%)", yaxis_range=[0, 100])
    c1.plotly_chart(fig, use_container_width=True, key="ibs_pf_w")
    ibs = log["IBS"].to_numpy(float)
    nxt = np.append(px[1:] / px[:-1] - 1, np.nan) * 100
    bins = pd.cut(pd.Series(ibs), [-0.01, 0.1, 0.2, 0.4, 0.6, 0.8, 0.9, 1.01], labels=["~0.1", "0.1~0.2", "0.2~0.4", "0.4~0.6", "0.6~0.8", "0.8~0.9", "0.9~"])
    g = pd.Series(nxt).groupby(bins, observed=False).mean()
    fig = go.Figure(go.Bar(x=[str(x) for x in g.index], y=g.values, marker_color=[_GREEN if v > 0 else _RED for v in g.values]))
    fig.update_layout(height=280, margin=dict(l=50, r=20, t=30, b=30), title=f"IBS 구간별 다음 날 평균 등락 (%) — {tk}", xaxis_title="당일 IBS")
    c2.plotly_chart(fig, use_container_width=True, key="ibs_pf_ibsbin")
    st.divider()

    # ── 민감도 ──
    st.subheader("🎛️ 파라미터 민감도 분석")
    st.markdown("두 손잡이를 동시에 움직였을 때 Calmar 가 어떻게 변하는지 봅니다. 색이 고르면 값 선택에 덜 민감하다는 뜻입니다.")
    with st.expander("🔍 민감도 히트맵 보기 (클릭하여 실행)", expanded=st.session_state.get("ibs_sens_fig") is not None):
        axes = {"저점 (일)": ("lo_n", [1, 2, 3, 4, 5, 7]), "고점 (일)": ("hi_n", [2, 3, 4, 5, 7, 10]),
                "분할수": ("split", [3, 4, 5, 6, 8, 10]), "최소 매도율": ("min_sell", [0.25, 0.4, 0.5, 0.6, 0.75, 1.0]),
                "매수 IBS": ("buy_ibs", [0.05, 0.10, 0.15, 0.20, 0.25, 0.30]), "매도 IBS": ("sell_ibs", [0.65, 0.70, 0.75, 0.80, 0.85, 0.90])}
        names = list(axes)
        s1, s2, s3 = st.columns(3)
        ax = s1.selectbox("가로 축", names, index=4, key="ibs_sens_x")
        ay = s2.selectbox("세로 축", names, index=5, key="ibs_sens_y")
        metric = s3.selectbox("지표", ["Calmar", "CAGR", "MDD"], key="ibs_sens_metric")
        if ax != ay and st.button("▶ 히트맵 실행", key="ibs_sens_run"):
            (kx, vx), (ky, vy) = axes[ax], axes[ay]
            z = np.full((len(vy), len(vx)), np.nan)
            mi = {"CAGR": 0, "MDD": 1, "Calmar": 2}[metric]
            for j, i in itertools.product(range(len(vy)), range(len(vx))):
                z[j, i] = _fast(df, dict(P, **{kx: vx[i], ky: vy[j]}), cap, dates[0], dates[-1])[mi]
            lab = lambda k, v: f"{v * 100:g}%" if k in ("min_sell", "buy_ibs", "sell_ibs") else f"{v}"
            st.session_state["ibs_sens_fig"] = go.Figure(go.Heatmap(
                z=z, x=[lab(kx, v) for v in vx], y=[lab(ky, v) for v in vy],
                colorscale="Blues" if metric != "MDD" else "Reds_r", text=np.round(z, 2 if metric == "Calmar" else 1),
                texttemplate="%{text}", colorbar=dict(title=metric))).update_layout(
                height=440, margin=dict(l=10, r=10, t=30, b=10), xaxis_title=ax, yaxis_title=ay,
                xaxis_type="category", yaxis_type="category")
        if st.session_state.get("ibs_sens_fig") is not None:
            st.plotly_chart(st.session_state["ibs_sens_fig"], use_container_width=True, key="ibs_pf_sens")
    st.divider()

    # ── 무작위 기간 강건성 ──
    st.subheader("🎲 무작위 기간 강건성 분석")
    st.markdown("시작일과 길이(2~5년)를 무작위로 뽑은 100개 구간에서 같은 파라미터를 새로 돌립니다. 언제 시작했어도 비슷했는지 봅니다.")
    with st.expander("🔍 강건성 분석 실행 (클릭)", expanded=st.session_state.get("ibs_rob_res") is not None):
        if st.button("▶ 100구간 실행", key="ibs_rob_run"):
            rng = np.random.default_rng(42)
            i0, n = int(df.index.searchsorted(dates[0])), len(df[df.index <= dates[-1]])
            rows = []
            bar = st.progress(0.0)
            for t in range(100):
                ln = int(rng.integers(504, 1261))
                if n - i0 - ln < 5:
                    ln = max(n - i0 - 5, 60)
                a = int(rng.integers(i0, max(n - ln, i0 + 1)))
                sub = df.iloc[:a + ln]
                c, m, k = _fast(sub, P, cap, sub.index[a])
                p0, p1 = sub["Close"].iloc[a], sub["Close"].iloc[-1]
                yrs = (sub.index[-1] - sub.index[a]).days / 365
                rows.append({"시작": sub.index[a].strftime("%Y-%m-%d"), "종료": sub.index[-1].strftime("%Y-%m-%d"),
                             "CAGR(%)": c, "MDD(%)": m, "Calmar": k, f"{tk} 보유 CAGR(%)": ((p1 / p0) ** (1 / yrs) - 1) * 100})
                bar.progress((t + 1) / 100)
            bar.empty()
            st.session_state["ibs_rob_res"] = pd.DataFrame(rows)
        rb = st.session_state.get("ibs_rob_res")
        if rb is not None and len(rb):
            _cards(_card("CAGR 중앙값", f"{rb['CAGR(%)'].median():.1f}%"), _card("CAGR 하위 10%", f"{rb['CAGR(%)'].quantile(.1):.1f}%"),
                   _card("MDD 중앙값", f"{rb['MDD(%)'].median():.1f}%", vcolor=_RED),
                   _card("최악 MDD", f"{rb['MDD(%)'].min():.1f}%", vcolor=_RED),
                   _card("손실 구간", f"{int((rb['CAGR(%)'] < 0).sum())} / 100"),
                   _card("보유보다 나은 구간", f"{int((rb['CAGR(%)'] > rb[f'{tk} 보유 CAGR(%)']).sum())} / 100"))
            fig = go.Figure(go.Histogram(x=rb["CAGR(%)"], nbinsx=30, marker_color=_BLUE))
            fig.update_layout(height=280, margin=dict(l=50, r=20, t=20, b=40), xaxis_title="구간별 CAGR (%)", yaxis_title="구간 수")
            st.plotly_chart(fig, use_container_width=True, key="ibs_pf_rob")
            with st.expander("📄 100구간 상세 결과 보기"):
                st.dataframe(rb.round(2), hide_index=True, use_container_width=True, height=400)
    st.divider()

    # ── 인사이트 ──
    st.subheader("💡 전략 인사이트 & 맥락 참고")
    i1, i2 = st.columns(2)
    i1.success("**잘 맞는 장**\n\n- 급락 뒤 며칠 안에 반등하는 장 (2019년 이후 대부분)\n- 하루 변동폭이 크고 종가가 극단에서 끝나는 날이 잦은 장\n"
               "- 횡보·박스권 — 저점에서 사고 고점에서 파는 일이 반복됨")
    i2.error("**약한 장**\n\n- 반등 없이 길게 내려가는 하락장 — 분할을 다 채운 뒤에는 막을 장치가 없음\n"
             "- 닷컴 붕괴가 들어간 가상 3배 주가(~2010-03)에서는 MDD −68%\n- 쉬지 않고 오르는 장 — 조금 사서 일찍 팔아 보유보다 뒤처짐")
    st.info("**운용할 때**\n\n- 주문은 **마감 직전**에. IBS 없이 저점·고점만 쓰면 Calmar 가 절반 수준으로 떨어집니다.\n"
            "- 거래가 연 약 200회라 체결 오차에 민감합니다 (편도 0.1% 당 CAGR 약 −4%p).\n"
            "- 분할수는 성과가 아니라 위험 크기를 정합니다. 4~10분할의 Calmar 는 비슷합니다.\n"
            "- 모드(200일선)·변동성 정규화·보유기간 청산 등 350여 가지 변형을 시험했지만 기준선보다 일관되게 나은 것은 없었습니다.")
    st.divider()

    # ── 종합 요약 ──
    st.subheader("📋 종합 성과 요약")
    n_s, win, _ = _sell_stats(trades)
    yrs = (dates[-1] - dates[0]).days / 365
    summ = pd.DataFrame({
        "항목": ["분석 기간", "초기 자본 → 최종 자산", "CAGR", "MDD", "Calmar", "Sharpe / Sortino", "매도 횟수 / 승률",
                 "연 평균 거래", f"{tk} 보유 CAGR / MDD", "평균 주식 비중"],
        "값": [f"{dates[0].date()} ~ {dates[-1].date()} ({yrs:.1f}년)", f"${cap:,.0f} → ${assets[-1]:,.0f}",
               f"{cagr * 100:.2f}%", f"{mdd * 100:.2f}%", f"{calmar:.2f}", f"{sharpe:.2f} / {sortino:.2f}",
               f"{n_s:,}회 / {win:.1f}%", f"{len(trades) / yrs:.0f}회" if yrs > 0 else "-",
               f"{b_c * 100:.1f}% / {b_m * 100:.1f}%", f"{w.mean():.0f}%"]})
    st.dataframe(summ, hide_index=True, use_container_width=True)


def render_intro_tab(params):
    p = params
    st.subheader("📖 IBS 매매 (고점저점형) 이란?")
    left, right = st.columns([3, 2])
    with left:
        st.markdown("""
#### 전략 개요
**IBS(Internal Bar Strength)** 는 그날 종가가 하루 변동폭의 어디에서 끝났는지를 0~1 로 나타낸 값입니다.

저가 근처에서 끝난 날(매도세가 강했던 날) 사서, 고가 근처에서 끝난 날(매수세가 강했던 날) 파는 **단기 되돌림 매매**입니다.
여기에 최근 며칠의 종가 **저점·고점**을 함께 써서 주문가를 정합니다.

투자금을 N등분해 조건이 맞는 날마다 한 칸씩 사고, 팔 때는 **얼마나 많이 샀는지(진행률)** 에 따라 보유의 일부~전부를 팝니다.
매도 주문가는 매수 단가와 무관합니다 — 평단을 기다리지 않고 그날의 위치만 보고 팝니다.

---

#### 핵심 특징
- **마감 직전 LOC 주문**: 그날 고가·저가로 주문가를 계산해 종가에 체결
- **고점저점 결합**: IBS 가격과 최근 종가 저점·고점 중 유리한 쪽을 주문가로
- **가변 매도율**: 많이 샀을수록 한 번에 많이 팔아 위험을 줄임
- **자동 복리**: 정해진 거래일마다 실현손익을 투자금에 반영
- **SOXL · TQQQ 공통 파라미터**: 종목별로 따로 맞추지 않은 기준값
        """)
    with right:
        st.info("""
**IBS 공식**
```
IBS = (종가 − 저가) ÷ (고가 − 저가)
```
0 = 저가에서 마감 · 1 = 고가에서 마감

---

**매수 주문가 (LOC)**
```
MAX( 저가 + 매수IBS × (고가 − 저가),
     최근 n일 최저 종가 )
```
당일 종가 ≤ 주문가 → **종가로 체결**

---

**매도 주문가 (LOC)**
```
MIN( 저가 + 매도IBS × (고가 − 저가),
     최근 m일 최고 종가 )
```
당일 종가 ≥ 주문가 → **종가로 체결**
        """)
        st.info("""
**왜 마감 직전인가?**

IBS 는 종가가 나와야 확정됩니다. 마감 10~15분 전의
고가·저가가 마감까지 유지된다고 보고 주문가를 계산합니다.

저점·고점·회당 예산·매도 비율은 장 시작 전에 이미 정해집니다.
        """)
    st.divider()

    st.subheader("📋 매매 규칙 상세")
    r1, r2 = st.columns(2)
    with r1:
        st.markdown("""
##### 매수 룰
1. **저점 POINT** = 전일까지 n일 종가 중 최저
2. **매수 주문가** = `MAX(매수 IBS 가격, 저점 POINT)`
3. 당일 종가 ≤ 매수 주문가이면 → **당일 종가로 체결**
4. 수량 = `INT(회당 예산 ÷ 매수 주문가)` · 회당 예산 = 사이클 투자금 ÷ 분할수
5. 잔여 예수금이 있을 때만 매수 · **하루에 한 번**

##### 매도 룰
1. **고점 POINT** = 전일까지 m일 종가 중 최고
2. **매도 주문가** = `MIN(매도 IBS 가격, 고점 POINT)`
3. 당일 종가 ≥ 매도 주문가이면 → **당일 종가로 체결**
4. 수량 = `보유 × 매도 비율` (아래 표)
5. 같은 날 매도와 매수가 모두 체결될 수 있음
        """)
    with r2:
        st.markdown("##### 기준선 파라미터")
        st.dataframe(pd.DataFrame({
            "파라미터": ["저점 (일)", "고점 (일)", "분할수", "최소 매도율", "매수 IBS", "매도 IBS", "투자금 갱신"],
            "기준선": ["3", "3", "5", "50%", "15%", "80%", "10거래일"],
            "원본값": ["2", "5", "5", "50%", "15%", "80%", "10거래일"],
        }), hide_index=True, use_container_width=True)
        st.caption("기준선은 SOXL·TQQQ 두 종목과 앞·뒤 구간에서 고르게 좋았던 값입니다. "
                   "저점 2~5일 · 고점 3~5일 · 매수 IBS 10~20% 범위에서는 성과가 비슷합니다.")
    st.divider()

    st.subheader("⚖️ 가변 매도율 (진행률)")
    v1, v2 = st.columns(2)
    with v1:
        st.markdown("""
`매도 비율 = 최소매도율 + 진행률 × (1 − 최소매도율)`

`진행률 = 1 − 잔여 예수금 ÷ 사이클 투자금`

- **조금만 샀을 때**: 최소매도율만큼만 팔아 나머지로 수익을 더 노립니다.
- **많이 샀을 때**: 거의 전량을 팔아 낙폭을 줄입니다.
- 실현손익으로 예수금이 사이클 투자금보다 많으면 진행률은 0 으로 봅니다.
        """)
    with v2:
        st.markdown("##### 예시 (최소매도율 50% · 5분할)")
        st.dataframe(pd.DataFrame({
            "매수한 칸": ["1칸", "2칸", "3칸", "4칸", "5칸"],
            "진행률": ["20%", "40%", "60%", "80%", "100%"],
            "매도 비율": ["60%", "70%", "80%", "90%", "100%"],
        }), hide_index=True, use_container_width=True)
    st.divider()

    st.subheader("💰 투자금 갱신 (복리 시스템)")
    g1, g2 = st.columns(2)
    with g1:
        st.markdown("""
- **사이클 투자금** = 회당 매수 예산을 정하는 기준 금액
- 정해진 거래일(기본 10일)마다 그동안의 **실현손익을 100% 반영**합니다.
- 이익이 나면 다음 사이클의 회당 예산이 커지고, 손실이 나면 줄어듭니다.
- 자본 조정(입출금)은 그 날짜에 예수금과 사이클 투자금에 바로 더합니다.
        """)
    with g2:
        st.markdown("##### 복리 예시 (투자금 $10,000 · 5분할)")
        st.dataframe(pd.DataFrame({
            "시점": ["시작", "10거래일 뒤 (+$400 실현)", "20거래일 뒤 (−$150 실현)"],
            "사이클 투자금": ["$10,000", "$10,400", "$10,250"],
            "회당 예산": ["$2,000", "$2,080", "$2,050"],
        }), hide_index=True, use_container_width=True)
    st.divider()

    st.subheader("🔬 검증 결과 (기준선 · 수수료 편도 0.023%)")
    st.dataframe(pd.DataFrame([
        ("2010-04 ~ 2026-12 (전체)", "36.5% / −31.2% / 1.17", "25.6% / −22.9% / 1.12"),
        ("2010-04 ~ 2018-12", "18.8% / −27.2% / 0.69", "17.0% / −22.9% / 0.74"),
        ("2019-01 ~ 2026-12", "58.4% / −30.7% / 1.90", "35.8% / −15.4% / 2.32"),
        ("가상 3배 주가 (~2010-03, 닷컴 붕괴 · 금융위기)", "22.0% / −68.0% / 0.32", "15.3% / −67.5% / 0.23"),
        ("같은 기간 그냥 보유 (2010-04 ~)", "28.2% / −90.5% / 0.31", "36.7% / −81.8% / 0.45"),
        ("IBS 없이 저점·고점만 (장 시작 전 주문)", "28.2% / −46.8% / 0.60", "23.1% / −30.9% / 0.75"),
    ], columns=["구간", "SOXL (CAGR / MDD / Calmar)", "TQQQ (CAGR / MDD / Calmar)"]), hide_index=True, use_container_width=True)
    st.caption("가상 3배 주가는 지수(^SOX · ^NDX)의 일간 등락과 장중 고저를 3배로 늘린 근사치입니다 (운용보수·금리 미반영).")
    st.divider()

    # ── 성과 분석 ──
    st.subheader("📊 전략 성과 분석")
    st.markdown("사이드바의 파라미터와 기간 설정을 기반으로 성과를 분석합니다.")
    opts = ["📐 사이드바 설정값"] + [pr["label"] for pr in _PRESETS]
    sel = st.radio("파라미터 소스", opts, index=0, horizontal=True, key="ibs_intro_param_src")
    use_p = dict(p)
    if sel != opts[0]:
        use_p.update({k: _PRESETS[opts.index(sel) - 1][k] for k in _PKEYS})
    with st.expander("🔍 적용 파라미터 확인", expanded=False):
        st.markdown(f"**{p['ticker']}** — {_pdesc(use_p)}")
        st.caption(f"갱신주기 {int(use_p['renew'])}일 · 수수료 {use_p['fee'] * 100:.3f}% · "
                   f"기간 {p['start_date']} ~ {p['end_date']} · 자본 ${p['initial_capital']:,.0f}")
    if st.button("▶ 성과 분석 실행", type="primary", key="ibs_run_intro_perf"):
        with st.spinner("데이터 로드 및 분석 중..."):
            df = _load_ohlc(p["ticker"], str(p["end_date"]))
            if df.empty:
                st.error("⚠️ 데이터 로드 실패")
                return
            r = run_backtest(df, _ep(use_p), p["initial_capital"], start=str(p["start_date"]), end=str(p["end_date"]))
        if len(r["log"]):
            st.session_state["ibs_intro_bt"] = dict(r, capital=p["initial_capital"], ticker=p["ticker"], label=sel,
                                                    P=_ep(use_p), end=str(p["end_date"]))
            st.session_state.pop("ibs_sens_fig", None)
            st.session_state.pop("ibs_rob_res", None)
    res = st.session_state.get("ibs_intro_bt")
    if res:
        st.caption(f"📌 분석 기준: **{res['label']}** · {res['ticker']}")
        _render_perf(res, res["P"], _load_ohlc(res["ticker"], res["end"]))


# ══════════════════════════════════════════════
# 탭 5: DB 조회
# ══════════════════════════════════════════════
def render_db_tab(params=None):
    p = params or {}
    st.markdown("### DB — 일별 누적 기록")
    st.caption("백테스트 결과를 하루 한 줄씩 표시합니다. 고가·저가·IBS 와 그날의 주문가, 체결, 잔고가 들어 있습니다.")
    if st.button("DB 생성", type="primary", key="ibs_run_db"):
        df = _load_ohlc(p.get("ticker", "SOXL"), str(p.get("end_date", date.today())))
        if df.empty:
            st.error("⚠️ 데이터 로드 실패")
            return
        r = run_backtest(df, _ep(p), float(p.get("initial_capital", 10000)), start=str(p.get("start_date", "2010-04-01")),
                         end=str(p.get("end_date", date.today())))
        if not len(r["log"]):
            st.warning("결과가 없습니다. 날짜 범위를 확인하세요.")
        else:
            st.session_state["ibs_db_result"] = dict(r, ticker=p.get("ticker", "SOXL"), P=_ep(p))
    res = st.session_state.get("ibs_db_result")
    if not res:
        st.info("🔘 위 버튼을 눌러 DB를 생성하세요.")
        return
    log, state, tk, P = res["log"], res["state"], res["ticker"], res["P"]
    latest = log.iloc[-1]
    st.markdown(f"#### 최신 현황 — {pd.Timestamp(latest['날짜']).strftime('%Y-%m-%d')} | **{tk}** | IBS {latest['IBS']:.2f}")
    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric("종가", f"${latest['종가']:,.2f}")
    c2.metric("보유수량", f"{int(latest['보유수량']):,}주")
    c3.metric("총자산", f"${latest['총자산']:,.0f}")
    c4.metric("투자금", f"${latest['투자금']:,.0f}")
    c5.metric("예수금", f"${latest['예수금']:,.0f}")
    c6, c7, c8 = st.columns(3)
    c6.metric("누적실현", f"${latest['누적실현']:,.0f}")
    c7.metric("다음 저점 POINT", f"${state['lo_point']:,.2f}")
    c8.metric("다음 고점 POINT", f"${state['hi_point']:,.2f}")

    st.markdown("---")
    d1, d2 = st.columns([3, 2])
    with d1:
        st.markdown(f"#### 일별 {tk} 기록")
        show = _daily_table(log).iloc[::-1].reset_index(drop=True)
        st.dataframe(show, use_container_width=True, height=600, hide_index=True)
        st.caption(f"총 {len(show):,}거래일 기록 (최신순)")
    with d2:
        st.markdown("#### IBS 구간별 통계")
        px = log["종가"].to_numpy(float)
        nxt = np.append(px[1:] / px[:-1] - 1, np.nan) * 100
        bins = pd.cut(log["IBS"], [-0.01, 0.1, 0.2, 0.4, 0.6, 0.8, 0.9, 1.01],
                      labels=["~0.1", "0.1~0.2", "0.2~0.4", "0.4~0.6", "0.6~0.8", "0.8~0.9", "0.9~"])
        g = pd.DataFrame({"n": 1, "nxt": nxt}).groupby(bins.values, observed=False).agg(
            일수=("n", "sum"), 다음날평균=("nxt", "mean"), 다음날승률=("nxt", lambda v: (v > 0).mean() * 100)).reset_index()
        g.columns = ["IBS 구간", "일수", "다음 날 평균(%)", "다음 날 상승 비율(%)"]
        st.dataframe(g.style.format({"다음 날 평균(%)": "{:+.2f}", "다음 날 상승 비율(%)": "{:.1f}"}), hide_index=True,
                     use_container_width=True)
        st.caption("IBS 가 낮게 끝난 날일수록 다음 날 평균 등락이 높습니다 — 이 전략의 바탕이 되는 현상입니다.")
        st.markdown("#### 최근 60일 IBS")
        t = log.tail(60)
        fig = go.Figure(go.Bar(x=t["날짜"], y=t["IBS"],
                               marker_color=[_RED if v <= P["buy_ibs"] else _BLUE if v >= P["sell_ibs"] else "#BBB" for v in t["IBS"]]))
        fig.add_hline(y=P["buy_ibs"], line_dash="dot", line_color=_RED)
        fig.add_hline(y=P["sell_ibs"], line_dash="dot", line_color=_BLUE)
        fig.update_layout(height=260, margin=dict(l=40, r=10, t=10, b=30), yaxis_range=[0, 1])
        st.plotly_chart(fig, use_container_width=True, key="ibs_db_ibs")
        st.caption("빨강 = 매수 IBS 이하 · 파랑 = 매도 IBS 이상")

    st.markdown("#### 가이드 차트 — 종가와 저점·고점 POINT (최근 120일)")
    t = log.tail(120)
    c = pd.Series(log["종가"].to_numpy(float))
    lo = c.rolling(int(P["lo_n"])).min().shift(1).tail(120).values
    hi = c.rolling(int(P["hi_n"])).max().shift(1).tail(120).values
    fig = go.Figure()
    fig.add_trace(go.Scatter(x=t["날짜"], y=hi, name="고점 POINT", line=dict(color=_BLUE, width=1, dash="dot")))
    fig.add_trace(go.Scatter(x=t["날짜"], y=lo, name="저점 POINT", line=dict(color=_RED, width=1, dash="dot")))
    fig.add_trace(go.Scatter(x=t["날짜"], y=t["종가"], name="종가", line=dict(color="#333", width=1.5)))
    b, s = t[t["매수수량"] > 0], t[t["매도수량"] > 0]
    fig.add_trace(go.Scatter(x=b["날짜"], y=b["종가"], mode="markers", name="매수", marker=dict(color="red", size=8, symbol="triangle-up")))
    fig.add_trace(go.Scatter(x=s["날짜"], y=s["종가"], mode="markers", name="매도", marker=dict(color="blue", size=8, symbol="triangle-down")))
    fig.update_layout(height=420, legend=dict(orientation="h", y=1.08), margin=dict(l=50, r=20, t=30, b=30))
    st.plotly_chart(fig, use_container_width=True, key="ibs_db_guide")
    st.download_button("📥 전체 기록 CSV", _daily_table(log).to_csv(index=False).encode("utf-8-sig"),
                       file_name=f"IBS_{tk}_DB.csv", mime="text/csv", key="ibs_db_dl")


# ══════════════════════════════════════════════
# 탭 6: 개인 설정
# ══════════════════════════════════════════════
def render_settings_tab():
    st.subheader("⚙️ 개인 설정")
    cfg = _load_cfg()
    if _IS_CLOUD:
        if st.session_state.get("logged_in"):
            st.success("☁️ **Streamlit Cloud 실행 중** — 설정이 Google Sheets에 영구 저장됩니다.")
        else:
            st.warning("☁️ **Streamlit Cloud 실행 중** — 로그인 후 설정이 영구 저장됩니다.")
    else:
        st.success(f"🖥️ **로컬 PC 실행 중** — 설정이 `{_CFG_PATH}` 에 저장됩니다.")

    with st.container(border=True):
        t1, t2 = st.columns([3, 1])
        with t1:
            st.markdown("#### 💬 텔레그램 알림 설정")
            st.caption("IBS 매매 주문 기준값을 텔레그램으로 받을 수 있습니다 (주문표 탭의 '텔레그램 발송' 버튼).")
        with t2:
            with st.popover("❓ Chat ID & Bot Token 확인 방법", use_container_width=True):
                render_telegram_help_popover(strategy_name="IBS 매매", example_bot_display="IBS 매매 알림봇",
                                             example_bot_username="ibs_alert_bot", example_bot_username2="my_ibs_bot",
                                             test_button_label="📨 테스트 발송")
        c1, c2 = st.columns(2)
        chat = c1.text_input("텔레그램 Chat ID", value=cfg.get("tg_chat_id", ""), placeholder="예: 1234567890", key="ibs_tg_chat_id")
        token = c2.text_input("Bot Token", value=cfg.get("tg_token", ""), placeholder="예: 123456789:AAF...",
                              type="password", key="ibs_tg_token")
        auto = st.checkbox("🌅 장 시작 전 기준값 자동 발송 (평일 낮 12시)", value=bool(cfg.get("tg_auto", True)),
                           key="ibs_tg_auto",
                           help="계좌별로 저점·고점 POINT, 회당 매수 예산, 매도 수량, 주문가 식, 미리 걸어 둘 기본 주문을 보냅니다. "
                                "최종 LOC 주문가는 마감 직전 고가·저가로 정해집니다.")
        b1, b2, _ = st.columns([1, 1, 4])
        if b1.button("📨 테스트 발송", use_container_width=True, key="ibs_tg_test"):
            if not chat or not token:
                st.warning("Chat ID와 Bot Token을 먼저 입력해주세요.")
            else:
                out = _send_telegram(token, chat, "🕯️ <b>IBS 매매</b> 텔레그램 연결 테스트입니다.")
                (st.success if out.get("ok") else st.error)("✅ 발송 성공!" if out.get("ok") else f"발송 실패: {out.get('description')}")
        if b2.button("💾 저장하기", use_container_width=True, key="ibs_tg_save", type="primary"):
            if not chat or not token:
                st.warning("Chat ID와 Bot Token을 모두 입력해주세요.")
            else:
                cfg["tg_chat_id"], cfg["tg_token"], cfg["tg_auto"] = chat, token, bool(auto)
                _save_cfg(cfg)
                st.success("✅ 저장 완료!")
        st.caption("ℹ️ 자동 발송은 장 시작 전 기준값입니다. 마감 직전 최종 주문은 주문표 탭에서 고가·저가를 넣어 계산하세요. "
                   "체크를 바꾼 뒤에는 '저장하기'를 눌러야 반영됩니다.")

    st.write("")
    accounts = cfg.get("accounts", {}) if isinstance(cfg.get("accounts"), dict) else {}
    with st.container(border=True):
        g1, g2 = st.columns([3, 1])
        with g1:
            st.markdown("#### 🗂️ 구글 스프레드시트 연동")
            st.caption("IBS 매매 주문 기준값을 구글 스프레드시트로 전송하고, 일별 매매 기록을 누적합니다.")
        with g2:
            with st.popover("❓ 구글 스프레드시트 설정 방법", use_container_width=True):
                email = ""
                try:
                    email = _gs_client().auth.service_account_email
                except Exception:
                    pass
                st.markdown(
                    "**1. 스프레드시트 준비** — 새 스프레드시트를 만들거나 기존 것을 엽니다.\n\n"
                    "**2. 서비스 계정 공유** — 우측 상단 **공유** → 아래 이메일을 **편집자**로 추가합니다.\n\n"
                    + (f"`{email}`\n\n" if email else "(서비스 계정 이메일을 읽지 못했습니다 — 다른 전략의 설정 탭 도움말을 참고하세요)\n\n")
                    + "**3. URL 붙여넣기** — 주소창의 URL 을 아래에 넣고 **시트 연결 테스트** → **저장하기**.\n\n"
                    "**기록되는 탭**\n"
                    "- 계좌별 주문 탭 (아래에서 이름 지정): A1 부터 기준값(저점·고점 POINT · 회당 예산 · 매도 수량)과 LOC 주문. "
                    "평일 낮 12시에 장 시작 전 기준값으로 자동 갱신되고, 웹의 '주문 시트 전송'으로 마감 직전 주문을 덮어쓸 수 있습니다. "
                    "탭이 없으면 새로 만들고, 다른 내용이 있는 탭에는 쓰지 않습니다.\n"
                    "- `ibs_{계좌명}_매매기록`: 주문표를 불러올 때마다 새 날짜의 일별 기록이 추가됩니다.")
        gs_url = st.text_input("스프레드시트 URL", value=cfg.get("gs_url", ""),
                               placeholder="https://docs.google.com/spreadsheets/d/...", key="ibs_gs_url")
        st.caption("* 스프레드시트에 서비스 계정 이메일을 편집자로 공유해주세요. (우측 상단 도움말 참고)")
        st.markdown("##### 📋 계좌별 워크시트 매핑")
        gs_sheets = dict(cfg.get("gs_sheets") or {})
        sheet_in = {}
        if not accounts:
            st.info("등록된 계좌가 없습니다. 주문표 탭에서 먼저 계좌를 추가하세요.")
        else:
            st.caption("각 계좌의 주문 기준값을 전송할 워크시트(탭) 이름을 지정합니다. 없으면 자동 생성됩니다. "
                       "저장해 두면 평일 낮 12시에 장 시작 전 기준값으로 자동 갱신됩니다 (B2 = 상태 OK/ERROR · B4 = 주문일).")
            for an in accounts:
                sheet_in[an] = st.text_input(f"📊 {an}", value=gs_sheets.get(an, f"IBS_{an}"),
                                             placeholder=f"예: IBS_{an}", key=f"ibs_gs_sheet_{an}")
        k1, k2, k3 = st.columns(3)
        if k1.button("🔗 시트 연결 테스트", use_container_width=True, key="ibs_gs_test"):
            if not gs_url:
                st.warning("스프레드시트 URL을 먼저 입력해주세요.")
            else:
                try:
                    st.success(f"✅ 연결 성공! 스프레드시트: **{_gs_client().open_by_url(gs_url).title}**")
                except Exception as e:
                    st.error(f"❌ 연결 실패: {e}")
        if k2.button("📊 주문 시트 전송", use_container_width=True, key="ibs_gs_send", type="primary"):
            if not gs_url:
                st.warning("스프레드시트 URL을 먼저 입력해주세요.")
            elif not sheet_in:
                st.warning("⚠️ 등록된 계좌가 없습니다.")
            else:
                sent = skipped = 0
                with st.spinner("계좌별 주문 기준값 전송 중..."):
                    for i, an in enumerate(accounts):
                        ws_nm = sheet_in.get(an, "").strip()
                        res_i, plan_i = st.session_state.get(f"ibs_a{i}_result"), st.session_state.get(f"ibs_a{i}_plan")
                        if not ws_nm or res_i is None or plan_i is None:
                            skipped += 1
                            continue
                        try:
                            n = _write_orders_to_sheet(gs_url, ws_nm, an, res_i["ticker"], res_i["order_day"],
                                                       plan_i[0], res_i["P"], plan_i[1])
                            st.success(f"✅ [{an}] → '{ws_nm}' 탭에 기준값 + 주문 {n}건 전송 완료")
                            sent += 1
                        except Exception as e:
                            st.error(f"❌ [{an}] 전송 실패: {e}")
                if sent == 0 and skipped:
                    st.warning("⚠️ 주문표 탭에서 계좌별 '주문표 로드'를 먼저 실행해주세요.")
                elif skipped:
                    st.caption(f"ℹ️ 주문표가 없거나 시트명이 비어 있어 {skipped}개 계좌는 건너뜀")
        if k3.button("💾 저장하기 ", use_container_width=True, key="ibs_gs_save", type="primary"):
            if not gs_url:
                st.warning("스프레드시트 URL을 입력해주세요.")
            else:
                cfg["gs_url"] = gs_url.strip()
                cfg["gs_sheets"] = {an: v.strip() for an, v in sheet_in.items() if v.strip()}
                _save_cfg(cfg)
                st.success(f"✅ URL / 시트 매핑 {len(cfg['gs_sheets'])}건 저장 완료!")

    st.write("")
    with st.container(border=True):
        st.markdown("#### 🗂️ 등록 계좌")
        if accounts:
            rows = []
            for nm, a in accounts.items():
                ap = dict({k: DEFAULTS[k] for k in _PKEYS}, **(a.get("params") or {}))
                adj = sum(float(it.get("조정금액", 0)) for it in (a.get("capital_adj_history") or []))
                rows.append({"계좌": nm, "종목": a.get("ticker"), "시작일": a.get("os_start"),
                             "시작 자본": f"${float(a.get('os_capital', 0)):,.0f}", "자본 조정": f"${adj:+,.0f}" if adj else "-",
                             "프리셋": _match_preset(ap) or "커스텀", "파라미터": _pdesc(ap)})
            st.dataframe(pd.DataFrame(rows), hide_index=True, use_container_width=True)
        else:
            st.info("저장된 계좌가 없습니다. '오늘의 주문표' 탭에서 추가하세요.")

    st.write("")
    with st.container(border=True):
        st.markdown("#### 📋 파라미터 설정 관리")
        st.caption("현재 사이드바 파라미터를 확인하거나 설정 파일에 저장합니다.")
        ss = st.session_state
        cur = {"ticker": ss.get("ibs_ticker", "SOXL"), "lo_n": ss.get("ibs_lo_n", 3), "hi_n": ss.get("ibs_hi_n", 3),
               "split": ss.get("ibs_split", 5), "min_sell": ss.get("ibs_min_sell", 50.0), "buy_ibs": ss.get("ibs_buy_ibs", 15.0),
               "sell_ibs": ss.get("ibs_sell_ibs", 80.0), "renew": ss.get("ibs_renew", 10), "fee": ss.get("ibs_fee", 0.023),
               "initial_capital": ss.get("ibs_capital", 10000)}
        p1, p2 = st.columns(2)
        with p1:
            st.markdown("**현재 사이드바 파라미터** (비율은 %)")
            st.json(cur)
        with p2:
            st.markdown("**저장된 설정**")
            if cfg.get("params"):
                st.json(cfg["params"])
            else:
                st.info("아래 버튼으로 저장하면 여기에 표시됩니다.")
        if st.button("📥 현재 파라미터를 설정 파일에 저장", key="ibs_save_params_to_config"):
            cfg["params"] = cur
            _save_cfg(cfg)
            st.success("✅ 현재 사이드바 파라미터가 저장되었습니다.")
