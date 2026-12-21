"""
IBS 매매 (고점저점형) — UI

IBS = (종가 − 저가) ÷ (고가 − 저가). 마감 직전에 그날 고가·저가로 LOC 주문가를 정한다.
  매수가 = MAX(저가 + 매수IBS × (고가 − 저가), 최근 n일 최저 종가)
  매도가 = MIN(저가 + 매도IBS × (고가 − 저가), 최근 m일 최고 종가)
  매도 수량 = 보유 × (최소매도율 + 진행률 × (1 − 최소매도율))

- 엔진: ibs_engine.py (run_backtest · plan_today)
- 설정 저장: Cloud = users.ibs_config JSON 컬럼 / 로컬 = ~/.ibs/config.json
- 가격: 야후 무조정 OHLC (auto_adjust=False) + 장중 미확정 봉 제외
- 주문표의 보유 수량·예수금은 백테스트 모델 기준 (실제 값으로 바꿔 넣을 수 있음)
"""
from __future__ import annotations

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

from common.analysis import monthly_perf_table
from common.config import _IS_CLOUD
from common.data import filter_incomplete_today, next_trading_date
from ibs_engine import DEFAULTS, PRESETS, compute_stats, plan_today, run_backtest, yearly_returns

_CFG_DIR = os.path.join(os.path.expanduser("~"), ".ibs")
_CFG_PATH = os.path.join(_CFG_DIR, "config.json")
_CFG_COL = "ibs_config"
_TICKERS = ["SOXL", "TQQQ"]
_COL_STRAT, _COL_BH = "#e45756", "#888888"
_PKEYS = ("lo_n", "hi_n", "split", "min_sell", "buy_ibs", "sell_ibs", "renew")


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


@st.cache_data(show_spinner=False, ttl=3600)
def _cached_bt(df, p_json: str, capital: float, start_str: str, end_str: str):
    r = run_backtest(df, json.loads(p_json), capital, start=start_str, end=end_str)
    return r["log"], r["trades"], r["state"]


def _eparams(params: dict) -> dict:
    return {k: params[k] for k in (*_PKEYS, "fee", "sec") if k in params}


def _run(params: dict, df: pd.DataFrame, capital=None, start=None, end=None):
    return _cached_bt(df, json.dumps(_eparams(params), sort_keys=True),
                      float(capital if capital is not None else params["capital"]),
                      str(start or params["bt_start_date"]), str(end or params["bt_end_date"]))


def _stat_cards(items: list) -> str:
    boxes = []
    for label, value, sub in items:
        sub_html = f'<div style="font-size:12px; margin-top:5px; color:#888;">{sub}</div>' if sub else ""
        boxes.append(
            '<div style="flex:1 1 150px; min-width:140px; border:1px solid rgba(59,130,246,.4); '
            'border-radius:10px; padding:13px 8px 11px; text-align:center; background:rgba(59,130,246,.08);">'
            f'<div style="font-size:12.5px; color:#3b82f6; margin-bottom:6px;">{label}</div>'
            f'<div style="font-size:22px; font-weight:700; line-height:1.15;">{value}</div>{sub_html}</div>')
    return '<div style="display:flex; gap:10px; flex-wrap:wrap; margin:4px 0 12px 0;">' + "".join(boxes) + "</div>"


def _fmt_frame(d: pd.DataFrame, fmt: dict) -> pd.DataFrame:
    """표시용 문자열 표 — 빈 칸은 '-' (st.dataframe 은 Styler 의 na_rep 을 무시한다)."""
    out = pd.DataFrame(index=d.index)
    for c in d.columns:
        f = fmt.get(c)
        out[c] = [("-" if (v is None or (isinstance(v, float) and np.isnan(v)) or v is pd.NaT)
                   else (f.format(v) if f else str(v))) for v in d[c]]
    return out


# ══════════════════════════════════════════════
# 사이드바
# ══════════════════════════════════════════════
def _apply_preset():
    p = PRESETS.get(st.session_state.get("ibs_preset"))
    if not p:
        return
    st.session_state["ibs_lo_n"] = int(p["lo_n"])
    st.session_state["ibs_hi_n"] = int(p["hi_n"])
    st.session_state["ibs_split"] = int(p["split"])
    st.session_state["ibs_min_sell"] = float(p["min_sell"]) * 100
    st.session_state["ibs_buy_ibs"] = float(p["buy_ibs"]) * 100
    st.session_state["ibs_sell_ibs"] = float(p["sell_ibs"]) * 100
    st.session_state["ibs_renew"] = int(p["renew"])


def render_sidebar() -> dict:
    ss = st.session_state
    for k, v in (("ibs_lo_n", DEFAULTS["lo_n"]), ("ibs_hi_n", DEFAULTS["hi_n"]), ("ibs_split", DEFAULTS["split"]),
                 ("ibs_min_sell", DEFAULTS["min_sell"] * 100), ("ibs_buy_ibs", DEFAULTS["buy_ibs"] * 100),
                 ("ibs_sell_ibs", DEFAULTS["sell_ibs"] * 100), ("ibs_renew", DEFAULTS["renew"]),
                 ("ibs_fee", DEFAULTS["fee"] * 100), ("ibs_start", date(2010, 4, 1)), ("ibs_end", date.today()),
                 ("ibs_capital", 10000.0)):
        ss.setdefault(k, v)

    st.subheader("📌 종목 · 기간")
    ticker = st.selectbox("종목", _TICKERS, key="ibs_ticker")
    c1, c2 = st.columns(2)
    start = c1.date_input("시작일", key="ibs_start", min_value=date(2010, 3, 18))
    end = c2.date_input("종료일", key="ibs_end")
    capital = st.number_input("초기 투자금 ($)", min_value=100.0, step=1000.0, key="ibs_capital")

    st.subheader("🎚️ 파라미터")
    st.selectbox("프리셋", list(PRESETS), key="ibs_preset", on_change=_apply_preset,
                 help="기준선은 SOXL·TQQQ 공통값입니다. 분할수는 성과가 아니라 위험 크기를 조절합니다 "
                      "(SOXL 2010-04~ 기준 4분할 42.6% / −34.9% · 5분할 36.5% / −31.2% · 8분할 24.9% / −22.0%).")
    c1, c2 = st.columns(2)
    lo_n = c1.number_input("저점 (일)", 1, 20, key="ibs_lo_n", help="전일까지 n일 최저 종가 — 매수 주문가의 하한")
    hi_n = c2.number_input("고점 (일)", 1, 20, key="ibs_hi_n", help="전일까지 m일 최고 종가 — 매도 주문가의 상한")
    c1, c2 = st.columns(2)
    buy_ibs = c1.number_input("매수 IBS (%)", 0.0, 100.0, step=1.0, key="ibs_buy_ibs")
    sell_ibs = c2.number_input("매도 IBS (%)", 0.0, 100.0, step=1.0, key="ibs_sell_ibs")
    c1, c2 = st.columns(2)
    split = c1.number_input("분할수", 1, 40, key="ibs_split")
    min_sell = c2.number_input("최소 매도율 (%)", 1.0, 100.0, step=5.0, key="ibs_min_sell")
    c1, c2 = st.columns(2)
    renew = c1.number_input("투자금 갱신 (일)", 1, 250, key="ibs_renew", help="이 거래일마다 실현손익을 투자금에 반영")
    fee = c2.number_input("수수료 (%, 편도)", 0.0, 1.0, step=0.001, format="%.3f", key="ibs_fee")
    return dict(bt_ticker=ticker, bt_start_date=start, bt_end_date=end, bt_initial_capital=float(capital),
                capital=float(capital), lo_n=int(lo_n), hi_n=int(hi_n), split=int(split), min_sell=min_sell / 100,
                buy_ibs=buy_ibs / 100, sell_ibs=sell_ibs / 100, renew=int(renew), fee=fee / 100, sec=DEFAULTS["sec"])


def _pdesc(p: dict) -> str:
    return (f"저점 {p['lo_n']}일 · 고점 {p['hi_n']}일 · {p['split']}분할 · 최소매도율 {p['min_sell'] * 100:g}% · "
            f"매수 IBS {p['buy_ibs'] * 100:g}% · 매도 IBS {p['sell_ibs'] * 100:g}%")


# ══════════════════════════════════════════════
# 탭1: 백테스트
# ══════════════════════════════════════════════
def _fig_equity(log, ticker, capital, log_scale):
    px = log["종가"].to_numpy(float)
    fig = go.Figure()
    fig.add_trace(go.Scatter(x=log["날짜"], y=log["총자산"], name="IBS 매매", line=dict(color=_COL_STRAT, width=2)))
    fig.add_trace(go.Scatter(x=log["날짜"], y=px / px[0] * capital, name=f"{ticker} 보유",
                             line=dict(color=_COL_BH, width=1.2)))
    fig.update_layout(height=380, margin=dict(l=10, r=10, t=30, b=10), title="총자산", hovermode="x unified",
                      legend=dict(orientation="h", y=1.08, x=0), yaxis_type="log" if log_scale else "linear")
    return fig


def _fig_dd(log, capital):
    eq = log["총자산"].to_numpy(float)
    px = log["종가"].to_numpy(float)
    fig = go.Figure()
    fig.add_trace(go.Scatter(x=log["날짜"], y=(eq / np.maximum(np.maximum.accumulate(eq), capital) - 1) * 100,
                             name="IBS 매매", line=dict(color=_COL_STRAT, width=1.5), fill="tozeroy"))
    fig.add_trace(go.Scatter(x=log["날짜"], y=(px / np.maximum.accumulate(px) - 1) * 100, name="보유",
                             line=dict(color=_COL_BH, width=1)))
    fig.update_layout(height=260, margin=dict(l=10, r=10, t=30, b=10), title="낙폭 (%)", hovermode="x unified",
                      legend=dict(orientation="h", y=1.1, x=0))
    return fig


def _fig_invest(log):
    fig = go.Figure()
    fig.add_trace(go.Scatter(x=log["날짜"], y=log["평가금"] / log["총자산"] * 100, name="주식 비중",
                             line=dict(color="#3b82f6", width=1), fill="tozeroy"))
    fig.update_layout(height=220, margin=dict(l=10, r=10, t=30, b=10), title="주식 비중 (%)", yaxis_range=[0, 100])
    return fig


def render_backtest_tab(params: dict):
    ticker, capital = params["bt_ticker"], params["capital"]
    with st.spinner(f"{ticker} 가격 데이터 로드 중..."):
        df = _load_ohlc(ticker, str(params["bt_end_date"]))
    if df.empty:
        st.error(f"{ticker} 가격 데이터를 불러오지 못했습니다. 잠시 후 다시 시도해주세요.")
        return
    log, trades, _ = _run(params, df)
    if log.empty:
        st.error("백테스트 구간에 데이터가 없습니다. 시작일/종료일을 확인하세요.")
        return
    st.caption(f"데이터: {pd.Timestamp(log['날짜'].iloc[0]).date()} ~ {pd.Timestamp(log['날짜'].iloc[-1]).date()} "
               f"({len(log):,} 거래일 · 무조정 OHLC) · {_pdesc(params)} · 마감 직전 LOC 주문이 그대로 체결된다고 가정")
    s = compute_stats(log, capital)
    px = log["종가"].to_numpy(float)
    yrs = (pd.Timestamp(log["날짜"].iloc[-1]) - pd.Timestamp(log["날짜"].iloc[0])).days / 365
    bh_cagr = ((px[-1] / px[0]) ** (1 / yrs) - 1) * 100 if yrs > 0 else 0.0
    bh_mdd = (px / np.maximum.accumulate(px) - 1).min() * 100
    sells = trades[trades["구분"] == "매도"]
    win = (sells["실현손익"] > 0).mean() * 100 if len(sells) else 0.0
    st.markdown(_stat_cards([
        ("CAGR", f"{s['CAGR']:.1f}%", f"보유 {bh_cagr:.1f}%"),
        ("MDD", f"{s['MDD']:.1f}%", f"보유 {bh_mdd:.1f}%"),
        ("Calmar", f"{s['Calmar']:.2f}", "CAGR ÷ |MDD|"),
        ("총수익률", f"{s['수익률']:,.0f}%", f"최종 ${s['최종자산']:,.0f}"),
        ("거래", f"{len(trades):,}회", f"연 {len(trades) / yrs:.0f}회" if yrs > 0 else ""),
        ("매도 승률", f"{win:.1f}%", f"매도 {len(sells):,}회"),
    ]), unsafe_allow_html=True)

    log_scale = st.toggle("로그 스케일", value=True, key="ibs_logscale")
    st.plotly_chart(_fig_equity(log, ticker, capital, log_scale), use_container_width=True, key="ibs_ch_eq")
    st.plotly_chart(_fig_dd(log, capital), use_container_width=True, key="ibs_ch_dd")
    st.plotly_chart(_fig_invest(log), use_container_width=True, key="ibs_ch_inv")

    st.subheader("연도별 수익률")
    y = yearly_returns(log, capital)
    st.dataframe(_fmt_frame(y, {"연도": "{:.0f}", "수익률(%)": "{:+.1f}", "연중 낙폭(%)": "{:.1f}", "보유 수익률(%)": "{:+.1f}"}),
                 hide_index=True, use_container_width=True, height=min(38 + 35 * len(y), 640), key="ibs_tbl_year")
    st.caption("수익률은 전년 말 대비 · 첫 해는 시작 자본 대비입니다.")

    st.subheader("📅 월별 수익률")
    eq = pd.Series(log["총자산"].to_numpy(float), index=pd.to_datetime(log["날짜"]))
    st.markdown(monthly_perf_table(eq, vmax=15.0, card=True), unsafe_allow_html=True)

    with st.expander("📜 체결 내역 (최신순)"):
        t = trades.iloc[::-1].copy()
        t["날짜"] = pd.to_datetime(t["날짜"]).dt.date
        st.dataframe(_fmt_frame(t, {"수량": "{:,.0f}", "가격": "{:,.2f}", "금액": "{:,.0f}", "실현손익": "{:+,.0f}",
                                    "매도비율": "{:.0f}%"}),
                     hide_index=True, use_container_width=True, height=420)
    with st.expander("📜 일별 로그 (최신순)"):
        show = log.iloc[::-1].copy()
        show["날짜"] = pd.to_datetime(show["날짜"]).dt.date
        st.dataframe(_fmt_frame(show.head(500), _LOG_FMT), hide_index=True, use_container_width=True, height=420)
        st.download_button("⬇️ 일별 로그 CSV", show.to_csv(index=False).encode("utf-8-sig"),
                           file_name=f"IBS_{ticker}_log.csv", mime="text/csv", key="ibs_dl_log")


_LOG_FMT = {"고가": "{:,.2f}", "저가": "{:,.2f}", "종가": "{:,.2f}", "IBS": "{:.2f}", "매수주문가": "{:,.2f}",
            "매도주문가": "{:,.2f}", "매수수량": "{:,.0f}", "매도수량": "{:,.0f}", "보유수량": "{:,.0f}", "평단": "{:,.2f}",
            "예수금": "{:,.0f}", "평가금": "{:,.0f}", "총자산": "{:,.0f}", "투자금": "{:,.0f}", "진행률": "{:.0f}%",
            "실현손익": "{:+,.0f}"}


# ══════════════════════════════════════════════
# 탭2: 파라미터 최적화 (2축 격자)
# ══════════════════════════════════════════════
_OPT_AXES = {
    "저점 (일)": ("lo_n", [1, 2, 3, 4, 5, 7]),
    "고점 (일)": ("hi_n", [2, 3, 4, 5, 7, 10]),
    "분할수": ("split", [3, 4, 5, 6, 8, 10]),
    "최소 매도율": ("min_sell", [0.25, 0.4, 0.5, 0.6, 0.75, 1.0]),
    "매수 IBS": ("buy_ibs", [0.05, 0.10, 0.15, 0.20, 0.25, 0.30]),
    "매도 IBS": ("sell_ibs", [0.65, 0.70, 0.75, 0.80, 0.85, 0.90]),
}


def render_optimization_tab(params: dict):
    st.caption("손잡이 두 개를 골라 격자로 돌려 봅니다. 한 칸만 뾰족하게 좋은 값보다 주변이 고르게 좋은 값을 고르세요. "
               "나머지 손잡이는 사이드바 값을 씁니다.")
    names = list(_OPT_AXES)
    c1, c2, c3 = st.columns(3)
    ax = c1.selectbox("가로 축", names, index=0, key="ibs_opt_x")
    ay = c2.selectbox("세로 축", names, index=1, key="ibs_opt_y")
    metric = c3.selectbox("지표", ["Calmar", "CAGR", "MDD"], key="ibs_opt_metric")
    if ax == ay:
        st.info("서로 다른 축을 고르세요.")
        return
    if not st.button("▶ 실행", key="ibs_opt_run", type="primary"):
        return
    df = _load_ohlc(params["bt_ticker"], str(params["bt_end_date"]))
    if df.empty:
        st.error("가격 데이터를 불러오지 못했습니다.")
        return
    (kx, vx), (ky, vy) = _OPT_AXES[ax], _OPT_AXES[ay]
    z = np.full((len(vy), len(vx)), np.nan)
    bar = st.progress(0.0)
    for n, (j, i) in enumerate(itertools.product(range(len(vy)), range(len(vx)))):
        p = dict(_eparams(params), **{kx: vx[i], ky: vy[j]})
        r = run_backtest(df, p, params["capital"], start=str(params["bt_start_date"]), end=str(params["bt_end_date"]))
        if len(r["log"]):
            z[j, i] = compute_stats(r["log"], params["capital"])[metric]
        bar.progress((n + 1) / (len(vx) * len(vy)))
    bar.empty()
    lab = lambda k, v: f"{v * 100:g}%" if k in ("min_sell", "buy_ibs", "sell_ibs") else f"{v}"
    fig = go.Figure(go.Heatmap(z=z, x=[lab(kx, v) for v in vx], y=[lab(ky, v) for v in vy],
                               colorscale="Blues" if metric != "MDD" else "Reds_r",
                               text=np.round(z, 2 if metric == "Calmar" else 1), texttemplate="%{text}",
                               colorbar=dict(title=metric)))
    fig.update_layout(height=460, margin=dict(l=10, r=10, t=40, b=10), xaxis_title=ax, yaxis_title=ay,
                      xaxis_type="category", yaxis_type="category",
                      title=f"{params['bt_ticker']} · {metric} ({params['bt_start_date']} ~ {params['bt_end_date']})")
    st.plotly_chart(fig, use_container_width=True, key="ibs_opt_heat")


# ══════════════════════════════════════════════
# 탭3: 오늘의 주문표
# ══════════════════════════════════════════════
def _accounts(cfg: dict) -> dict:
    a = cfg.get("accounts")
    return a if isinstance(a, dict) else {}


def render_ordersheet_tab(params: dict):
    cfg = _load_cfg()
    accts = _accounts(cfg)
    st.caption("IBS 매매는 **마감 10~15분 전**에 그날 고가·저가로 주문가를 정해 LOC(종가 지정가) 주문을 냅니다. "
               "낮 12시 자동 발송 대상이 아닙니다. 보유 수량·예수금은 시작일부터 규칙대로 매매했다고 본 모델 값입니다.")

    with st.expander("➕ 계좌 추가", expanded=not accts):
        c1, c2, c3, c4 = st.columns(4)
        name = c1.text_input("계좌 이름", key="ibs_new_name")
        tk = c2.selectbox("종목", _TICKERS, key="ibs_new_ticker")
        sd = c3.date_input("시작일 (첫 주문일)", value=next_trading_date(), key="ibs_new_start")
        cap = c4.number_input("시작 자본 ($)", min_value=100.0, value=10000.0, step=1000.0, key="ibs_new_cap")
        st.caption(f"파라미터는 지금 사이드바 값으로 저장됩니다 — {_pdesc(params)} · 수수료 {params['fee'] * 100:.3f}%")
        if st.button("저장", key="ibs_new_save"):
            nm = name.strip()
            if not nm:
                st.warning("계좌 이름을 입력하세요.")
            elif nm in accts:
                st.warning("같은 이름의 계좌가 이미 있습니다.")
            else:
                accts[nm] = dict(ticker=tk, os_start=str(sd), os_capital=float(cap),
                                 params={k: params[k] for k in (*_PKEYS, "fee", "sec")})
                cfg["accounts"] = accts
                _save_cfg(cfg)
                st.success(f"'{nm}' 계좌를 저장했습니다.")
                st.rerun()

    if not accts:
        st.info("계좌를 추가하면 오늘의 주문 기준값이 표시됩니다.")
        return
    for i, (nm, a) in enumerate(accts.items()):
        st.markdown("---")
        _render_account(nm, a, cfg, i)


def _render_account(name: str, a: dict, cfg: dict, idx: int):
    tk, P = a.get("ticker", "SOXL"), dict(DEFAULTS, **(a.get("params") or {}))
    cap, start = float(a.get("os_capital", 10000.0)), str(a.get("os_start"))
    st.markdown(f"#### 💼 {name} · {tk}")
    st.caption(f"시작 {start} · 시작 자본 ${cap:,.0f} · {_pdesc(P)}")
    df = _load_ohlc(tk, str(date.today()))
    if df.empty:
        st.error(f"{tk} 가격 데이터를 불러오지 못했습니다.")
        return
    order_day = next_trading_date()
    last_day = df.index[-1].date()
    gap = int(np.busday_count(last_day, order_day))
    if gap > 1:
        st.error(f"⛔ 최신 종가가 {last_day} 까지만 있습니다 (주문일 {order_day}). 저점·고점이 낡은 값일 수 있어 "
                 "주문 계산을 멈췄습니다. 잠시 후 새로고침하세요.")
        return
    log, trades, state = _cached_bt(df, json.dumps({k: P[k] for k in (*_PKEYS, "fee", "sec")}, sort_keys=True),
                                    cap, start, str(date.today()))
    if pd.Timestamp(start) > df.index[-1]:
        state = dict(cash=cap, shares=0, cost=0.0, cyc=cap, pend=0.0, days=0, last_date=df.index[-1],
                     lo_point=float(df["Close"].iloc[-int(P["lo_n"]):].min()),
                     hi_point=float(df["Close"].iloc[-int(P["hi_n"]):].max()), last_close=float(df["Close"].iloc[-1]))
    total = state["cash"] + state["shares"] * state["last_close"]
    st.markdown(_stat_cards([
        ("총자산 (모델)", f"${total:,.0f}", f"수익률 {(total / cap - 1) * 100:+.1f}%"),
        ("보유 수량", f"{state['shares']:,}주", (f"평단 ${state['cost'] / state['shares']:,.2f}" if state["shares"] else "보유 없음")),
        ("예수금", f"${state['cash']:,.0f}", f"사이클 투자금 ${state['cyc']:,.0f}"),
        ("전일 종가", f"${state['last_close']:,.2f}", f"{last_day}"),
    ]), unsafe_allow_html=True)

    c1, c2 = st.columns(2)
    use_real = c1.toggle("실제 보유 수량·예수금으로 계산", key=f"ibs_real_{idx}",
                         help="실제 체결이 모델과 달라졌을 때 사용합니다. 저점·고점·사이클 투자금은 모델 값을 그대로 씁니다.")
    sh_in = ca_in = None
    if use_real:
        cc1, cc2 = st.columns(2)
        sh_in = int(cc1.number_input("실제 보유 수량", min_value=0, value=int(state["shares"]), key=f"ibs_rsh_{idx}"))
        ca_in = float(cc2.number_input("실제 예수금 ($)", min_value=0.0, value=float(round(state["cash"], 2)),
                                       key=f"ibs_rca_{idx}"))

    pre = plan_today(state, P, shares=sh_in, cash=ca_in)
    st.markdown(f"##### 📌 {order_day} 주문 기준값 (장 시작 전 확정)")
    st.dataframe(pd.DataFrame([
        ("저점 POINT", f"${pre['lo_point']:,.2f}", f"전일까지 {int(P['lo_n'])}일 최저 종가 — 매수 주문가의 하한"),
        ("고점 POINT", f"${pre['hi_point']:,.2f}", f"전일까지 {int(P['hi_n'])}일 최고 종가 — 매도 주문가의 상한"),
        ("회당 매수 예산", f"${pre['budget']:,.0f}", f"사이클 투자금 ÷ {int(P['split'])} (잔여 예수금 한도)"),
        ("매도 비율", f"{pre['sell_ratio'] * 100:.0f}%", f"진행률 {pre['progress'] * 100:.0f}% → 매도 수량 {pre['sell_qty']:,}주"),
    ], columns=["항목", "값", "설명"]), hide_index=True, use_container_width=True)

    st.markdown(f"- 매수 주문가 (LOC) = `MAX(저가 + {P['buy_ibs'] * 100:g}% × (고가 − 저가), {pre['lo_point']:,.2f})` — 종가가 이 값 이하면 체결\n"
                f"- 매도 주문가 (LOC) = `MIN(저가 + {P['sell_ibs'] * 100:g}% × (고가 − 저가), {pre['hi_point']:,.2f})` — 종가가 이 값 이상이면 체결")
    st.markdown("##### 🕓 마감 직전 — 당일 고가·저가 입력")
    hk, lk = f"ibs_h_{idx}", f"ibs_l_{idx}"
    st.session_state.setdefault(hk, 0.0)
    st.session_state.setdefault(lk, 0.0)
    b1, b2 = st.columns([1, 3])
    if b1.button("현재 고가·저가 불러오기", key=f"ibs_live_{idx}"):
        lv = _live_hl(tk)
        if lv:
            st.session_state[hk], st.session_state[lk] = round(lv["high"], 4), round(lv["low"], 4)
            st.session_state[f"ibs_lvmsg_{idx}"] = f"{lv['date']} 장중 값 · 현재가 ${lv['last']:,.2f} · {lv['at']} KST 조회 (야후, 지연될 수 있음)"
        else:
            st.session_state[f"ibs_lvmsg_{idx}"] = "오늘 장중 봉이 아직 없습니다 (장 시작 전이거나 휴장)."
    if st.session_state.get(f"ibs_lvmsg_{idx}"):
        b2.caption(st.session_state[f"ibs_lvmsg_{idx}"])
    c1, c2 = st.columns(2)
    hi = c1.number_input("당일 고가 ($)", min_value=0.0, step=0.01, format="%.4f", key=hk)
    lo = c2.number_input("당일 저가 ($)", min_value=0.0, step=0.01, format="%.4f", key=lk)
    if hi > 0 and lo > 0 and hi >= lo:
        pl = plan_today(state, P, high=hi, low=lo, shares=sh_in, cash=ca_in)
        rows = []
        if pl["buy_qty"] and pl["buy_qty"] > 0:
            src = "저점 POINT" if pl["buy_px"] > pl["buy_ibs_px"] else "IBS 가격"
            rows.append(("매수", "LOC", f"${np.floor(pl['buy_px'] * 100) / 100:,.2f}", f"{pl['buy_qty']:,}주",
                         f"{src} 적용 (IBS 가격 ${pl['buy_ibs_px']:,.2f})"))
        else:
            rows.append(("매수", "-", "-", "-", "예수금 없음"))
        if pl["sell_qty"] > 0:
            src = "고점 POINT" if pl["sell_px"] < pl["sell_ibs_px"] else "IBS 가격"
            rows.append(("매도", "LOC", f"${np.ceil(pl['sell_px'] * 100) / 100:,.2f}", f"{pl['sell_qty']:,}주",
                         f"{src} 적용 (IBS 가격 ${pl['sell_ibs_px']:,.2f}) · 보유의 {pl['sell_ratio'] * 100:.0f}%"))
        else:
            rows.append(("매도", "-", "-", "-", "보유 없음"))
        st.dataframe(pd.DataFrame(rows, columns=["구분", "주문", "주문가", "수량", "비고"]), hide_index=True,
                     use_container_width=True)
        st.caption("주문가는 매수 내림 · 매도 올림(센트)으로 표시합니다. 입력 후 고가·저가가 더 벌어지면 주문가가 달라지니 "
                   "마감에 최대한 가깝게 계산하세요. 매수·매도가 같은 날 모두 체결될 수도 있습니다.")
    elif hi > 0 or lo > 0:
        st.warning("고가는 저가보다 크거나 같아야 합니다.")

    if len(log):
        st.markdown("##### 📋 일별 매매 상세표 (최근 40일 · 모델)")
        d = log.tail(40).iloc[::-1].copy()
        d["날짜"] = pd.to_datetime(d["날짜"]).dt.date
        st.dataframe(_fmt_frame(d, _LOG_FMT), hide_index=True, use_container_width=True, height=min(38 + 35 * len(d), 420))
    with st.expander("🗑️ 계좌 삭제"):
        if st.checkbox(f"'{name}' 계좌를 삭제합니다", key=f"ibs_delchk_{idx}") and st.button("삭제", key=f"ibs_del_{idx}"):
            cfg.get("accounts", {}).pop(name, None)
            _save_cfg(cfg)
            st.rerun()


# ══════════════════════════════════════════════
# 탭4: 전략 소개
# ══════════════════════════════════════════════
def render_intro_tab(params: dict):
    st.markdown("""
### 📐 IBS 매매란

**IBS** 는 그날 종가가 하루 변동폭의 어디에서 끝났는지를 0~1로 나타낸 값입니다.

`IBS = (종가 − 저가) ÷ (고가 − 저가)` — 0 이면 저가에서 마감, 1 이면 고가에서 마감

저가 근처에서 끝난 날(매도세가 강했던 날) 사서, 고가 근처에서 끝난 날(매수세가 강했던 날) 파는 단기 되돌림 매매입니다.
여기에 최근 며칠의 종가 저점·고점을 함께 써서 주문가를 정합니다.

### 🧮 규칙

| 구분 | 주문가 (LOC) | 수량 |
|---|---|---|
| 매수 | **MAX**(저가 + 매수IBS × (고가 − 저가), 최근 n일 최저 종가) | (사이클 투자금 ÷ 분할수) ÷ 주문가 |
| 매도 | **MIN**(저가 + 매도IBS × (고가 − 저가), 최근 m일 최고 종가) | 보유 × (최소매도율 + 진행률 × (1 − 최소매도율)) |

- **진행률** = 1 − 잔여 예수금 ÷ 사이클 투자금. 많이 샀을수록 한 번에 많이 팔아 위험을 줄입니다.
- **사이클 투자금**은 정해진 거래일(기본 10일)마다 실현손익을 반영해 갱신합니다.
- 매도 주문가는 매수 단가와 무관합니다. 평단을 기다리지 않고 그날의 위치만 보고 팝니다.

### ⏰ 주문 시점

IBS 는 종가가 나와야 확정됩니다. 그래서 **마감 10~15분 전**의 고가·저가가 마감까지 유지된다고 보고 주문가를 계산해
LOC 주문을 냅니다. 저점·고점·회당 예산·매도 비율은 장 시작 전에 이미 정해지므로, 마감 직전에는 고가·저가 두 값만 넣으면 됩니다.
""")
    st.markdown("### 📊 검증 결과 (기준선 · 수수료 편도 0.023%)")
    st.dataframe(pd.DataFrame([
        ("2010-04 ~ 2026-12 (전체)", "36.5% / −31.2% / 1.17", "25.6% / −22.9% / 1.12"),
        ("2010-04 ~ 2018-12", "18.8% / −27.2% / 0.69", "17.0% / −22.9% / 0.74"),
        ("2019-01 ~ 2026-12", "58.4% / −30.7% / 1.90", "35.8% / −15.4% / 2.32"),
        ("가상 3배 주가 (~2010-03, 닷컴 붕괴 · 금융위기)", "22.0% / −68.0% / 0.32", "15.3% / −67.5% / 0.23"),
        ("같은 기간 그냥 보유 (2010-04 ~)", "28.2% / −90.5% / 0.31", "36.7% / −81.8% / 0.45"),
    ], columns=["구간", "SOXL (CAGR / MDD / Calmar)", "TQQQ (CAGR / MDD / Calmar)"]), hide_index=True, use_container_width=True)
    st.markdown("""
### ⚠️ 알아 둘 점

- **마감 직전 주문이 필수입니다.** IBS 부분을 빼고 저점·고점만 쓰면(장 시작 전 주문) Calmar 가 SOXL 0.60 · TQQQ 0.75 로 떨어집니다.
- **거래가 연 약 200회입니다.** 체결 오차가 편도 0.1% 면 CAGR 이 약 4%p 낮아집니다.
- **긴 하락장에 약합니다.** 분할을 다 채운 뒤 계속 내려가면 막을 장치가 없어, 닷컴 붕괴가 들어간 가상 구간에서는 MDD 가 −68% 였습니다.
  2010년 이후의 MDD −31% 는 급락 후 반등이 빨랐던 시기의 숫자입니다.
- **분할수는 위험 크기 조절입니다.** 4분할부터 10분할까지 Calmar 는 1.1~1.2 로 비슷하고 수익과 낙폭이 함께 움직입니다.
- **기준선은 SOXL·TQQQ 공통값입니다.** 저점 2~5일 · 고점 3~5일 · 매수 IBS 10~20% 범위에서는 성과가 비슷했습니다.
- 모드(200일선) 전환, 변동성 정규화, 최대 보유기간 청산 등 350여 가지 변형을 시험했지만 기준선보다 일관되게 나은 것은 없었습니다.
""")


# ══════════════════════════════════════════════
# 탭5: 개인 설정
# ══════════════════════════════════════════════
def render_settings_tab():
    cfg = _load_cfg()
    where = "Google Sheets `users.ibs_config`" if _IS_CLOUD else f"`{_CFG_PATH}`"
    st.caption(f"설정 저장 위치: {where}")
    accts = _accounts(cfg)
    if not accts:
        st.info("저장된 계좌가 없습니다. '오늘의 주문표' 탭에서 추가하세요.")
        return
    rows = []
    for nm, a in accts.items():
        P = dict(DEFAULTS, **(a.get("params") or {}))
        rows.append((nm, a.get("ticker"), a.get("os_start"), f"${float(a.get('os_capital', 0)):,.0f}", _pdesc(P),
                     f"{P['fee'] * 100:.3f}%"))
    st.dataframe(pd.DataFrame(rows, columns=["계좌", "종목", "시작일", "시작 자본", "파라미터", "수수료"]),
                 hide_index=True, use_container_width=True)
    st.caption("계좌의 파라미터는 저장 시점의 사이드바 값으로 고정됩니다. 바꾸려면 계좌를 지우고 다시 만드세요 "
               "(바꾸면 시작일부터 다시 계산되어 모델 보유 내역이 달라집니다).")
