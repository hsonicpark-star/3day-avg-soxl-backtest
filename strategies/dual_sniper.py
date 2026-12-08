"""
strategies/dual_sniper.py — Dual Sniper Pro 전략 모듈

종목: SOXL (3x 레버리지 ETF)
구조: 공격/방어 2모드 슬롯(티어) 기반 그리드 매매 (스프레드시트 역설계, 엔진 검증 완료)
모드: SOXL 주간 wRSI 기반 원전략 규칙 (역설계, 562주 100% 일치) + 원본시트/수동 오버라이드

인터페이스: DSS 패턴 (자체 사이드바)
- render_sidebar() → params dict
- render_backtest_tab(params)
- render_optimization_tab(params)
- render_ordersheet_tab(params)
- render_intro_tab(params)  — 통합앱은 render_intro_tab() 호출
- render_db_tab(params)
- render_settings_tab()
"""

import streamlit as st
import pandas as pd
import numpy as np
import plotly.graph_objects as go
import plotly.express as px
from plotly.subplots import make_subplots
import json
import os
import sys
import itertools
import requests
from datetime import datetime, timedelta

_root_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _root_dir not in sys.path:
    sys.path.insert(0, _root_dir)

from dual_sniper_engine import (
    DualSniperParams, run_backtest, compute_metrics,
    load_price_data, build_auto_mode_map, build_today_orders,
    build_original_mode_map, load_original_modes, next_trading_days,
)
from common.config import _IS_CLOUD

# ──────────────────────────────────────────────
# 설정 경로 (로컬: ~/.dual_sniper/)
# ──────────────────────────────────────────────
_DS_CONFIG_DIR = os.path.join(os.path.expanduser("~"), ".dual_sniper")
_DS_CONFIG_PATH = os.path.join(_DS_CONFIG_DIR, "config.json")

# 모드 공유 중앙 시트 설정 (committed: 모든 유저 공통). 관리자만 쓰기, 전체 읽기.
_SHARE_FILE = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                           "dual_sniper_share.json")


def _share_cfg():
    try:
        with open(_SHARE_FILE, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return {}


def _is_ds_owner():
    """원본 실계좌 시트 연동(원시주문 열람·역산·공유)을 할 수 있는 운영자인지.
    share.json 의 'owner'(로그인 아이디)와 현재 로그인 유저가 일치할 때만 True.
    owner 미설정 시: 하위호환으로 누구나 자기 시트 URL을 직접 넣어 쓸 수 있게 True."""
    owner = str(_share_cfg().get("owner", "")).strip()
    if not owner:
        return True
    return str(st.session_state.get("username", "")).strip() == owner


@st.cache_data(ttl=300, show_spinner=False)
def _load_shared_modes():
    """중앙 공유 시트의 일별 모드(번들 이후) → {date_str: mode}. 미설정/실패 시 {}."""
    cfg = _share_cfg()
    url, tab = cfg.get("url", ""), cfg.get("tab", "모드공유")
    if not url:
        return {}
    try:
        from common.config import _get_gspread_client
        ws = _get_gspread_client().open_by_url(url).worksheet(tab)
        out = {}
        for row in ws.get_all_values()[1:]:
            if len(row) >= 2 and row[0].strip() and row[1].strip() in ("공격", "방어"):
                out[row[0].strip()] = row[1].strip()
        return out
    except Exception:
        return {}


def _save_shared_mode(date_str, mode):
    """중앙 공유 시트에 오늘 모드 기록 (관리자). (성공여부, 메시지)."""
    cfg = _share_cfg()
    url, tab = cfg.get("url", ""), cfg.get("tab", "모드공유")
    if not url:
        return False, "공유 시트가 설정되지 않았습니다 (dual_sniper_share.json)."
    try:
        from common.config import _get_gspread_client
        sh = _get_gspread_client().open_by_url(url)
        try:
            ws = sh.worksheet(tab)
        except Exception:
            ws = sh.add_worksheet(title=tab, rows=3000, cols=4)
            ws.append_row(["date", "mode", "기록시각"])
        existing = {r[0] for r in ws.get_all_values()[1:] if r}
        if date_str in existing:
            return True, "이미 기록됨"
        from datetime import datetime as _dt
        ws.append_row([date_str, mode, _dt.now().strftime("%Y-%m-%d %H:%M")])
        try:
            _load_shared_modes.clear()
        except Exception:
            pass
        return True, "기록 완료"
    except Exception as e:
        return False, str(e)


def _load_ds_config() -> dict:
    if _IS_CLOUD and st.session_state.get("logged_in"):
        raw = st.session_state.get("user_settings", {}).get("dual_sniper_config", "")
        if raw:
            try:
                cfg = json.loads(raw) if isinstance(raw, str) else raw
                return cfg if isinstance(cfg, dict) else {}
            except Exception:
                pass
        return {}
    if os.path.exists(_DS_CONFIG_PATH):
        try:
            with open(_DS_CONFIG_PATH, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            return {}
    return {}


def _save_ds_config(cfg: dict):
    try:
        os.makedirs(_DS_CONFIG_DIR, exist_ok=True)
        with open(_DS_CONFIG_PATH, "w", encoding="utf-8") as f:
            json.dump(cfg, f, ensure_ascii=False, indent=2)
    except Exception:
        pass
    if _IS_CLOUD and st.session_state.get("logged_in"):
        try:
            cfg_json = json.dumps(cfg, ensure_ascii=False)
            st.session_state.setdefault("user_settings", {})["dual_sniper_config"] = cfg_json
            from common.auth import _save_user_settings_to_sheet
            _save_user_settings_to_sheet(st.session_state.username,
                                         {"dual_sniper_config": cfg_json})
        except Exception:
            pass


# ──────────────────────────────────────────────
# 데이터 캐싱 (auto_adjust=False raw — 검증과 일치)
# ──────────────────────────────────────────────

@st.cache_data(show_spinner="SOXL 데이터 로딩...", ttl=300)
def get_soxl_data():
    df = load_price_data("SOXL", "2009-01-01", "2027-01-01")
    if df is None or df.empty:
        raise RuntimeError("SOXL 데이터 로드 실패 (yfinance)")
    return df


def clear_ds_data_cache():
    try:
        get_soxl_data.clear()
    except Exception:
        pass


# ──────────────────────────────────────────────
# 모드맵 (자동 = 역설계 원전략 규칙)
# ──────────────────────────────────────────────

@st.cache_data(show_spinner="모드 계산 중...", ttl=300)
def get_auto_mode_map(_price_hash, ma_weeks, peak_thr, dn):
    px_df = get_soxl_data()
    return build_auto_mode_map(px_df, ma_weeks=ma_weeks, peak_thr=peak_thr, dn=dn)


# ══════════════════════════════════════════════
# 정규화 표 (공격모드 자세히)
# ══════════════════════════════════════════════

def _render_norm_tables(hold_alpha, sell_alpha, buy_pct):
    """공격모드 보유기간/매도조건 정규화 표 + FI 매수 분기 규칙."""
    rsis = [70, 65, 60, 55, 50, 45, 40, 35]
    def hold(r):
        x = max(0.0, min(1.0, (r - 35) / 30))   # 실제 시트 기준 /30 (스펙 문서 /35는 오타)
        return round(7 + 23 * (1 - x) ** (1 / hold_alpha))
    def sellp(r):
        x = max(0.0, min(1.0, (r - 35) / 30))
        return round(0.1 + 2.9 * (1 - x) ** (1 / sell_alpha), 2)
    st.markdown(f"**보유기간 정규화 (α={hold_alpha})**")
    st.dataframe(pd.DataFrame({"매수RSI": rsis, "보유일": [hold(r) for r in rsis]}),
                 hide_index=True, use_container_width=True)
    st.caption("보유일 = 7 + 23×(1-x)^(1/α), x=(매수RSI-35)/30")
    st.markdown(f"**매도조건 정규화 (α={sell_alpha})**")
    st.dataframe(pd.DataFrame({"매수RSI": rsis, "매도%": [f"{sellp(r):.2f}%" for r in rsis]}),
                 hide_index=True, use_container_width=True)
    st.caption("매도% = 0.1 + 2.9×(1-x)^(1/α)")
    st.markdown("**매수조건 FI 분기 규칙**")
    st.dataframe(pd.DataFrame({"전일 FI": ["FI > 0", "FI ≤ 0"],
                              "매수주문가": [f"전일종가 +{buy_pct:.1f}%", "전일종가 -0.1% (고정)"]}),
                 hide_index=True, use_container_width=True)


# ══════════════════════════════════════════════
# 사이드바
# ══════════════════════════════════════════════

def render_sidebar():
    cfg = _load_ds_config()
    sp = dict(cfg.get("strategy", {}))
    mr = dict(cfg.get("mode_rule", {}))

    # 위젯 session_state 1회 시드 (config → 위젯). 위젯은 key 만 쓰고 value= 미지정 →
    # 프리셋 버튼이 session_state 를 직접 덮어쓰면 즉시 반영됨 (경고 없음).
    for _k, _v in (("ds_ma", int(mr.get("ma_weeks", 36))),
                   ("ds_peak", float(mr.get("peak_thr", 66.0))),
                   ("ds_dn", float(mr.get("dn", 42.0))),
                   ("ds_agdiv", int(sp.get("ag_div", 6))),
                   ("ds_agha", float(sp.get("ag_hold_alpha", 2.0))),
                   ("ds_agbuy", float(sp.get("ag_buy", 8.0))),
                   ("ds_agsa", float(sp.get("ag_sell_alpha", 0.4))),
                   ("ds_sfdiv", int(sp.get("sf_div", 5))),
                   ("ds_sfhold", int(sp.get("sf_hold", 8))),
                   ("ds_sfb1", float(sp.get("sf_buy1", -0.6))),
                   ("ds_sfb2", float(sp.get("sf_buy2", 5.5))),
                   ("ds_sfsell", float(sp.get("sf_sell", 0.7))),
                   ("ds_sfma", int(sp.get("sf_ma_base", 3))),
                   ("ds_sfw", str(sp.get("sf_weights", "6, 13, 20, 27, 34")))):
        st.session_state.setdefault(_k, _v)

    st.sidebar.markdown("### 🎯 Dual Sniper Pro")
    st.sidebar.caption("SOXL · 공격/방어 2모드 슬롯 그리드")

    # ── 모드 규칙 (역설계 원전략 규칙 — 고정) ──
    with st.sidebar.expander("🧭 모드 규칙 (자동 = 원전략)", expanded=False):
        st.markdown("기준: **SOXL 주간RSI(14)** · r=지난주, rr=지지난주\n\n"
                    "- 🟥 공격: r≤35 상승 · 52≤r<60 상승\n"
                    "- 🟦 방어: r>65 하락 · 40≤r<52 하락\n"
                    "- 그 외: 직전 모드 유지")
        st.caption("2016~2026 원전략 실제모드와 562주 100% 일치 (역설계)")
    ma_weeks, peak_thr, dn = 36, 66.0, 42.0      # 구 하이브리드 인자 (호환용, 미사용)

    # ══ 모드 소스 (원전략 따라가기 vs 자동) ══
    _SRC_OPTS = ["🤖 자동 (원전략 규칙)", "🔗 원본시트 자동", "✋ 수동 공격", "✋ 수동 방어"]
    _src_saved = cfg.get("mode_source", _SRC_OPTS[0])
    _src_idx = _SRC_OPTS.index(_src_saved) if _src_saved in _SRC_OPTS else (
        1 if "원본" in str(_src_saved) else 2 if "공격" in str(_src_saved)
        else 3 if "방어" in str(_src_saved) else 0)
    mode_source = st.sidebar.selectbox("🧭 모드 소스 (운용 방식)", _SRC_OPTS, index=_src_idx,
                                       key="ds_mode_source",
                                       help="자동=역설계 원전략 규칙(원본과 100% 동일, 시트 불필요) / "
                                            "원본시트=원전략 구글시트에서 모드 역산 / "
                                            "수동=직접 지정. 계좌 추가 시 이 값이 기본값으로 들어갑니다.")
    st.sidebar.caption("↳ 계좌별로 따로 저장됩니다. 주문표 탭에서 계좌마다 변경 가능.")

    # ══ 파라미터 프리셋 (선택 즉시 적용) ══
    _preset_labels = [pc["label"] for pc in _DS_PRESETS]

    def _load_preset():
        _i = _preset_labels.index(st.session_state.get("ds_preset_sel", _preset_labels[0]))
        _pk = _DS_PRESETS[_i]
        st.session_state["ds_agdiv"] = int(_pk["ag_div"])
        st.session_state["ds_agbuy"] = float(_pk["ag_buy"])
        st.session_state["ds_agsa"] = float(_pk["ag_sell_alpha"])
        st.session_state["ds_agha"] = float(_pk["ag_hold_alpha"])
        st.session_state["ds_sfdiv"] = int(_pk["sf_div"])
        st.session_state["ds_sfhold"] = int(_pk["sf_hold"])
        st.session_state["ds_sfb1"] = float(_pk["sf_buy1"])
        st.session_state["ds_sfb2"] = float(_pk["sf_buy2"])
        st.session_state["ds_sfsell"] = float(_pk["sf_sell"])
        st.session_state["ds_sfma"] = int(_pk["sf_ma_base"])
        st.session_state["ds_sfw"] = str(_pk["sf_weights"])
        st.session_state["ds_ma"] = 36
        st.session_state["ds_peak"] = 66.0
        st.session_state["ds_dn"] = 42.0

    _sel_preset = st.sidebar.selectbox("📦 프리셋 (선택 즉시 적용)", _preset_labels,
                                       key="ds_preset_sel", on_change=_load_preset,
                                       help="\n\n".join(f"• {pc['label']}:\n{pc['help']}"
                                                        for pc in _DS_PRESETS))

    # ══ 공격모드 (원전략 패널과 동일 레이아웃) ══
    st.sidebar.markdown("#### 🟥 공격모드")
    c1, c2 = st.sidebar.columns(2)
    ag_div = c1.number_input("공격 분할수", min_value=1, max_value=12, step=1, key="ds_agdiv")
    ag_ha = c2.number_input("보유기간(정규화 α)", min_value=0.1, max_value=5.0,
                            step=0.1, key="ds_agha")
    c3, c4 = st.sidebar.columns(2)
    ag_buy = c3.number_input("매수조건(종가%)", min_value=0.0, max_value=30.0,
                             step=0.5, key="ds_agbuy")
    ag_sa = c4.number_input("매도조건(정규화 α)", min_value=0.1, max_value=3.0,
                            step=0.1, key="ds_agsa")
    with st.sidebar.expander("📊 자세히 (정규화 표 · FI 규칙)"):
        _render_norm_tables(ag_ha, ag_sa, ag_buy)

    # ══ 방어모드 (원전략 패널과 동일 레이아웃) ══
    st.sidebar.markdown("#### 🟦 방어모드")
    d1, d2 = st.sidebar.columns(2)
    sf_div = d1.number_input("방어 분할수", min_value=1, max_value=12, step=1, key="ds_sfdiv")
    sf_hold = d2.number_input("보유기간", min_value=1, max_value=60, step=1, key="ds_sfhold")
    e1, e2 = st.sidebar.columns(2)
    sf_b1 = e1.number_input("매수조건1(MA%)", min_value=-10.0, max_value=10.0,
                            step=0.1, key="ds_sfb1")
    sf_b2 = e2.number_input("매수조건2(종가%)", min_value=0.0, max_value=30.0,
                            step=0.1, key="ds_sfb2")
    st.sidebar.caption("↳ 매수조건 1, 2 중에 낮은 값")
    f1, f2 = st.sidebar.columns(2)
    sf_sell = f1.number_input("매도조건(MA%)", min_value=0.0, max_value=10.0,
                              step=0.1, key="ds_sfsell")
    sf_ma = f2.number_input("MA기준", min_value=2, max_value=10, step=1, key="ds_sfma")
    sf_w = st.sidebar.text_input("티어별 매수비중(%)", key="ds_sfw")
    st.sidebar.caption("↳ 오름차순(등차수열) 권장 · 합계 100")

    st.sidebar.markdown("### ⚙️ 백테스트 설정")
    b1, b2 = st.sidebar.columns(2)
    initial_capital = b1.number_input("초기투자금", 1000, 100000000,
                                      int(cfg.get("initial_capital", 10000)), 1000, key="ds_cap")
    fee_rate = b2.number_input("수수료%", 0.0, 1.0, float(cfg.get("fee_rate", 0.0)),
                               0.001, format="%.3f", key="ds_fee")
    g1, g2 = st.sidebar.columns(2)
    _date_max = max(datetime.today().date(), datetime(2026, 12, 31).date())
    start_date = g1.date_input("투자시작일", value=pd.Timestamp(cfg.get("start_date", "2016-01-04")),
                               min_value=datetime(2010, 3, 11).date(), max_value=_date_max,
                               key="ds_start")
    end_date = g2.date_input("투자종료일", value=datetime.today().date(),
                             min_value=datetime(2010, 3, 11).date(), max_value=_date_max,
                             key="ds_end")
    st.sidebar.caption("⚠️ 2011~2015 포함 시 성과 하락(반도체 약세장). 2016 권장.")

    # 티어비중 파싱
    try:
        weights = tuple(float(x.strip()) for x in sf_w.split(",") if x.strip())
        if len(weights) != sf_div:
            weights = tuple([6, 13, 20, 27, 34][:sf_div]) or (100.0,)
    except Exception:
        weights = (6, 13, 20, 27, 34)

    return {
        "bt_ticker": "SOXL",
        "bt_start_date": start_date, "bt_end_date": end_date,
        "bt_initial_capital": initial_capital,
        "initial_capital": initial_capital, "fee_rate": fee_rate,
        "start_date": start_date, "end_date": end_date,
        "ma_weeks": int(ma_weeks), "peak_thr": float(peak_thr), "dn": float(dn),
        "ag_div": int(ag_div), "ag_buy": float(ag_buy),
        "ag_sell_alpha": float(ag_sa), "ag_hold_alpha": float(ag_ha),
        "sf_div": int(sf_div), "sf_hold": int(sf_hold),
        "sf_buy1": float(sf_b1), "sf_buy2": float(sf_b2),
        "sf_sell": float(sf_sell), "sf_ma_base": int(sf_ma),
        "sf_weights": weights, "sf_weights_str": sf_w,
        "mode_source": mode_source,
    }


def _make_params(p):
    return DualSniperParams(
        ag_divisions=p["ag_div"], ag_buy_pct=p["ag_buy"],
        ag_sell_alpha=p["ag_sell_alpha"], ag_hold_alpha=p["ag_hold_alpha"],
        sf_divisions=p["sf_div"], sf_buy_pct1=p["sf_buy1"], sf_buy_pct2=p["sf_buy2"],
        sf_sell_pct=p["sf_sell"], sf_ma_base=p["sf_ma_base"], sf_hold=p["sf_hold"],
        sf_tier_weights=p["sf_weights"],
        initial_capital=float(p["initial_capital"]),
        fee_rate=p["fee_rate"] / 100, sec_fee_rate=0.0,
        ag_buy_inclusive=False, sf_buy_inclusive=False,
    )


# ══════════════════════════════════════════════
# 탭1: 백테스트
# ══════════════════════════════════════════════

def render_backtest_tab(params):
    p = params
    st.subheader("📊 Dual Sniper Pro 백테스트")

    _msrc = _normalize_src(p.get("mode_source", "자동"))
    if _msrc == "자동":
        st.caption("🤖 모드: **자동 (원전략 규칙)** (사이드바 모드 소스 기준)")
    else:
        st.caption(f"📜 모드: **원전략 실제모드(2016~)** — 사이드바 '{_SRC_LBL.get(_msrc, _msrc)}' 선택됨 "
                   "→ 원전략 그대로 백테스트")

    if st.button("▶ 백테스트 실행", type="primary", key="ds_bt_run"):
        try:
            px_df = get_soxl_data()
            if _msrc == "자동":
                mode_map = build_auto_mode_map(px_df, ma_weeks=p["ma_weeks"],
                                               peak_thr=p["peak_thr"], dn=p["dn"])
            else:
                mode_map = build_original_mode_map(px_df, extra_modes=dict(_load_shared_modes()))
        except Exception as e:
            st.error(f"⚠️ 데이터/모드 로드 실패: {e}")
            return
        ds_p = _make_params(p)
        with st.spinner("백테스트 실행 중..."):
            log, trades = run_backtest(px_df, ds_p, mode_map=mode_map,
                                       start_date=str(p["start_date"]),
                                       return_trades=True)
        log = log[(log['날짜'] >= pd.Timestamp(p["start_date"])) &
                  (log['날짜'] <= pd.Timestamp(p["end_date"]))].reset_index(drop=True)
        st.session_state["ds_bt_log"] = log
        st.session_state["ds_bt_trades"] = trades
        st.session_state["ds_bt_cap"] = float(p["initial_capital"])

    if "ds_bt_log" not in st.session_state:
        st.info("👆 '백테스트 실행' 버튼을 클릭하세요.")
        return

    log = st.session_state["ds_bt_log"]
    trades = st.session_state["ds_bt_trades"]
    cap = st.session_state["ds_bt_cap"]
    if log.empty:
        st.warning("결과가 없습니다. 날짜 범위를 확인하세요.")
        return

    m = compute_metrics(log, trades, cap)

    c1, c2, c3, c4, c5, c6 = st.columns(6)
    c1.metric("최종자산", f"${m['최종자산']:,.0f}")
    c2.metric("총수익률", f"{m['총수익률(%)']:.0f}%")
    c3.metric("CAGR", f"{m['CAGR(%)']:.1f}%")
    c4.metric("MDD", f"{m['MDD(%)']:.1f}%")
    c5.metric("Calmar", f"{m['Calmar']:.2f}")
    c6.metric("승률", f"{m['승률(%)']:.1f}%")
    c7, c8, c9, c10 = st.columns(4)
    c7.metric("Sharpe", f"{m['Sharpe']:.2f}")
    c8.metric("Sortino", f"{m['Sortino']:.2f}")
    c9.metric("매도횟수", f"{m['총매도횟수']}회")
    c10.metric("평균보유", f"{m['평균보유일']:.1f}일")

    # ── 차트 (총자산 / 종가-모드 / 일별실현) ──
    fig = make_subplots(rows=3, cols=1, shared_xaxes=True, vertical_spacing=0.05,
                        row_heights=[0.5, 0.25, 0.25],
                        subplot_titles=("총자산 추이", "SOXL 종가 (모드별)", "일별 실현손익"))
    fig.add_trace(go.Scatter(x=log['날짜'], y=log['총자산'], name='총자산',
                             fill='tozeroy', fillcolor='rgba(0,100,200,0.1)',
                             line=dict(color='royalblue', width=1.5)), row=1, col=1)
    ag = log[log['모드'] == '공격']; sf = log[log['모드'] == '방어']
    fig.add_trace(go.Scatter(x=ag['날짜'], y=ag['종가'], mode='markers', name='공격',
                             marker=dict(color='red', size=3)), row=2, col=1)
    fig.add_trace(go.Scatter(x=sf['날짜'], y=sf['종가'], mode='markers', name='방어',
                             marker=dict(color='royalblue', size=3)), row=2, col=1)
    dpnl = log[log['당일실현'] != 0]
    colors = ['green' if x > 0 else 'red' for x in dpnl['당일실현']]
    fig.add_trace(go.Bar(x=dpnl['날짜'], y=dpnl['당일실현'], name='일별실현',
                         marker_color=colors), row=3, col=1)
    fig.update_layout(height=780, showlegend=True, legend=dict(orientation='h', y=1.02))
    st.plotly_chart(fig, use_container_width=True)

    # ── 연도별 성과 ──
    st.subheader("연도별 성과")
    log2 = log.copy(); log2['연도'] = log2['날짜'].dt.year
    yearly = []
    _prev_end = None   # 연간 수익률 = 전년 말 대비 (첫해만 첫 거래일 기준)
    for yr, g in log2.groupby('연도'):
        _start = _prev_end if _prev_end is not None else g.iloc[0]['총자산']
        ret = (g.iloc[-1]['총자산'] / _start - 1) * 100
        _prev_end = g.iloc[-1]['총자산']
        peak = g['총자산'].cummax(); mdd_y = ((g['총자산'] - peak) / peak).min() * 100
        ty = trades[(pd.to_datetime(trades['매도일']).dt.year == yr)] if len(trades) else trades
        wr = (ty['실현손익'] > 0).mean() * 100 if len(ty) else 0
        ag_days = (g['모드'] == '공격').mean() * 100
        yearly.append({'연도': yr, '수익률(%)': round(ret, 1), 'MDD(%)': round(mdd_y, 1),
                       '매도건수': len(ty), '승률(%)': round(wr, 1), '공격일비중(%)': round(ag_days, 0)})
    st.dataframe(pd.DataFrame(yearly), use_container_width=True, hide_index=True)

    with st.expander(f"📋 거래 기록 ({len(trades)}건)"):
        if len(trades):
            td = trades.copy()
            td['매수일'] = pd.to_datetime(td['매수일']).dt.strftime('%Y-%m-%d')
            td['매도일'] = pd.to_datetime(td['매도일']).dt.strftime('%Y-%m-%d')
            st.dataframe(td, use_container_width=True, height=400, hide_index=True)
            st.download_button("📥 거래기록 CSV", td.to_csv(index=False).encode('utf-8-sig'),
                               "dual_sniper_trades.csv", "text/csv", key="ds_dl_tr")

    with st.expander("📋 일별 기록"):
        ld = log.copy(); ld['날짜'] = ld['날짜'].dt.strftime('%Y-%m-%d')
        st.dataframe(ld, use_container_width=True, height=400, hide_index=True)


# ══════════════════════════════════════════════
# 탭2: 파라미터 최적화 (DSS 4종 방식 — 그리드/랜덤/워크포워드/베이지안)
# ══════════════════════════════════════════════

_OPT_METRICS = {
    "Calmar Ratio (CAGR / MDD)": ("Calmar", False),
    "CAGR (%)": ("CAGR(%)", False),
    "총수익률 (%)": ("수익률(%)", False),
    "MDD 최소화 (작을수록 좋음)": ("MDD(%)", False),
    "Sharpe Ratio": ("Sharpe", False),
}


def _eval_dual(combo, px_df, mode_map, start, end, cap, fixed):
    """combo=(공분할,공보유α,공매수%,공매도α,방분할,방보유,방매수1,방매수2,방매도) → 결과 dict or None."""
    ag_div, ag_ha, ag_buy, ag_sa, sf_div, sf_hold, sf_b1, sf_b2, sf_sell = combo
    sf_ma_base, sf_weights, fee_rate = fixed
    w = sf_weights
    if len(w) != sf_div:
        base = [6, 13, 20, 27, 34, 40, 46, 52]
        w = tuple(base[:sf_div]) if sf_div <= len(base) else tuple([round(100/sf_div, 1)] * sf_div)
    ds_p = DualSniperParams(
        ag_divisions=int(ag_div), ag_buy_pct=ag_buy, ag_sell_alpha=ag_sa, ag_hold_alpha=ag_ha,
        sf_divisions=int(sf_div), sf_buy_pct1=sf_b1, sf_buy_pct2=sf_b2, sf_sell_pct=sf_sell,
        sf_ma_base=int(sf_ma_base), sf_hold=int(sf_hold), sf_tier_weights=w,
        initial_capital=cap, fee_rate=fee_rate / 100, sec_fee_rate=0.0,
        ag_buy_inclusive=False, sf_buy_inclusive=False)
    log = run_backtest(px_df, ds_p, mode_map=mode_map, start_date=start, light=True)
    log = log[(log['날짜'] >= pd.Timestamp(start)) & (log['날짜'] <= pd.Timestamp(end))]
    if len(log) < 50:
        return None
    m = compute_metrics(log, None, cap)
    if not np.isfinite(m.get('Calmar', float('nan'))):
        return None
    return {'공분할': int(ag_div), '공보유α': ag_ha, '공매수%': ag_buy, '공매도α': ag_sa,
            '방분할': int(sf_div), '방보유': int(sf_hold), '방매수1': sf_b1, '방매수2': sf_b2, '방매도': sf_sell,
            'CAGR(%)': round(m['CAGR(%)'], 1), 'MDD(%)': round(m['MDD(%)'], 1),
            '수익률(%)': round(m['총수익률(%)'], 1),
            'Sharpe': round(m['Sharpe'], 2) if np.isfinite(m['Sharpe']) else 0.0,
            'Calmar': round(m['Calmar'], 2), '최종자산': round(m['최종자산'])}


def _show_ds_opt(res_df, sort_col, key_sfx):
    st.success(f"완료: {len(res_df)}개 결과 (정렬: {sort_col})")
    st.dataframe(res_df.head(25), use_container_width=True, hide_index=True)
    fig = px.scatter(res_df, x="MDD(%)", y="CAGR(%)", color="Calmar",
                     hover_data=['공매수%', '공매도α', '공보유α', '방매수1', '방매수2', '방매도'],
                     color_continuous_scale="RdYlGn")
    fig.update_layout(height=400, margin=dict(l=0, r=0, t=30, b=0))
    st.plotly_chart(fig, use_container_width=True)
    st.download_button("📥 결과 CSV", res_df.to_csv(index=False).encode('utf-8-sig'),
                       f"dual_sniper_opt_{key_sfx}.csv", "text/csv", key=f"ds_dl_{key_sfx}")


def render_optimization_tab(params):
    p = params
    st.subheader("🔍 파라미터 최적화")
    method = st.radio("최적화 방식",
                      ["📊 그리드 탐색", "🎲 랜덤 탐색", "📈 워크포워드", "🧠 베이지안"],
                      horizontal=True, key="ds_opt_method")
    _desc = {
        "📊 그리드 탐색": "모든 파라미터 조합을 완전 탐색합니다. 조합이 적을 때 가장 정확합니다.",
        "🎲 랜덤 탐색": "무작위로 N개 조합을 샘플링합니다. 탐색 공간이 클 때 빠르게 좋은 값을 찾습니다.",
        "📈 워크포워드": "전체 기간을 IS(최적화)·OOS(검증) 윈도우로 분할해 과적합을 방지합니다.",
        "🧠 베이지안": "Optuna TPE로 적은 시도로 최적값에 빠르게 수렴합니다.",
    }
    _msrc = _normalize_src(p.get("mode_source", "자동"))
    _mode_label = ("원전략 실제모드(2016~) 고정" if _msrc != "자동"
                   else "자동 원전략 규칙 고정")
    st.caption(_desc[method] + f"  ·  모드는 **{_mode_label}** (전략 파라미터만 탐색)")

    # ── 파라미터 범위 ──
    with st.expander("파라미터 범위 설정", expanded=True):
        st.markdown("**🟥 공격모드**")
        a1, a2, a3, a4 = st.columns(4)
        agdv = a1.slider("분할수", 3, 10, (6, 6), key="dso_agdv")
        agha = a2.slider("보유 α", 0.5, 4.0, (2.0, 2.0), 0.5, key="dso_agha")
        agha_s = a2.number_input("보유α 간격", 0.5, 2.0, 1.0, 0.5, key="dso_agha_s")
        agby = a3.slider("매수조건%", 0.0, 15.0, (6.0, 10.0), 0.5, key="dso_agby")
        agby_s = a3.number_input("매수% 간격", 0.5, 5.0, 2.0, 0.5, key="dso_agby_s")
        agsa = a4.slider("매도 α", 0.2, 1.5, (0.3, 0.5), 0.1, key="dso_agsa")
        agsa_s = a4.number_input("매도α 간격", 0.1, 0.5, 0.1, 0.1, key="dso_agsa_s")
        st.markdown("**🟦 방어모드**")
        b1, b2, b3, b4, b5 = st.columns(5)
        sfdv = b1.slider("분할수", 3, 8, (5, 5), key="dso_sfdv")
        sfhd = b2.slider("보유기간", 4, 20, (8, 8), key="dso_sfhd")
        sfb1 = b3.slider("매수1 MA%", -3.0, 1.0, (-1.0, 0.0), 0.1, key="dso_sfb1")
        sfb1_s = b3.number_input("매수1 간격", 0.1, 1.0, 0.5, 0.1, key="dso_sfb1_s")
        sfb2 = b4.slider("매수2 종가%", 1.0, 12.0, (4.0, 8.0), 0.5, key="dso_sfb2")
        sfb2_s = b4.number_input("매수2 간격", 0.5, 3.0, 2.0, 0.5, key="dso_sfb2_s")
        sfsl = b5.slider("매도 MA%", 0.1, 3.0, (0.5, 1.0), 0.1, key="dso_sfsl")
        sfsl_s = b5.number_input("매도 간격", 0.1, 1.0, 0.5, 0.1, key="dso_sfsl_s")
        metric_label = st.selectbox("최적화 기준 지표", list(_OPT_METRICS.keys()), key="ds_opt_metric")
    sort_col, sort_asc = _OPT_METRICS[metric_label]

    def _vint(rng, step=1):
        return list(range(rng[0], rng[1] + 1, max(1, int(step))))

    def _vflt(rng, step):
        n = int(round((rng[1] - rng[0]) / step)) if step > 0 else 0
        return [round(rng[0] + k * step, 3) for k in range(n + 1)]

    AGDV, AGHA = _vint(agdv), _vflt(agha, agha_s)
    AGBY, AGSA = _vflt(agby, agby_s), _vflt(agsa, agsa_s)
    SFDV, SFHD = _vint(sfdv), _vint(sfhd)
    SFB1, SFB2, SFSL = _vflt(sfb1, sfb1_s), _vflt(sfb2, sfb2_s), _vflt(sfsl, sfsl_s)
    n_total = (len(AGDV) * len(AGHA) * len(AGBY) * len(AGSA) *
               len(SFDV) * len(SFHD) * len(SFB1) * len(SFB2) * len(SFSL))

    start, end = str(p["start_date"]), str(p["end_date"])
    cap = float(p["initial_capital"])
    fixed = (p["sf_ma_base"], p["sf_weights"], p["fee_rate"])

    def _load():
        px_df = get_soxl_data()
        if _msrc == "자동":
            mode_map = build_auto_mode_map(px_df, ma_weeks=p["ma_weeks"],
                                           peak_thr=p["peak_thr"], dn=p["dn"])
        else:
            mode_map = build_original_mode_map(px_df, extra_modes=dict(_load_shared_modes()))
        return px_df, mode_map

    # ── ① 그리드 ──
    if method == "📊 그리드 탐색":
        msg = f"예상 조합 수: **{n_total:,}개**"
        (st.error if n_total > 30000 else st.warning if n_total > 4000 else st.info)(msg)
        if st.button("▶ 그리드 탐색 실행", type="primary", key="ds_grid",
                     disabled=(n_total == 0 or n_total > 30000)):
            px_df, mode_map = _load()
            combos = list(itertools.product(AGDV, AGHA, AGBY, AGSA, SFDV, SFHD, SFB1, SFB2, SFSL))
            prog = st.progress(0.0, text="그리드 탐색 중...")
            rows = []
            for i, c in enumerate(combos):
                r = _eval_dual(c, px_df, mode_map, start, end, cap, fixed)
                if r:
                    rows.append(r)
                if i % max(1, len(combos) // 50) == 0:
                    prog.progress(min((i + 1) / len(combos), 1.0))
            prog.progress(1.0)
            if rows:
                st.session_state["ds_opt_res"] = pd.DataFrame(rows).sort_values(
                    sort_col, ascending=sort_asc).reset_index(drop=True)
        if "ds_opt_res" in st.session_state:
            _show_ds_opt(st.session_state["ds_opt_res"], sort_col, "grid")

    # ── ② 랜덤 ──
    elif method == "🎲 랜덤 탐색":
        import random
        n_s = st.number_input("샘플 수", 50, 5000, 400, 50, key="ds_ns")
        st.info(f"랜덤 **{int(n_s):,}개** 조합 샘플링 (그리드 {n_total:,}개 중 무작위)")
        if st.button("▶ 랜덤 탐색 실행", type="primary", key="ds_rand"):
            px_df, mode_map = _load()
            random.seed(42)
            prog = st.progress(0.0, text="랜덤 탐색 중...")
            rows, seen = [], set()
            for i in range(int(n_s)):
                c = (random.choice(AGDV), random.choice(AGHA), random.choice(AGBY), random.choice(AGSA),
                     random.choice(SFDV), random.choice(SFHD), random.choice(SFB1), random.choice(SFB2),
                     random.choice(SFSL))
                if c in seen:
                    continue
                seen.add(c)
                r = _eval_dual(c, px_df, mode_map, start, end, cap, fixed)
                if r:
                    rows.append(r)
                if i % max(1, int(n_s) // 50) == 0:
                    prog.progress(min((i + 1) / int(n_s), 1.0))
            prog.progress(1.0)
            if rows:
                st.session_state["ds_opt_res"] = pd.DataFrame(rows).sort_values(
                    sort_col, ascending=sort_asc).reset_index(drop=True)
        if "ds_opt_res" in st.session_state:
            _show_ds_opt(st.session_state["ds_opt_res"], sort_col, "random")

    # ── ③ 워크포워드 ──
    elif method == "📈 워크포워드":
        w1, w2 = st.columns(2)
        is_y = w1.number_input("IS(최적화) 기간(년)", 1, 10, 3, key="ds_wf_is")
        oos_y = w2.number_input("OOS(검증) 기간(년)", 1, 5, 1, key="ds_wf_oos")
        st.info(f"IS **{is_y}년** 최적화 → OOS **{oos_y}년** 검증을 슬라이딩 반복. "
                f"그리드 **{n_total:,}개** × 윈도우 수만큼 실행됩니다.")
        if n_total > 2000:
            st.warning(f"조합 {n_total:,}개로 많습니다. 범위/간격을 줄이면 빨라집니다.")
        if st.button("▶ 워크포워드 실행", type="primary", key="ds_wf"):
            px_df, mode_map = _load()
            ts, te = pd.Timestamp(start).date(), pd.Timestamp(end).date()
            wins, cur = [], ts
            while True:
                ie = cur + timedelta(days=int(is_y * 365.25))
                oe = ie + timedelta(days=int(oos_y * 365.25))
                if oe > te:
                    break
                wins.append((cur, ie, oe))
                cur = ie
            if not wins:
                st.error("데이터 기간이 짧아 윈도우를 만들 수 없습니다.")
            else:
                combos = list(itertools.product(AGDV, AGHA, AGBY, AGSA, SFDV, SFHD, SFB1, SFB2, SFSL))
                prog = st.progress(0.0, text="워크포워드 중...")
                wrows, ccap = [], cap
                for wi, (is_s, is_e, oos_e) in enumerate(wins):
                    best = None
                    for c in combos:
                        r = _eval_dual(c, px_df, mode_map, str(is_s), str(is_e), cap, fixed)
                        if r and (best is None or r[sort_col] > best[0]):
                            best = (r[sort_col], c)
                    prog.progress((wi + 0.5) / len(wins),
                                  text=f"윈도우 {wi+1}/{len(wins)} OOS 검증 중...")
                    if not best:
                        continue
                    oos = _eval_dual(best[1], px_df, mode_map, str(is_e), str(oos_e), ccap, fixed)
                    if not oos:
                        continue
                    c = best[1]
                    wrows.append({'윈도우': wi + 1, 'IS': f"{is_s}~{is_e}", 'OOS': f"{is_e}~{oos_e}",
                                  '공(분/보α/매수/매도α)': f"{c[0]}/{c[1]}/{c[2]}/{c[3]}",
                                  '방(분/보/매1/매2/매도)': f"{c[4]}/{c[5]}/{c[6]}/{c[7]}/{c[8]}",
                                  f'IS {sort_col}': round(best[0], 2),
                                  'OOS CAGR(%)': oos['CAGR(%)'], 'OOS MDD(%)': oos['MDD(%)'],
                                  'OOS Calmar': oos['Calmar'],
                                  '시작($)': round(ccap), '종료($)': oos['최종자산']})
                    ccap = oos['최종자산']
                prog.progress(1.0)
                if not wrows:
                    st.error("유효한 OOS 결과가 없습니다.")
                else:
                    wdf = pd.DataFrame(wrows)
                    m1, m2, m3, m4 = st.columns(4)
                    m1.metric("시작 자본", f"${cap:,.0f}")
                    m2.metric("최종 자본(OOS)", f"${ccap:,.0f}")
                    m3.metric("OOS 총수익", f"{(ccap/cap-1)*100:+.1f}%")
                    m4.metric("윈도우 수", f"{len(wrows)}개")
                    st.dataframe(wdf, use_container_width=True, hide_index=True)
                    figw = px.bar(wdf, x="윈도우", y="OOS CAGR(%)", color="OOS CAGR(%)",
                                  color_continuous_scale="RdYlGn", text_auto=".0f")
                    figw.add_hline(y=0, line_dash="dash", line_color="gray")
                    figw.update_layout(height=380)
                    st.plotly_chart(figw, use_container_width=True)
                    st.download_button("📥 워크포워드 CSV", wdf.to_csv(index=False).encode('utf-8-sig'),
                                       "dual_sniper_wfo.csv", "text/csv", key="ds_dl_wfo")

    # ── ④ 베이지안 ──
    else:
        try:
            import optuna as _optuna
            _ok = True
        except ImportError:
            _ok = False
        if not _ok:
            st.error("`optuna` 패키지가 없습니다. `pip install optuna` 후 재시작하세요.")
        else:
            n_t = st.number_input("탐색 횟수(trials)", 50, 2000, 300, 50, key="ds_nt")
            st.info(f"Optuna TPE로 **{int(n_t)}회** 스마트 탐색합니다.")
            if st.button("▶ 베이지안 최적화 실행", type="primary", key="ds_bayes"):
                px_df, mode_map = _load()
                _optuna.logging.set_verbosity(_optuna.logging.WARNING)
                prog = st.progress(0.0, text="베이지안 탐색 중...")
                rows, tc = [], [0]

                def _obj(tr):
                    c = (tr.suggest_int("공분할", agdv[0], agdv[1]),
                         round(tr.suggest_float("공보유α", agha[0], agha[1]), 2),
                         round(tr.suggest_float("공매수%", agby[0], agby[1]), 2),
                         round(tr.suggest_float("공매도α", agsa[0], agsa[1]), 2),
                         tr.suggest_int("방분할", sfdv[0], sfdv[1]),
                         tr.suggest_int("방보유", sfhd[0], sfhd[1]),
                         round(tr.suggest_float("방매수1", sfb1[0], sfb1[1]), 2),
                         round(tr.suggest_float("방매수2", sfb2[0], sfb2[1]), 2),
                         round(tr.suggest_float("방매도", sfsl[0], sfsl[1]), 2))
                    r = _eval_dual(c, px_df, mode_map, start, end, cap, fixed)
                    if not r:
                        return -999.0
                    rows.append(r)
                    tc[0] += 1
                    if tc[0] % max(1, int(n_t) // 50) == 0:
                        prog.progress(min(tc[0] / int(n_t), 1.0), text=f"탐색 {tc[0]}/{int(n_t)}")
                    return r[sort_col]

                study = _optuna.create_study(direction="maximize",
                                             sampler=_optuna.samplers.TPESampler(seed=42))
                study.optimize(_obj, n_trials=int(n_t))
                prog.progress(1.0)
                if not rows:
                    st.error("유효한 결과가 없습니다.")
                else:
                    bp = study.best_params
                    st.success(f"**최적:** 공(분{bp.get('공분할')}/보α{bp.get('공보유α',0):.2f}/"
                               f"매수{bp.get('공매수%',0):.1f}%/매도α{bp.get('공매도α',0):.2f}) · "
                               f"방(분{bp.get('방분할')}/보{bp.get('방보유')}/매1{bp.get('방매수1',0):.1f}/"
                               f"매2{bp.get('방매수2',0):.1f}/매도{bp.get('방매도',0):.1f})")
                    st.session_state["ds_opt_res"] = pd.DataFrame(rows).sort_values(
                        sort_col, ascending=sort_asc).reset_index(drop=True)
                    _show_ds_opt(st.session_state["ds_opt_res"], sort_col, "bayes")
                    vals = [t.value for t in study.trials if t.value is not None and t.value > -900]
                    bc = [max(vals[:i + 1]) for i in range(len(vals))]
                    figc = px.line(y=bc, labels={"y": f"Best {sort_col}", "index": "Trial"},
                                   title="베이지안 수렴 곡선")
                    figc.update_layout(height=350)
                    st.plotly_chart(figc, use_container_width=True)


# ══════════════════════════════════════════════
# 탭3: 오늘의 주문표 & 계좌관리 (DSS 패턴)
# ══════════════════════════════════════════════

_DS_PRESETS = [
    {"label": "🚀 공격형 (로케트셋)", "ag_div": 6, "ag_buy": 8.0, "ag_sell_alpha": 0.4,
     "ag_hold_alpha": 2.0, "sf_div": 5, "sf_hold": 8, "sf_buy1": -0.6, "sf_buy2": 5.5,
     "sf_sell": 0.7, "sf_ma_base": 3, "sf_weights": "6, 13, 20, 27, 34",
     "help": ("원전략(로케트셋) 기본 파라미터\n"
              "공격: 분할6 · 매수8.0% · 매도α0.4 · 보유α2.0\n"
              "방어: 분할5 · 보유8일 · 매수1 -0.6% · 매수2 5.5% · 매도0.7% · MA3 · 비중6/13/20/27/34\n"
              "원전략 실제모드 기준 CAGR 96.8% / MDD -26.1% / Calmar 3.70")},
    {"label": "⚖️ 균형형 (전차셋)", "ag_div": 5, "ag_buy": 0.5, "ag_sell_alpha": 0.4,
     "ag_hold_alpha": 2.0, "sf_div": 5, "sf_hold": 8, "sf_buy1": -0.6, "sf_buy2": 5.5,
     "sf_sell": 0.7, "sf_ma_base": 3, "sf_weights": "6, 13, 20, 27, 34",
     "help": ("전차셋 — 공격 매수조건을 0.5%로 낮춰 진입을 보수적으로 (분할5)\n"
              "공격: 분할5 · 매수0.5% · 매도α0.4 · 보유α2.0\n"
              "방어: 로케트셋과 동일\n"
              "원전략 실제모드 기준 CAGR 85.1% / MDD -23.4% / Calmar 3.63 (MDD 더 낮음)")},
    {"label": "🛡️ 안정형 (헬기셋)", "ag_div": 6, "ag_buy": 0.5, "ag_sell_alpha": 0.4,
     "ag_hold_alpha": 2.0, "sf_div": 5, "sf_hold": 8, "sf_buy1": -0.6, "sf_buy2": 5.5,
     "sf_sell": 0.7, "sf_ma_base": 3, "sf_weights": "6, 13, 20, 27, 34",
     "help": ("헬기셋 — 공격 매수 0.5% + 분할6 (전차셋보다 더 분산)\n"
              "공격: 분할6 · 매수0.5% · 매도α0.4 · 보유α2.0\n"
              "방어: 로케트셋과 동일\n"
              "원전략 실제모드 기준 CAGR 75.2% / MDD -20.6% / Calmar 3.65 (MDD 최저)")},
    {"label": "🚁 헬기셋개선", "ag_div": 8, "ag_buy": 8.0, "ag_sell_alpha": 0.35,
     "ag_hold_alpha": 2.0, "sf_div": 5, "sf_hold": 8, "sf_buy1": -0.6, "sf_buy2": 6.0,
     "sf_sell": 0.7, "sf_ma_base": 3, "sf_weights": "3, 11, 20, 29, 37",
     "help": ("2016~ 파라미터 최적화 — 헬기셋보다 수익↑ MDD↓\n"
              "공격: 분할8 · 매수8.0% · 매도α0.35 · 보유α2.0\n"
              "방어: 분할5 · 보유8일 · 매수1 -0.6% · 매수2 6.0% · 매도0.7% · MA3 · 비중3/11/20/29/37\n"
              "2016~ CAGR 81.9% / MDD -19.6% / Calmar 4.17 (헬기셋 77.6% / -20.6%)\n"
              "2016-20·2021~ 두 구간 모두, 수수료 포함해도 헬기셋 우위")},
    {"label": "🧘 최적안정", "ag_div": 10, "ag_buy": 8.0, "ag_sell_alpha": 0.4,
     "ag_hold_alpha": 2.0, "sf_div": 5, "sf_hold": 8, "sf_buy1": -0.6, "sf_buy2": 5.5,
     "sf_sell": 0.7, "sf_ma_base": 3, "sf_weights": "3, 11, 20, 29, 37",
     "help": ("2016~ 파라미터 최적화 — 낙폭 최소화 지향\n"
              "공격: 분할10 · 매수8.0% · 매도α0.4 · 보유α2.0\n"
              "방어: 분할5 · 보유8일 · 매수1 -0.6% · 매수2 5.5% · 매도0.7% · MA3 · 비중3/11/20/29/37\n"
              "2016~ CAGR 70.2% / MDD -16.7% / Calmar 4.22")},
]
# ⚠️ 위 help 의 'CAGR / MDD / Calmar' 숫자 줄은 화면에 표시되지 않는다 — 모듈 로드 시
#    preset_stats.json(평일 매일 자동 재계산, 원전략 실제모드 기준)의 최신값으로 교체된다.
from common.preset_stats import apply as _apply_preset_stats
_apply_preset_stats("dual", "SOXL", _DS_PRESETS)


def _ds_history_path(acct_name=""):
    safe = (acct_name or "").replace(" ", "_").replace("/", "_").replace("\\", "_")
    fn = f"history_SOXL_{safe}.csv" if safe else "history_SOXL.csv"
    return os.path.join(_DS_CONFIG_DIR, fn)


def _load_ds_history(acct_name=""):
    path = _ds_history_path(acct_name)
    if os.path.exists(path):
        try:
            return pd.read_csv(path, encoding="utf-8-sig")
        except Exception:
            return pd.DataFrame()
    return pd.DataFrame()


def _save_ds_history(acct_name, snapshot_row):
    """B방식: 기존 날짜 보존, 새 날짜만 추가. Cloud: gs_url 있으면 GSheets 동기화."""
    os.makedirs(_DS_CONFIG_DIR, exist_ok=True)
    new_df = pd.DataFrame([snapshot_row])
    new_df["날짜"] = new_df["날짜"].astype(str)
    path = _ds_history_path(acct_name)
    if os.path.exists(path):
        old = pd.read_csv(path, encoding="utf-8-sig")
        old_dates = set(old["날짜"].astype(str))
        add = new_df[~new_df["날짜"].astype(str).isin(old_dates)]
        if not add.empty:
            pd.concat([old, add], ignore_index=True).to_csv(path, index=False, encoding="utf-8-sig")
    else:
        new_df.to_csv(path, index=False, encoding="utf-8-sig")

    cfg = _load_ds_config()
    gs_url = cfg.get("gs_url", "")
    if gs_url:
        try:
            import gspread as _gs
            from common.config import _get_gspread_client
            safe = (acct_name or "기본계좌").replace(" ", "_").replace("/", "_").replace("\\", "_")
            ws_name = f"ds_{safe}_매매기록"
            client = _get_gspread_client()
            sh = client.open_by_url(gs_url)
            try:
                ws = sh.worksheet(ws_name)
                cells = ws.get_all_values()
                gs_dates = set()
                if len(cells) > 1 and "날짜" in cells[0]:
                    di = cells[0].index("날짜")
                    gs_dates = {r[di] for r in cells[1:] if len(r) > di}
                add_gs = new_df[~new_df["날짜"].astype(str).isin(gs_dates)]
            except _gs.WorksheetNotFound:
                ws = sh.add_worksheet(title=ws_name, rows=5000, cols=20)
                ws.append_row(new_df.columns.tolist())
                add_gs = new_df
            if not add_gs.empty:
                ws.append_rows([[str(v) for v in r] for r in add_gs.values.tolist()],
                               value_input_option="RAW")
                st.toast(f"📊 '{ws_name}' 동기화", icon="✅")
        except Exception as _e:
            st.warning(f"⚠️ GSheets 동기화 실패: {_e}")


# ── 일별 매매 상세 영구 누적 (B방식: 과거 행 불변, 새 날짜만 추가) ──
_DS_DAILY_COLS = ["날짜", "매매", "종가", "모드", "일RSI", "매수LOC", "매도LOC",
                  "매수량", "매도량", "보유량", "평단가", "실현손익", "예수금", "총자산",
                  "손익률(%)", "티어"]


def _ds_daily_path(acct_name=""):
    safe = (acct_name or "").replace(" ", "_").replace("/", "_").replace("\\", "_")
    return os.path.join(_DS_CONFIG_DIR, f"daily_SOXL_{safe}.csv" if safe else "daily_SOXL.csv")


def _ds_daily_view(daily_log):
    """엔진 일별로그 → 일별 매매 상세표 형식 DataFrame(시간순)."""
    if daily_log is None or len(daily_log) == 0:
        return pd.DataFrame(columns=_DS_DAILY_COLS)
    dl = daily_log.copy()
    dl["날짜"] = pd.to_datetime(dl["날짜"]).dt.strftime("%Y-%m-%d")

    def _act(row):
        if row.get("매수량", 0) and row["매수량"] > 0:
            return f"BUY (${row['종가']:.2f})"
        if row.get("매도량", 0) and row["매도량"] > 0:
            return f"SELL (${row['종가']:.2f})"
        return "-"
    dl["매매"] = dl.apply(_act, axis=1)
    dl["티어"] = dl["매수티어"].where(dl["매수티어"].astype(str) != "", dl["보유티어수"])
    dl = dl.rename(columns={"매수주문가": "매수LOC", "매도주문가": "매도LOC",
                            "당일실현": "실현손익", "현금": "예수금", "보유수량": "보유량"})
    cols = [c for c in _DS_DAILY_COLS if c in dl.columns]
    return dl[cols].reset_index(drop=True)


def _load_ds_daily(acct_name=""):
    path = _ds_daily_path(acct_name)
    if os.path.exists(path):
        try:
            return pd.read_csv(path, encoding="utf-8-sig")
        except Exception:
            return pd.DataFrame()
    return pd.DataFrame()


def _fetch_ds_daily_sheet(acct_name=""):
    """구글시트 `ds_{계좌}_일별매매` 탭 → DataFrame (없거나 gs_url 미설정이면 빈 DF).

    Cloud 는 파일시스템이 임시라 서버가 재시작되면 로컬 CSV 가 사라진다 — 영구 기록은 이 탭이다."""
    gs_url = str(_load_ds_config().get("gs_url", "")).strip()
    if not gs_url:
        return pd.DataFrame()
    try:
        from common.config import _get_gspread_client
        safe = (acct_name or "기본계좌").replace(" ", "_").replace("/", "_").replace("\\", "_")
        cells = _get_gspread_client().open_by_url(gs_url).worksheet(f"ds_{safe}_일별매매").get_all_values()
        if len(cells) < 2 or "날짜" not in cells[0]:
            return pd.DataFrame()
        df = pd.DataFrame(cells[1:], columns=cells[0])
        df = df[df["날짜"].astype(str).str.strip() != ""]
        for c in df.columns:
            if c not in ("날짜", "매매", "모드", "티어"):
                df[c] = pd.to_numeric(df[c], errors="coerce")
        return df.drop_duplicates("날짜", keep="last").sort_values("날짜").reset_index(drop=True)
    except Exception:
        return pd.DataFrame()


def _restore_ds_daily_from_sheet(acct_name=""):
    """로컬 일별 기록을 구글시트 기록으로 바꿔 놓는다 (수동 보정용). 반환: 불러온 행 수 (0 = 실패)."""
    df = _fetch_ds_daily_sheet(acct_name)
    if df.empty:
        return 0
    os.makedirs(_DS_CONFIG_DIR, exist_ok=True)
    df.to_csv(_ds_daily_path(acct_name), index=False, encoding="utf-8-sig")
    return len(df)


def _save_ds_daily(acct_name, daily_df):
    """B방식 누적: 기존 날짜 보존, 새 날짜만 추가 → 병합본 반환. Cloud: GSheets 동기화."""
    os.makedirs(_DS_CONFIG_DIR, exist_ok=True)
    daily_df = daily_df.copy()
    daily_df["날짜"] = daily_df["날짜"].astype(str)
    path = _ds_daily_path(acct_name)
    if not os.path.exists(path):
        # 로컬 기록이 없으면(서버 재시작 등) 시트의 영구 기록부터 되살린다 —
        # 그러지 않으면 과거 날짜가 전부 '지금 설정'으로 다시 계산돼 B방식이 깨진다.
        _restore_ds_daily_from_sheet(acct_name)
    if os.path.exists(path):
        old = pd.read_csv(path, encoding="utf-8-sig")
        old["날짜"] = old["날짜"].astype(str)
        add = daily_df[~daily_df["날짜"].isin(set(old["날짜"]))]
        merged = pd.concat([old, add], ignore_index=True) if not add.empty else old
    else:
        add = daily_df
        merged = daily_df
    merged = merged.sort_values("날짜").reset_index(drop=True)
    merged.to_csv(path, index=False, encoding="utf-8-sig")

    cfg = _load_ds_config()
    gs_url = cfg.get("gs_url", "")
    if gs_url and not add.empty:
        try:
            import gspread as _gs
            from common.config import _get_gspread_client
            safe = (acct_name or "기본계좌").replace(" ", "_").replace("/", "_").replace("\\", "_")
            ws_name = f"ds_{safe}_일별매매"
            sh = _get_gspread_client().open_by_url(gs_url)
            try:
                ws = sh.worksheet(ws_name)
                cells = ws.get_all_values()
                gs_dates = set()
                if len(cells) > 1 and "날짜" in cells[0]:
                    di = cells[0].index("날짜")
                    gs_dates = {r[di] for r in cells[1:] if len(r) > di}
                add_gs = add[~add["날짜"].isin(gs_dates)]
            except _gs.WorksheetNotFound:
                ws = sh.add_worksheet(title=ws_name, rows=5000, cols=20)
                ws.append_row(daily_df.columns.tolist())
                add_gs = add
            if not add_gs.empty:
                ws.append_rows([[str(v) for v in r] for r in add_gs.values.tolist()],
                               value_input_option="RAW")
        except Exception as _e:
            st.warning(f"⚠️ 일별매매 GSheets 동기화 실패: {_e}")
    return merged


def _read_algoc_orders(url, tab="Rocket"):
    """원본(알고리C/ASTRA) 시트 L4:O 주문 영역 읽기 → [(구분,거래방법,가격,수량), ...]."""
    from common.config import _get_gspread_client
    gc = _get_gspread_client()
    ws = gc.open_by_url(url).worksheet(tab)
    vals = ws.get_all_values()
    rows = []
    for r in range(3, min(len(vals), 20)):       # 4행(인덱스3)부터
        row = vals[r]
        g = row[11].strip() if len(row) > 11 else ""   # L
        m = row[12].strip() if len(row) > 12 else ""   # M
        pr = row[13].strip() if len(row) > 13 else ""  # N
        q = row[14].strip() if len(row) > 14 else ""   # O
        if g in ("매수", "매도"):
            rows.append((g, m, pr, q))
    return rows


def _infer_mode_from_orders(rows, c1, c2, ds_p):
    """원본 주문가 → 모드 역산. c1=전일종가, c2=전전일종가."""
    import math
    def _f(x):
        try:
            return float(str(x).replace(",", ""))
        except Exception:
            return None
    buys = [_f(p) for (g, m, p, q) in rows if g == "매수" and m != "MOC" and _f(p)]
    sells = [_f(p) for (g, m, p, q) in rows if g == "매도" and m != "MOC" and _f(p)]
    # 후보 매수가
    ag_plus = math.floor(c1 * (1 + ds_p.ag_buy_pct / 100) * 100) / 100
    ag_minus = math.floor(c1 * 0.999 * 100) / 100
    f1 = 1 + ds_p.sf_buy_pct1 / 100
    cond1 = (f1 * (c1 + c2)) / (ds_p.sf_ma_base - f1)
    cond2 = c1 * (1 + ds_p.sf_buy_pct2 / 100)
    sf_k = round(min(cond1, cond2), 2)
    detail = {"원본매수가": buys[0] if buys else None,
              "후보_공격FI+": ag_plus, "후보_공격FI-": ag_minus, "후보_방어": sf_k}
    if buys:
        bp = buys[0]
        cands = [("방어", sf_k), ("공격", ag_plus), ("공격", ag_minus)]
        best = min(cands, key=lambda c: abs(c[1] - bp))
        if abs(best[1] - bp) < 0.15:
            # 다른 모드의 후보가도 똑같이 가까우면(1센트 이내 차이) 가릴 수 없다
            other = min(abs(c[1] - bp) for c in cands if c[0] != best[0])
            if other - abs(best[1] - bp) < 0.0101:
                return None, detail
            return best[0], detail
        # 매수가가 어느 후보가와도 안 맞음 = 원본 시트가 아직 이전 거래일 주문 (미갱신) → 역산하지 않는다.
        # 예전에는 아래 매도 패턴으로 넘어가 '공격'으로 오판했다 (2026-11-27 사고 —
        # scripts/dual_sniper_mode_update.py 의 _infer_mode 와 같은 규칙).
        return None, detail
    # 매수 없으면 매도 패턴으로 판정.
    # 방어 시그니처 = '동일 가격 매도 2건 이상'(그룹 MA청산). 공격은 티어별 가격이 전부 다름.
    # 주의: 공격 잔여 익절(다른 가격)이 방어 청산과 섞일 수 있으므로 max-min 방식은 오판
    #       (2026-07-30 사례: 공T1 익절 167.78 + 방어 101.83×5 → 구버전이 공격으로 오판).
    #       또한 공격모드는 빈 슬롯이 있는 한 매일 매수를 내므로 '매수 없음' 자체가 방어 신호.
    if len(sells) >= 2:
        from collections import Counter
        _cnt = Counter(round(s, 2) for s in sells)
        _same_max = max(_cnt.values())
        return ("방어" if _same_max >= 2 else "공격"), detail
    if len(sells) == 1:
        fs = 1 + ds_p.sf_sell_pct / 100
        sf_sell = (fs * (c1 + c2)) / (ds_p.sf_ma_base - fs)
        return ("방어" if abs(sells[0] - sf_sell) < 0.15 else "공격"), detail
    return None, detail


_SRC_VALS = ["자동", "원본시트", "공격", "방어"]
_SRC_LBL = {"자동": "🤖 자동 (원전략 규칙)", "원본시트": "🔗 원본시트 자동",
            "공격": "✋ 수동 공격", "방어": "✋ 수동 방어"}


def _normalize_src(s):
    """사이드바 라벨/내부값 → 내부값."""
    s = str(s)
    if s in _SRC_VALS:
        return s
    for v, lbl in _SRC_LBL.items():       # 정확 라벨 매칭 우선
        if s == lbl:
            return v
    if "원본" in s:                        # 키워드 (구체적인 것 먼저)
        return "원본시트"
    if "공격" in s:
        return "공격"
    if "방어" in s:
        return "방어"
    return "자동"


def _render_ds_source_box(acct_key, acct_data, cfg, sfx):
    """계좌별 모드 소스 선택 + 저장 (원본시트 URL/탭 포함). 저장된 내부값 반환."""
    cur = _normalize_src(acct_data.get("mode_source", "자동"))
    with st.container(border=True):
        st.markdown("##### 🧭 모드 소스 (운용 방식)")
        sel = st.selectbox("소스 선택", _SRC_VALS,
                           index=_SRC_VALS.index(cur), format_func=lambda x: _SRC_LBL[x],
                           key=f"ds_src{sfx}", label_visibility="collapsed")
        au = acct_data.get("algoc_url", "")
        at = acct_data.get("algoc_tab", "Rocket")
        if sel == "원본시트":
            st.success("✅ **그대로 '모드 소스 저장'만 누르면 됩니다.** 매일 아침 자동 산출되는 "
                       "**원전략 오늘의 모드(공격/방어)** 를 받아, 내 파라미터·자본으로 주문을 생성합니다. "
                       "구글시트 연동은 필요 없습니다.")
            # 원본 실계좌 시트 직접 연동은 운영자(시트 소유자)만 — 개인 주문내역 보호
            if not _is_ds_owner():
                st.caption("ℹ️ 운영자가 매일 아침 산출·공유하는 모드를 받아 사용합니다. "
                           "(원본 시트 직접 연동·원시 주문 열람은 운영자 전용)")
            if _is_ds_owner():
                with st.expander("🔧 운영자 전용: 내 실계좌 원본 시트 연동 (모드 역산·공유용)"):
                    st.caption("⚠️ 여기 연결한 시트의 원시 주문은 **나만** 보이고, 역산된 **모드만** "
                               "다른 유저에게 공유됩니다. (미설정 시 공유 모드를 그대로 사용)")
                    a1, a2 = st.columns([3, 1])
                    au = a1.text_input("원본 시트 URL (ASTRA/Rocket)", value=au,
                                       placeholder="https://docs.google.com/spreadsheets/d/...",
                                       key=f"ds_au{sfx}")
                    at = a2.text_input("탭 이름", value=at, key=f"ds_at{sfx}")
                    st.caption("시트를 서비스 계정에 **읽기 공유**: "
                               "`connectspreadsheet@sodium-gateway-485307-f3.iam.gserviceaccount.com`")
        elif sel in ("공격", "방어"):
            st.caption(f"✋ 항상 **{sel}** 모드로 주문을 산출합니다. (원전략 모드를 직접 확인하며 변경)")
        else:
            st.caption("🤖 역설계한 원전략 모드 규칙(SOXL 주간RSI)으로 자동 판정 — 원본 시트 없이도 원전략과 동일합니다.")
        if st.button("💾 모드 소스 저장", key=f"ds_srcsave{sfx}", use_container_width=True):
            acct_data["mode_source"] = sel
            if sel == "원본시트":
                acct_data["algoc_url"] = au.strip()
                acct_data["algoc_tab"] = (at.strip() or "Rocket")
            cfg["accounts"][acct_key] = acct_data
            _save_ds_config(cfg)
            st.success(f"✅ 모드 소스 '{_SRC_LBL[sel]}' 저장됨")
            st.rerun()
    return _normalize_src(acct_data.get("mode_source", "자동"))


def _acct_params(acct_data, p):
    """계좌 저장 파라미터(없으면 사이드바 p) → (DualSniperParams, mode_rule dict)."""
    ap = acct_data.get("params", {})
    def g(k, d):
        return ap.get(k, p.get(k, d))
    sf_w = g("sf_weights", "6, 13, 20, 27, 34")
    try:
        weights = tuple(float(x.strip()) for x in str(sf_w).split(",") if x.strip())
    except Exception:
        weights = (6, 13, 20, 27, 34)
    sf_div = int(g("sf_div", 5))
    if len(weights) != sf_div:
        weights = tuple([6, 13, 20, 27, 34, 40, 46, 52][:sf_div])
    ds_p = DualSniperParams(
        ag_divisions=int(g("ag_div", 6)), ag_buy_pct=float(g("ag_buy", 8.0)),
        ag_sell_alpha=float(g("ag_sell_alpha", 0.4)), ag_hold_alpha=float(g("ag_hold_alpha", 2.0)),
        sf_divisions=sf_div, sf_buy_pct1=float(g("sf_buy1", -0.6)),
        sf_buy_pct2=float(g("sf_buy2", 5.5)), sf_sell_pct=float(g("sf_sell", 0.7)),
        sf_ma_base=int(g("sf_ma_base", 3)), sf_hold=int(g("sf_hold", 8)),
        sf_tier_weights=weights,
        initial_capital=10000.0, fee_rate=float(p.get("fee_rate", 0.0)) / 100, sec_fee_rate=0.0,
        ag_buy_inclusive=False, sf_buy_inclusive=False)
    mode_rule = {"ma_weeks": int(g("ma_weeks", p.get("ma_weeks", 36))),
                 "peak_thr": float(g("peak_thr", p.get("peak_thr", 66.0))),
                 "dn": float(g("dn", p.get("dn", 42.0)))}
    return ds_p, mode_rule


def render_ordersheet_tab(params):
    p = params
    cfg = _load_ds_config()
    today_str = datetime.today().strftime("%Y-%m-%d")
    st.subheader(f"📋 오늘의 주문표 — {today_str}")
    st.caption("계좌별 포트폴리오를 추적하고, 다음 거래일 LOC/MOC 주문을 산출합니다.")

    # ── 📢 오늘 원전략 모드 (전체 유저 공유) ──
    _shared = _load_shared_modes()
    _orig = load_original_modes()
    _last_bundle = (str(_orig['date'].iloc[-1].date()), _orig['mode'].iloc[-1]) if len(_orig) else (None, None)
    if _shared:
        _ld = sorted(_shared.keys())[-1]
        st.info(f"📢 **원전략 모드: `{_shared[_ld]}`** (적용 거래일 {_ld}) — "
                f"원전략을 따라가려면 계좌 모드 소스를 '수동: {_shared[_ld]}'로 두면 됩니다.")
    elif _last_bundle[0]:
        st.caption(f"📜 원전략 실제모드 번들: {_orig['date'].iloc[0].date()} ~ {_last_bundle[0]} "
                   f"(마지막 {_last_bundle[1]}) · 이후 모드는 관리자 공유 시 표시됩니다.")

    accounts = cfg.get("accounts", {})

    # ── 계좌 추가 ──
    with st.expander("➕ 계좌 추가", expanded=(len(accounts) == 0)):
        ac1, ac2 = st.columns(2)
        add_name = ac1.text_input("계좌 이름", "", key="ds_add_name", placeholder="예: PJH, 연습용")
        _dmax = max(datetime.today().date(), datetime(2026, 12, 31).date())
        add_start = ac2.date_input("시작일", pd.to_datetime(p.get("start_date", "2016-01-04")),
                                   min_value=datetime(2010, 3, 11).date(), max_value=_dmax,
                                   key="ds_add_start")
        ac3, _ = st.columns(2)
        add_cap = ac3.number_input("시작 자본 ($)", value=10000.0, step=1000.0, key="ds_add_cap")
        if st.button("✅ 계좌 등록", type="primary", key="ds_add_btn", use_container_width=True):
            nm = add_name.strip()
            if not nm:
                st.error("계좌 이름을 입력하세요.")
            elif nm in accounts:
                st.error(f"'{nm}' 계좌가 이미 존재합니다.")
            else:
                accounts[nm] = {
                    "params": {k: p.get(k) for k in (
                        "ag_div", "ag_buy", "ag_sell_alpha", "ag_hold_alpha", "sf_div", "sf_hold",
                        "sf_buy1", "sf_buy2", "sf_sell", "sf_ma_base", "sf_weights_str",
                        "ma_weeks", "peak_thr", "dn")},
                    "os_start": str(add_start), "os_capital": float(add_cap),
                    "mode_source": _normalize_src(p.get("mode_source", "자동")),
                }
                # sf_weights_str → sf_weights 키 정규화
                accounts[nm]["params"]["sf_weights"] = p.get("sf_weights_str", "6, 13, 20, 27, 34")
                cfg["accounts"] = accounts
                _save_ds_config(cfg)
                st.success(f"✅ '{nm}' 계좌 등록 완료.")
                st.rerun()

    keys = list(accounts.keys())
    if not keys:
        st.info("등록된 계좌가 없습니다. 위에서 계좌를 추가하세요.")
        return

    tabs = st.tabs([f"📊 {k}" for k in keys])
    for i, (tab, key) in enumerate(zip(tabs, keys)):
        with tab:
            _render_ds_account(key, accounts[key], cfg, p, i)


def _render_ds_account(acct_key, acct_data, cfg, p, idx):
    sfx = f"a{idx}"
    os_start = acct_data.get("os_start", "2016-01-04")
    os_capital = float(acct_data.get("os_capital", 10000))
    ds_p, mode_rule = _acct_params(acct_data, p)

    # ── 1) 파라미터 표시 + 수정 ──
    # 현재 파라미터가 프리셋과 일치하면 배지 표시 (DSS/표준편차와 동일 스타일)
    def _preset_of(dp):
        _map = {"ag_div": dp.ag_divisions, "ag_buy": dp.ag_buy_pct,
                "ag_sell_alpha": dp.ag_sell_alpha, "ag_hold_alpha": dp.ag_hold_alpha,
                "sf_div": dp.sf_divisions, "sf_hold": dp.sf_hold,
                "sf_buy1": dp.sf_buy_pct1, "sf_buy2": dp.sf_buy_pct2,
                "sf_sell": dp.sf_sell_pct, "sf_ma_base": dp.sf_ma_base}
        for _pc in _DS_PRESETS:
            if not all(abs(float(_map[_k]) - float(_pc[_k])) < 1e-9 for _k in _map):
                continue
            try:
                _pw = tuple(float(x.strip()) for x in str(_pc["sf_weights"]).split(",") if x.strip())
            except Exception:
                _pw = ()
            if tuple(float(w) for w in dp.sf_tier_weights) == _pw:
                return _pc["label"]
        return None
    _cur_preset_ds = _preset_of(ds_p)

    with st.container(border=True):
        if _cur_preset_ds:
            st.markdown(
                f'<div style="margin-bottom:8px"><span style="display:inline-block;'
                f'background:linear-gradient(90deg,#FFF3E0,#FFE0B2);color:#E65100;'
                f'border:1px solid #FFB74D;border-radius:14px;padding:3px 14px;'
                f'font-size:0.9em;font-weight:700">🏷️ {_cur_preset_ds} 프리셋 적용 중'
                f'</span></div>', unsafe_allow_html=True)
        else:
            st.markdown(
                '<div style="margin-bottom:8px"><span style="display:inline-block;'
                'background:#ECEFF1;color:#546E7A;border:1px solid #B0BEC5;'
                'border-radius:14px;padding:3px 14px;font-size:0.9em;font-weight:700">'
                '🛠️ 커스텀 파라미터</span></div>', unsafe_allow_html=True)
        m1, m2, m3, m4, m5 = st.columns(5)
        m1.metric("공격(분할/매수%)", f"{ds_p.ag_divisions} / {ds_p.ag_buy_pct:g}%")
        m2.metric("공격(매도α/보유α)", f"{ds_p.ag_sell_alpha} / {ds_p.ag_hold_alpha}")
        m3.metric("방어(분할/보유)", f"{ds_p.sf_divisions} / {ds_p.sf_hold}일")
        m4.metric("방어(매수1/2/매도)", f"{ds_p.sf_buy_pct1}/{ds_p.sf_buy_pct2}/{ds_p.sf_sell_pct}")
        m5.metric("모드 규칙", "원전략(wRSI)",
                  help="공격: r≤35↑ · 52≤r<60↑ / 방어: r>65↓ · 40≤r<52↓ (SOXL 주간RSI, 역설계 100% 일치)")
        with st.expander("✏️ 파라미터 수정"):
            # 위젯 session_state 1회 시드 (저장값 → 위젯). 위젯은 key 만 쓰고 value= 미지정.
            for _k, _v in ((f"ds_e_agdiv{sfx}", int(ds_p.ag_divisions)),
                           (f"ds_e_agbuy{sfx}", float(ds_p.ag_buy_pct)),
                           (f"ds_e_agsa{sfx}", float(ds_p.ag_sell_alpha)),
                           (f"ds_e_agha{sfx}", float(ds_p.ag_hold_alpha)),
                           (f"ds_e_sfdiv{sfx}", int(ds_p.sf_divisions)),
                           (f"ds_e_sfhold{sfx}", int(ds_p.sf_hold)),
                           (f"ds_e_sfb1{sfx}", float(ds_p.sf_buy_pct1)),
                           (f"ds_e_sfb2{sfx}", float(ds_p.sf_buy_pct2)),
                           (f"ds_e_sfsell{sfx}", float(ds_p.sf_sell_pct)),
                           (f"ds_e_sfma{sfx}", int(ds_p.sf_ma_base)),
                           (f"ds_e_sfw{sfx}", ", ".join(str(int(x)) for x in ds_p.sf_tier_weights)),
                           (f"ds_e_ma{sfx}", int(mode_rule["ma_weeks"])),
                           (f"ds_e_pk{sfx}", float(mode_rule["peak_thr"])),
                           (f"ds_e_dn{sfx}", float(mode_rule["dn"]))):
                st.session_state.setdefault(_k, _v)

            st.caption("💡 프리셋 — 버튼에 마우스를 올리면 파라미터/성과를 볼 수 있습니다.")
            _pcols = st.columns(max(len(_DS_PRESETS), 2))
            for _pi, pc in enumerate(_DS_PRESETS):
                if _pcols[_pi].button(pc["label"], key=f"ds_preset_{_pi}{sfx}", help=pc["help"],
                                      use_container_width=True):
                    # 위젯 session_state 직접 갱신 → 입력칸 즉시 반영
                    st.session_state[f"ds_e_agdiv{sfx}"] = int(pc["ag_div"])
                    st.session_state[f"ds_e_agbuy{sfx}"] = float(pc["ag_buy"])
                    st.session_state[f"ds_e_agsa{sfx}"] = float(pc["ag_sell_alpha"])
                    st.session_state[f"ds_e_agha{sfx}"] = float(pc["ag_hold_alpha"])
                    st.session_state[f"ds_e_sfdiv{sfx}"] = int(pc["sf_div"])
                    st.session_state[f"ds_e_sfhold{sfx}"] = int(pc["sf_hold"])
                    st.session_state[f"ds_e_sfb1{sfx}"] = float(pc["sf_buy1"])
                    st.session_state[f"ds_e_sfb2{sfx}"] = float(pc["sf_buy2"])
                    st.session_state[f"ds_e_sfsell{sfx}"] = float(pc["sf_sell"])
                    st.session_state[f"ds_e_sfma{sfx}"] = int(pc["sf_ma_base"])
                    st.session_state[f"ds_e_sfw{sfx}"] = str(pc["sf_weights"])
                    for k in ("ag_div", "ag_buy", "ag_sell_alpha", "ag_hold_alpha", "sf_div",
                              "sf_hold", "sf_buy1", "sf_buy2", "sf_sell", "sf_ma_base", "sf_weights"):
                        acct_data.setdefault("params", {})[k] = pc[k]
                    cfg["accounts"][acct_key] = acct_data
                    _save_ds_config(cfg)
                    st.success(f"✅ '{pc['label']}' 적용됨")
                    st.rerun()
            e1, e2, e3, e4 = st.columns(4)
            v_agdiv = e1.number_input("공분할", min_value=1, max_value=12, step=1, key=f"ds_e_agdiv{sfx}")
            v_agbuy = e2.number_input("공매수%", min_value=0.0, max_value=30.0, step=0.5, key=f"ds_e_agbuy{sfx}")
            v_agsa = e3.number_input("공매도α", min_value=0.1, max_value=3.0, step=0.1, key=f"ds_e_agsa{sfx}")
            v_agha = e4.number_input("공보유α", min_value=0.1, max_value=5.0, step=0.1, key=f"ds_e_agha{sfx}")
            f1, f2, f3, f4 = st.columns(4)
            v_sfdiv = f1.number_input("방분할", min_value=1, max_value=12, step=1, key=f"ds_e_sfdiv{sfx}")
            v_sfhold = f2.number_input("방보유", min_value=1, max_value=60, step=1, key=f"ds_e_sfhold{sfx}")
            v_sfb1 = f3.number_input("방매수1", min_value=-10.0, max_value=10.0, step=0.1, key=f"ds_e_sfb1{sfx}")
            v_sfb2 = f4.number_input("방매수2", min_value=0.0, max_value=30.0, step=0.1, key=f"ds_e_sfb2{sfx}")
            g1, g2, g3 = st.columns(3)
            v_sfsell = g1.number_input("방매도", min_value=0.0, max_value=10.0, step=0.1, key=f"ds_e_sfsell{sfx}")
            v_sfma = g2.number_input("MA기준", min_value=2, max_value=10, step=1, key=f"ds_e_sfma{sfx}")
            v_sfw = g3.text_input("티어비중%", key=f"ds_e_sfw{sfx}")
            # 모드 규칙은 원전략 규칙으로 고정 (구 하이브리드 인자는 저장값 그대로 보존만)
            v_ma = st.session_state.get(f"ds_e_ma{sfx}", 36)
            v_pk = st.session_state.get(f"ds_e_pk{sfx}", 66.0)
            v_dn = st.session_state.get(f"ds_e_dn{sfx}", 42.0)
            if st.button("💾 파라미터 저장", type="primary", key=f"ds_save_p{sfx}"):
                # 티어비중 검증: 개수=방분할, 합≈100 아닐 때 경고 (저장은 진행)
                try:
                    _wl = [float(x.strip()) for x in str(v_sfw).split(",") if x.strip()]
                except Exception:
                    _wl = []
                _w_msg = None
                if len(_wl) != int(v_sfdiv):
                    _w_msg = (f"⚠️ 티어비중 개수({len(_wl)})가 방분할({int(v_sfdiv)})과 달라 "
                              f"기본 비중으로 대체됩니다. 쉼표로 {int(v_sfdiv)}개를 입력해 다시 저장하세요.")
                elif abs(sum(_wl) - 100) > 1:
                    _w_msg = f"⚠️ 티어비중 합({sum(_wl):g})이 100이 아닙니다 — 배분이 의도와 다를 수 있어요."
                acct_data["params"] = {
                    "ag_div": v_agdiv, "ag_buy": v_agbuy, "ag_sell_alpha": v_agsa, "ag_hold_alpha": v_agha,
                    "sf_div": v_sfdiv, "sf_hold": v_sfhold, "sf_buy1": v_sfb1, "sf_buy2": v_sfb2,
                    "sf_sell": v_sfsell, "sf_ma_base": v_sfma, "sf_weights": v_sfw,
                    "ma_weeks": v_ma, "peak_thr": v_pk, "dn": v_dn}
                cfg["accounts"][acct_key] = acct_data
                _save_ds_config(cfg)
                if _w_msg:
                    st.warning(_w_msg)   # rerun 생략 → 경고 유지 (저장은 완료됨)
                else:
                    st.success("✅ 저장되었습니다.")
                    st.rerun()

    # ── 1.5) 모드 소스 (계좌별 저장) ──
    saved_src = _render_ds_source_box(acct_key, acct_data, cfg, sfx)

    # ── 2) 이름변경 / 삭제 ──
    mg1, mg2, _ = st.columns([1, 1, 4])
    if mg1.button("✏️ 이름 변경", key=f"ds_rn_btn{sfx}"):
        st.session_state[f"ds_rn{sfx}"] = True
    if mg2.button("🗑️ 계좌 삭제", key=f"ds_del_btn{sfx}"):
        st.session_state[f"ds_del{sfx}"] = True
    if st.session_state.get(f"ds_rn{sfx}"):
        r1, r2, r3, _ = st.columns([2, 1, 1, 3])
        new_nm = r1.text_input("새 이름", acct_key, key=f"ds_newnm{sfx}")
        if r2.button("✅", key=f"ds_rn_ok{sfx}"):
            nm = new_nm.strip()
            if nm and nm not in cfg["accounts"]:
                cfg["accounts"] = {(nm if k == acct_key else k): v for k, v in cfg["accounts"].items()}
                _save_ds_config(cfg)
                for _pf in (_ds_history_path, _ds_daily_path):
                    op, npth = _pf(acct_key), _pf(nm)
                    if os.path.exists(op):
                        os.rename(op, npth)
                st.session_state.pop(f"ds_rn{sfx}", None)
                st.rerun()
        if r3.button("❌", key=f"ds_rn_no{sfx}"):
            st.session_state.pop(f"ds_rn{sfx}", None)
            st.rerun()
    if st.session_state.get(f"ds_del{sfx}"):
        st.warning(f"⚠️ **{acct_key}** 계좌를 삭제하시겠습니까? (히스토리 포함)")
        d1, d2, _ = st.columns([1, 1, 4])
        if d1.button("✅ 삭제", type="primary", key=f"ds_del_ok{sfx}"):
            del cfg["accounts"][acct_key]
            _save_ds_config(cfg)
            for _pf in (_ds_history_path, _ds_daily_path):
                hp = _pf(acct_key)
                if os.path.exists(hp):
                    os.remove(hp)
            st.session_state.pop(f"ds_del{sfx}", None)
            st.rerun()
        if d2.button("❌ 취소", key=f"ds_del_no{sfx}"):
            st.session_state.pop(f"ds_del{sfx}", None)
            st.rerun()

    # ── 3) 시작일 / 자본 ──
    s1, s2, s3 = st.columns([2, 2, 1])
    in_start = s1.date_input("시작일", pd.to_datetime(os_start).date(),
                             min_value=datetime(2010, 3, 11).date(),
                             max_value=max(datetime.today().date(), datetime(2026, 12, 31).date()),
                             key=f"ds_start{sfx}")
    in_cap = s2.number_input("시작 자본 ($)", value=os_capital, step=1000.0, key=f"ds_cap{sfx}")
    if s3.button("💾 저장", key=f"ds_savesc{sfx}"):
        acct_data["os_start"] = str(in_start)
        acct_data["os_capital"] = float(in_cap)
        cfg["accounts"][acct_key] = acct_data
        _save_ds_config(cfg)
        st.success("저장됨")
        st.rerun()

    # ── 4) 자본 조정 ──
    from common.analysis import recalc_adj_history as _recalc
    with st.expander("💰 자본 조정 (증액 / 감액)"):
        st.caption("증액: 양수 · 감액: 음수. **날짜 = 미국장 종료일 기준** → 그 날 종료 후 입금/출금으로 "
                   "보아 **다음 거래일부터** 반영됩니다. (손익률은 좌당가 방식으로 조정분 제외)")
        raw = acct_data.get("capital_adj_history", "[]")
        try:
            adj = json.loads(raw) if isinstance(raw, str) else raw
            if not isinstance(adj, list):
                adj = []
        except Exception:
            adj = []
        ad1, ad2 = st.columns([2, 1])
        adj_date = ad1.date_input("적용 날짜", datetime.today().date(),
                                  min_value=datetime(2010, 3, 11).date(),
                                  max_value=max(datetime.today().date(), datetime(2026, 12, 31).date()),
                                  key=f"ds_adj_d{sfx}")
        adj_amt = ad1.number_input("조정 금액 ($)", value=0.0, step=500.0, key=f"ds_adj_a{sfx}")
        adj_memo = ad1.text_input("메모 (선택)", value="", key=f"ds_adj_m{sfx}",
                                  placeholder="예: 6월 적립 / 일부 출금 / 배당 재투자")
        _adj_dup = any(str(a.get("날짜")) == adj_date.strftime("%Y-%m-%d")
                       and abs(float(a.get("조정금액", 0)) - float(adj_amt)) < 0.005 for a in adj)
        _adj_ok = True
        if _adj_dup and adj_amt != 0:
            _adj_ok = ad1.checkbox(
                f"⚠️ {adj_date} 에 같은 금액({adj_amt:+,.0f})이 이미 있습니다 — 한 번 더 넣는 게 맞습니다",
                key=f"ds_adj_dupok{sfx}")
        if ad2.button("💰 적용", key=f"ds_adj_btn{sfx}", disabled=(adj_amt == 0 or not _adj_ok)):
            _memo = adj_memo.strip() or ("증액" if adj_amt > 0 else "감액")
            adj.append({"날짜": adj_date.strftime("%Y-%m-%d"), "조정금액": float(adj_amt),
                        "누적자본금": 0.0, "메모": _memo})
            adj, _fc = _recalc(adj, os_capital)
            acct_data["capital_adj_history"] = json.dumps(adj, ensure_ascii=False)
            cfg["accounts"][acct_key] = acct_data
            _save_ds_config(cfg)
            st.rerun()
        if adj:
            dfa = pd.DataFrame(adj)
            _show = [c for c in ["날짜", "조정금액", "메모"] if c in dfa.columns]
            ds1, ds2 = st.columns([3, 1])
            ds1.dataframe(dfa[_show], use_container_width=True, hide_index=True)
            # 개별 조정 삭제
            _opts = [f"{a['날짜']} {a['조정금액']:+,.0f} ({a.get('메모','')})" for a in adj]
            _sel = ds2.selectbox("삭제할 항목", ["—"] + _opts, key=f"ds_adj_del_sel{sfx}")
            if _sel != "—" and ds2.button("🗑️ 삭제", key=f"ds_adj_del{sfx}"):
                adj.pop(_opts.index(_sel))
                adj, _fc = _recalc(adj, os_capital) if adj else ([], os_capital)
                acct_data["capital_adj_history"] = json.dumps(adj, ensure_ascii=False)
                cfg["accounts"][acct_key] = acct_data
                _save_ds_config(cfg)
                st.rerun()

    # 자본 조정: 시작자본은 base(os_capital) 불변 — 조정은 '조정일에 현금 투입'으로 반영
    net_adj = 0.0
    _injections = {}
    raw = acct_data.get("capital_adj_history", "[]")
    try:
        for it in (json.loads(raw) if isinstance(raw, str) else raw):
            _d = str(it.get("날짜"))
            _amt = float(it.get("조정금액", 0))
            _injections[_d] = _injections.get(_d, 0.0) + _amt
            if pd.Timestamp(_d) <= pd.Timestamp(datetime.today().date()):
                net_adj += _amt
    except Exception:
        pass
    eff_capital = os_capital + net_adj       # 표시용 유효자본
    ds_p.initial_capital = os_capital        # 시뮬 시작자본 = base (조정은 injections로)

    # ── 5) 주문표 로드 (저장된 모드 소스 사용) ──
    forced = saved_src if saved_src in ("공격", "방어") else None
    use_algoc = (saved_src == "원본시트")
    st.markdown(f"**현재 모드 소스**: {_SRC_LBL[saved_src]}"
                + (f" · 원본탭 `{acct_data.get('algoc_tab','Rocket')}`" if use_algoc else ""))
    if saved_src != "자동":
        st.caption("📜 과거 보유 슬롯은 **원전략 실제모드(2016~2026 번들)** 로 재현됩니다. "
                   "→ 원전략을 과거부터 돌린 것과 동일한 현재 상태.")
    if st.button("📋 주문표 로드", type="primary", key=f"ds_load{sfx}", use_container_width=True):
        try:
            px_df = get_soxl_data()
            algoc_info = None
            shared_today = None
            if use_algoc:
                au = acct_data.get("algoc_url", "").strip()
                at = (acct_data.get("algoc_tab", "Rocket") or "Rocket").strip()
                if _is_ds_owner() and au:
                    # 운영자: 내 실계좌 시트에서 모드 역산 (원시 주문은 나만 열람)
                    rows = _read_algoc_orders(au, at)
                    c1 = float(px_df['close'].iloc[-1]); c2 = float(px_df['close'].iloc[-2])
                    m_inf, det = _infer_mode_from_orders(rows, c1, c2, ds_p)
                    if m_inf is None:
                        # 역산 실패 — 대부분 야후 종가 미갱신(기준종가가 옛날) 탓.
                        _ld = px_df.index[-1].date()
                        st.warning(
                            f"⚠️ **모드 역산 실패** — 원본 주문 {rows}\n\n"
                            f"현재 기준종가: **{_ld} ${c1:.2f}** · 원본 주문가가 이 종가 기반 "
                            f"후보가와 맞지 않습니다. **야후 종가가 아직 미갱신**일 가능성이 큽니다.\n\n"
                            f"→ 5분 후 다시 로드해 보세요 (데이터 캐시 5분). "
                            f"우선 **공유된 모드로 대체**해 주문표를 생성합니다.")
                        _shared = dict(_load_shared_modes())
                        _nd = next_trading_days(px_df.index[-1], 1)
                        _kd = str((_nd[0] if len(_nd) else px_df.index[-1]).date())
                        forced = _shared.get(_kd)    # 공유 모드 폴백 (없으면 번들 carry)
                        shared_today = None          # 미확정 모드는 공유 저장 금지
                    else:
                        forced = m_inf
                        shared_today = m_inf
                        algoc_info = {"mode": m_inf, "detail": det, "orders": rows}
                        # 주중 전환 검증 — 원전략은 '주 첫 거래일'에만 전환 (70회 전수 확인)
                        try:
                            _ld = px_df.index[-1]
                            _od = next_trading_days(_ld, 1)
                            _od = _od[0] if len(_od) else None
                            _prev_mode = build_original_mode_map(
                                px_df, extra_modes=dict(_load_shared_modes())).get(_ld)
                            if (_od is not None and _prev_mode and m_inf != _prev_mode
                                    and pd.Timestamp(_ld).isocalendar()[:2]
                                    == pd.Timestamp(_od).isocalendar()[:2]):
                                # 모드는 그 주의 첫 거래일에만 정해진다 → 주중 전환으로 나온 역산은 버리고
                                # 이번 주 모드를 유지한다 (공유 저장도 하지 않음).
                                st.warning(
                                    f"⚠️ **주중 모드 전환 감지** ({_ld.date()} {_prev_mode} → "
                                    f"{_od.date()} {m_inf}) — 원전략은 주 첫 거래일에만 전환합니다. "
                                    f"역산 결과를 쓰지 않고 **이번 주 모드({_prev_mode})를 유지**합니다. "
                                    f"원본 시트가 아직 갱신 전일 수 있습니다.")
                                forced = _prev_mode
                                shared_today = None
                                algoc_info["mode"] = _prev_mode
                        except Exception:
                            pass
                else:
                    # 일반 유저: 시트 비열람 → 공유된 오늘의 모드만 사용
                    _shared = dict(_load_shared_modes())
                    _nd = next_trading_days(px_df.index[-1], 1)
                    _kd = str((_nd[0] if len(_nd) else px_df.index[-1]).date())
                    forced = _shared.get(_kd)        # 공유 모드 없으면 None → 번들 carry
                    shared_today = forced
            # 모드맵: 자동=역설계 원전략 규칙 / 그 외=원전략 실제모드(번들+공유)
            if saved_src == "자동":
                mode_map = build_auto_mode_map(px_df, ma_weeks=mode_rule["ma_weeks"],
                                               peak_thr=mode_rule["peak_thr"], dn=mode_rule["dn"])
            else:
                extra = dict(_load_shared_modes())   # 공유 일별 모드 (번들 이후)
                if shared_today:
                    _nd = next_trading_days(px_df.index[-1], 1)
                    _kd = (_nd[0] if len(_nd) else px_df.index[-1]).date()
                    extra[str(_kd)] = shared_today
                mode_map = build_original_mode_map(px_df, extra_modes=extra)
            # 자동=원전략 규칙으로 다음 모드 산출 / 그 외=forced 또는 번들·공유 carry
            _mr = mode_rule if saved_src == "자동" else None
            r = build_today_orders(px_df, ds_p, mode_map=mode_map, start_date=str(in_start),
                                   mode_rule=_mr, forced_mode=forced,
                                   capital_injections=_injections or None)
            r["algoc"] = algoc_info
            # B방식 영구 누적: 이번 로드의 일별 행을 계좌 히스토리에 추가 (기존 날짜 불변)
            try:
                _save_ds_daily(acct_key, _ds_daily_view(r.get("daily_log")))
            except Exception:
                pass
        except Exception as e:
            st.error(f"주문표 생성 실패: {e}")
            return
        st.session_state[f"ds_os{sfx}"] = r

    r = st.session_state.get(f"ds_os{sfx}")
    if r is None:
        st.info("👆 '주문표 로드'를 클릭하면 다음 거래일 주문이 생성됩니다.")
        return

    # ── 원본시트 모드 역산 결과 ──
    ai = r.get("algoc")
    if ai:
        d = ai["detail"]
        st.success(f"🔗 **원본시트 자동 모드 = {ai['mode']}** "
                   f"(원본 매수가 ${d.get('원본매수가')} ↔ 방어후보 ${d.get('후보_방어')} / "
                   f"공격후보 ${d.get('후보_공격FI+')}·${d.get('후보_공격FI-')})")
        with st.expander("📥 원본 시트에서 읽은 주문"):
            st.dataframe(pd.DataFrame(ai["orders"], columns=["구분", "거래방법", "가격", "수량"]),
                         hide_index=True, use_container_width=True)
        # 관리자: 다른 유저에게 오늘 모드 공유
        _today_str = str(pd.Timestamp(r["last_date"]).date())
        if st.button(f"📢 오늘({_today_str}) 모드 '{ai['mode']}' 다른 유저에게 공유 저장",
                     key=f"ds_share{sfx}"):
            ok, msg = _save_shared_mode(_today_str, ai["mode"])
            (st.success if ok else st.error)(f"공유 {'완료' if ok else '실패'}: {msg}")

    # ── 요약 (DSS 스타일 카드 헤더) ──
    od = pd.Timestamp(r["order_date"]).strftime("%Y-%m-%d")
    ld = pd.Timestamp(r["last_date"]).strftime("%Y-%m-%d")
    _is_ag = (r["next_mode"] == "공격")
    _mode_icon = "🟥" if _is_ag else "🟦"
    _mode_label = "공격모드 (AG)" if _is_ag else "방어모드 (SF)"
    _mode_bg = "#FFEBEE" if _is_ag else "#E3F2FD"
    _mode_fg = "#C62828" if _is_ag else "#1565C0"
    _rsi_now = f"{r['wrsi_now']:.2f}" if r.get("wrsi_now") is not None else "-"
    _rsi_prev = f"{r['wrsi_prev']:.2f}" if r.get("wrsi_prev") is not None else "-"
    _rsi_col = ("#2E7D32" if r.get("wrsi_now") and r.get("wrsi_prev")
                and r["wrsi_now"] > r["wrsi_prev"] else "#C62828")
    _buy_loc = next((o["가격"] for o in r["orders"] if o["구분"] == "매수"), None)
    _sell_loc = next((o["가격"] for o in r["orders"]
                      if o["구분"] == "매도" and o["거래방법"] == "LOC"), None)
    _cond = (f"${_buy_loc:,.2f}" if _buy_loc else "-") + " / " + (f"${_sell_loc:,.2f}" if _sell_loc else "-")
    st.markdown(f"<div style='font-size:0.82em;color:#888;margin-bottom:4px'>데이터 기준: "
                f"<b>{ld}</b> (${r['last_close']:.2f}) · 소스 {_SRC_LBL.get(saved_src, saved_src)}</div>",
                unsafe_allow_html=True)
    st.markdown(f"""
    <div style="display:flex;gap:10px;margin-bottom:12px">
      <div style="flex:1.2;background:{_mode_bg};border-radius:10px;padding:14px 18px;text-align:center">
        <div style="font-size:0.72em;color:#888;margin-bottom:2px">현재 모드</div>
        <div style="font-size:1.15em;font-weight:700;color:{_mode_fg}">{_mode_icon} {_mode_label}</div>
      </div>
      <div style="flex:1;background:#FAFAFA;border:1px solid #EEE;border-radius:10px;padding:14px 18px;text-align:center">
        <div style="font-size:0.72em;color:#888;margin-bottom:2px">SOXL 주간 RSI</div>
        <div style="font-size:1.15em;font-weight:700;color:#333">{_rsi_now}</div>
        <div style="font-size:0.68em;color:{_rsi_col}">전주 {_rsi_prev}</div>
      </div>
      <div style="flex:1;background:#FAFAFA;border:1px solid #EEE;border-radius:10px;padding:14px 18px;text-align:center">
        <div style="font-size:0.72em;color:#888;margin-bottom:2px">보유 / 분할수</div>
        <div style="font-size:1.15em;font-weight:700;color:#333">{r['n_pos']} / {r['divisions']}</div>
      </div>
      <div style="flex:1;background:#FAFAFA;border:1px solid #EEE;border-radius:10px;padding:14px 18px;text-align:center">
        <div style="font-size:0.72em;color:#888;margin-bottom:2px">매수가 / 매도가</div>
        <div style="font-size:1.0em;font-weight:700;color:#333">{_cond}</div>
      </div>
    </div>
    """, unsafe_allow_html=True)

    _evpnl = sum((r["last_close"] - pv["매수가"]) * pv["수량"] for pv in r["positions"])
    _rp = r.get("return_pct")
    _ret_col = "#2E7D32" if (_rp or 0) >= 0 else "#C62828"
    _ev_col = "#2E7D32" if _evpnl >= 0 else "#C62828"
    _real_col = "#2E7D32" if r["cum_realized"] >= 0 else "#C62828"
    _adj_cap = (f'<div style="font-size:0.68em;color:#0B7A3E;font-weight:600">+ 조정 ${net_adj:+,.0f}</div>'
                if abs(net_adj) > 0.01 else "")
    _nsell = len(r.get("trades", []))
    st.markdown(f"""
    <div style="display:flex;gap:10px;margin-bottom:8px">
      <div style="flex:1;background:#FAFAFA;border:1px solid #EEE;border-radius:10px;padding:12px 16px;text-align:center">
        <div style="font-size:0.72em;color:#888;margin-bottom:2px">시작 자본</div>
        <div style="font-size:1.1em;font-weight:700;color:#333">${os_capital:,.0f}</div>
        {_adj_cap}
      </div>
      <div style="flex:1;background:#FAFAFA;border:1px solid #EEE;border-radius:10px;padding:12px 16px;text-align:center">
        <div style="font-size:0.72em;color:#888;margin-bottom:2px">총자산</div>
        <div style="font-size:1.1em;font-weight:700;color:#333">${r['total_asset']:,.0f}</div>
        <div style="font-size:0.68em;color:{_ret_col};font-weight:600">{_rp:+.2f}% (좌당가)</div>
      </div>
      <div style="flex:1;background:#FAFAFA;border:1px solid #EEE;border-radius:10px;padding:12px 16px;text-align:center">
        <div style="font-size:0.72em;color:#888;margin-bottom:2px">평가손익</div>
        <div style="font-size:1.1em;font-weight:700;color:{_ev_col}">${_evpnl:+,.0f}</div>
      </div>
      <div style="flex:1;background:#FAFAFA;border:1px solid #EEE;border-radius:10px;padding:12px 16px;text-align:center">
        <div style="font-size:0.72em;color:#888;margin-bottom:2px">누적실현손익</div>
        <div style="font-size:1.1em;font-weight:700;color:{_real_col}">${r['cum_realized']:+,.0f}</div>
        <div style="font-size:0.68em;color:#888">매도 {_nsell}회</div>
      </div>
      <div style="flex:1;background:#FAFAFA;border:1px solid #EEE;border-radius:10px;padding:12px 16px;text-align:center">
        <div style="font-size:0.72em;color:#888;margin-bottom:2px">예수금</div>
        <div style="font-size:1.1em;font-weight:700;color:#333">${r['cash']:,.0f}</div>
      </div>
    </div>
    """, unsafe_allow_html=True)

    # ── 내일 주문 ──
    st.divider()
    st.subheader(f"📑 오늘의 주문  ({od})")
    _buy_s = f"${_buy_loc:,.2f}" if _buy_loc else "-"
    _sell_s = f"${_sell_loc:,.2f}" if _sell_loc else "-"
    st.markdown(f"<div style='font-size:0.85em;color:#888;margin-bottom:8px'>"
                f"기준종가({ld}) = <b>${r['last_close']:,.2f}</b>&ensp;·&ensp;"
                f"모드 <b>{r['next_mode']}</b>&ensp;·&ensp;"
                f"매수가 <b>{_buy_s}</b> / 매도가 <b>{_sell_s}</b></div>",
                unsafe_allow_html=True)
    if r["orders"]:
        # 운영자 전용 원본 대조 (ai = 원본시트 주문 → 운영자에게만 존재). 일반 유저는 컬럼 없음.
        _orig = None
        if ai:
            _orig = []
            for _oo in ai.get("orders", []):
                _og = str(_oo[0]).strip() if len(_oo) > 0 else ""       # 구분(매수/매도)
                _md = str(_oo[1]).strip() if len(_oo) > 1 else ""       # 거래방법(LOC/MOC)
                try:
                    _op = float(str(_oo[2]).replace(",", ""))           # 가격
                except Exception:
                    _op = None                                          # MOC 등 가격 없음
                try:
                    _oq = int(float(str(_oo[3]).replace(",", ""))) if len(_oo) > 3 else 0
                except Exception:
                    _oq = 0
                _orig.append((_og, _md, _op, _oq))

        # 원본 대조는 가격뿐 아니라 **수량**도 본다. (2026-12-08: 가격만 비교해, 자본 조정이
        # 중복 입력돼 수량이 7% 작게 나가는데도 '일치'로 표시됐다.)
        # 원본은 방어 매도를 티어별 여러 줄로, 우리는 한 줄로 내므로 같은 (구분, 가격) 끼리 합쳐 비교.
        def _okey(gubun, method, price):
            return (gubun, "MOC") if (price is None or method == "MOC") else (gubun, float(price))

        _ours = {}
        for _o in r["orders"]:
            if int(_o.get("수량", 0)) > 0:
                _k = _okey(_o["구분"], _o["거래방법"], _o["가격"])
                _ours[_k] = _ours.get(_k, 0) + int(_o["수량"])
        _orig_sum = {}
        for _og, _md, _op, _oq in (_orig or []):
            _k = _okey(_og, _md, _op)
            if _k[1] != "MOC":      # 가격 표기 차이(±1%)는 같은 주문으로 본다 → 가장 가까운 우리 가격에 붙임
                _near = [k for k in _ours if k[0] == _og and k[1] != "MOC"
                         and abs(k[1] - _k[1]) / max(k[1], 1) < 0.01]
                if _near:
                    _k = min(_near, key=lambda k: abs(k[1] - _k[1]))
            _orig_sum[_k] = _orig_sum.get(_k, 0) + _oq

        def _orig_match(o):
            """None(대조 안 함) / '✅ 일치' / '⚠️ 수량 다름 (원본 N주)' / '⚠️ 원본없음'."""
            if _orig is None:
                return None
            _k = _okey(o["구분"], o["거래방법"], o["가격"])
            if _k not in _orig_sum:
                return "⚠️ 원본없음"
            if _orig_sum[_k] == _ours.get(_k, 0):
                return "✅ 일치"
            return f"⚠️ 수량 다름 (원본 {_orig_sum[_k]:,}주)"

        rows = []
        for o in r["orders"]:
            # 수량 0 이하 주문 제외 (현금 부족 매수 등 실행 불가 주문 노이즈 제거)
            if int(o.get("수량", 0)) <= 0:
                continue
            gubun = ("🔴 MOC매도" if o["거래방법"] == "MOC" else
                     "🔵 LOC매도" if o["구분"] == "매도" else "🟠 LOC매수")
            price = "시장가(종가)" if o["가격"] is None else f"${o['가격']:,.2f}"
            amt = (o["수량"] * (o["가격"] or r["last_close"]))
            _row = {"구분": gubun, "사유": o["사유"], "주문가": price,
                    "수량": f"{o['수량']:,}주", "예상금액": f"${amt:,.0f}",
                    "비고 (계산 근거)": o.get("비고", "")}
            _m = _orig_match(o)
            if _m is not None:
                _row["원본대조"] = _m
            rows.append(_row)

        def _style(row):
            s = [""] * len(row)
            ix = list(row.index).index("구분")
            v = row["구분"]
            s[ix] = ("color:#C62828;font-weight:bold" if "MOC" in v else
                     "color:#1565C0;font-weight:bold" if "매도" in v else
                     "color:#E65100;font-weight:bold")
            if "원본대조" in row.index:
                jx = list(row.index).index("원본대조")
                s[jx] = ("color:#E65100;font-weight:bold" if "⚠️" in str(row["원본대조"])
                         else "color:#2E7D32")
            return s
        _ord_tab1_ds, _ord_tab2_ds = st.tabs(["📋 매일 주문", "🔄 퉁치기 주문 (자전거래 회피)"])
        with _ord_tab1_ds:
            if rows:
                st.dataframe(pd.DataFrame(rows).style.apply(_style, axis=1),
                             use_container_width=True, hide_index=True, height=38 + 35 * len(rows))
                st.caption("💡 매도 LOC는 목표가 이상 종가 시 체결 · 매수 LOC는 주문가 이하 종가 시 체결 · "
                           "MOC는 손절일 도래분(시장가 종가 청산). MOC가 있는 날은 다른 LOC 매도가 보류됩니다.")
            else:
                st.info("💤 오늘은 매수/매도 주문 없음 (매수 대기 or 현금 부족)")
            # 1티어 매도 보류 안내 — 전일종가>전일MA5 + 슬롯1 보유 시 매도가 빠진 이유
            _held_t1 = any(pv.get("티어") == 1 for pv in r["positions"])
            _has_sell = any(o["구분"] == "매도" and o["거래방법"] == "LOC" for o in r["orders"])
            if r.get("hold_tier1") and _held_t1 and not _has_sell:
                _m5 = r.get("last_ma5")
                _detail = (f" (전일종가 ${r['last_close']:,.2f} > MA5 ${_m5:,.2f})"
                           if _m5 is not None else "")
                st.info(f"ℹ️ **전일 종가가 MA(5)보다 큰 경우 1티어는 매도하지 않습니다.**{_detail} "
                        f"→ 상승 초입에서 첫 슬롯을 끌고 가는 규칙이라 오늘은 매도 주문이 없습니다.")

        with _ord_tab2_ds:
            # 진단 기준: '원 주문 vs 퉁치기 결과가 실제로 다른가' (orders_differ)
            try:
                try:
                    from dss_engine import build_tungchigi_orders as _bto_ds, \
                        orders_differ as _od_ds
                except ImportError:
                    import importlib, dss_engine as _de
                    _de = importlib.reload(_de)
                    _bto_ds, _od_ds = _de.build_tungchigi_orders, _de.orders_differ
                _raw_ds = _ds_order_rows(r)
                _tng_ds = _bto_ds(_raw_ds)
                if _tng_ds and _od_ds(_raw_ds, _tng_ds):
                    st.warning("⚠️ 매일 주문에 매수/매도 상계 구간 있음 (자전거래 위험) — "
                               "자전거래 거부 증권사는 아래 퉁치기 주문을 사용하세요.")
                else:
                    st.success("✅ 매일 주문과 퉁치기 결과가 동일 — 어느 증권사든 "
                               "매일 주문 그대로 사용 가능합니다.")
                if _tng_ds:
                    _tng_rows_ds = [{
                        "구분": ("🔴 MOC매도" if t["방법"] == "MOC" else
                                 ("🔵 LOC매도" if t["구분"] == "매도" else "🟠 LOC매수")),
                        "주문가": "시장가(종가)" if t["방법"] == "MOC" else f"${t['가격']:,.2f}",
                        "수량": f"{t['수량']:,}주",
                    } for t in _tng_ds]
                    st.dataframe(pd.DataFrame(_tng_rows_ds), use_container_width=True,
                                 hide_index=True, height=38 + 35 * len(_tng_rows_ds))
                    st.caption("※ 어떤 종가에도 순 체결 결과는 매일 주문과 동일합니다 (상계 제거).")
            except Exception as _e_tng_ds:
                st.error(f"퉁치기 계산 실패: {_e_tng_ds}")
        if _orig is not None:
            _qdiff = [(k, _ours[k], _orig_sum[k]) for k in _ours
                      if k in _orig_sum and _orig_sum[k] != _ours[k] and _ours[k] > 0]
            if _qdiff:
                _ratios = [q_o / q_m for _k2, q_m, q_o in _qdiff]
                _avg = sum(_ratios) / len(_ratios)
                _same = max(_ratios) - min(_ratios) < 0.02
                st.warning(
                    "⚠️ **원본 시트와 주문 수량이 다릅니다** (가격은 같음). "
                    + (f"모든 주문이 원본의 약 **{1 / _avg * 100:.0f}%** 크기로 일정하게 다릅니다 → "
                       "매매 규칙이 아니라 **자본 규모**가 다른 것입니다. 시작 자본과 "
                       "「💰 자본 조정」 이력(중복 입력·금액·날짜)을 확인하세요."
                       if _same else
                       "주문마다 차이 비율이 달라 보유 내역 자체가 원본과 어긋났을 수 있습니다."))
            st.caption("🔎 **원본대조(운영자 전용)**: 가격과 **수량**을 함께 비교합니다. "
                       "수량이 다르면 `⚠️ 수량 다름`, 원본 시트에 없는 주문은 `⚠️ 원본없음`. "
                       "표시만 참고용이며 **텔레그램·시트 전송은 우리 엔진 주문 그대로** 나갑니다. "
                       "(일반 유저에겐 이 컬럼이 보이지 않습니다)")
    else:
        st.info("다음 거래일 주문 없음 (조건 미충족).")

    # ── 보유 슬롯 ──
    st.markdown("##### 📦 현재 보유 슬롯")
    if r["positions"]:
        pr = []
        for pv in r["positions"]:
            pnl = (r["last_close"] / pv["매수가"] - 1) * 100
            pr.append({"모드": pv["모드"], "티어": f"T{pv['티어']}",
                       "매수일": pd.Timestamp(pv["매수일"]).strftime("%Y-%m-%d"),
                       "매수가": f"${pv['매수가']:.2f}", "수량": f"{pv['수량']:,}주",
                       "매도목표": f"${pv['매도목표']:.2f}" if pv["매도목표"] else "MA청산",
                       "손절예정일": pd.Timestamp(pv["손절예정일"]).strftime("%Y-%m-%d"),
                       "평가손익": f"{pnl:+.1f}%"})
        st.dataframe(pd.DataFrame(pr), use_container_width=True, hide_index=True,
                     height=38 + 35 * len(pr))
    else:
        st.info("현재 보유 슬롯 없음 (전량 현금).")

    # ── 일별 매매 상세표 (B방식 영구 누적 기록) ──
    st.markdown("##### 📑 일별 매매 상세표")
    daily_hist = _load_ds_daily(acct_key)
    if daily_hist.empty:                       # 아직 저장 전 → 이번 재시뮬로 표시
        daily_hist = _ds_daily_view(r.get("daily_log"))
    if not daily_hist.empty:
        daily_hist = daily_hist.copy()
        daily_hist["날짜"] = daily_hist["날짜"].astype(str)
        nb = int((pd.to_numeric(daily_hist.get("매수량"), errors="coerce") > 0).sum())
        ns_ = int((pd.to_numeric(daily_hist.get("매도량"), errors="coerce") > 0).sum())
        st.caption(f"기록 {daily_hist['날짜'].iloc[0]} ~ {daily_hist['날짜'].iloc[-1]} · "
                   f"총 {len(daily_hist)}일 (매수 {nb}회 / 매도 {ns_}회)")
        st.info("ℹ️ 이 기록은 **주문표 로드 시점마다 누적 저장**된 데이터입니다 (B방식). "
                "파라미터를 변경해도 **과거 기록은 변경되지 않습니다.**")
        if str(cfg.get("gs_url", "")).strip():
            with st.expander("🔧 기록 보정 — 구글시트 기록으로 다시 불러오기"):
                st.caption(f"구글시트 `ds_{acct_key}_일별매매` 탭이 영구 기록입니다. 시트에서 기록을 "
                           "고쳤거나 화면의 표가 시트와 다를 때, 화면 쪽 기록을 시트 내용으로 바꿉니다. "
                           "(시트는 바뀌지 않습니다)")
                if st.button("📥 시트 기록으로 다시 불러오기", key=f"ds_daily_restore{sfx}"):
                    _n = _restore_ds_daily_from_sheet(acct_key)
                    if _n:
                        st.success(f"✅ 시트 기록 {_n}일치를 불러왔습니다.")
                        st.rerun()
                    else:
                        st.error("시트에서 기록을 읽지 못했습니다. 탭 이름과 공유 권한을 확인하세요.")
        _show = daily_hist.iloc[::-1].reset_index(drop=True)
        st.dataframe(_show, use_container_width=True, hide_index=True,
                     height=min(38 + 35 * len(_show), 480))
        dlc1, dlc2 = st.columns(2)
        dlc1.download_button("📥 CSV 다운로드", _show.to_csv(index=False).encode("utf-8-sig"),
                             f"dual_sniper_daily_{acct_key}.csv", "text/csv", key=f"ds_dldaily{sfx}")
        try:
            import io as _io
            _buf = _io.BytesIO()
            with pd.ExcelWriter(_buf, engine="openpyxl") as _w:
                _show.to_excel(_w, index=False, sheet_name="일별매매")
            dlc2.download_button("📊 엑셀 다운로드", _buf.getvalue(),
                                 f"dual_sniper_daily_{acct_key}.xlsx", key=f"ds_dlxls{sfx}",
                                 mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet")
        except Exception:
            pass
    else:
        st.info("주문표를 로드하면 일별 기록이 누적 저장됩니다.")

    # ── 일일 주문표 스냅샷 저장 ──
    hc1, hc2 = st.columns([1, 3])
    if hc1.button("💾 오늘 주문 기록 저장", key=f"ds_savehist{sfx}"):
        n_buy = sum(1 for o in r["orders"] if o["구분"] == "매수")
        n_sell = sum(1 for o in r["orders"] if o["구분"] == "매도")
        snap = {"날짜": od, "기준종가": round(r["last_close"], 2), "모드": r["next_mode"],
                "모드소스": saved_src,
                "보유슬롯": r["n_pos"], "매수주문": n_buy, "매도주문": n_sell,
                "현금": round(r["cash"]), "총자산": round(r["total_asset"]),
                "누적실현": round(r["cum_realized"])}
        _save_ds_history(acct_key, snap)
        st.success(f"✅ {od} 기록 저장됨")

    hist = _load_ds_history(acct_key)
    if not hist.empty:
        with st.expander(f"📋 누적 기록 ({len(hist)}건)"):
            st.dataframe(hist.iloc[::-1].reset_index(drop=True), use_container_width=True,
                         hide_index=True, height=min(38 + 35 * len(hist), 400))
            st.download_button("📥 기록 CSV", hist.to_csv(index=False).encode("utf-8-sig"),
                               f"dual_sniper_{acct_key}.csv", "text/csv", key=f"ds_dlhist{sfx}")



# ══════════════════════════════════════════════
# 탭4: 전략 소개 & 성과 분석
# ══════════════════════════════════════════════

def _render_norm_viz():
    """공격모드 매도조건/보유기간 정규화 — α 슬라이더 + 표 + 곡선 차트."""
    s1, s2 = st.columns(2)
    a_sell = s1.slider("매도조건 α", 0.2, 1.5, 0.4, 0.1, key="ds_viz_sa",
                       help="작을수록 곡선이 가팔라짐 (저RSI에서 익절폭 급증)")
    a_hold = s2.slider("보유기간 α", 0.5, 4.0, 2.0, 0.5, key="ds_viz_ha")

    def _clip(r):
        return max(0.0, min(1.0, (r - 35) / 30))
    rs_sell = [65, 62, 59, 56, 53, 50, 47, 44, 41, 38, 35]
    sell = [round(0.1 + 2.9 * (1 - _clip(r)) ** (1 / a_sell), 2) for r in rs_sell]
    rs_hold = [70, 65, 60, 55, 50, 45, 40, 35]
    hold = [int(round(7 + 23 * (1 - _clip(r)) ** (1 / a_hold))) for r in rs_hold]

    g1, g2 = st.columns(2)
    with g1:
        st.caption(f"📈 매도조건 정규화 표 (α = {a_sell})")
        fig = go.Figure(go.Scatter(x=rs_sell, y=sell, mode="lines+markers",
                                   fill="tozeroy", line=dict(color="#4FC3F7", width=2),
                                   marker=dict(size=7), fillcolor="rgba(79,195,247,0.15)"))
        fig.update_layout(height=240, margin=dict(l=0, r=0, t=6, b=0),
                          xaxis=dict(autorange="reversed", title="매수RSI", dtick=3),
                          yaxis=dict(title="매도%", ticksuffix="%"))
        st.plotly_chart(fig, use_container_width=True)
        st.dataframe(pd.DataFrame({"매수RSI": rs_sell, "매도기준": [f"{v:.2f}%" for v in sell]}),
                     hide_index=True, use_container_width=True, height=240)
        st.caption("매도기준(%) = 0.1 + 2.9 × (1−x)^(1/α),  x=(매수RSI−35)/30")
    with g2:
        st.caption(f"📈 보유기간 정규화 표 (α = {a_hold})")
        fig2 = go.Figure(go.Scatter(x=rs_hold, y=hold, mode="lines+markers",
                                    fill="tozeroy", line=dict(color="#4FC3F7", width=2),
                                    marker=dict(size=7), fillcolor="rgba(79,195,247,0.15)"))
        fig2.update_layout(height=240, margin=dict(l=0, r=0, t=6, b=0),
                           xaxis=dict(autorange="reversed", title="매수RSI", dtick=5),
                           yaxis=dict(title="보유일", ticksuffix="일"))
        st.plotly_chart(fig2, use_container_width=True)
        st.dataframe(pd.DataFrame({"매수RSI": rs_hold, "보유일": [f"{v}일" for v in hold]}),
                     hide_index=True, use_container_width=True, height=240)
        st.caption("보유일 = 7 + 23 × (1−x)^(1/α),  x=(매수RSI−35)/30")


def _render_mode_chart():
    """주간 RSI + 규칙 경계선 + 모드 구간 음영 (역설계 원전략 규칙)."""
    from dual_sniper_engine import calc_rsi_wilder, determine_mode_rule
    try:
        pxf = get_soxl_data()
    except Exception as e:
        st.caption(f"(데이터 로드 실패: {e})")
        return
    wc = pxf['close'].resample('W-FRI').last().dropna()
    if len(wc) > 0 and wc.index[-1].date() > pxf.index[-1].date():
        wc = wc.iloc[:-1]
    wr = calc_rsi_wilder(wc.values.astype(float), 14)
    modes, m = [], '방어'                      # 주 i 모드 = (wr[i-2], wr[i-1]) 판정
    for i in range(len(wr)):
        if i >= 2:
            m = determine_mode_rule(wr[i - 2], wr[i - 1], m)
        modes.append(m)
    df = pd.DataFrame({'wk': wc.index, 'rsi': wr, 'mode': modes}).dropna()
    rng = st.radio("기간", ["1년", "3년", "2016~", "전체"], index=1, horizontal=True, key="ds_mchart_rng")
    if rng != "전체":
        cut = (pd.Timestamp("2016-01-01") if rng == "2016~"
               else df['wk'].iloc[-1] - pd.DateOffset(years=1 if rng == "1년" else 3))
        df = df[df['wk'] >= cut]
    fig = go.Figure()
    # 모드 음영 (연속 구간)
    grp = (df['mode'] != df['mode'].shift()).cumsum()
    for _, g in df.groupby(grp):
        x0 = g['wk'].iloc[0] - pd.Timedelta(days=4)
        x1 = g['wk'].iloc[-1] + pd.Timedelta(days=3)
        fig.add_vrect(x0=x0, x1=x1, line_width=0, layer="below",
                      fillcolor="rgba(229,57,53,0.10)" if g['mode'].iloc[0] == '공격'
                      else "rgba(30,136,229,0.10)")
    fig.add_trace(go.Scatter(x=df['wk'], y=df['rsi'], mode="lines+markers",
                             name="SOXL 주간RSI", line=dict(color="#37474F", width=1.6),
                             marker=dict(size=4)))
    for y, txt, col in [(65, "65 과열(하락→방어)", "#1E88E5"), (60, "60", "#9E9E9E"),
                        (52, "52 중립선", "#6D4C41"), (40, "40", "#9E9E9E"),
                        (35, "35 바닥(상승→공격)", "#E53935")]:
        fig.add_hline(y=y, line_dash="dot", line_color=col, line_width=1,
                      annotation_text=txt, annotation_position="right",
                      annotation_font_size=10, annotation_font_color=col)
    fig.update_layout(height=360, margin=dict(l=0, r=110, t=10, b=0), hovermode="x unified",
                      yaxis=dict(title="주간 RSI(14)", range=[max(0, df['rsi'].min() - 5),
                                                             min(100, df['rsi'].max() + 5)]),
                      showlegend=False)
    st.plotly_chart(fig, use_container_width=True)
    st.caption("배경: 🟥 공격 주 / 🟦 방어 주 (그 주의 모드는 직전 확정 주봉 2개로 판정) · "
               "점선: 규칙 경계 35·40·52·60·65")


def _render_mode_now(*_legacy, **_kw):
    """이번 주/지난 주 모드 판정 근거 — 역설계 원전략 규칙을 실제 수치로 표시."""
    from dual_sniper_engine import calc_rsi_wilder, determine_mode_rule, RULE_DEFAULT as T
    try:
        pxf = get_soxl_data()
    except Exception as e:
        st.caption(f"(데이터 로드 실패: {e})")
        return
    wc = pxf['close'].resample('W-FRI').last().dropna()
    if len(wc) > 0 and wc.index[-1].date() > pxf.index[-1].date():
        wc = wc.iloc[:-1]                                  # 미완성 현재 주봉 제외
    wv = wc.values.astype(float)
    if len(wv) < 20:
        st.caption("(주봉 데이터 부족)")
        return
    wrsi = calc_rsi_wilder(wv, 14)

    rows = []
    for i in range(len(wv) - 6, len(wv)):
        d = wrsi[i] - wrsi[i - 1]
        rows.append({"주말(금)": wc.index[i].strftime("%Y-%m-%d"), "주봉종가": f"${wv[i]:.2f}",
                     "wRSI(14)": f"{wrsi[i]:.1f}", "전주대비": f"{d:+.1f} {'↑' if d > 0 else '↓'}"})
    st.dataframe(pd.DataFrame(rows), hide_index=True, use_container_width=True)

    def _explain(r, rr):
        up, dn = r > rr, r < rr
        checks = [
            (f"과열권 하락: r {r:.1f} > {T['s_top']:.0f} AND 하락", r > T['s_top'] and dn, "🟦 방어"),
            (f"중하단 하락: {T['s_lo']:.0f} ≤ r {r:.1f} < {T['s_mid']:.0f} AND 하락",
             T['s_lo'] <= r < T['s_mid'] and dn, "🟦 방어"),
            (f"바닥권 반등: r {r:.1f} ≤ {T['a_lo']:.0f} AND 상승", r <= T['a_lo'] and up, "🟥 공격"),
            (f"중단 상승: {T['a_mid']:.0f} ≤ r {r:.1f} < {T['a_hi']:.0f} AND 상승",
             T['a_mid'] <= r < T['a_hi'] and up, "🟥 공격"),
        ]
        return checks

    def _block(title, r, rr, dr, drr, prev_mode, mode):
        lines = [f"**{title} → {'🟥 공격' if mode == '공격' else '🟦 방어'}**",
                 f"판단 데이터: r = {dr} wRSI **{r:.1f}**, rr = {drr} wRSI **{rr:.1f}** "
                 f"→ {'상승 ↑' if r > rr else '하락 ↓'} ({r - rr:+.1f})", ""]
        hit = None
        for i, (txt, ok, md) in enumerate(_explain(r, rr), 1):
            lines.append(f"{i}. {txt} → {'🔔 **발동 ' + md + '**' if ok else '❌'}")
            if ok and hit is None:
                hit = md
        lines.append("")
        lines.append(f"→ {'조건 발동' if hit else '발동 조건 없음 → 직전 모드(' + prev_mode + ') 유지'} → **{mode}**")
        st.markdown("  \n".join(lines))

    # 주별 모드 재생 (최근 판정의 직전 모드를 정확히 얻기 위해)
    modes, m = [], '방어'
    for i in range(len(wrsi)):
        if i >= 2:
            m = determine_mode_rule(wrsi[i - 2], wrsi[i - 1], m)
        modes.append(m)
    nxt = determine_mode_rule(wrsi[-2], wrsi[-1], modes[-1])
    d1, d2, d3 = (wc.index[-k].strftime("%m/%d") for k in (1, 2, 3))
    cc1, cc2 = st.columns(2)
    with cc1:
        _block("📅 이번 주(다가오는 세션)", wrsi[-1], wrsi[-2], d1, d2, modes[-1], nxt)
    with cc2:
        _block("📅 지난 주", wrsi[-2], wrsi[-3], d2, d3, modes[-2], modes[-1])
    st.caption("※ 룩어헤드 없음 — 각 주의 모드는 직전 확정 주봉 2개(지난주 r, 지지난주 rr)만 사용. "
               "금요일 주봉 확정 → 다음 주 첫 거래일부터 적용.")


def render_intro_tab(params=None):
    st.subheader("📖 Dual Sniper Pro — 전략 소개")

    st.markdown("""
**SOXL** 대상 **공격/방어 2모드 슬롯(티어) 기반 그리드 매매 전략**입니다.
원전략 스프레드시트(10.5년, 2,621거래일)와 PDF를 역설계하여 백테스트 엔진을 구축했고,
**실제 모드를 입력하면 원전략을 사실상 완벽 재현**합니다.

| 검증 항목 | 원전략 실제모드 | **자동모드(역설계 규칙)** |
|---|---|---|
| 모드 일치 (2016~2026, 562주) | — | **100%** (일별 2,705일 전부) |
| CAGR (공격형, 2016~) | 99.1% | **99.1%** |
| MDD | -26.1% | **-26.1%** |
| 매수티어 / 매도사유 일치 | 98.4% / 97.5% | 동일 |

> · **원전략 실제모드**: 로케트셋 시트의 실제 모드 기록(번들)으로 재현
> · **자동모드**: 비공개였던 모드 전환 규칙을 **SOXL 주간RSI**로 역설계 — 원전략과 완전히 동일한 모드를 원본 시트 없이 산출
""")

    with st.expander("🟥 공격모드 로직 (추세 상승 구간)", expanded=True):
        st.markdown("""
**컨셉**: 빈번한 소액 회전. 슬롯(티어)별 독립 관리.

**📍 FI (Follow Indicator) 란?**
- **전일 종가의 등락 방향**을 나타내는 추세 추종 신호입니다.
- `FI > 0` = 전일 **상승 마감** (종가 > 전전일 종가) → 모멘텀 ON
- `FI ≤ 0` = 전일 **하락/보합 마감** → 모멘텀 OFF
- 즉 "어제 시장이 올랐나 내렸나"로 오늘 매수 공격성을 결정합니다.

**매수** — 매일 1개 티어 LOC 매수주문 (전일 FI 부호로 분기)
- 전일 **상승**(FI>0): `전일종가 × (1 + 8.0%)` → 모멘텀 타고 **천장을 넓게** 열어 적극 매수 (8% 이내면 체결)
- 전일 **하락**(FI≤0): `전일종가 × (1 − 0.1%)` → 떨어지는 칼날 주의, **0.1% 더 빠지면** 신중 진입
- 슬롯 6개, 가장 낮은 빈 슬롯을 채움

**매수RSI 정규화** — 매도 익절폭과 보유기간을 매수 시점 RSI로 연속 조절. **α를 바꾸면 곡선이 즉시 갱신**됩니다.
""")
        _render_norm_viz()
        st.markdown("""
→ RSI 낮은(공포) 구간 매수일수록 **익절폭을 크게, 보유를 길게**. (반등 여력이 크니 넉넉히 기다림)

**1티어 보류** — 전일종가 > 전일 MA(5)면 슬롯1의 LOC 매도를 보류(MOC 제외) → 상승추세에서 첫 슬롯을 끌고 감.
""")

    with st.expander("🟦 방어모드 로직 (추세 하락/횡보 구간)", expanded=True):
        st.markdown("""
**컨셉**: 보수적. **역피라미딩**(하락할수록 큰 물량) 후 MA 반등 시 전량 익절.

**매수** — 두 조건 중 더 낮은 가격으로 LOC
- 조건1(MA): `(0.994 × 직전 2일 종가합) / (3 − 0.994)`  *(MA −0.6%)*
- 조건2(종가): `전일종가 × (1 + 5.5%)`
- 슬롯 5개, **티어별 매수비중 6 → 13 → 20 → 27 → 34%**

**매도** — MA 돌파 시 **전량 청산** (LOC)
- `매도가 = (1.007 × 직전 2일 종가합) / (3 − 1.007)`  *(3일 MA +0.7%)*
- **1티어 보류(공통규칙)**: 전일종가 > 전일 MA(5)면 **슬롯1은 매도 보류**(MOC 제외) → 상승 초입에 첫 슬롯을 끌고 감. (2026-06-30 스펙: 공격·방어 공통)

**보유기간** — 8거래일 고정, 만기 MOC 청산.
""")

    with st.expander("💰 비중·자금 배분 로직 (티어 할당)", expanded=True):
        st.markdown("""
**컨셉**: 작게 시작 → 약할 때 키워 매집 → **현금 한도 내에서만** 운용 (레버리지 금지).

#### 📊 티어별 매수비중 (점증 램프)
각 슬롯(티어)에 들어갈 자본 비중을 **오름차순**으로 둡니다. 예: 방어 5분할 기본값
`6 → 13 → 20 → 27 → 34%` (합 100).
- **첫 티어(T1)는 6%로 아주 작게** 진입 → 사자마자 반등해도 손실 미미
- 가격이 더 빠질수록 **큰 비중**의 다음 티어가 들어옴 → **역피라미딩(물타기)** 으로 평단가 개선

#### 🧮 할당 공식 — "남은 현금"을 "남은 비중"에 비례 배분
> 📄 **원전략 공식 설명서 §4 그대로** (역설계 아님, 스펙 확정):
```
매수할당금 = 시작현금 × ( 다음티어 비중 ÷ 남은티어 비중합 )
```
- **기준은 총자산·시작자본이 아니라 "시작현금"(장 시작 시점 현금)** 입니다.
- 남은 비중합으로 정규화 → 5티어를 다 채우면 **각 티어가 정확히 시작자본의 6/13/20/27/34%**, 합계 100% 투자.
- 즉 이상적(풀현금·가격불변) 상황에선 "자본 대비 고정 비중"과 **수학적으로 동일**. 다만 매번 실제 현금으로 재계산해 **정수주·체결가 오차를 자동 보정**합니다.

#### 💵 단일 현금풀 — 공격·방어가 한 통장 공유
- 공격·방어는 **하나의 현금 잔고**를 같이 씁니다 (모드별 분리 자본 ❌).
- 모드가 전환돼도 **기존 보유분은 청산하지 않고 carry** → 각자의 매도목표에서 익절.
- 따라서 공격분이 현금을 묶고 있으면, 새 방어 티어는 **남은 현금 기준**으로 작아집니다.
  → 두 모드가 동시에 풀사이즈로 쌓여 노출이 폭발하는 것을 **구조적으로 차단** (안전장치).

> **예) 시드 $50,000, 공격 2슬롯에 $14,000 묶임 → 현금 $36,000**
> 방어 T1 = `36,000 × 6% = $2,160` (시드 6% $3,000 아님 · 총자산 6%도 아님)

#### ✅ 원전략 교차검증 (2016~2026, 198건)
| 할당 기준 가설 | 실제 시트와 평균오차 |
|---|---|
| **현재현금 × 비중** (본 엔진) | **0.73%** (정수주 잔돈 수준) |
| 총자산 × 비중 | 94.3% (불일치) |

원전략도 **70회 중 49회**를 티어 보유 중에 모드 전환했고, 그때마다 새 모드 할당이 **현금 × 비중**과 일치했습니다 — 단일 현금풀·현금기준 배분이 원전략의 실제 방식임을 확인.

> **MDD 효과**: 작은 첫 진입 + 약세 매집 + 레버리지 금지 + 교차모드 노출상한 → 3배 ETF인 SOXL에서도 MDD를 -20%대로 억제. (공격 매수공격성↓ 순으로 -26→-23→-21%)
""")

    with st.expander("🧭 모드 전환 규칙 (역설계 — 원전략과 100% 일치)", expanded=True):
        st.markdown("""
원전략은 모드 전환 규칙을 **비공개**로 두었습니다. 공개된 힌트는 공식 설명서 §1의 한 줄뿐 —
*"주간 RSI 흐름(상승/하락, 기준선 돌파)에 따라 전환, 조건 중 하나라도 충족되면 전환, 주간 캔들 확정 기준"*.
이 힌트와 2016~2026 실제 모드 기록 **562주**를 대조해 **전 주차 100% 일치하는 규칙**을 찾아냈습니다.

---

#### 📐 1. 무엇을 보나 — 지표 2개
| 기호 | 의미 | 계산 |
|---|---|---|
| **r** | **지난주** 주간 RSI | SOXL 금요일 종가(무조정) 주봉으로 RSI(14, Wilder) |
| **rr** | **지지난주** 주간 RSI | 같은 방식, 한 주 전 값 |
| **방향** | r > rr → **상승** / r < rr → **하락** | 두 값의 비교만 사용 (폭은 무관, 0.1만 움직여도 방향 인정) |

- 레벨(구간)은 **r(가장 최근 확정 주봉)** 으로 판단합니다. *(DSS 동파법은 rr 기준 — 여기가 결정적 차이)*
- 판정 시점: **금요일 장 마감으로 주봉 확정 → 다음 주 첫 거래일부터 적용** (주중 전환 없음)

---

#### 🗺️ 2. 구간별 규칙표 — r 위치 × 방향

| r 구간 | 📈 상승하면 | 📉 하락하면 | 해석 |
|---|---|---|---|
| **65 초과** (과열권) | ⏸️ 유지 | 🟦 **방어 전환** | 과열 상태에서 꺾임 = 고점 신호 |
| **60 ~ 65** | ⏸️ 유지 | ⏸️ 유지 | 판단 보류 구간 |
| **52 ~ 60** (중단) | 🟥 **공격 전환** | ⏸️ 유지 | 중립선 위 상승 탄력 |
| **40 ~ 52** (중하단) | ⏸️ 유지 | 🟦 **방어 전환** | 중립선 아래로 밀림 |
| **35 ~ 40** | ⏸️ 유지 | ⏸️ 유지 | 판단 보류 구간 |
| **35 이하** (바닥권) | 🟥 **공격 전환** | ⏸️ 유지 | 과매도 바닥에서 반등 시작 |

> 경계값: 35 이하 / 40 이상 / **52** 이상 / 60 미만 / 65 초과. 중립선이 50이 아니라 **52**인 것이 특징 —
> 51.x에서 반등해도 공격 전환이 안 되고, 51.x로 밀리면 방어로 전환됩니다.

**⏸️ 유지** = 아무 조건도 발동하지 않으면 **직전 모드를 그대로 이어감**. 562주 중 **372주(66%)** 가 유지,
190주에서 조건이 발동(그중 73번이 실제 전환, 나머지는 이미 같은 모드라 재확인).

---

#### 🔎 3. 실제 사례로 보기
| 날짜(적용주) | rr → r | 판정 | 조건 |
|---|---|---|---|
| 2020-03-30 | 29.6 → **34.5** ↑ | 🟥 공격 | 바닥권 반등 — 코로나 폭락 바닥 |
| 2025-04-14 | 27.1 → **29.7** ↑ | 🟥 공격 | 바닥권 반등 — 관세 쇼크 바닥 |
| 2025-12-01 | 50.0 → **59.3** ↑ | 🟥 공격 | 중단 상승 |
| 2026-05-18 | 88.2 → **80.7** ↓ | 🟦 방어 | 과열권 하락 — 고점 이탈 |
| 2017-02-13 | 71.4 → **71.1** ↓ | 🟦 방어 | 과열권 하락 (−0.3만 꺾여도 발동) |
| 2022-01-24 | 58.9 → **43.3** ↓ | 🟦 방어 | 중하단 하락 — 2022 약세장 진입 |
| 2026-07-20 | 59.0 → **49.6** ↓ | 🟦 방어 | 중하단 하락 |
| 2016-09-12 | 76.0 → **59.9** ↓ | ⏸️ 공격 유지 | 65 아래로 **급락**은 과열하락 아님 (60~65 미만 하락 = 무발동) |
| 2017-05-01 | 62.4 → **64.8** ↑ | ⏸️ 방어 유지 | 60~65 상승은 무발동 |
| 2016-05-23 | 44.9 → **51.95** ↑ | ⏸️ 방어 유지 | 52에 0.05 미달 — 중단상승 무발동 |

> 💡 **급락은 방어 신호가 아니다**: 과열권(76)에서 60까지 폭락해도 r이 65 아래면 '과열하락'이 아니고,
> 52~60 구간 하락도 무발동이라 공격이 유지됩니다. 반대로 과열권에 **머문 채 살짝만 꺾여도** 방어로 갑니다.
> 즉 이 규칙은 "많이 떨어졌나"가 아니라 **"어느 구간에서 방향이 바뀌었나"** 를 봅니다.

---

#### 📊 4. 통계 (2016-01 ~ 2026-10, 562주)
| 항목 | 값 |
|---|---|
| 전환 횟수 | **73회** (공격↔방어 37/36) · 연평균 약 7회 |
| 전환 원인 | 중단상승 **33** · 중하단하락 **26** · 과열하락 **10** · 바닥반등 **4** |
| 모드 지속 | 공격 평균 7.7주(최장 32주) · 방어 평균 7.5주(최장 42주) |
| 공격 주 비중 | 51% |
| 연도별 전환 | 2017년 2회(추세 명확) ~ 2023년 12회(등락 반복) |

→ 대부분의 전환(59/73)은 **중립선(52) 근처의 방향 전환**으로 일어나고, 과열하락·바닥반등은
드물지만 **큰 고점·저점을 잡는 결정적 신호**입니다.

---

#### ✅ 5. 검증
| 항목 | 결과 |
|---|---|
| 지표 정합 | 원전략 시트 wRSI = SOXL 주간RSI(14) — 547주 평균오차 **0.02** (SOXX·SMH·QQQ 아님) |
| 모드 일치 | 2016-01-04 ~ 2026-10 일별 **2,705일 100%** (불일치 0일) |
| 백테스트 | 공격형 CAGR 99.1% / MDD −26.1% — 원전략 실제모드와 소수점까지 동일 (균형형·안정형도 동일) |
| 전환 시점 | 73회 전부 주 첫 거래일 (월요일, 월요일 휴장 시 화요일) |
""")
        st.markdown("---")
        st.markdown("##### 📈 주간 RSI와 모드 구간 (규칙 시각화)")
        _render_mode_chart()
        st.markdown("---")
        st.markdown("##### 🔍 지금 모드는 어떻게 정해졌나? (실시간 계산)")
        _render_mode_now()

    with st.expander("⚠️ 유의사항 & 한계", expanded=True):
        st.markdown("""
- **2011~2015(반도체 약세장) 포함 시 Calmar 1.1로 하락** — 좋은 숫자는 부분적으로 반도체 secular 강세장 덕. 레버리지 추세전략의 정직한 한계.
- 원전략의 진짜 강점은 **위기연도(2020 +143%, 2022 +124%) 정밀 타이밍** — 이제 역설계 규칙으로 자동모드도 동일하게 재현됩니다.
- **최고 성과를 원하면 수동 모드 입력**(원전략 시그널 추종)이 자동모드보다 우수합니다.
- 실거래 주문표의 '다음 세션 모드'는 가장 최근 확정 주봉(지난주/지지난주)으로 산출 — 백테스트의 1주 지연과는 분리.
""")

    st.divider()

    # ══════════════════════════════════════════════
    # 성과 분석
    # ══════════════════════════════════════════════
    st.subheader("📊 전략 성과 분석")
    st.caption("모드 소스를 고른 뒤 프리셋을 선택해 종합 성과를 분석합니다. (사이드바 설정값 선택 시 사이드바 파라미터 사용)")

    if params is None:
        st.info("성과 분석은 사이드바에서 듀얼스나이퍼를 선택한 상태에서 이용하세요.")
        return

    src = st.radio("파라미터 / 모드 소스",
                   ["🧭 사이드바 설정값", "⚖️ 기본 (자동모드)", "📜 원전략 실제모드 (2016~)"],
                   horizontal=True, key="ds_intro_src",
                   help="자동모드=역설계 원전략 규칙 / 원전략 실제모드=로케트셋 실제 모드(번들) — 둘은 2016~ 동일")
    use_orig_modes = (src == "📜 원전략 실제모드 (2016~)")

    if src in ("⚖️ 기본 (자동모드)", "📜 원전략 실제모드 (2016~)"):
        _plabels = [pc["label"] for pc in _DS_PRESETS]
        _psel = st.selectbox("📦 파라미터 (프리셋)", _plabels, key="ds_intro_preset",
                             help="\n\n".join(f"• {pc['label']}:\n{pc['help']}" for pc in _DS_PRESETS))
        _pc = _DS_PRESETS[_plabels.index(_psel)]
        _pname = _psel
        ds_p = DualSniperParams(
            ag_divisions=int(_pc["ag_div"]), ag_buy_pct=float(_pc["ag_buy"]),
            ag_sell_alpha=float(_pc["ag_sell_alpha"]), ag_hold_alpha=float(_pc["ag_hold_alpha"]),
            sf_divisions=int(_pc["sf_div"]), sf_hold=int(_pc["sf_hold"]),
            sf_buy_pct1=float(_pc["sf_buy1"]), sf_buy_pct2=float(_pc["sf_buy2"]),
            sf_sell_pct=float(_pc["sf_sell"]), sf_ma_base=int(_pc["sf_ma_base"]),
            sf_tier_weights=tuple(float(x) for x in str(_pc["sf_weights"]).split(",") if x.strip()),
            ag_buy_inclusive=False, sf_buy_inclusive=False,
            fee_rate=float(params.get("fee_rate", 0.0)) / 100, sec_fee_rate=0.0)
        mr = {"ma_weeks": 36, "peak_thr": 66.0, "dn": 42.0}
        cap = float(params.get("initial_capital", 10000))
        start, end = str(params.get("start_date", "2016-01-04")), str(params.get("end_date"))
    else:
        _pname = "사이드바 설정값"
        ds_p = _make_params(params)
        mr = {"ma_weeks": params["ma_weeks"], "peak_thr": params["peak_thr"], "dn": params["dn"]}
        cap = float(params["initial_capital"])
        start, end = str(params["start_date"]), str(params["end_date"])

    with st.expander("🔎 적용 파라미터 확인"):
        st.markdown(f"""
- **파라미터**: {_pname}
- **기간**: {start} ~ {end} · **초기자본** ${cap:,.0f}
- **공격**: 분할 {ds_p.ag_divisions} · 매수 {ds_p.ag_buy_pct}% · 매도α {ds_p.ag_sell_alpha} · 보유α {ds_p.ag_hold_alpha}
- **방어**: 분할 {ds_p.sf_divisions} · 보유 {ds_p.sf_hold}일 · 매수1 {ds_p.sf_buy_pct1}% · 매수2 {ds_p.sf_buy_pct2}% · 매도 {ds_p.sf_sell_pct}%
- **티어비중**: {', '.join(str(int(x)) for x in ds_p.sf_tier_weights)}
- **모드규칙**: {'원전략 실제모드(번들)' if use_orig_modes else '역설계 원전략 규칙 (SOXL 주간RSI: 공격 r≤35↑·52~60↑ / 방어 r>65↓·40~52↓)'}
""")

    if st.button("▶ 성과 분석 실행", type="primary", key="ds_intro_run", use_container_width=True):
        try:
            px_df = get_soxl_data()
            if use_orig_modes:
                mode_map = build_original_mode_map(px_df, extra_modes=dict(_load_shared_modes()))
            else:
                mode_map = build_auto_mode_map(px_df, **mr)
        except Exception as e:
            st.error(f"데이터/모드 로드 실패: {e}")
            return
        with st.spinner("백테스트 실행 중..."):
            log, trades = run_backtest(px_df, ds_p, mode_map=mode_map,
                                       start_date=start, return_trades=True)
        log = log[(log['날짜'] >= pd.Timestamp(start)) & (log['날짜'] <= pd.Timestamp(end))].reset_index(drop=True)
        st.session_state["ds_intro_log"] = log
        st.session_state["ds_intro_trades"] = trades
        st.session_state["ds_intro_cap"] = cap
        st.session_state["ds_intro_range"] = (start, end)
        st.session_state["ds_intro_dsp"] = ds_p
        st.session_state["ds_intro_mr"] = mr
        st.session_state["ds_intro_orig"] = use_orig_modes

    log = st.session_state.get("ds_intro_log")
    if log is None or log.empty:
        st.info("👆 '성과 분석 실행' 버튼을 클릭하면 종합 성과를 확인할 수 있습니다.")
        return
    trades = st.session_state["ds_intro_trades"]
    cap = st.session_state["ds_intro_cap"]
    start, end = st.session_state["ds_intro_range"]
    _render_ds_performance(log, trades, cap, start, end,
                           st.session_state.get("ds_intro_dsp"),
                           st.session_state.get("ds_intro_mr"),
                           st.session_state.get("ds_intro_orig", False))


def _render_ds_performance(log, trades, cap, start, end, ds_p=None, mr=None, use_orig=False):
    from common.analysis import (compute_annual_stats, compute_monthly_pivot,
                                  compute_sharpe_sortino, compute_rolling_perf, compute_bnh)
    assets = log['총자산'].values.astype(float)
    m = compute_metrics(log, trades, cap)
    sharpe, sortino = compute_sharpe_sortino(assets)

    # ── 핵심 지표 ──
    st.markdown("##### 📈 핵심 지표")
    c = st.columns(5)
    c[0].metric("최종 자산", f"${m['최종자산']:,.0f}")
    c[1].metric("총수익률", f"{m['총수익률(%)']:,.0f}%")
    c[2].metric("CAGR", f"{m['CAGR(%)']:.1f}%")
    c[3].metric("MDD", f"{m['MDD(%)']:.1f}%")
    c[4].metric("Calmar", f"{m['Calmar']:.2f}")
    c = st.columns(5)
    c[0].metric("Sharpe", f"{sharpe:.2f}")
    c[1].metric("Sortino", f"{sortino:.2f}")
    c[2].metric("승률", f"{m['승률(%)']:.1f}%")
    c[3].metric("매도횟수", f"{m['총매도횟수']:,}회")
    c[4].metric("평균보유", f"{m['평균보유일']:.1f}일")

    days = len(log)
    ag_ratio = (log['모드'] == '공격').mean() * 100
    bh_assets, bh_idx = compute_bnh(
        get_soxl_data().rename(columns={'close': 'Close'}), start, end, cap)
    c = st.columns(5)
    c[0].metric("거래일수", f"{days:,}일")
    c[1].metric("투자기간", f"{days/252:.1f}년")
    c[2].metric("공격일 비중", f"{ag_ratio:.0f}%")
    c[3].metric("평균손익/건", f"${m['평균손익']:,.0f}")
    if len(bh_assets):
        bh_ret = (bh_assets[-1] / cap - 1) * 100
        c[4].metric("B&H 수익률", f"{bh_ret:,.0f}%",
                    delta=f"{m['총수익률(%)']-bh_ret:+,.0f}%p")

    # ── 자산 곡선 + B&H (로그) ──
    st.markdown("##### 💰 자산 곡선 (로그 스케일)")
    figA = go.Figure()
    figA.add_trace(go.Scatter(x=log['날짜'], y=assets, name="전략 총자산",
                              line=dict(color="#2E86C1", width=1.8)))
    if len(bh_assets):
        figA.add_trace(go.Scatter(x=bh_idx, y=bh_assets, name="B&H (SOXL)",
                                  line=dict(color="gray", dash="dot", width=1.2)))
    figA.update_layout(height=380, yaxis_type="log", hovermode="x unified",
                       margin=dict(l=0, r=0, t=20, b=0), legend=dict(orientation="h", y=1.02))
    st.plotly_chart(figA, use_container_width=True)

    # ── 드로다운 ──
    peak = np.maximum.accumulate(assets)
    dd = (assets - peak) / peak * 100
    st.markdown("##### 📉 드로다운")
    figD = go.Figure(go.Scatter(x=log['날짜'], y=dd, fill="tozeroy",
                                line=dict(color="#E74C3C", width=1)))
    figD.update_layout(height=230, margin=dict(l=0, r=0, t=10, b=0),
                       yaxis_title="DD (%)", hovermode="x unified")
    st.plotly_chart(figD, use_container_width=True)

    # ── 연도별 ──
    hist = log[['날짜', '총자산']].rename(columns={'총자산': '총자산($)'})
    st.markdown("##### 📅 연도별 성과")
    annual = compute_annual_stats(hist, cap)
    # 연도별 공격일 비중 추가
    lg = log.copy(); lg['연도'] = lg['날짜'].dt.year
    agy = lg.groupby('연도').apply(lambda g: round((g['모드'] == '공격').mean() * 100)).to_dict()
    annual['공격일(%)'] = annual['연도'].map(agy)
    ca1, ca2 = st.columns([1, 1])
    ca1.dataframe(annual, use_container_width=True, hide_index=True, height=min(38+35*len(annual), 430))
    figY = px.bar(annual, x="연도", y="연간수익률(%)", color="연간수익률(%)",
                  color_continuous_scale="RdYlGn", text_auto=".0f")
    figY.add_hline(y=0, line_dash="dash", line_color="gray")
    figY.update_layout(height=min(38+35*len(annual), 430), margin=dict(l=0, r=0, t=10, b=0),
                       showlegend=False)
    ca2.plotly_chart(figY, use_container_width=True)

    # ── 월별 히트맵 (표준편차와 동일 스타일 — 공용 monthly_perf_table) ──
    st.markdown("##### 🗓️ 월별 수익률 히트맵")
    try:
        from common.analysis import monthly_perf_table
        _eq = log.set_index('날짜')['총자산'].astype(float)
        _md = log.set_index('날짜')['모드']
        st.markdown(monthly_perf_table(_eq, mode=_md,
                                       mode_short={'공격': '공', '방어': '방'},
                                       card=True),
                    unsafe_allow_html=True)
    except Exception:
        st.caption("월별 데이터 부족")

    # ── 롤링 1년 ──
    if days > 260:
        st.markdown("##### 🔄 롤링 1년 (252거래일) CAGR / MDD")
        rc, rm = compute_rolling_perf(assets, 252)
        figR = make_subplots(specs=[[{"secondary_y": True}]])
        figR.add_trace(go.Scatter(x=log['날짜'], y=rc, name="롤링 CAGR(%)",
                                  line=dict(color="#27AE60")), secondary_y=False)
        figR.add_trace(go.Scatter(x=log['날짜'], y=rm, name="롤링 MDD(%)",
                                  line=dict(color="#E74C3C")), secondary_y=True)
        figR.update_layout(height=300, hovermode="x unified", margin=dict(l=0, r=0, t=10, b=0),
                           legend=dict(orientation="h", y=1.02))
        st.plotly_chart(figR, use_container_width=True)

    # ── 거래 통계 ──
    if len(trades):
        st.markdown("##### 🧾 거래 통계")
        wins = trades[trades['실현손익'] > 0]
        losses = trades[trades['실현손익'] <= 0]
        ag_tr = trades[trades['모드'] == '공격']
        sf_tr = trades[trades['모드'] == '방어']
        t = st.columns(4)
        t[0].metric("익절 / 손절", f"{len(wins)} / {len(losses)}")
        t[1].metric("평균 익절 / 손절",
                    f"${wins['실현손익'].mean():,.0f} / ${losses['실현손익'].mean():,.0f}"
                    if len(wins) and len(losses) else "-")
        t[2].metric("공격 거래", f"{len(ag_tr):,}건")
        t[3].metric("방어 거래", f"{len(sf_tr):,}건")
        with st.expander(f"📋 전체 거래 기록 ({len(trades):,}건)"):
            td = trades.copy()
            td['매수일'] = pd.to_datetime(td['매수일']).dt.strftime('%Y-%m-%d')
            td['매도일'] = pd.to_datetime(td['매도일']).dt.strftime('%Y-%m-%d')
            st.dataframe(td, use_container_width=True, hide_index=True, height=400)
            st.download_button("📥 거래기록 CSV", td.to_csv(index=False).encode('utf-8-sig'),
                               "dual_sniper_perf_trades.csv", "text/csv", key="ds_intro_dl")

    dates = pd.to_datetime(log['날짜']).tolist()

    # ── 회복력 분석 (10% 이상 하락 에피소드) ──
    st.divider()
    st.markdown("##### 🛡️ 회복력 분석 (10% 이상 하락 에피소드)")
    st.caption("고점 대비 10% 이상 하락한 구간별로, 어디까지 빠지고 얼마 만에 회복했는지 분석합니다.")
    rec = []
    pv = float(assets[0]); pi = 0; indd = False; tv = pv; ti = 0
    for i in range(1, len(assets)):
        cur = float(assets[i]); ddp = (cur - pv) / pv * 100
        if not indd:
            if cur > pv:
                pv, pi = cur, i
            elif ddp <= -10:
                indd = True; tv, ti = cur, i
        else:
            if cur < tv:
                tv, ti = cur, i
            if cur >= pv:
                rec.append({"고점": str(dates[pi].date()), "고점 자산": f"${pv:,.0f}",
                            "최대하락 시점": str(dates[ti].date()), "저점 자산": f"${tv:,.0f}",
                            "하락율": f"{(tv-pv)/pv*100:.1f}%", "회복 시점": str(dates[i].date()),
                            "기간(일)": (dates[i]-dates[pi]).days})
                indd = False; pv, pi = cur, i; tv, ti = cur, i
    if indd:
        rec.append({"고점": str(dates[pi].date()), "고점 자산": f"${pv:,.0f}",
                    "최대하락 시점": str(dates[ti].date()), "저점 자산": f"${tv:,.0f}",
                    "하락율": f"{(tv-pv)/pv*100:.1f}%", "회복 시점": "미회복 ⏳",
                    "기간(일)": (dates[-1]-dates[pi]).days})
    if rec:
        def _clr(v):
            s = str(v)
            return "color:#C62828;font-weight:bold" if (("%" in s and s.startswith("-")) or "미회복" in s) else ""
        st.dataframe(pd.DataFrame(rec).style.map(_clr), hide_index=True, use_container_width=True)
    else:
        st.info("10% 이상 하락 에피소드가 없습니다.")

    # ── Top 5 최대 낙폭 구간 ──
    peak2 = np.maximum.accumulate(assets)
    dd_s = pd.Series((assets - peak2) / peak2 * 100, index=pd.to_datetime(log['날짜']))
    indd2 = False; st2 = None; pers = []
    for dt2, dv2 in dd_s.items():
        if dv2 < 0 and not indd2:
            indd2 = True; st2 = dt2
        elif dv2 == 0 and indd2:
            indd2 = False
            sub = dd_s[st2:dt2]
            pers.append({"시작일": str(st2.date()), "회복일": str(dt2.date()),
                         "기간(일)": (dt2 - st2).days, "최대낙폭(%)": round(float(sub.min()), 2)})
    if pers:
        ddf = pd.DataFrame(pers).nsmallest(5, "최대낙폭(%)").reset_index(drop=True)
        ddf.index += 1
        st.markdown("**Top 5 최대 낙폭 구간**")
        st.dataframe(ddf.style.format({"최대낙폭(%)": "{:.2f}%"}), use_container_width=True)

    # ── 롤링 성과 (1/2/3년) ──
    st.divider()
    st.markdown("##### 🔄 롤링 성과 분석")
    st.caption("구간별 성과 추이. 특정 시기에만 좋은 게 아닌지 검증합니다.")
    rtabs = st.tabs(["1년 롤링", "2년 롤링", "3년 롤링"])
    for win, rt in zip([252, 504, 756], rtabs):
        with rt:
            if len(assets) > win:
                rc = np.full(len(assets), np.nan); rm = np.full(len(assets), np.nan)
                yrs = win / 252
                for ri in range(win, len(assets)):
                    seg = assets[ri-win:ri+1]
                    rc[ri] = ((seg[-1]/seg[0])**(1/yrs)-1)*100
                    sp = np.maximum.accumulate(seg)
                    rm[ri] = float(((seg-sp)/sp).min())*100
                vmask = ~np.isnan(rc)
                figr = make_subplots(specs=[[{"secondary_y": True}]])
                figr.add_trace(go.Scatter(x=log['날짜'][vmask], y=rc[vmask], name="롤링 CAGR(%)",
                                          line=dict(color="#1565C0", width=2)), secondary_y=False)
                figr.add_trace(go.Scatter(x=log['날짜'][vmask], y=rm[vmask], name="롤링 MDD(%)",
                                          line=dict(color="#EF5350", width=1.5, dash="dot")), secondary_y=True)
                figr.add_hline(y=0, line_dash="dash", line_color="#aaa")
                figr.update_layout(height=320, legend=dict(orientation="h", y=1.1),
                                   margin=dict(l=0, r=0, t=10, b=0))
                st.plotly_chart(figr, use_container_width=True)
                rr = st.columns(3)
                rr[0].metric("평균 CAGR", f"{np.nanmean(rc):+.1f}%")
                rr[1].metric("최고 CAGR", f"{np.nanmax(rc):+.1f}%")
                rr[2].metric("최저 CAGR", f"{np.nanmin(rc):+.1f}%")
            else:
                st.info(f"분석 기간이 {win//252}년보다 짧습니다.")

    # ── 모드별 성과 & 손익률 분포 ──
    if len(trades):
        st.divider()
        st.markdown("##### 🔄 공격 vs 방어 매매 성과")
        def _ms(df, nm):
            if not len(df):
                return {"모드": nm, "매도 횟수": 0, "승률": "-", "평균손익": "-", "총손익": "-"}
            w = (df['실현손익'] > 0).mean()*100
            return {"모드": nm, "매도 횟수": len(df), "승률": f"{w:.1f}%",
                    "평균손익": f"${df['실현손익'].mean():+,.0f}", "총손익": f"${df['실현손익'].sum():+,.0f}"}
        agt = trades[trades['모드'] == '공격']; sft = trades[trades['모드'] == '방어']
        st.dataframe(pd.DataFrame([_ms(agt, "🟥 공격"), _ms(sft, "🟦 방어"), _ms(trades, "📊 전체")]),
                     hide_index=True, use_container_width=True)
        # 손익률 분포 (왜도/첨도)
        st.markdown("##### 📊 매도 수익률 분포")
        pr = trades['수익률(%)'].values.astype(float)
        sk = float(pd.Series(pr).skew()); ku = float(pd.Series(pr).kurtosis())
        figh = go.Figure(go.Histogram(x=pr.tolist(), nbinsx=40,
                                      marker_color="#3498DB"))
        figh.add_vline(x=0, line_dash="dash", line_color="#333")
        figh.add_vline(x=float(np.mean(pr)), line_dash="dot", line_color="#1565C0",
                       annotation_text=f"평균 {np.mean(pr):+.2f}%")
        figh.update_layout(height=300, xaxis_title="수익률(%)", yaxis_title="빈도(회)",
                           margin=dict(l=0, r=0, t=10, b=0))
        st.plotly_chart(figh, use_container_width=True)
        pq = st.columns(4)
        pq[0].metric("평균 수익률", f"{np.mean(pr):+.2f}%")
        pq[1].metric("중앙값", f"{np.median(pr):+.2f}%")
        pq[2].metric("왜도(Skew)", f"{sk:.2f}", help="양수=가끔 큰 수익")
        pq[3].metric("첨도(Kurt)", f"{ku:.2f}", help="높을수록 극단값 빈번")

    # ── 현금 활용률 ──
    if '현금' in log.columns:
        st.divider()
        st.markdown("##### 💵 현금 활용률 (투자 비율)")
        cash = log['현금'].values.astype(float)
        invr = np.clip((1 - cash/assets)*100, 0, 100)
        cu = st.columns(3)
        cu[0].metric("평균 투자비율", f"{np.mean(invr):.1f}%")
        cu[1].metric("최대 투자비율", f"{np.max(invr):.1f}%")
        cu[2].metric("평균 현금비율", f"{100-np.mean(invr):.1f}%")
        figc = go.Figure(go.Scatter(x=log['날짜'], y=invr, fill="tozeroy",
                                    line=dict(color="rgba(255,179,0,0.9)", width=1),
                                    fillcolor="rgba(255,179,0,0.4)"))
        figc.update_layout(height=240, yaxis=dict(range=[0, 100], title="투자비율(%)"),
                           margin=dict(l=0, r=0, t=10, b=0), hovermode="x unified")
        st.plotly_chart(figc, use_container_width=True)

    # ── 파라미터 민감도 분석 ──
    if ds_p is not None and mr is not None:
        st.divider()
        st.markdown("##### 🎛️ 파라미터 민감도 분석")
        st.caption("현재 매수/매도 조건 주변의 Calmar 분포. 과최적화 여부를 확인합니다.")
        with st.expander("🔍 민감도 히트맵 보기 (클릭하여 실행)"):
            smode = st.radio("분석 대상 모드", ["🟦 방어모드", "🟥 공격모드"], horizontal=True,
                             key="ds_sens_mode")
            if st.button("▶ 민감도 분석 실행 (25회)", key="ds_sens_run"):
                try:
                    pxf = get_soxl_data()
                    mm = (build_original_mode_map(pxf, extra_modes=dict(_load_shared_modes()))
                          if use_orig else build_auto_mode_map(pxf, **mr))
                except Exception as e:
                    st.error(f"데이터 로드 실패: {e}")
                else:
                    if smode == "🟦 방어모드":
                        bc, sc = ds_p.sf_buy_pct2, ds_p.sf_sell_pct
                        brange = np.round(np.linspace(max(0.5, bc-3), bc+3, 5), 2)
                        srange = np.round(np.linspace(max(0.1, sc-0.6), sc+0.6, 5), 2)
                    else:
                        bc, sc = ds_p.ag_buy_pct, ds_p.ag_sell_alpha
                        brange = np.round(np.linspace(max(1.0, bc-4), bc+4, 5), 2)
                        srange = np.round(np.linspace(max(0.2, sc-0.2), sc+0.2, 5), 2)
                    heat = np.zeros((5, 5))
                    prog = st.progress(0.0)
                    for bi, bv in enumerate(brange):
                        for si, sv in enumerate(srange):
                            import copy as _copy
                            pp = _copy.copy(ds_p)
                            if smode == "🟦 방어모드":
                                pp.sf_buy_pct2 = float(bv); pp.sf_sell_pct = float(sv)
                            else:
                                pp.ag_buy_pct = float(bv); pp.ag_sell_alpha = float(sv)
                            lg = run_backtest(pxf, pp, mode_map=mm, start_date=start, light=True)
                            lg = lg[(lg['날짜'] >= pd.Timestamp(start)) & (lg['날짜'] <= pd.Timestamp(end))]
                            if len(lg) > 10:
                                mm2 = compute_metrics(lg, None, cap)
                                heat[bi][si] = mm2['Calmar'] if np.isfinite(mm2['Calmar']) else 0
                            prog.progress(min((bi*5+si+1)/25, 1.0))
                    st.session_state["ds_sens"] = (heat, brange, srange, smode, bc, sc)
            sd = st.session_state.get("ds_sens")
            if sd:
                heat, brange, srange, smode, bc, sc = sd
                fh = px.imshow(heat, x=[f"{v}" for v in srange], y=[f"{v}" for v in brange],
                               color_continuous_scale="RdYlGn", text_auto=".2f", aspect="auto",
                               labels={"x": "매도조건", "y": "매수조건", "color": "Calmar"},
                               title=f"Calmar 히트맵 — {smode}")
                fh.update_layout(height=380)
                st.plotly_chart(fh, use_container_width=True)
                st.caption("현재값(매수≈%.2f, 매도≈%.2f) 주변이 고르게 녹색이면 과최적화 위험이 낮습니다." % (bc, sc))

    # ── 무작위 기간 강건성 분석 ──
    if ds_p is not None and mr is not None:
        st.divider()
        st.markdown("##### 🎲 무작위 기간 강건성 분석")
        st.caption("2011~현재 1년(252거래일) 구간 100개를 무작위 추출해 전략 vs B&H를 반복 검증합니다.")
        with st.expander("🔍 강건성 분석 실행 (클릭)"):
            if st.button("▶ 무작위 100구간 분석 시작", key="ds_mc_run"):
                import random
                try:
                    pxf = get_soxl_data()
                    mm = (build_original_mode_map(pxf, extra_modes=dict(_load_shared_modes()))
                          if use_orig else build_auto_mode_map(pxf, **mr))
                except Exception as e:
                    st.error(f"데이터 로드 실패: {e}")
                else:
                    closes = pxf['close'].dropna()
                    idx = closes.index
                    WIN = 252
                    base = idx[idx >= pd.Timestamp("2011-01-01")]
                    valid = [i for i in range(len(idx)) if idx[i] in set(base) and i + WIN < len(idx)]
                    if len(valid) < 100:
                        st.warning("데이터가 100구간에 부족합니다.")
                    else:
                        random.seed(7)
                        chosen = random.sample(valid, 100)
                        sr = []; sm = []; br = []; bm = []; pers = []
                        prog = st.progress(0.0)
                        for ci, si in enumerate(chosen):
                            sdt = str(idx[si].date()); edt = str(idx[si+WIN-1].date())
                            lg = run_backtest(pxf, ds_p, mode_map=mm, start_date=sdt, light=True)
                            lg = lg[(lg['날짜'] >= pd.Timestamp(sdt)) & (lg['날짜'] <= pd.Timestamp(edt))]
                            if len(lg) > 50:
                                a = lg['총자산'].values.astype(float)
                                sr.append((a[-1]/a[0]-1)*100)
                                pk = np.maximum.accumulate(a); sm.append(abs(((a-pk)/pk).min())*100)
                                bp = closes.loc[pd.Timestamp(sdt):pd.Timestamp(edt)].values.astype(float)
                                ba = cap/bp[0]*bp
                                br.append((ba[-1]/ba[0]-1)*100)
                                bpk = np.maximum.accumulate(ba); bm.append(abs(((ba-bpk)/bpk).min())*100)
                                pers.append((sdt, edt))
                            prog.progress(min((ci+1)/100, 1.0))
                        st.session_state["ds_mc"] = (np.array(sr), np.array(sm),
                                                     np.array(br), np.array(bm), pers)
            mc = st.session_state.get("ds_mc")
            if mc:
                sr, sm, br, bm = mc[0], mc[1], mc[2], mc[3]
                pers = mc[4] if len(mc) > 4 else [("", "")] * len(sr)
                def _ms2(a, lbl, pos=True):
                    d = {"구분": lbl, "평균": f"{np.mean(a):+.1f}%", "중앙값": f"{np.median(a):+.1f}%",
                         "표준편차": f"{np.std(a):.1f}%", "최솟값": f"{np.min(a):+.1f}%",
                         "최댓값": f"{np.max(a):+.1f}%", "양(+) 비율": f"{(a>0).mean()*100:.0f}%" if pos else "-"}
                    return d
                st.markdown(f"**📋 요약 통계 (n={len(sr)})**")
                st.dataframe(pd.DataFrame([
                    _ms2(sr, "전략 (1년 수익률)"), _ms2(br, "SOXL B&H (1년 수익률)"),
                    _ms2(sm, "전략 (MDD)", False), _ms2(bm, "SOXL B&H (MDD)", False)]),
                    hide_index=True, use_container_width=True)
                figm = make_subplots(rows=1, cols=2, subplot_titles=["수익률 분포(1년)", "MDD 분포"],
                                     horizontal_spacing=0.12)
                figm.add_trace(go.Histogram(x=br.tolist(), nbinsx=20, name="SOXL B&H",
                                            opacity=0.55, marker_color="#FB8C00"), row=1, col=1)
                figm.add_trace(go.Histogram(x=sr.tolist(), nbinsx=20, name="전략",
                                            opacity=0.6, marker_color="#1565C0"), row=1, col=1)
                figm.add_trace(go.Histogram(x=bm.tolist(), nbinsx=20, name="SOXL B&H",
                                            opacity=0.55, marker_color="#FB8C00", showlegend=False), row=1, col=2)
                figm.add_trace(go.Histogram(x=sm.tolist(), nbinsx=20, name="전략",
                                            opacity=0.6, marker_color="#1565C0", showlegend=False), row=1, col=2)
                figm.update_layout(height=380, barmode="overlay", margin=dict(r=120),
                                   legend=dict(orientation="v", x=1.02, y=1.0))
                st.plotly_chart(figm, use_container_width=True)
                st.caption("전략 수익률 분포가 오른쪽에 모이고 MDD 분포가 왼쪽(낮은 손실)에 모일수록 강건합니다.")

                # ── 100구간 상세 결과 리스트 ──
                det = pd.DataFrame({
                    "시작일": [s for s, _ in pers], "종료일": [e for _, e in pers],
                    "전략 수익률(%)": np.round(sr, 1), "전략 MDD(%)": np.round(sm, 1),
                    "B&H 수익률(%)": np.round(br, 1), "B&H MDD(%)": np.round(bm, 1),
                    "전략-B&H(%p)": np.round(sr - br, 1),
                })
                _sort_opt = st.selectbox("정렬 기준", ["시작일", "전략 수익률(%)", "전략 MDD(%)",
                                                      "전략-B&H(%p)"], key="ds_mc_sort")
                det = det.sort_values(_sort_opt,
                                      ascending=(_sort_opt == "시작일")).reset_index(drop=True)
                det.index += 1

                def _hl(row):
                    c = "#e8f5e9" if row["전략 수익률(%)"] > 0 else "#ffebee"
                    return [f"background-color:{c}"] * len(row)
                st.markdown(f"**📄 100구간 상세 결과** (전략이 B&H보다 나은 구간: "
                            f"{int((det['전략-B&H(%p)'] > 0).sum())}/{len(det)})")
                st.dataframe(det.style.apply(_hl, axis=1),
                             use_container_width=True, height=min(38 + 35 * len(det), 560))
                st.download_button("📥 100구간 결과 CSV", det.to_csv().encode("utf-8-sig"),
                                   "dual_sniper_robustness.csv", "text/csv", key="ds_mc_dl")





# ══════════════════════════════════════════════
# 탭5: DB 조회 (기본)
# ══════════════════════════════════════════════

def render_db_tab(params=None):
    st.subheader("📂 DB 조회")
    st.info("v1: 거래 히스토리 DB 연동은 추후 추가 예정입니다. "
            "현재는 백테스트 탭에서 CSV 다운로드를 이용하세요.")


# ══════════════════════════════════════════════
# 탭6: 개인 설정 (텔레그램 / 구글시트 — DSS 패턴)
# ══════════════════════════════════════════════

def _send_telegram(token, chat_id, text):
    try:
        resp = requests.post(
            f"https://api.telegram.org/bot{token}/sendMessage",
            json={"chat_id": chat_id, "text": text, "parse_mode": "HTML"}, timeout=10)
        return resp.json()
    except Exception as e:
        return {"ok": False, "description": str(e)}


def _build_ds_order_text(r, acct_name=""):
    """주문표 result → 텔레그램 메시지 텍스트."""
    od = pd.Timestamp(r["order_date"]).strftime("%Y-%m-%d")
    _cash_ds = r.get('cash', 0)
    lines = [f"<b>🎯 Dual Sniper — {acct_name}</b>",
             f"주문일 {od} · 모드 <b>{r['next_mode']}</b> · 보유 {r['n_pos']}/{r['divisions']}슬롯",
             f"기준종가 ${r['last_close']:.2f}",
             f"총자산 <b>${r['total_asset']:,.0f}</b> (현금 ${_cash_ds:,.0f})", ""]
    if r["orders"]:
        for o in r["orders"]:
            price = "시장가(종가)" if o["가격"] is None else f"${o['가격']:,.2f}"
            tag = "🔴매도" if o["거래방법"] == "MOC" else ("🔵매도" if o["구분"] == "매도" else "🟠매수")
            lines.append(f"{tag} {o['거래방법']} {price} × {o['수량']:,}주 ({o['사유']})")
        # 퉁치기 안내 (원 주문과 결과가 다를 때만 — 자전거래 거부 증권사용)
        try:
            try:
                from dss_engine import tungchigi_message_lines as _tml_ds
            except ImportError:
                import importlib, dss_engine as _de
                _tml_ds = importlib.reload(_de).tungchigi_message_lines
            lines.extend(_tml_ds(_ds_order_rows(r)))
        except Exception:
            pass
    else:
        lines.append("주문 없음")
    return "\n".join(lines)


def _compute_ds_order(acct_key, acct_data, cfg, px_df):
    """계좌 설정만으로 다음 거래일 주문표 계산 (헤드리스 — st.* 호출 없음, 시트전송용)."""
    pmin = {"fee_rate": cfg.get("fee_rate", 0.0), "ma_weeks": 36, "peak_thr": 66.0, "dn": 42.0}
    ds_p, mode_rule = _acct_params(acct_data, pmin)
    os_start = acct_data.get("os_start", "2016-01-04")
    os_capital = float(acct_data.get("os_capital", 10000))
    ds_p.initial_capital = os_capital
    # 자본 조정 → injections
    injections = {}
    try:
        for it in (json.loads(acct_data.get("capital_adj_history", "[]")) or []):
            _d = str(it.get("날짜"))
            injections[_d] = injections.get(_d, 0.0) + float(it.get("조정금액", 0))
    except Exception:
        pass

    saved_src = _normalize_src(acct_data.get("mode_source", "자동"))
    forced = saved_src if saved_src in ("공격", "방어") else None
    shared_today = None
    if saved_src == "원본시트":
        au = acct_data.get("algoc_url", "").strip()
        at = (acct_data.get("algoc_tab", "Rocket") or "Rocket").strip()
        if _is_ds_owner() and au:
            rows = _read_algoc_orders(au, at)
            c1 = float(px_df['close'].iloc[-1]); c2 = float(px_df['close'].iloc[-2])
            m_inf, _ = _infer_mode_from_orders(rows, c1, c2, ds_p)
            forced = m_inf; shared_today = m_inf
        else:
            _shared = dict(_load_shared_modes())
            _nd = next_trading_days(px_df.index[-1], 1)
            _kd = str((_nd[0] if len(_nd) else px_df.index[-1]).date())
            forced = _shared.get(_kd); shared_today = forced
    if saved_src == "자동":
        mode_map = build_auto_mode_map(px_df, ma_weeks=mode_rule["ma_weeks"],
                                       peak_thr=mode_rule["peak_thr"], dn=mode_rule["dn"])
    else:
        extra = dict(_load_shared_modes())
        if shared_today:
            _nd = next_trading_days(px_df.index[-1], 1)
            extra[str((_nd[0] if len(_nd) else px_df.index[-1]).date())] = shared_today
        mode_map = build_original_mode_map(px_df, extra_modes=extra)
    _mr = mode_rule if saved_src == "자동" else None
    return build_today_orders(px_df, ds_p, mode_map=mode_map, start_date=str(os_start),
                              mode_rule=_mr, forced_mode=forced,
                              capital_injections=injections or None)


def _ds_order_rows(r):
    """주문표 result → 구글시트 L4 기록용 행 [[구분, 거래방법, 가격, 수량], ...]."""
    rows = []
    for o in r.get("orders", []):
        price = "" if o["가격"] is None else round(float(o["가격"]), 2)
        rows.append([o["구분"], o["거래방법"], price, int(o["수량"])])
    return rows


def render_settings_tab():
    st.subheader("⚙️ 개인 설정")
    cfg = _load_ds_config()

    if _IS_CLOUD:
        if st.session_state.get("logged_in"):
            st.success("☁️ **Streamlit Cloud 실행 중** — 설정이 Google Sheets에 영구 저장됩니다.")
        else:
            st.warning("☁️ **Streamlit Cloud 실행 중** — 로그인 후 설정이 영구 저장됩니다.")
    else:
        st.success(f"🖥️ **로컬 PC 실행 중** — 설정이 `{_DS_CONFIG_PATH}` 에 저장됩니다.")

    # ── 텔레그램 알림 설정 ──
    with st.container(border=True):
        ct, ch = st.columns([3, 1])
        with ct:
            st.markdown("#### 💬 텔레그램 알림 설정")
            st.caption("듀얼스나이퍼 주문표를 텔레그램으로 받을 수 있습니다.")
        with ch:
            with st.popover("❓ Chat ID & Bot Token 확인 방법", use_container_width=True):
                st.markdown("""
<style>
.tg-help-section { margin-bottom: 20px; }
.tg-help-title {
    display: flex; align-items: center; gap: 10px;
    font-size: 17px; font-weight: 700; color: #1a1a2e; margin-bottom: 10px;
}
.tg-help-badge {
    background: #4A90D9; color: white;
    border-radius: 50%; width: 28px; height: 28px;
    display: inline-flex; align-items: center; justify-content: center;
    font-size: 14px; font-weight: 700; flex-shrink: 0;
}
.tg-help-box {
    background: #EEF4FB; border-radius: 10px;
    padding: 14px 18px; font-size: 14px; line-height: 2;
}
.tg-help-box ol { margin: 0; padding-left: 20px; }
.tg-tag {
    background: #D0E8FF; color: #1a5fa8;
    border-radius: 5px; padding: 1px 7px;
    font-family: monospace; font-size: 13px;
}
.tg-code-box {
    background: #1e2533; color: #7dd3fc;
    border-radius: 8px; padding: 10px 14px; margin-top: 8px;
    font-family: monospace; font-size: 12px; word-break: break-all;
    line-height: 1.7;
}
.tg-example-box {
    background: white; border: 1px solid #CBD5E1; border-radius: 8px;
    padding: 12px 16px; margin-top: 10px; font-size: 13px; color: #555;
}
.tg-example-val { color: #4A90D9; font-family: monospace; font-size: 13px; }
.tg-warn-box {
    background: #FFFBEB; border: 1px solid #F59E0B;
    border-radius: 10px; padding: 14px 18px; font-size: 14px; line-height: 2;
}
.tg-warn-title { font-weight: 700; color: #92400E; margin-bottom: 4px; }
.tg-sub-title { font-weight: 700; color: #1a5fa8; margin: 10px 0 4px 0; }
.tg-tip-box {
    background: #F0FDF4; border: 1px solid #86EFAC;
    border-radius: 8px; padding: 10px 14px; margin-top: 8px;
    font-size: 13px; color: #166534;
}
</style>

<div class="tg-help-section">
  <div class="tg-help-title"><span class="tg-help-badge">1</span> Bot Token 생성하기</div>
  <div class="tg-help-box">
    <ol>
      <li>텔레그램 앱에서 <span class="tg-tag">@BotFather</span> 를 검색합니다.</li>
      <li><span class="tg-tag">/start</span> → <span class="tg-tag">/newbot</span> 입력</li>
      <li><strong>봇 표시 이름</strong> 입력 (예: <span class="tg-tag">듀얼스나이퍼 알림봇</span>)</li>
      <li><strong>봇 username</strong> 입력 — 영문+숫자, <span class="tg-tag">bot</span> 으로 끝나야 함 (예: <span class="tg-tag">dual_sniper_bot</span>)</li>
      <li>성공 시 <strong>HTTP API Token</strong> 발급 → 이것이 <strong>Bot Token</strong></li>
    </ol>
    <div class="tg-example-box">
      <div style="color:#888; font-size:12px; margin-bottom:4px;">Bot Token 예시:</div>
      <div class="tg-example-val">1234567890:ABCdefGHIjklMNOpqrSTUvwxYZ</div>
    </div>
  </div>
</div>

<div class="tg-help-section">
  <div class="tg-help-title"><span class="tg-help-badge">2</span> 내 봇 시작하기 (필수!)</div>
  <div class="tg-warn-box">
    <div class="tg-warn-title">⚠ 봇을 먼저 시작해야 Chat ID를 확인하고 메시지를 받을 수 있습니다!</div>
    <ol>
      <li>텔레그램에서 내 봇 username 검색 (예: <span class="tg-tag">@dual_sniper_bot</span>)</li>
      <li><span class="tg-tag">/start</span> 클릭 → 아무 메시지 보내기</li>
    </ol>
  </div>
</div>

<div class="tg-help-section">
  <div class="tg-help-title"><span class="tg-help-badge">3</span> Chat ID 확인하기</div>
  <div class="tg-help-box">
    <div class="tg-sub-title">✅ 방법 1: getUpdates API</div>
    <ol>
      <li>봇에게 메시지 보낸 후 브라우저에 입력:</li>
    </ol>
    <div class="tg-code-box">https://api.telegram.org/bot<span style="color:#fde047;">{토큰값}</span>/getUpdates</div>
    <ol start="2">
      <li>JSON 응답에서 <span class="tg-tag">"id"</span> 값 = <strong>Chat ID</strong></li>
    </ol>
    <div class="tg-sub-title">방법 2: @userinfobot 사용</div>
    <ol><li><span class="tg-tag">@userinfobot</span> 검색 → <span class="tg-tag">/start</span> → Chat ID 확인</li></ol>
  </div>
</div>

<div class="tg-help-section">
  <div class="tg-help-title"><span class="tg-help-badge">4</span> 연결 테스트</div>
  <div class="tg-tip-box">
    💡 Bot Token과 Chat ID를 입력한 후 <strong>📨 주문표 테스트 발송</strong> 버튼을 눌러보세요.<br>
    메시지가 정상적으로 수신되면 설정 완료입니다! ✅
  </div>
</div>
""", unsafe_allow_html=True)
        c1, c2 = st.columns(2)
        tg_chat = c1.text_input("텔레그램 Chat ID", value=cfg.get("tg_chat_id", ""),
                                placeholder="예: 1234567890", key="ds_tg_chat")
        tg_tok = c2.text_input("Bot Token", value=cfg.get("tg_token", ""),
                               placeholder="예: 123456789:AAF...", type="password", key="ds_tg_tok")
        b1, b2, _ = st.columns([1, 1, 4])
        if b1.button("📨 주문표 테스트 발송", use_container_width=True, key="ds_tg_test"):
            if not tg_chat or not tg_tok:
                st.warning("Chat ID와 Bot Token을 먼저 입력하세요.")
            else:
                accts = list(cfg.get("accounts", {}).keys())
                sent = [(a, st.session_state.get(f"ds_osa{i}"))
                        for i, a in enumerate(accts) if st.session_state.get(f"ds_osa{i}")]
                if not sent:
                    st.warning("⚠️ 주문표 탭에서 먼저 '주문표 로드'를 실행하세요.")
                else:
                    ok = 0
                    for a, r in sent:
                        if _send_telegram(tg_tok, tg_chat, _build_ds_order_text(r, a)).get("ok"):
                            ok += 1
                    st.success(f"✅ {ok}/{len(sent)}개 계좌 발송 완료")
        if b2.button("💾 저장하기", use_container_width=True, key="ds_tg_save", type="primary"):
            cfg["tg_chat_id"] = tg_chat
            cfg["tg_token"] = tg_tok
            _save_ds_config(cfg)
            st.success("✅ 텔레그램 설정 저장 완료")

    st.write("")

    # ── 구글 스프레드시트 연동 ──
    with st.container(border=True):
        cg, cgh = st.columns([3, 1])
        with cg:
            st.markdown("#### 🗂️ 구글 스프레드시트 연동")
            st.caption("주문 기록을 구글 스프레드시트로 동기화합니다. (계좌별 `ds_{계좌}_매매기록` 시트 자동 생성)")
        with cgh:
            with st.popover("❓ 구글 스프레드시트 설정 방법", use_container_width=True):
                st.markdown("""
<style>
.gs-help-section { margin-bottom: 20px; }
.gs-help-title {
    display: flex; align-items: center; gap: 10px;
    font-size: 17px; font-weight: 700; color: #1a1a2e; margin-bottom: 10px;
}
.gs-help-badge {
    background: #2EAA5E; color: white;
    border-radius: 50%; width: 28px; height: 28px;
    display: inline-flex; align-items: center; justify-content: center;
    font-size: 14px; font-weight: 700; flex-shrink: 0;
}
.gs-help-box {
    background: #EDF7F0; border-radius: 10px;
    padding: 14px 18px; font-size: 14px; line-height: 2;
}
.gs-help-box ol { margin: 0; padding-left: 20px; }
.gs-tag {
    background: #D4EFE0; color: #1a6e3c;
    border-radius: 5px; padding: 1px 7px;
    font-family: monospace; font-size: 13px;
}
.gs-example-box {
    background: white; border: 1px solid #CBD5E1; border-radius: 8px;
    padding: 12px 16px; margin-top: 10px; font-size: 13px; color: #555;
}
.gs-example-val { color: #2EAA5E; font-family: monospace; font-size: 13px; }
.gs-warn-box {
    background: #FFFBEB; border: 1px solid #F59E0B;
    border-radius: 10px; padding: 14px 18px; font-size: 14px; line-height: 2;
}
.gs-warn-title { font-weight: 700; color: #92400E; margin-bottom: 6px; }
.gs-email-box {
    background: white; border: 1px solid #CBD5E1; border-radius: 8px;
    padding: 10px 14px; margin: 8px 0 12px 0; font-size: 13px; color: #555;
}
.gs-email-val { color: #2EAA5E; font-family: monospace; font-size: 13px; font-weight: 700; }
</style>

<div class="gs-help-section">
  <div class="gs-help-title"><span class="gs-help-badge">1</span> 새 스프레드시트 만들기</div>
  <div class="gs-help-box">
    <ol>
      <li><a href="https://sheets.google.com" target="_blank">Google Sheets</a>에서 새 시트 생성</li>
      <li>시트 이름 지정 (예: 듀얼스나이퍼 포트폴리오)</li>
    </ol>
  </div>
</div>

<div class="gs-help-section">
  <div class="gs-help-title"><span class="gs-help-badge">2</span> URL 복사</div>
  <div class="gs-help-box">
    <div>브라우저 주소창의 URL을 복사합니다.</div>
    <div class="gs-example-box">
      <div class="gs-example-val">https://docs.google.com/spreadsheets/d/1ABC...XYZ/edit</div>
    </div>
  </div>
</div>

<div class="gs-help-section">
  <div class="gs-help-title"><span class="gs-help-badge">3</span> 서비스 계정 권한 부여 (중요!)</div>
  <div class="gs-warn-box">
    <div class="gs-warn-title">⚠ 아래 이메일에 편집 권한을 부여해야 합니다.</div>
    <div class="gs-email-box">
      <div style="color:#888; font-size:12px; margin-bottom:4px;">서비스 계정 이메일:</div>
      <div class="gs-email-val">connectspreadsheet@sodium-gateway-485307-f3.iam.gserviceaccount.com</div>
    </div>
    <ol>
      <li>스프레드시트 우측 상단 <span class="gs-tag">공유</span> 클릭</li>
      <li>위 이메일을 <span class="gs-tag">편집자</span> 로 추가</li>
    </ol>
  </div>
</div>
""", unsafe_allow_html=True)
        gs_url = st.text_input("스프레드시트 URL", value=cfg.get("gs_url", ""),
                               placeholder="https://docs.google.com/spreadsheets/d/...", key="ds_gs_url")
        st.caption("* 스프레드시트에 서비스 계정 이메일을 편집자로 공유해주세요. (우측 상단 도움말 참고)")

        use_tungchigi_ds = st.checkbox(
            "🔄 시트 전송 시 퉁치기 주문으로 전송 (자전거래 거부 증권사용)",
            value=bool(cfg.get("use_tungchigi_gsheet", False)), key="ds_use_tungchigi_ck",
            help="체크하면 매수/매도 상계(퉁치기) 적용 주문을 시트에 기록합니다. "
                 "순 체결 결과는 원 주문과 동일하며, LOC매도가 < LOC매수가 교차를 "
                 "거부하는 증권사에서 사용하세요. 텔레그램/자동발송에도 적용됩니다.")

        # ── 계좌별 시트 탭 이름 매핑 ──
        _accts = cfg.get("accounts", {})
        _sheet_map = {}
        if _accts:
            st.markdown("##### 🗂️ 계좌별 시트(탭) 이름 매핑")
            st.caption("각 계좌의 주문을 기록할 구글시트 탭 이름을 입력하세요. "
                       "「📤 주문 시트 전송」 시 해당 탭 **L4** 에 다음 거래일 주문이 기록됩니다.")
            for _ak, _ad in _accts.items():
                _sheet_map[_ak] = st.text_input(f"**{_ak}** 시트 이름",
                                                value=_ad.get("gs_sheet", _ak),
                                                key=f"ds_gssheet_{_ak}")
        else:
            st.info("등록된 계좌가 없습니다. 오늘의 주문표 탭에서 계좌를 먼저 등록하세요.")

        g1, g2, g3 = st.columns(3)
        if g1.button("🔗 시트 연결 테스트", use_container_width=True, key="ds_gs_test"):
            if not gs_url:
                st.warning("URL을 먼저 입력하세요.")
            else:
                try:
                    from common.config import _get_gspread_client
                    sh = _get_gspread_client().open_by_url(gs_url)
                    st.success(f"✅ 연결 성공: **{sh.title}** · 탭: {[w.title for w in sh.worksheets()]}")
                except Exception as e:
                    st.error(f"❌ 연결 실패: {e}")
        if g2.button("📤 주문 시트 전송", use_container_width=True, key="ds_gs_send", type="primary"):
            if not gs_url:
                st.warning("URL을 먼저 입력하세요.")
            elif not _accts:
                st.warning("등록된 계좌가 없습니다.")
            else:
                try:
                    from common.config import _get_gspread_client
                    _gc = _get_gspread_client()
                    _sh = _gc.open_by_url(gs_url)
                    _px = get_soxl_data()
                    for _ak, _ad in _accts.items():
                        _snm = _sheet_map.get(_ak, _ak)
                        with st.spinner(f"{_ak} → '{_snm}' 전송 중..."):
                            try:
                                _r = _compute_ds_order(_ak, _ad, cfg, _px)
                                _ws = _sh.worksheet(_snm)
                                _ws.batch_clear(["L4:O13"])
                                _rows = _ds_order_rows(_r)
                                if use_tungchigi_ds and _rows:
                                    try:
                                        from dss_engine import rows_to_tungchigi_rows as _rttr_ds
                                    except ImportError:
                                        import importlib, dss_engine as _de_gs
                                        _rttr_ds = importlib.reload(_de_gs).rows_to_tungchigi_rows
                                    _rows = _rttr_ds(_rows)
                                if _rows:
                                    _ws.update(range_name="L4", values=_rows)
                                # B11 업데이트 시각 (KST) — 주문표가 언제 갱신됐는지 확인용
                                _now_kst = pd.Timestamp.now(tz="Asia/Seoul").strftime("%Y-%m-%d %H:%M:%S")
                                _ws.update(range_name="B11", values=[[_now_kst]])
                                _od = pd.Timestamp(_r["order_date"]).strftime("%m/%d")
                                st.success(f"✅ {_ak} → '{_snm}' L4: {_od} 주문 {len(_rows)}건 "
                                           f"(모드 {_r['next_mode']}) · B11 {_now_kst} 전송 완료")
                            except Exception as _e2:
                                st.error(f"❌ {_ak} → '{_snm}' 실패: {_e2}")
                except Exception as e:
                    st.error(f"❌ 전송 실패: {e}")
        if g3.button("💾 저장하기", use_container_width=True, key="ds_gs_save", type="primary"):
            if not gs_url:
                st.warning("URL을 입력하세요.")
            else:
                cfg["gs_url"] = gs_url
                cfg["use_tungchigi_gsheet"] = bool(use_tungchigi_ds)
                for _ak, _snm in _sheet_map.items():
                    if _ak in cfg.get("accounts", {}):
                        cfg["accounts"][_ak]["gs_sheet"] = _snm
                _save_ds_config(cfg)
                st.success("✅ URL + 계좌별 시트 이름 + 퉁치기 설정 저장 완료")

    st.write("")

    # ── 기본값 / 캐시 ──
    with st.container(border=True):
        st.markdown("#### 🧰 파라미터 기본값 & 캐시")
        bc1, bc2 = st.columns(2)
        if bc1.button("💾 현재 사이드바 값을 기본값으로 저장", key="ds_save_cfg", use_container_width=True):
            cfg["mode_rule"] = {"ma_weeks": st.session_state.get("ds_ma", 36),
                                "peak_thr": st.session_state.get("ds_peak", 66.0),
                                "dn": st.session_state.get("ds_dn", 42.0)}
            cfg["strategy"] = {
                "ag_div": st.session_state.get("ds_agdiv", 6), "ag_buy": st.session_state.get("ds_agbuy", 8.0),
                "ag_sell_alpha": st.session_state.get("ds_agsa", 0.4), "ag_hold_alpha": st.session_state.get("ds_agha", 2.0),
                "sf_div": st.session_state.get("ds_sfdiv", 5), "sf_hold": st.session_state.get("ds_sfhold", 8),
                "sf_buy1": st.session_state.get("ds_sfb1", -0.6), "sf_buy2": st.session_state.get("ds_sfb2", 5.5),
                "sf_sell": st.session_state.get("ds_sfsell", 0.7), "sf_ma_base": st.session_state.get("ds_sfma", 3),
                "sf_weights": st.session_state.get("ds_sfw", "6, 13, 20, 27, 34")}
            cfg["initial_capital"] = st.session_state.get("ds_cap", 10000)
            cfg["fee_rate"] = st.session_state.get("ds_fee", 0.0)
            _save_ds_config(cfg)
            st.success("✅ 기본값 저장 완료")
        if bc2.button("🔄 가격/모드 캐시 초기화", key="ds_clear_cache", use_container_width=True):
            clear_ds_data_cache()
            try:
                get_auto_mode_map.clear()
            except Exception:
                pass
            st.success("✅ 캐시 초기화 완료")
