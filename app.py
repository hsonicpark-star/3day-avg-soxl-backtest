"""
app.py — 전략 백테스터 라우터 (thin entry point)

모든 전략 로직은 strategies/ 패키지에, 공통 유틸은 common/ 패키지에 위치.
이 파일은 페이지 설정, 로그인, 사이드바 공통 UI, 탭 라우팅만 담당한다.
"""

import streamlit as st
from datetime import datetime, date, timedelta

# ── 페이지 설정 (반드시 첫 Streamlit 호출) ───────────────────
st.set_page_config(page_title="📊 전략 백테스터", layout="wide")

# ── date_input 선택 범위 전역 확장 ───────────────────────────
# Streamlit 기본값은 value ± 10년으로 제한됨 → 시작일 기본이 2014년이면
# 달력에서 2024년까지만 선택 가능한 문제 발생.
# min/max 미지정 호출에 전역 기본치(2000-01-01 ~ 2035-12-31)를 적용.
# 전략 모듈 전체(37곳)에 일괄 적용 — 명시적으로 min/max를 넘기면 그 값 우선.
# NOTE: 2035년이 가까워지면 상한을 다시 연장할 것.
# 두 단계 패치 필수:
#  1) DeltaGenerator 클래스 메서드 — col1.date_input(...), st.sidebar.date_input(...)
#     등 컨테이너 객체 경유 호출 (앱 대부분의 호출이 이 형태)
#  2) st.date_input 모듈 어트리뷰트 — import 시점에 이미 바인딩된 직접 호출
from streamlit.delta_generator import DeltaGenerator as _DG

if not getattr(_DG.date_input, "_wide_range_patched", False):
    _orig_dg_date_input = _DG.date_input

    def _dg_date_input_wide(self, *args, **kwargs):
        kwargs.setdefault("min_value", date(2000, 1, 1))
        kwargs.setdefault("max_value", date(2035, 12, 31))
        return _orig_dg_date_input(self, *args, **kwargs)

    _dg_date_input_wide._wide_range_patched = True
    _DG.date_input = _dg_date_input_wide

if not getattr(st.date_input, "_wide_range_patched", False):
    _orig_date_input = st.date_input

    def _date_input_wide(*args, **kwargs):
        kwargs.setdefault("min_value", date(2000, 1, 1))
        kwargs.setdefault("max_value", date(2035, 12, 31))
        return _orig_date_input(*args, **kwargs)

    _date_input_wide._wide_range_patched = True
    st.date_input = _date_input_wide

# ── 공통 모듈 import ─────────────────────────────────────────
# Cloud 는 미처리 예외 메시지를 가려서(redacted) 보여주므로, 여기서 잡아
# 실제 원인을 화면에 노출한다. 그러지 않으면 로그를 봐야만 진단이 가능하다.
try:
    from common.config import _IS_CLOUD, _CONFIG, load_config, get_ticker_settings
    import common.auth as _auth_mod
    # 배포 직후 ImportError 방지: Cloud 는 새 커밋을 받아도 프로세스를 유지한 채 스크립트만
    # 다시 실행하는 경우가 있어, 메모리에는 옛 common.auth 가 남아 있다 (2026-11-10:
    # logout 을 추가한 커밋 직후 "cannot import name 'logout'" 으로 앱 전체가 멈춤).
    # auth 는 이제 모듈 레벨 상태가 없으므로(쿠키 상태는 st.session_state) 다시 읽어도 안전하다.
    # → 파일이 바뀌었거나 필요한 함수가 없으면 reload.
    import importlib as _il_auth, os as _os_auth, common as _common_auth_pkg
    try:
        _auth_mtime = _os_auth.path.getmtime(_auth_mod.__file__)
    except OSError:
        _auth_mtime = None
    _auth_seen = _common_auth_pkg.__dict__.get("_auth_mtime_seen")
    if (not hasattr(_auth_mod, "logout")
            or (_auth_seen is not None and _auth_seen != _auth_mtime)):
        _auth_mod = _il_auth.reload(_auth_mod)
    _common_auth_pkg.__dict__["_auth_mtime_seen"] = _auth_mtime
    render_login_gate = _auth_mod.render_login_gate
    _auth_logout = _auth_mod.logout
except Exception as _common_err:
    import streamlit as _st, traceback as _tb
    _st.error(f"⚠️ 공통 모듈 로드 실패: {type(_common_err).__name__}: {_common_err}")
    _st.caption("아래 상세 내용을 개발자에게 전달해주세요.")
    _st.code(_tb.format_exc())
    _st.info("💡 대부분 `streamlit_cookies_controller` 컴포넌트 초기화 실패입니다. "
             "Manage app → Reboot 으로 해결되는 경우가 많습니다.")
    _st.stop()

# ── 클라우드: 로그인 게이트 ──────────────────────────────────
if _IS_CLOUD:
    render_login_gate()

# ── common 모듈 최신화 (배포 직후 ImportError 방지) ──────────
# Streamlit Cloud 는 새 커밋을 받아도 프로세스를 유지한 채 스크립트만 다시
# 실행하는 경우가 있다. 이때 아래의 importlib.reload(strategy) 는 전략 모듈만
# 새로 읽고 common/* 은 sys.modules 에 남아 있던 '옛 모듈 객체'를 그대로 쓴다.
#   → 전략이 common 에 새로 추가된 심볼을 import 하면
#     ImportError: cannot import name ... from 'common.analysis' 로 죽는다.
#     (2026-09-01 monthly_perf_table 추가 시 실제 발생)
# 부작용 없는 순수 함수 모듈만 먼저 reload 해 둔다.
#   · analysis/pricedb : 모듈 레벨 상태·캐시 데코레이터 없음 → 안전
#   · config           : _IS_CLOUD·설정 캐시 의존 → reload 하지 않는다
#   · auth             : 위 import 블록에서 파일이 바뀌었을 때만 따로 reload 한다
import importlib as _importlib

for _cm in ("common.analysis", "common.pricedb", "common.telegram"):
    try:
        _importlib.reload(__import__(_cm, fromlist=["*"]))
    except Exception:
        pass   # 최초 실행(아직 import 전)이면 그냥 통과

# ── 종가평균·표준편차·Sigma 최신화 (push 후 Reboot 없이 반영) ──
# 다른 전략은 선택될 때마다 importlib.reload 하지만 이 셋은 import 만 해서,
# Cloud 가 새 커밋을 받고도 프로세스를 유지하면 옛 모듈이 메모리에 남았다
# (2026-11-09: TQQQ 프리셋·RSI 모드가 Reboot 전까지 화면에 안 나옴).
# 파일 수정 시각이 바뀐 것을 감지했을 때만, 의존 순서대로 한 묶음을 통째로 다시 읽는다.
#   · 실패하면 전부 이전 상태로 되돌린다 → 반쯤 바뀐 코드로 주문을 계산하는 일이 없다
#     (그 경우 화면 위에 'Reboot 필요' 경고만 띄우고 이전 버전으로 계속 동작)
#   · common.config / common.auth 는 세션·쿠키 상태가 있어 대상에서 제외
import os as _os
import sys as _sys
import threading as _threading
import common as _common_pkg

_HOT_MODULES = ("common.preset_stats", "common.data", "dss_engine", "avg_close_engine",
                "stdev_engine", "strategies.avg_close", "strategies.stdev", "strategies.sigma")
# 상태는 common 패키지 객체에 둔다 (app.py 전역은 실행마다 초기화되므로)
_hot_state = _common_pkg.__dict__.setdefault(
    "_hot_reload_state", {"mtimes": {}, "error": "", "lock": _threading.Lock()})


def _hot_mtimes() -> dict:
    """이미 로드된 대상 모듈의 {이름: 파일 수정 시각}."""
    out = {}
    for _n in _HOT_MODULES:
        _f = getattr(_sys.modules.get(_n), "__file__", None)
        if _f:
            try:
                out[_n] = _os.path.getmtime(_f)
            except OSError:
                pass
    return out


def _hot_reload_if_changed():
    with _hot_state["lock"]:
        cur = _hot_mtimes()
        seen = _hot_state["mtimes"]
        if all(seen.get(_n) == _mt for _n, _mt in cur.items()):
            return
        mods = [_sys.modules[_n] for _n in _HOT_MODULES if _n in cur]
        snaps = [(_m, dict(_m.__dict__)) for _m in mods]
        try:
            for _m in mods:
                _importlib.reload(_m)
            _hot_state["error"] = ""
        except Exception:
            import traceback as _tb
            _hot_state["error"] = _tb.format_exc()
            for _m, _snap in snaps:           # 전부 이전 상태로 복원
                for _k in [k for k in _m.__dict__ if k not in _snap]:
                    del _m.__dict__[_k]
                _m.__dict__.update(_snap)
        seen.update(cur)   # 실패해도 기록 — 같은 파일로 매 실행마다 재시도하지 않는다


try:
    _hot_reload_if_changed()
except Exception:
    pass   # 최신화 로직 자체의 오류로 앱이 죽지 않게

# ── 전략 모듈 import ─────────────────────────────────────────
try:
    from strategies import avg_close, stdev, sigma
    _hot_state["mtimes"].update(_hot_mtimes())   # 방금 처음 읽은 모듈의 기준 시각 기록
except Exception as _import_err:
    st.error(f"⚠️ 전략 모듈 로드 실패: {_import_err}")
    import traceback
    st.code(traceback.format_exc())
    st.stop()

if _hot_state.get("error"):
    st.warning("⚠️ 새 버전을 적용하지 못해 **이전 버전으로 동작 중**입니다. "
               "Manage app → Reboot 이 필요합니다.")
    with st.expander("상세 (개발자 전달용)"):
        st.code(_hot_state["error"])


def _app_version() -> str:
    """배포된 커밋 '짧은해시 · 커밋시각(KST)'. git 정보를 못 읽으면 빈 문자열.

    'push 했는데 화면이 안 바뀐다' 를 진단하는 용도 — Cloud 가 새 커밋을 받았는지 바로 보인다."""
    import time as _time
    _c = _hot_state.get("version")
    if _c and _time.time() - _c[0] < 60:
        return _c[1]
    _txt = ""
    try:
        import subprocess as _sp
        _out = _sp.run(["git", "log", "-1", "--format=%h|%ct"],
                       cwd=_os.path.dirname(_os.path.abspath(__file__)),
                       capture_output=True, text=True, timeout=3).stdout.strip()
        _h, _ts = _out.split("|")
        from datetime import timezone as _tz
        _kst = datetime.fromtimestamp(int(_ts), _tz(timedelta(hours=9)))
        _txt = f"{_h} · {_kst:%m/%d %H:%M}"
    except Exception:
        _txt = ""
    _hot_state["version"] = (_time.time(), _txt)
    return _txt

# ── 전략 목록 ────────────────────────────────────────────────
_STRATEGIES = ["📐 표준편차매매", "📈 종가평균매매", "📐 Sigma매매", "🌊 DSS 동파법", "📊 IUO 매매법", "🎯 듀얼스나이퍼", "🛳️ 듀얼스나이퍼 TQ", "🎲 카마릴라 돌파", "🪜 평단 트레이딩", "🎛️ 만능 스위치", "📏 TQ200", "🕯️ IBS 매매", "🧩 포트폴리오 합산"]

# ── 전략 판별 ────────────────────────────────────────────────
_strategy_title = st.session_state.get("strategy_radio", "📐 표준편차매매")
_is_stdev = (_strategy_title == "📐 표준편차매매")
_is_sigma = (_strategy_title == "📐 Sigma매매")
_is_dss = (_strategy_title == "🌊 DSS 동파법")
_is_iuo = (_strategy_title == "📊 IUO 매매법")
_is_dual = (_strategy_title == "🎯 듀얼스나이퍼")
_is_cam = (_strategy_title == "🎲 카마릴라 돌파")
_is_pdan = (_strategy_title == "🪜 평단 트레이딩")
_is_manse = (_strategy_title == "🎛️ 만능 스위치")
_is_tq200 = (_strategy_title == "📏 TQ200")
_is_dstq = (_strategy_title == "🛳️ 듀얼스나이퍼 TQ")
_is_ibs = (_strategy_title == "🕯️ IBS 매매")
_is_portfolio = (_strategy_title == "🧩 포트폴리오 합산")

# ── 포트폴리오 합산 lazy import (선택 시에만 로드) ─────────────
portfolio = None
if _is_portfolio:
    try:
        import importlib
        from strategies import portfolio
        importlib.reload(portfolio)
    except Exception as _pf_err:
        st.error(f"⚠️ 포트폴리오 모듈 로드 실패: {_pf_err}")
        import traceback
        st.code(traceback.format_exc())

# ── IBS 매매 lazy import (선택 시에만 로드) ──────────────────
ibs = None
if _is_ibs:
    try:
        import importlib
        import ibs_engine as _ibs_engine
        importlib.reload(_ibs_engine)
        from strategies import ibs
        importlib.reload(ibs)
    except Exception as _ibs_err:
        st.error(f"⚠️ IBS 매매 모듈 로드 실패: {_ibs_err}")
        import traceback
        st.code(traceback.format_exc())

# ── 듀얼스나이퍼 TQ lazy import (선택 시에만 로드) ────────────
dstq = None
if _is_dstq:
    try:
        import importlib
        import dstq_engine as _dq_engine
        importlib.reload(_dq_engine)
        from strategies import dstq
        importlib.reload(dstq)
    except Exception as _dq_err:
        st.error(f"⚠️ 듀얼스나이퍼 TQ 모듈 로드 실패: {_dq_err}")
        import traceback
        st.code(traceback.format_exc())

# ── TQ200 lazy import (선택 시에만 로드) ─────────────────────
tq200 = None
if _is_tq200:
    try:
        import importlib
        import tq200_engine as _tq_engine
        importlib.reload(_tq_engine)
        from strategies import tq200
        importlib.reload(tq200)
    except Exception as _tq_err:
        st.error(f"⚠️ TQ200 모듈 로드 실패: {_tq_err}")
        import traceback
        st.code(traceback.format_exc())

# ── 만능 스위치 lazy import (선택 시에만 로드) ───────────────
manse = None
if _is_manse:
    try:
        import importlib
        import manse_engine as _ms_engine
        importlib.reload(_ms_engine)
        from strategies import manse
        importlib.reload(manse)
    except Exception as _ms_err:
        st.error(f"⚠️ 만능 스위치 모듈 로드 실패: {_ms_err}")
        import traceback
        st.code(traceback.format_exc())

# ── DSS lazy import (선택 시에만 로드) ───────────────────────
dss = None
if _is_dss:
    try:
        import importlib
        # 엔진을 먼저 다시 읽어야 재배포 후 dss.py가 새 엔진 함수를 import 할 수 있음
        import dss_engine as _dss_engine
        importlib.reload(_dss_engine)
        from strategies import dss
        importlib.reload(dss)
    except Exception as _dss_err:
        st.error(f"⚠️ DSS 모듈 로드 실패: {_dss_err}")
        import traceback
        st.code(traceback.format_exc())

# ── IUO lazy import (선택 시에만 로드) ───────────────────────
iuo = None
if _is_iuo:
    try:
        from strategies import iuo
        import importlib
        importlib.reload(iuo)
    except Exception as _iuo_err:
        st.error(f"⚠️ IUO 모듈 로드 실패: {_iuo_err}")
        import traceback
        st.code(traceback.format_exc())

# ── 카마릴라 lazy import (선택 시에만 로드) ───────────────────
cam = None
if _is_cam:
    try:
        from strategies import camarilla as cam
        import importlib
        importlib.reload(cam)
    except Exception as _cam_err:
        st.error(f"⚠️ 카마릴라 모듈 로드 실패: {_cam_err}")
        import traceback
        st.code(traceback.format_exc())

# ── 평단법 lazy import (선택 시에만 로드) ─────────────────────
pdan = None
if _is_pdan:
    try:
        import importlib
        import pdan_engine as _pd_engine
        importlib.reload(_pd_engine)
        from strategies import pdan
        importlib.reload(pdan)
    except Exception as _pdan_err:
        st.error(f"⚠️ 평단 트레이딩 모듈 로드 실패: {_pdan_err}")
        import traceback
        st.code(traceback.format_exc())

# ── 듀얼스나이퍼 lazy import (선택 시에만 로드) ───────────────
dual = None
if _is_dual:
    try:
        import importlib
        # 엔진 모듈 먼저 reload (build_today_orders 등 신규 심볼 stale 캐시 방지)
        import dual_sniper_engine as _ds_engine
        importlib.reload(_ds_engine)
        from strategies import dual_sniper as dual
        importlib.reload(dual)
    except Exception as _dual_err:
        st.error(f"⚠️ 듀얼스나이퍼 모듈 로드 실패: {_dual_err}")
        import traceback
        st.code(traceback.format_exc())

# ── 타이틀 ───────────────────────────────────────────────────
if _is_ibs:
    st.title("🕯️ IBS 매매 — 고점저점 + 마감 직전 LOC")
elif _is_dstq:
    st.title("🛳️ 듀얼스나이퍼 TQ — 200일선 홀딩 + 방어")
elif _is_tq200:
    st.title("📏 TQ200 — 200일선 이격도 매매")
elif _is_manse:
    st.title("🎛️ 만능 스위치 백테스터")
elif _is_pdan:
    st.title("🪜 평단 트레이딩 백테스터")
elif _is_dual:
    st.title("🎯 Dual Sniper Pro 백테스터")
elif _is_cam:
    st.title("🎲 카마릴라 피봇 돌파 백테스터")
elif _is_iuo:
    st.title("📊 IUO 매매법 백테스터")
elif _is_dss:
    st.title("🌊 DSS 동파법 백테스터")
elif _is_stdev:
    st.title("📐 표준편차매매")
elif _is_sigma:
    st.title("📐 Sigma매매법 백테스터")
else:
    st.title("📈 종가평균매매")


# ══════════════════════════════════════════════════════════════
# 사이드바
# ══════════════════════════════════════════════════════════════
with st.sidebar:
    st.header("📊 전략 백테스터")

    # ── 전략 선택 드롭다운 ────────────────────────
    st.selectbox("전략 선택", _STRATEGIES, key="strategy_radio")
    st.markdown("---")

    # ── 공통 종목 선택 (Sigma·DSS·IUO·듀얼·카마릴라·평단법·포트폴리오 제외 — 자체 사이드바 사용) ──
    if not _is_sigma and not _is_dss and not _is_iuo and not _is_dual and not _is_cam and not _is_pdan and not _is_manse and not _is_tq200 and not _is_dstq and not _is_ibs and not _is_portfolio:
        st.subheader("📌 종목")
        _PRESET_TICKERS = ["SOXL", "USD", "TQQQ", "직접입력"]
        _ticker_select = st.selectbox("종목코드 (Ticker)", _PRESET_TICKERS, index=0)
        if _ticker_select == "직접입력":
            ticker = st.text_input("티커 직접 입력", placeholder="예: NVDA, SPY, QQQ, TSLA").strip().upper()
            if not ticker:
                st.warning("티커를 입력해주세요.")
        else:
            ticker = _ticker_select

        st.markdown("---")
        st.subheader("전략 파라미터")

        # ── 저장된 파라미터 기본값 로드 ──
        def _sfloat(v, d):
            try: return float(v) if v not in ("", None) else d
            except: return d
        def _sint(v, d):
            try: return int(float(v)) if v not in ("", None) else d
            except: return d

        _cfg_sb = load_config(ticker)
        if _IS_CLOUD and st.session_state.get("logged_in"):
            _all_tk_cfg = get_ticker_settings()
            _usercfg_sb = _all_tk_cfg.get(ticker, st.session_state.get("user_settings", {}))
        else:
            _usercfg_sb = _cfg_sb

        # ── 전략별 파라미터 렌더링 ────────────────
        if _is_stdev:
            params = stdev.render_sidebar(_usercfg_sb, _sfloat, _sint)
        else:
            params = avg_close.render_sidebar(_usercfg_sb, _sfloat, _sint)

        st.caption("📌 파라미터 저장은 오늘의 주문표 탭에서 할 수 있습니다.")

        # ── 백테스트 설정 (공통) ──────────────────
        st.markdown("---")
        st.subheader("백테스트 설정")
        col1, col2 = st.columns(2)
        # TQQQ 는 상장일(2010-02-11)부터가 기본값 — 그 외 종목은 기존대로 2014-01-02.
        # (기본값이 바뀌면 위젯이 새로 만들어져, 종목을 바꿀 때 시작일도 그 종목 기본값으로 돌아감)
        _bt_start_default = (datetime(2010, 2, 11).date() if ticker == "TQQQ"
                             else datetime(2014, 1, 2).date())
        start_date = col1.date_input(
            "시작 일",
            _bt_start_default,
        )
        end_date = col2.date_input("종료 일", datetime.today().date())
        initial_capital = st.number_input(
            "초기 투자금 ($)",
            value=20000.0 if _is_stdev else 10000.0,
            step=1000.0,
        )
        divisions = params.get("divisions", 5)
        st.info(f"1회 분할 금액: ${initial_capital / divisions:,.2f}")

        # ── 데이터 소스 선택 ─────────────────────
        st.markdown("---")
        data_source = st.radio(
            "📂 종가 데이터 소스",
            ["야후 파이낸스 (yfinance)", "엑셀 Daily_Close 시트"],
            index=0,
        )
        excel_file = None
        if data_source == "엑셀 Daily_Close 시트":
            excel_file = st.file_uploader("엑셀 파일 업로드 (.xlsx)", type=["xlsx"])
            st.caption("엑셀 내 **Daily_Close** 시트의 날짜/종가 두 컬럼이 사용됩니다.")

    elif _is_ibs:
        # IBS 매매: 자체 사이드바
        params = ibs.render_sidebar() if ibs else {}
        ticker = params.get("bt_ticker", "SOXL")
        start_date = params.get("bt_start_date", datetime(2010, 4, 1).date())
        end_date = params.get("bt_end_date", datetime.today().date())
        initial_capital = params.get("bt_initial_capital", 10000.0)
        data_source = "야후 파이낸스 (yfinance)"
        excel_file = None

    elif _is_dstq:
        # 듀얼스나이퍼 TQ: 자체 사이드바 (홀딩 이격도 + 방어 파라미터)
        params = dstq.render_sidebar() if dstq else {}
        ticker = params.get("bt_ticker", "TQQQ")
        start_date = params.get("bt_start_date", datetime(2011, 1, 3).date())
        end_date = params.get("bt_end_date", datetime.today().date())
        initial_capital = params.get("bt_initial_capital", 10000.0)
        data_source = "야후 파이낸스 (yfinance)"
        excel_file = None

    elif _is_tq200 and tq200:
        # TQ200: 자체 사이드바 (이격도 구간 + 기울기 필터)
        params = tq200.render_sidebar()
        ticker = params.get("bt_ticker", "TQQQ")
        start_date = params.get("bt_start_date")
        end_date = params.get("bt_end_date")
        initial_capital = params.get("bt_initial_capital", 10000.0)
        data_source = "야후 파이낸스 (yfinance)"
        excel_file = None

    elif _is_tq200 and not tq200:
        st.warning("TQ200 모듈 로드 실패. 위 에러를 확인하세요.")
        params = {}; ticker = "TQQQ"
        start_date = datetime(2011, 1, 3).date(); end_date = datetime.today().date()
        initial_capital = 10000.0; data_source = "야후 파이낸스 (yfinance)"; excel_file = None

    elif _is_manse and manse:
        # 만능 스위치: 자체 사이드바 (모드 스위치 + 구간별 티어 테이블)
        params = manse.render_sidebar()
        ticker = params.get("bt_ticker", "SOXL")
        start_date = params.get("bt_start_date")
        end_date = params.get("bt_end_date")
        initial_capital = params.get("bt_initial_capital", 10000.0)
        data_source = params.get("data_source", "야후 파이낸스 (yfinance)")
        excel_file = None

    elif _is_manse and not manse:
        st.warning("만능 스위치 모듈 로드 실패. 위 에러를 확인하세요.")
        params = {}; ticker = "SOXL"
        start_date = datetime(2011, 1, 3).date(); end_date = datetime.today().date()
        initial_capital = 10000.0; data_source = "야후 파이낸스 (yfinance)"; excel_file = None

    elif _is_pdan and pdan:
        # 평단법: 자체 사이드바 (티어 사다리 + 매도방식)
        params = pdan.render_sidebar()
        ticker = params.get("bt_ticker", "SOXL")
        start_date = params.get("bt_start_date")
        end_date = params.get("bt_end_date")
        initial_capital = params.get("bt_initial_capital", 30000.0)
        data_source = "야후 파이낸스 (yfinance)"
        excel_file = None

    elif _is_pdan and not pdan:
        st.warning("평단 트레이딩 모듈 로드 실패. 위 에러를 확인하세요.")
        params = {}; ticker = "SOXL"
        start_date = datetime(2021, 1, 4).date(); end_date = datetime.today().date()
        initial_capital = 30000.0; data_source = "야후 파이낸스 (yfinance)"; excel_file = None

    elif _is_dss and dss:
        # DSS: 자체 사이드바 (SOXL 전용, QQQ RSI 모드 전환)
        params = dss.render_sidebar()
        ticker = params.get("bt_ticker", "SOXL")
        start_date = params.get("bt_start_date")
        end_date = params.get("bt_end_date")
        initial_capital = params.get("bt_initial_capital", 100000.0)
        data_source = "야후 파이낸스 (yfinance)"
        excel_file = None

    elif _is_cam and cam:
        # 카마릴라: 자체 사이드바 (돌파 + 변동성 타게팅)
        params = cam.render_sidebar()
        ticker = params.get("bt_ticker", "SOXL")
        start_date = params.get("bt_start_date")
        end_date = params.get("bt_end_date")
        initial_capital = params.get("bt_initial_capital", 100000.0)
        data_source = "야후 파이낸스 (yfinance)"
        excel_file = None

    elif _is_cam and not cam:
        st.warning("카마릴라 모듈 로드 실패. 위 에러를 확인하세요.")
        params = {}; ticker = "SOXL"
        start_date = datetime(2010, 3, 12).date(); end_date = datetime.today().date()
        initial_capital = 100000.0; data_source = "야후 파이낸스 (yfinance)"; excel_file = None

    elif _is_iuo and iuo:
        # IUO: 자체 사이드바 (SOXL 전용, QQQ 추세 옵션)
        params = iuo.render_sidebar()
        ticker = params.get("bt_ticker", "SOXL")
        start_date = params.get("bt_start_date")
        end_date = params.get("bt_end_date")
        initial_capital = params.get("bt_initial_capital", 10000.0)
        data_source = "야후 파이낸스 (yfinance)"
        excel_file = None

    elif _is_iuo and not iuo:
        # IUO 로드 실패 시 최소 변수 설정
        st.warning("IUO 모듈 로드 실패. 위 에러를 확인하세요.")
        params = {}
        ticker = "SOXL"
        start_date = datetime(2015, 12, 31).date()
        end_date = datetime.today().date()
        initial_capital = 10000.0
        data_source = "야후 파이낸스 (yfinance)"
        excel_file = None

    elif _is_dual and dual:
        # 듀얼스나이퍼: 자체 사이드바 (SOXL 전용, 하이브리드 모드)
        params = dual.render_sidebar()
        ticker = params.get("bt_ticker", "SOXL")
        start_date = params.get("bt_start_date")
        end_date = params.get("bt_end_date")
        initial_capital = params.get("bt_initial_capital", 10000.0)
        data_source = "야후 파이낸스 (yfinance)"
        excel_file = None

    elif _is_dual and not dual:
        st.warning("듀얼스나이퍼 모듈 로드 실패. 위 에러를 확인하세요.")
        params = {}
        ticker = "SOXL"
        start_date = datetime(2016, 1, 4).date()
        end_date = datetime.today().date()
        initial_capital = 10000.0
        data_source = "야후 파이낸스 (yfinance)"
        excel_file = None

    elif _is_dss and not dss:
        # DSS 로드 실패 시 최소 변수 설정
        st.warning("DSS 모듈 로드 실패. 위 에러를 확인하세요.")
        params = {}
        ticker = "SOXL"
        start_date = datetime(2010, 1, 1).date()
        end_date = datetime.today().date()
        initial_capital = 100000.0
        data_source = "야후 파이낸스 (yfinance)"
        excel_file = None

    elif _is_portfolio:
        # 포트폴리오 합산: 사이드바/본문 모두 portfolio.render() 가 자체 처리
        params = {}
        ticker = "SOXL"
        start_date = datetime(2016, 1, 4).date()
        end_date = datetime.today().date()
        initial_capital = 0.0
        data_source = "야후 파이낸스 (yfinance)"
        excel_file = None

    else:
        # Sigma: 자체 사이드바 (종목, 날짜, 파라미터 포함)
        params = sigma.render_sidebar()
        ticker = params.get("bt_ticker", "SOXL")
        start_date = params.get("bt_start_date")
        end_date = params.get("bt_end_date")
        initial_capital = params.get("bt_initial_capital", 100000.0)
        data_source = "야후 파이낸스 (yfinance)"
        excel_file = None

    # ── 사용자 정보 & 로그아웃 (클라우드 로그인 시) ──
    if _IS_CLOUD and st.session_state.get("logged_in"):
        st.markdown("---")
        st.caption(f"👤 **{st.session_state.username}** 으로 로그인 중")
        if st.button("🚪 로그아웃", use_container_width=True):
            _auth_logout()      # 세션 비우기 + 자동 로그인 쿠키 삭제 예약
            st.rerun()

    # ── 배포 버전 (push 가 반영됐는지 확인용) ──
    _ver_txt = _app_version()
    if _ver_txt:
        st.caption(f"버전 {_ver_txt}")


# ══════════════════════════════════════════════════════════════
# 포트폴리오 합산 — 전용 페이지 (표준 탭 레이아웃 우회)
# ══════════════════════════════════════════════════════════════
if _is_portfolio:
    if portfolio:
        portfolio.render()
    else:
        st.warning("⚠️ 포트폴리오 모듈을 로드하지 못했습니다.")
    st.stop()


# ══════════════════════════════════════════════════════════════
# 탭 구성 & 라우팅
# ══════════════════════════════════════════════════════════════
if _is_ibs and ibs:
    tab1, tab2, tab3, tab4, tab5, tab6 = st.tabs([
        "📊 백테스트", "🔍 파라미터 최적화", "📋 오늘의 주문표",
        "📖 전략 소개", "📂 DB 조회", "⚙️ 개인 설정",
    ])
elif _is_ibs and not ibs:
    st.warning("⚠️ IBS 매매 모듈을 로드하지 못했습니다.")
    st.stop()
elif _is_dstq and dstq:
    tab1, tab2, tab3, tab4, tab5 = st.tabs([
        "📊 백테스트", "🔍 파라미터 최적화", "📋 오늘의 주문표",
        "📖 전략 소개 & 성과", "⚙️ 개인 설정",
    ])
elif _is_dstq and not dstq:
    st.warning("⚠️ 듀얼스나이퍼 TQ 모듈을 로드하지 못했습니다.")
    st.stop()
elif _is_tq200 and tq200:
    tab1, tab2, tab3, tab4, tab5 = st.tabs([
        "📊 백테스트", "🔍 파라미터 최적화", "📋 오늘의 신호",
        "📖 전략 소개 & 성과", "⚙️ 개인 설정",
    ])
elif _is_tq200 and not tq200:
    st.warning("⚠️ TQ200 모듈을 로드하지 못했습니다.")
    st.stop()
elif _is_manse and manse:
    tab1, tab2, tab3, tab4, tab5, tab6 = st.tabs([
        "📊 백테스트", "🔍 파라미터 최적화", "📋 오늘의 주문표",
        "📖 전략 소개", "📂 DB 조회", "⚙️ 개인 설정",
    ])
elif _is_manse and not manse:
    st.warning("⚠️ 만능 스위치 모듈을 로드하지 못했습니다.")
    st.stop()
elif _is_pdan and pdan:
    tab1, tab2, tab3, tab4, tab5 = st.tabs([
        "📊 백테스트", "🔍 파라미터 최적화", "📋 주문표 & 계좌관리",
        "📖 전략 소개", "⚙️ 개인 설정",
    ])
elif _is_pdan and not pdan:
    st.warning("⚠️ 평단 트레이딩 모듈을 로드하지 못했습니다.")
    st.stop()
elif _is_dual and dual:
    tab1, tab2, tab3, tab4, tab5, tab6 = st.tabs([
        "📊 백테스트", "🔍 모드 규칙 최적화", "📋 오늘의 주문표",
        "📖 전략 소개", "📂 DB 조회", "⚙️ 개인 설정",
    ])
elif _is_dual and not dual:
    st.warning("⚠️ 듀얼스나이퍼 모듈을 로드하지 못했습니다.")
    st.stop()
elif _is_iuo and iuo:
    tab1, tab2, tab3, tab4, tab5, tab6 = st.tabs([
        "📊 백테스트", "🔍 파라미터 최적화", "📋 주문표 & 계좌관리",
        "📖 전략 소개 & 성과", "📂 DB 조회", "⚙️ 개인 설정",
    ])
elif _is_iuo and not iuo:
    st.warning("⚠️ IUO 모듈을 로드하지 못했습니다.")
    st.stop()
elif _is_dss and dss:
    tab1, tab2, tab3, tab4, tab5, tab6 = st.tabs([
        "📊 백테스트", "🔍 파라미터 최적화", "📋 오늘의 주문표",
        "📖 전략 소개 & 성과", "📂 DB 조회", "⚙️ 개인 설정",
    ])
elif _is_dss and not dss:
    st.warning("⚠️ DSS 모듈을 로드하지 못했습니다.")
    st.stop()
elif _is_cam and cam:
    tab1, tab2, tab3, tab4, tab5, tab6 = st.tabs([
        "📊 백테스트", "🔍 파라미터 최적화", "📋 오늘의 주문표",
        "📖 전략 소개 & 성과", "📂 DB 조회", "⚙️ 개인 설정",
    ])
elif _is_cam and not cam:
    st.warning("⚠️ 카마릴라 모듈을 로드하지 못했습니다.")
    st.stop()
elif _is_sigma:
    tab1, tab2, tab3, tab4, tab5 = st.tabs([
        "📊 백테스트", "📈 매도 전략 가이드", "📋 주문표 & 계좌관리",
        "📖 전략 소개", "⚙️ 개인설정",
    ])
elif _is_stdev:
    tab1, tab2, tab3, tab4, tab5 = st.tabs([
        "📊 백테스트", "🔍 파라미터 최적화", "📋 오늘의 주문표",
        "📖 전략 소개 & 성과", "⚙️ 개인 설정",
    ])
else:
    tab1, tab2, tab3, tab4, tab5 = st.tabs([
        "📊 백테스트", "🔍 파라미터 최적화", "📋 오늘의 주문표",
        "📖 전략 소개 & 성과", "⚙️ 개인 설정",
    ])


with tab1:
    if _is_ibs and ibs:
        ibs.render_backtest_tab(params)
    elif _is_dstq and dstq:
        dstq.render_backtest_tab(params)
    elif _is_tq200 and tq200:
        tq200.render_backtest_tab(params)
    elif _is_manse and manse:
        manse.render_backtest_tab(params)
    elif _is_pdan and pdan:
        pdan.render_backtest_tab(params)
    elif _is_dual and dual:
        dual.render_backtest_tab(params)
    elif _is_cam and cam:
        cam.render_backtest_tab(params)
    elif _is_iuo and iuo:
        iuo.render_backtest_tab(params)
    elif _is_dss and dss:
        dss.render_backtest_tab(params)
    elif _is_sigma:
        sigma.render_backtest_tab(params)
    elif _is_stdev:
        stdev.render_backtest_tab(ticker, params, data_source, excel_file,
                                  start_date, end_date, initial_capital)
    else:
        avg_close.render_backtest_tab(ticker, params, data_source, excel_file,
                                      start_date, end_date, initial_capital)

with tab2:
    if _is_ibs and ibs:
        ibs.render_optimization_tab(params)
    elif _is_dstq and dstq:
        dstq.render_optimization_tab(params)
    elif _is_tq200 and tq200:
        tq200.render_optimization_tab(params)
    elif _is_manse and manse:
        manse.render_optimization_tab(params)
    elif _is_pdan and pdan:
        pdan.render_optimization_tab(params)
    elif _is_dual and dual:
        dual.render_optimization_tab(params)
    elif _is_cam and cam:
        cam.render_optimization_tab(params)
    elif _is_iuo and iuo:
        iuo.render_optimization_tab(params)
    elif _is_dss and dss:
        dss.render_optimization_tab(params)
    elif _is_sigma:
        sigma.render_optimization_tab(params)
    elif _is_stdev:
        stdev.render_optimization_tab(ticker, params, start_date, end_date,
                                      initial_capital, data_source, excel_file)
    else:
        avg_close.render_optimization_tab(ticker, params, start_date, end_date,
                                          initial_capital, data_source, excel_file)

with tab3:
    if _is_ibs and ibs:
        ibs.render_ordersheet_tab(params)
    elif _is_dstq and dstq:
        dstq.render_ordersheet_tab(params)
    elif _is_tq200 and tq200:
        tq200.render_ordersheet_tab(params)
    elif _is_manse and manse:
        manse.render_ordersheet_tab(params)
    elif _is_pdan and pdan:
        pdan.render_ordersheet_tab(params)
    elif _is_dual and dual:
        dual.render_ordersheet_tab(params)
    elif _is_cam and cam:
        cam.render_ordersheet_tab(params)
    elif _is_iuo and iuo:
        iuo.render_ordersheet_tab(params)
    elif _is_dss and dss:
        dss.render_ordersheet_tab(params)
    elif _is_sigma:
        sigma.render_ordersheet_tab(params)
    elif _is_stdev:
        stdev.render_ordersheet_tab(ticker, params, initial_capital,
                                    data_source, excel_file)
    else:
        avg_close.render_ordersheet_tab(ticker, params, initial_capital,
                                        data_source, excel_file)

with tab4:
    if _is_ibs and ibs:
        ibs.render_intro_tab(params)
    elif _is_dstq and dstq:
        dstq.render_intro_tab(params)
    elif _is_tq200 and tq200:
        tq200.render_intro_tab(params)
    elif _is_manse and manse:
        manse.render_intro_tab(params)
    elif _is_pdan and pdan:
        pdan.render_intro_tab(params)
    elif _is_dual and dual:
        dual.render_intro_tab(params)
    elif _is_cam and cam:
        cam.render_intro_tab(params)
    elif _is_iuo and iuo:
        iuo.render_intro_tab(params)
    elif _is_dss and dss:
        dss.render_intro_tab(params)
    elif _is_sigma:
        sigma.render_intro_tab()
    elif _is_stdev:
        stdev.render_intro_tab(ticker, params, data_source, excel_file,
                               start_date, end_date, initial_capital)
    else:
        avg_close.render_intro_tab(ticker, params, data_source, excel_file,
                                   start_date, end_date, initial_capital)

with tab5:
    if _is_ibs and ibs:
        ibs.render_db_tab(params)
    elif _is_dstq and dstq:
        dstq.render_settings_tab()
    elif _is_tq200 and tq200:
        tq200.render_settings_tab()
    elif _is_manse and manse:
        manse.render_db_tab(params)
    elif _is_pdan and pdan:
        pdan.render_settings_tab()
    elif _is_dual and dual:
        dual.render_db_tab(params)
    elif _is_cam and cam:
        cam.render_db_tab(params)
    elif _is_iuo and iuo:
        iuo.render_db_tab(params)
    elif _is_dss and dss:
        dss.render_db_tab(params)
    elif _is_sigma:
        sigma.render_settings_tab()
    elif _is_stdev:
        stdev.render_settings_tab()
    else:
        avg_close.render_settings_tab()

# 6번째 탭 (설정) — IUO / DSS / 듀얼 / 카마릴라 / 만능 스위치
if _is_ibs and ibs:
    with tab6:
        ibs.render_settings_tab()
elif _is_manse and manse:
    with tab6:
        manse.render_settings_tab()
elif _is_dual and dual:
    with tab6:
        dual.render_settings_tab()
elif _is_cam and cam:
    with tab6:
        cam.render_settings_tab()
elif _is_iuo and iuo:
    with tab6:
        iuo.render_settings_tab()
elif _is_dss and dss:
    with tab6:
        dss.render_settings_tab()
