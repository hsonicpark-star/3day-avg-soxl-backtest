"""
manse_engine.py — 쪼꼬야옹 만능 스위치(만능시트) 백테스트 엔진

원본: "쪼꼬야옹 만능 스위치 BT 버전 v2.1" 구글시트 (RECORD / DB 탭)
시트의 수식을 1:1로 이식한 결정론적 시뮬레이터.

── 전략 개요 ───────────────────────────────────────────────
1) 주(週) 단위로 시장 "모드"를 바닥 / 중간 / 천장 3구간으로 판정한다.
   판정 기준(모드 판단 기준)은 3가지 중 택1:
     · 중심주가 : 지표종목 주봉종가 / 중심주가(월복리 추세선) - 1  → 이격도
     · 이평선   : 지표종목 주봉종가 / N일 이동평균 - 1             → 이격도
     · RSI      : 지표종목 주봉 14기간 RSI
   ※ N주차의 모드는 N-1주차 지표로 결정 (미래참조 없음)

2) 구간(바닥/중간/천장)마다 독립적인 파라미터 세트를 갖는다.
     · 시드분할수 / 정량매수 / 매도날 매수X / MOC날 매수
     · 티어별: 시드 비중 · 매수목표 · 매도목표 · 손절일수

3) 매일:
     티어 = 현재 보유 포지션 수 기반으로 결정 (보유 / 빈자리 방식)
     매수주문가 = ROUNDDOWN(전일종가 x (1 + 매수목표), 2)
     체결       = 주문가 >= 당일종가 이면 당일종가로 체결 (LOC)
     매도목표가 = ROUNDUP(체결가 x (1 + 매도목표), 2)
     매도       = 손절예정일 전에 종가가 매도목표 도달 → 그날 매도
                  미도달 → 손절예정일(= 매수일 + 손절일수 영업일)에 MOC 청산

4) 투자금은 실현손익에 이익/손실 복리율을 곱해 주기적으로 갱신한다.

── 공개 API ────────────────────────────────────────────────
    ManseParams / LevelParam / TierParam      파라미터 컨테이너
    build_weekly_closes(daily)                일봉 → 주봉(주간 마지막 거래일 종가)
    build_mode_frame(params, prices)          주차별 지표·모드 테이블
    build_mode_by_week(...)                   (isoyear, isoweek) → 모드 dict
    run_backtest(prices, params, ...)         백테스트 실행
    build_order_plan(...)                     오늘의 주문 계산
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field, asdict, replace

import numpy as np
import pandas as pd

LEVELS = ("바닥", "중간", "천장")
MODE_BASES = ("중심주가", "이평선", "RSI", "모멘텀")
TIER_METHODS = ("보유", "빈자리")
ORDER_TYPES = ("추가 주문 건수 고정", "추가 매수 갯수 고정")

# 중심주가 추세선 프리셋: (2016-01 기준가, 월복리율)
CENTER_PRESETS = {
    "SOXX": (31.224157, 1.018129),
    "QQQ": (100.31, 1.0132),
}
CENTER_BASE_YEAR = 2016
CENTER_BASE_MONTH = 1


# ══════════════════════════════════════════════════════════
# 반올림 헬퍼 (구글시트 ROUNDDOWN / ROUNDUP / INT 대응)
# ══════════════════════════════════════════════════════════
def _g15(x: float) -> float:
    """구글시트는 연산 결과를 유효숫자 15자리로 정규화한 뒤 INT/ROUND 를 적용한다.

    이 정규화가 없으면 20813.28/1.31 이 double 오차로 15887.999999999998 이 되어
    INT() 결과가 시트(15888)와 1 씩 어긋난다 — 수량이 어긋나면 예수금이
    갈라지며 이후 전체 시뮬레이션이 조금씩 벌어진다.
    """
    try:
        return float(f"{x:.15g}")
    except (ValueError, OverflowError):
        return x


def sheet_int(x: float) -> int:
    """구글시트 INT() (음수는 내림)."""
    return int(math.floor(_g15(x)))


def floor2(x: float) -> float:
    return math.floor(_g15(x * 100.0)) / 100.0


def ceil2(x: float) -> float:
    return math.ceil(_g15(x * 100.0)) / 100.0


def round2(x: float) -> float:
    return float(np.round(x, 2))


# ══════════════════════════════════════════════════════════
# 파라미터
# ══════════════════════════════════════════════════════════
@dataclass
class TierParam:
    """구간 내 티어 1개의 파라미터."""
    seed_w: float = 1.0        # 시드 비중 (0~1)
    buy_gap: float = -0.01     # 매수목표 (전일종가 대비 %)
    sell_gap: float = 0.02     # 매도목표 (체결가 대비 %)
    stop_days: int = 20        # 손절일수 (영업일)


@dataclass
class LevelParam:
    """바닥/중간/천장 한 구간의 파라미터 세트."""
    split: int = 2                     # 시드분할수 (= 최대 티어 수)
    fixed_qty: bool = False            # 정량매수 (분할주문 없이 SEED/주문가)
    no_buy_on_sell_day: bool = False   # 매도날 매수X
    moc_day_buy: bool = True           # MOC(손절)날 매수 허용
    tiers: list = field(default_factory=list)   # List[TierParam]

    def tier(self, n: int):
        """1-based 티어 번호 → TierParam (없으면 None)."""
        if 1 <= n <= len(self.tiers):
            return self.tiers[n - 1]
        return None


@dataclass
class ManseParams:
    # ── 투자 정보 입력 ──
    ticker: str = "SOXL"
    principal: float = 10000.0     # 최초 원금
    profit_comp: float = 0.67      # 이익 복리율
    loss_comp: float = 0.44        # 손실 복리율
    renew_cycle: int = 1           # 투자금 갱신 주기 (거래일)
    fee: float = 0.0               # 수수료율
    sec_fee: float = 0.0000278     # SEC FEE (매도시)
    extra_range: float = -0.20     # 추가 매수 범위 (주문가 대비 하단)
    order_type: str = "추가 주문 건수 고정"
    extra_step: int = 2            # 추가 매수 간격 (갯수 고정 방식)
    extra_count: int = 4           # 추가 주문 건수 (건수 고정 방식)

    # ── 스위치 세팅 ──
    mode_basis: str = "이평선"     # 중심주가 / 이평선 / RSI / 모멘텀
    center_ticker: str = "QQQ"     # 중심주가 종목
    center_low: float = 0.055      # 바닥 범위
    center_high: float = 0.17      # 천장 범위
    ma_ticker: str = "QQQ"         # 이평선 종목
    ma_days: int = 120             # 이평선 일수
    ma_low: float = -0.0125        # 바닥 범위
    ma_high: float = 0.0575        # 천장 범위
    rsi_ticker: str = "QQQ"        # RSI 종목
    rsi_period: int = 14
    rsi_low: float = 40.0          # 바닥 RSI
    rsi_high: float = 65.0         # 천장 RSI
    mom_ticker: str = "QQQ"        # 모멘텀(ROC) 종목
    mom_days: int = 80             # ROC 기간 (거래일)
    mom_low: float = 0.011         # 바닥 경계 (ROC < 이 값 → 바닥)
    mom_high: float = 0.09         # 천장 경계 (ROC > 이 값 → 천장)
    tier_method: str = "보유"      # 티어계산 방식: 보유 / 빈자리
    min_one_share: bool = False    # 1회시드로 1주도 못 사면 1주는 산다 (예수금 한도 · 앱 전용 옵션)
    zero_share_hold: bool = False  # 1회시드로 1주도 못 사면 0주 체결로 보고 티어만 넘긴다 (앱 전용)

    # ── 구간별 파라미터 ──
    levels: dict = field(default_factory=dict)   # {"바닥": LevelParam, ...}

    # ── 파생 ──
    def level(self, name: str):
        return self.levels.get(name)

    def indicator_ticker(self) -> str:
        return {"중심주가": self.center_ticker,
                "이평선": self.ma_ticker,
                "RSI": self.rsi_ticker,
                "모멘텀": self.mom_ticker}.get(self.mode_basis, self.ma_ticker)

    def mode_bounds(self) -> tuple:
        """현재 모드 기준의 (바닥 경계, 천장 경계)."""
        return {"중심주가": (self.center_low, self.center_high),
                "RSI": (self.rsi_low, self.rsi_high),
                "모멘텀": (self.mom_low, self.mom_high)}.get(
                    self.mode_basis, (self.ma_low, self.ma_high))

    def needed_tickers(self) -> list:
        tks = {self.ticker.upper(), self.indicator_ticker().upper()}
        return sorted(tks)


def default_params() -> ManseParams:
    """시트 기본값(이평선-2티어) 그대로의 파라미터."""
    return ManseParams(
        levels={
            "바닥": LevelParam(split=2, tiers=[
                TierParam(0.01, -0.008, 0.015, 36),
                TierParam(0.99, 0.079, 0.032, 1),
            ]),
            "중간": LevelParam(split=2, tiers=[
                TierParam(0.01, 0.084, 0.027, 38),
                TierParam(0.99, 0.028, 0.027, 4),
            ]),
            "천장": LevelParam(split=2, tiers=[
                TierParam(0.01, -0.011, 0.006, 25),
                TierParam(0.99, 0.076, 0.006, 1),
            ]),
        }
    )


def params_to_dict(p: ManseParams) -> dict:
    d = asdict(p)
    d["levels"] = {
        k: {"split": v.split, "fixed_qty": v.fixed_qty,
            "no_buy_on_sell_day": v.no_buy_on_sell_day,
            "moc_day_buy": v.moc_day_buy,
            "tiers": [asdict(t) for t in v.tiers]}
        for k, v in p.levels.items()
    }
    return d


def params_from_dict(d: dict) -> ManseParams:
    d = dict(d or {})
    lv = d.pop("levels", {}) or {}
    p = ManseParams(**{k: v for k, v in d.items()
                       if k in ManseParams.__dataclass_fields__})
    p.levels = {}
    for name in LEVELS:
        raw = lv.get(name) or {}
        tiers = [TierParam(**{k: t[k] for k in ("seed_w", "buy_gap", "sell_gap", "stop_days")
                              if k in t})
                 for t in (raw.get("tiers") or [])]
        p.levels[name] = LevelParam(
            split=int(raw.get("split", 2)),
            fixed_qty=bool(raw.get("fixed_qty", False)),
            no_buy_on_sell_day=bool(raw.get("no_buy_on_sell_day", False)),
            moc_day_buy=bool(raw.get("moc_day_buy", True)),
            tiers=tiers,
        )
    if not any(p.levels[n].tiers for n in LEVELS):
        return default_params()
    return p


# ══════════════════════════════════════════════════════════
# 지표 계산
# ══════════════════════════════════════════════════════════
PRESET_KEYS = ("mode_basis", "profit_comp", "loss_comp", "renew_cycle",
               "extra_range", "order_type", "extra_step", "extra_count",
               "ma_ticker", "ma_days", "ma_low", "ma_high",
               "center_ticker", "center_low", "center_high",
               "rsi_ticker", "rsi_period", "rsi_low", "rsi_high",
               "mom_ticker", "mom_days", "mom_low", "mom_high", "min_one_share",
               "zero_share_hold", "tier_method")


def preset_to_params(pre: dict, ticker: str = "SOXL",
                     principal: float = 10000.0) -> ManseParams:
    """프리셋 dict (strategies.manse._MANSE_PRESETS 항목) → ManseParams.

    Streamlit 비의존 — 앱·크론·프리셋 성과 자동 갱신(scripts/update_preset_stats.py) 공용."""
    p = ManseParams(ticker=ticker, principal=float(principal))
    for k in PRESET_KEYS:
        if k in pre:
            setattr(p, k, pre[k])
    p.levels = {}
    for lv, (split, fq, nb, mb, tiers) in pre["levels"].items():
        p.levels[lv] = LevelParam(
            split=split, fixed_qty=fq, no_buy_on_sell_day=nb, moc_day_buy=mb,
            tiers=[TierParam(*t) for t in tiers])
    return p


def fixed_amount_variant(pre: dict) -> dict:
    """정량매수 프리셋의 '정액'(사다리 추가주문) 버전 — 원본 시트 방식 비교용 (라벨에 ' · 정액')."""
    q = dict(pre)
    q["label"] = f"{pre['label']} · 정액"
    q["levels"] = {lv: (sp, False, nb, mb, tiers)
                   for lv, (sp, _fq, nb, mb, tiers) in pre["levels"].items()}
    return q


def combo_equity(eqs: dict, weights: dict = None, freq: str = "Y") -> pd.Series:
    """자산곡선 여러 개를 계좌별로 나눠 든 합산 곡선 (시작 1.0).

    eqs     : {이름: 일별 총자산 Series} — 공통 날짜만 사용
    weights : {이름: 비중} (없으면 균등)
    freq    : 리밸런싱 주기 — "Y" 연 1회 / "Q" 분기 / "M" 월 / None 안 함.
              주기가 바뀌는 첫 거래일에, 전일 종가 기준으로 비중을 다시 맞춘다.
    """
    df = pd.DataFrame(eqs).dropna().astype(float)
    names = list(df.columns)
    w = np.array([(weights or {}).get(k, 1.0 / len(names)) for k in names], dtype=float)
    arr = (df / df.iloc[0]).to_numpy()
    idx = df.index
    per = {"Y": idx.year, "Q": idx.year * 10 + idx.quarter,
           "M": idx.year * 100 + idx.month}.get(freq)
    if per is None:
        return pd.Series(arr @ w, index=idx)
    per = np.asarray(per)
    starts = [0] + [i for i in range(1, len(per)) if per[i] != per[i - 1]]
    out = np.empty(len(df))
    tot = 1.0
    for a, b in zip(starts, starts[1:] + [len(df)]):
        base = arr[a - 1] if a > 0 else arr[0]
        seg = (arr[a:b] / base) @ w * tot
        out[a:b] = seg
        tot = seg[-1]
    return pd.Series(out, index=idx)


def build_weekly_closes(daily: pd.Series) -> pd.Series:
    """일봉 종가 → 주봉 종가 (각 주의 마지막 거래일 종가, 인덱스=그 거래일).

    시트의 '주말(AE)' = 해당 주의 마지막 영업일, 주봉종가 = 그 날의 종가와 동일.
    """
    s = pd.Series(daily).dropna().sort_index()
    if s.empty:
        return s
    iso = s.index.isocalendar()
    key = list(zip(iso["year"].astype(int), iso["week"].astype(int)))
    tmp = pd.DataFrame({"close": s.values, "key": key}, index=s.index)
    last = tmp.groupby("key", sort=False).tail(1)
    return pd.Series(last["close"].values, index=last.index, name="weekly_close")


def center_price(ts, ticker: str = "QQQ", base: float = None,
                 rate: float = None) -> float:
    """중심주가(월복리 추세선) 값. 시트: base * rate^(12*(Y-2016)+(M-1))"""
    if base is None or rate is None:
        preset = CENTER_PRESETS.get(str(ticker).upper())
        if preset is None:
            return float("nan")
        base, rate = preset
    ts = pd.Timestamp(ts)
    n = 12 * (ts.year - CENTER_BASE_YEAR) + (ts.month - CENTER_BASE_MONTH)
    return base * (rate ** n)


def simple_rsi(weekly_close: pd.Series, period: int = 14) -> pd.Series:
    """시트와 동일한 단순평균(SMA) 기반 RSI.

        상승폭 = max(diff, 0), 하락폭 = min(diff, 0)   (부호 유지)
        RSI    = 상승평균 / (상승평균 - 하락평균) * 100
    """
    s = pd.Series(weekly_close).astype(float)
    d = s.diff()
    up = d.clip(lower=0.0)
    dn = d.clip(upper=0.0)
    au = up.rolling(period).mean()
    ad = dn.rolling(period).mean()
    denom = au - ad
    rsi = np.where(denom.abs() < 1e-12, np.nan, au / denom * 100.0)
    return pd.Series(rsi, index=s.index)


def _classify(v, low, high) -> str:
    if v is None or (isinstance(v, float) and math.isnan(v)) or pd.isna(v):
        return ""
    if v < low:
        return "바닥"
    if v <= high:
        return "중간"
    return "천장"


def build_mode_frame(p: ManseParams, prices: dict) -> pd.DataFrame:
    """주차별 지표/모드 테이블.

    prices: {"SOXL": DataFrame(Close), "QQQ": DataFrame(Close), ...}
    반환 컬럼: 주말, 주봉종가, 기준값, 이격도(또는 RSI), 판정, 모드
              · '판정'  = 그 주 지표로 매긴 구간
              · '모드'  = 실제 적용 모드 (= 직전 주의 판정, 1주 shift)
    """
    tk = p.indicator_ticker().upper()
    src = prices.get(tk)
    if src is None or len(src) == 0:
        return pd.DataFrame()
    close = src["Close"] if "Close" in getattr(src, "columns", []) else pd.Series(src)
    wk = build_weekly_closes(close)
    if wk.empty:
        return pd.DataFrame()

    out = pd.DataFrame({"주봉종가": wk.round(2)})
    out.index.name = "주말"

    if p.mode_basis == "중심주가":
        ref = pd.Series([center_price(d, tk) for d in wk.index], index=wk.index)
        gap = out["주봉종가"] / ref - 1.0
        low, high = p.center_low, p.center_high
        ref_name, gap_name = "중심주가", "이격도"
    elif p.mode_basis == "RSI":
        ref = pd.Series(np.nan, index=wk.index)
        gap = simple_rsi(wk, p.rsi_period)
        low, high = p.rsi_low, p.rsi_high
        ref_name, gap_name = "-", "wRSI"
    elif p.mode_basis == "모멘텀":
        # ROC = 주봉종가 / N거래일 전 종가 - 1   (시트 TQ모멘텀: RECORD V·W·X)
        # 시트는 주문일 기준 '직전 완료 주 마지막 종가'와 그로부터 N행 전 DB 종가를
        # 비교한다 → 여기서는 그 주의 판정으로 계산하고 '모드'에서 1주 shift 한다.
        ref = close.dropna().shift(int(p.mom_days)).round(2).reindex(wk.index)
        gap = out["주봉종가"] / ref - 1.0
        low, high = p.mom_low, p.mom_high
        ref_name, gap_name = f"{p.mom_days}일전", "ROC"
    else:  # 이평선
        ma_daily = close.rolling(p.ma_days).mean().round(2)
        ref = ma_daily.reindex(wk.index)
        gap = out["주봉종가"] / ref - 1.0
        low, high = p.ma_low, p.ma_high
        ref_name, gap_name = f"MA{p.ma_days}", "이격도"

    out[ref_name] = ref.values
    out[gap_name] = gap.values
    out["판정"] = [_classify(v, low, high) for v in gap.values]
    out["모드"] = out["판정"].shift(1).fillna("")
    out.attrs["ref_name"] = ref_name
    out.attrs["gap_name"] = gap_name
    return out


def build_mode_by_week(mode_frame: pd.DataFrame) -> dict:
    """주말 인덱스 기반 mode_frame → {(isoyear, isoweek): 모드} dict."""
    if mode_frame is None or len(mode_frame) == 0:
        return {}
    iso = mode_frame.index.isocalendar()
    keys = list(zip(iso["year"].astype(int), iso["week"].astype(int)))
    return {k: m for k, m in zip(keys, mode_frame["모드"].tolist())}


def week_key(ts) -> tuple:
    ts = pd.Timestamp(ts)
    iso = ts.isocalendar()
    return (int(iso[0]), int(iso[1]))


# ══════════════════════════════════════════════════════════
# 수량 계산 (시트 AJ열)
# ══════════════════════════════════════════════════════════
def calc_qty(seed: float, bid: float, close: float, tier: int,
             lp: LevelParam, p: ManseParams) -> int:
    """분할 주문 체결 수량.

    최대 티어(=시드분할수)이거나 '정량매수'이면 SEED/주문가 단순 계산.
    그 외에는 주문가에서 '추가 매수 범위'까지 사다리 주문을 깔고,
    평균단가가 당일 종가 이상으로 유지되는 구간까지만 체결된 것으로 본다.
    """
    if bid <= 0 or seed <= 0:
        return 0
    q0 = sheet_int(seed / bid)
    if q0 <= 0:
        return 0
    if tier >= lp.split or lp.fixed_qty:
        return q0

    bot = floor2(bid * (1.0 + p.extra_range))
    if bot <= 0:
        return q0

    if p.order_type == "추가 주문 건수 고정":
        lim = min(50, int(p.extra_count))
        if lim <= 0:
            return q0
        step = sheet_int((seed / bot - seed / bid) / max(int(p.extra_count), 1))
    else:  # 추가 매수 갯수 고정
        lim = 50
        step = int(p.extra_step)
        if step <= 1:
            return sheet_int(seed / close) if close > 0 else 0

    if step <= 0:
        return q0

    qty = q0
    for k in range(1, lim):
        q = q0 + k * step
        px = seed / q
        if px >= bot and px >= close:
            qty += step
        else:
            break
    return qty


# ══════════════════════════════════════════════════════════
# 백테스트
# ══════════════════════════════════════════════════════════
def run_backtest(prices: dict, p: ManseParams, start=None, end=None,
                 mode_frame: pd.DataFrame = None,
                 cash_flows: dict = None, light: bool = False) -> dict:
    """만능시트 백테스트.

    prices     : {티커: DataFrame(index=Date, columns=['Close'])}
    p          : ManseParams
    start, end : 백테스트 기간 (미지정 시 전체)
    mode_frame : 사전 계산된 모드 테이블 (없으면 내부에서 생성)
    cash_flows : {Timestamp: {"seed_change": x, "deposit": y}} — 시드증감/입출금
    light      : True 면 일별 로그/매매기록 DataFrame 을 만들지 않고
                 요약 지표만 반환 (최적화용 — 약 4배 빠름)

    반환 dict:
        df       : 일별 시뮬레이션 로그 (시트 RECORD 탭 재현)
        trades   : 체결 단위 매매 기록
        metrics  : 요약 성과 지표
        by_level / by_tier : 구간별·티어별 통계
        mode_frame
    """
    tk = p.ticker.upper()
    src = prices.get(tk)
    if src is None or len(src) == 0:
        return {"error": f"{tk} 가격 데이터가 없습니다."}

    if mode_frame is None:
        mode_frame = build_mode_frame(p, prices)
    mode_by_week = build_mode_by_week(mode_frame)

    close_s = (src["Close"] if "Close" in getattr(src, "columns", []) else pd.Series(src))
    close_s = pd.Series(close_s).dropna().sort_index().round(2)

    full_idx = close_s.index
    if start is not None:
        sel = full_idx >= pd.Timestamp(start)
    else:
        sel = np.ones(len(full_idx), dtype=bool)
    if end is not None:
        sel = sel & (full_idx <= pd.Timestamp(end))
    idx_positions = np.flatnonzero(sel)
    if len(idx_positions) == 0:
        # 시작일이 마지막 확정 종가 뒤 (예: 오늘 시작한 새 계좌) → 아직 거래가 없다.
        # 시작 직전 거래일에 '원금 전액 현금 · 보유 0' 인 1행짜리 결과를 돌려주면
        # 주문표(build_order_plan)가 그 상태에서 다음 거래일 주문을 만든다.
        before = (np.flatnonzero(full_idx < pd.Timestamp(start))
                  if start is not None else np.array([], dtype=int))
        if light or not len(before):
            return {"error": "선택한 기간에 거래일이 없습니다."}
        return _prestart_result(close_s, int(before[-1]), p, mode_frame,
                                mode_by_week, pd.Timestamp(start), cash_flows)

    first_pos = int(idx_positions[0])
    dates = full_idx[idx_positions]
    closes = close_s.values[idx_positions]
    n = len(dates)

    # 시작 전일 종가 (PRECLOSE)
    prev_close0 = float(close_s.values[first_pos - 1]) if first_pos > 0 else float(closes[0])

    cf = cash_flows or {}

    # ── 상태 ──
    cash = float(p.principal)
    seed_base = float(p.principal)     # BE 투자금갱신
    holdings = 0
    active = []                        # 보유 중 포지션
    positions = []                     # 전체 포지션 기록
    daily_realized = np.zeros(n)
    total_arr = np.zeros(n)

    rows = []

    for i in range(n):
        d = dates[i]
        c = float(closes[i])
        c_prev = prev_close0 if i == 0 else float(closes[i - 1])
        mode = mode_by_week.get(week_key(d), "")
        lp = p.levels.get(mode)

        flow = cf.get(pd.Timestamp(d).normalize(), {})
        seed_change = float(flow.get("seed_change", 0.0))
        deposit = float(flow.get("deposit", 0.0))

        # ── 티어 결정 (전일 기준 보유 포지션) ──
        held_tiers = [ps["tier"] for ps in active]
        if lp is None or lp.split <= 0:
            tier = None
        elif p.tier_method == "보유":
            tier = len(held_tiers) + 1
        else:  # 빈자리
            occupied = set(held_tiers)
            free = [t for t in range(1, lp.split + 1) if t not in occupied]
            tier = free[0] if free else len(held_tiers) + 1

        tp = lp.tier(tier) if (lp is not None and tier is not None) else None
        over_split = (lp is not None and tier is not None and tier > lp.split)

        # ── 1회 시드 (AB) ──
        seed = None
        if tp is not None and not over_split:
            seed = min(seed_base * tp.seed_w, cash)
            if p.min_one_share and seed > 0:
                # 비중이 아주 작은 '스위치' 티어가 계좌 크기와 무관하게 넘어가도록
                one = floor2(c_prev * (1.0 + tp.buy_gap))
                if seed < one <= cash:
                    seed = one

        # ── 매수 주문가 (AC) ──
        bid = None
        if seed is not None and seed > 0:
            odp = floor2(c_prev * (1.0 + tp.buy_gap))
            if odp > seed and not p.zero_share_hold:
                bid = None
            elif lp.no_buy_on_sell_day:
                wt = [ps["sell_target"] for ps in active]
                mocd = sum(1 for ps in active if ps["stop_i"] == i)
                if not wt and mocd == 0:
                    bid = odp
                elif (wt and mocd == 0) or (lp.moc_day_buy and mocd > 0):
                    bid = min(odp, min(wt) - 0.01) if wt else odp
                else:
                    bid = None
            else:
                bid = odp

        # ── 체결 (AI / AJ) ──
        buy_px = None
        qty = 0
        if (bid is not None and seed is not None and bid >= c and c > 0
                and (seed >= c or p.zero_share_hold)):
            buy_px = c
            qty = calc_qty(seed, bid, c, tier, lp, p) if seed >= c else 0
            if qty <= 0:
                qty = 0
                if not p.zero_share_hold:
                    buy_px = None      # 0주 체결(티어 통과)은 옵션일 때만

        buy_amt = buy_fee = 0.0
        new_pos = None
        if buy_px is not None:
            buy_amt = buy_px * qty
            buy_fee = buy_amt * p.fee
            sell_target = ceil2(buy_px * (1.0 + tp.sell_gap))
            stop_i = i + int(tp.stop_days)
            sell_i = None
            hi = min(stop_i, n)
            for j in range(i + 1, hi):
                if closes[j] >= sell_target:
                    sell_i = j
                    break
            if sell_i is None and stop_i < n:
                sell_i = stop_i
            new_pos = {
                "tier": tier, "level": mode,
                "buy_i": i, "buy_date": d, "buy_px": buy_px, "qty": qty,
                "buy_amt": buy_amt, "buy_fee": buy_fee,
                "sell_target": sell_target,
                "stop_i": stop_i,
                # 손절일이 데이터 끝을 넘어가도 날짜를 계산해 둔다.
                # None 으로 두면 주문표에서 MOC 청산 판정이 실패한다
                # (마지막 날 매수 + 손절일수 1 → 다음 거래일이 곧 손절일).
                "stop_date": (dates[stop_i] if stop_i < n
                              else _extend_trading_day(dates[-1],
                                                       stop_i - (n - 1))),
                "sell_i": sell_i,
                "sell_date": dates[sell_i] if sell_i is not None else None,
                "sell_px": float(closes[sell_i]) if sell_i is not None else None,
            }
            if sell_i is not None:
                sp = new_pos["sell_px"]
                new_pos["sell_amt"] = sp * qty
                new_pos["sell_fee"] = new_pos["sell_amt"] * (p.fee + p.sec_fee)
                new_pos["pnl"] = round(new_pos["sell_amt"] - new_pos["sell_fee"]
                                       - (buy_amt + buy_fee), 2)
                new_pos["ret"] = sp / buy_px - 1.0
                new_pos["exit"] = "목표" if sell_i < stop_i else "MOC"
            else:
                new_pos["sell_amt"] = new_pos["sell_fee"] = None
                new_pos["pnl"] = None
                new_pos["ret"] = None
                new_pos["exit"] = "보유중"
            positions.append(new_pos)
            active.append(new_pos)
            holdings += qty

        # ── 당일 매도 청산 ──
        sold_amt = 0.0
        sold_qty = 0
        realized = 0.0
        still = []
        for ps in active:
            if ps["sell_i"] == i:
                sold_amt += ps["sell_amt"] - ps["sell_fee"]
                sold_qty += ps["qty"]
                realized += ps["pnl"]
            else:
                still.append(ps)
        active = still
        holdings -= sold_qty
        realized = round(realized, 2)
        daily_realized[i] = realized

        # ── 현금 / 자산 ──
        cash = round(cash - buy_amt - buy_fee + sold_amt + seed_change + deposit, 2)
        equity = round(holdings * c, 2)
        total = round(equity + cash, 2)
        total_arr[i] = total

        # ── 투자금 갱신 (BC/BD/BE) ──
        cycle = max(int(p.renew_cycle), 1)
        renew = ((i + 1) % cycle == 0)
        comp_amt = 0.0
        if i == 0:
            seed_base = p.principal + realized * p.profit_comp + seed_change
        else:
            if renew:
                lo = max(0, i - cycle + 1)
                bfs = float(daily_realized[lo:i + 1].sum())
                comp_amt = bfs * (p.loss_comp if bfs < 0 else p.profit_comp)
            seed_base = seed_base + comp_amt + seed_change

        if light:
            continue

        rows.append({
            "날짜": d, "모드": mode, "티어": tier,
            "매수목표": tp.buy_gap if tp else None,
            "매도목표": tp.sell_gap if tp else None,
            "손절일수": tp.stop_days if tp else None,
            "1회시드": seed, "매수주문가": bid, "종가": c,
            "등락률": (c / c_prev - 1.0) if i > 0 or first_pos > 0 else None,
            "매수체결": buy_px, "수량": qty if buy_px is not None else None,
            "매수대금": buy_amt if buy_px is not None else None,
            "매도목표가": new_pos["sell_target"] if new_pos else None,
            "손절예정": new_pos["stop_date"] if new_pos else None,
            "매도일": new_pos["sell_date"] if new_pos else None,
            "매도체결": new_pos["sell_px"] if new_pos else None,
            "실현손익": new_pos["pnl"] if new_pos else None,
            "당일실현": realized if realized else None,
            "보유": holdings, "평가금": equity, "예수금": cash, "총자산": total,
            "복리금액": comp_amt if renew else None,
            "투자금갱신": round(seed_base, 2),
        })

    if light:
        return _light_metrics(total_arr, positions, p, dates)

    df = pd.DataFrame(rows).set_index("날짜")

    # ── 매매 기록 ──
    tr = []
    for ps in positions:
        tr.append({
            "매수일": ps["buy_date"], "구간": ps["level"], "티어": ps["tier"],
            "매수가": ps["buy_px"], "수량": ps["qty"], "매수대금": ps["buy_amt"],
            "매도목표가": ps["sell_target"], "손절예정": ps["stop_date"],
            "매도일": ps["sell_date"], "매도가": ps["sell_px"],
            "청산": ps["exit"], "보유일": (
                (ps["sell_i"] - ps["buy_i"]) if ps["sell_i"] is not None else None),
            "실현손익": ps["pnl"], "수익률": ps["ret"],
        })
    trades = pd.DataFrame(tr)

    metrics = _calc_metrics(df, trades, p, dates)
    by_level, by_tier = _calc_breakdown(trades)

    return {"df": df, "trades": trades, "metrics": metrics,
            "by_level": by_level, "by_tier": by_tier,
            "mode_frame": mode_frame, "params": p}


_TRADE_COLS = ["매수일", "구간", "티어", "매수가", "수량", "매수대금", "매도목표가",
               "손절예정", "매도일", "매도가", "청산", "보유일", "실현손익", "수익률"]


def _prestart_result(close_s, pos: int, p: ManseParams, mode_frame, mode_by_week,
                     start: pd.Timestamp, cash_flows=None) -> dict:
    """거래 시작 전 상태 (원금 현금 · 보유 0) — 시작 직전 거래일 1행."""
    d0 = close_s.index[pos]
    c0 = float(close_s.values[pos])
    cp = float(close_s.values[pos - 1]) if pos > 0 else None
    cash = float(p.principal)
    for d, f in (cash_flows or {}).items():          # 시작 전에 넣은 입출금
        if pd.Timestamp(d).normalize() <= d0:
            cash += float(f.get("deposit", 0.0))
    df = pd.DataFrame([{
        "날짜": d0, "모드": mode_by_week.get(week_key(d0), ""), "티어": None,
        "매수목표": None, "매도목표": None, "손절일수": None,
        "1회시드": None, "매수주문가": None, "종가": c0,
        "등락률": (c0 / cp - 1.0) if cp else None,
        "매수체결": None, "수량": None, "매수대금": None, "매도목표가": None,
        "손절예정": None, "매도일": None, "매도체결": None, "실현손익": None,
        "당일실현": None, "보유": 0, "평가금": 0.0, "예수금": cash, "총자산": cash,
        "복리금액": None, "투자금갱신": round(cash, 2),
    }]).set_index("날짜")
    trades = pd.DataFrame(columns=_TRADE_COLS)
    return {"df": df, "trades": trades,
            "metrics": _calc_metrics(df, trades, p, df.index),
            "by_level": pd.DataFrame(), "by_tier": pd.DataFrame(),
            "mode_frame": mode_frame, "params": p, "prestart": start}


def _light_metrics(total_arr, positions, p: ManseParams, dates) -> dict:
    """최적화용 경량 지표 (DataFrame 생성 없음)."""
    final = float(total_arr[-1])
    principal = float(p.principal)
    years = max((dates[-1] - dates[0]).days / 365.25, 1e-9)
    cagr = (final / principal) ** (1 / years) - 1 if principal > 0 and final > 0 else np.nan
    peak = np.maximum.accumulate(total_arr)
    mdd = float((total_arr / np.where(peak == 0, np.nan, peak) - 1.0).min())

    pnl = [ps["pnl"] for ps in positions if ps["pnl"] is not None and ps["qty"] > 0]
    cnt = len(pnl)
    wins = [x for x in pnl if x > 0]
    loss = [x for x in pnl if x < 0]
    aw = float(np.mean(wins)) if wins else 0.0
    al = float(np.mean(loss)) if loss else 0.0
    calmar = abs(cagr / mdd) if (mdd and not np.isnan(cagr)) else np.nan
    return {
        "최종자산": final,
        "총수익률": final / principal - 1 if principal else np.nan,
        "CAGR": cagr,
        "MDD": mdd,
        "Calmar": calmar,
        "거래횟수": cnt,
        "승률": (len(wins) / cnt) if cnt else 0.0,
        "손익비": abs(aw / al) if al else np.nan,
        "누적실현": float(sum(pnl)),
    }


def _calc_metrics(df: pd.DataFrame, trades: pd.DataFrame,
                  p: ManseParams, dates) -> dict:
    total = df["총자산"]
    final = float(total.iloc[-1])
    principal = float(p.principal)
    years = max((dates[-1] - dates[0]).days / 365.25, 1e-9)
    cagr = (final / principal) ** (1 / years) - 1 if principal > 0 and final > 0 else np.nan
    peak = total.cummax()
    dd = total / peak - 1.0
    mdd = float(dd.min()) if len(dd) else 0.0

    closed = (trades[trades["실현손익"].notna() & (trades["수량"] > 0)]
              if len(trades) else trades)
    cnt = len(closed)
    wins = closed[closed["실현손익"] > 0] if cnt else closed
    loss = closed[closed["실현손익"] < 0] if cnt else closed
    winrate = len(wins) / cnt if cnt else 0.0
    avg_w = float(wins["실현손익"].mean()) if len(wins) else 0.0
    avg_l = float(loss["실현손익"].mean()) if len(loss) else 0.0
    pl_ratio = abs(avg_w / avg_l) if avg_l else np.nan

    # 일간 수익률 기반 샤프
    dr = total.pct_change().dropna()
    sharpe = (dr.mean() / dr.std() * np.sqrt(252)) if len(dr) > 1 and dr.std() else np.nan

    return {
        "최종자산": final,
        "총수익률": final / principal - 1 if principal else np.nan,
        "CAGR": cagr,
        "MDD": mdd,
        "샤프": sharpe,
        "누적실현": float(df["실현손익"].sum(skipna=True)),
        "거래횟수": int(cnt),
        "승률": winrate,
        "평균수익률": float(closed["수익률"].mean()) if cnt else 0.0,
        "손익비": pl_ratio,
        "기간(년)": years,
        "미청산": int(len(trades) - cnt) if len(trades) else 0,
    }


def _calc_breakdown(trades: pd.DataFrame):
    if trades is None or len(trades) == 0:
        return pd.DataFrame(), pd.DataFrame()
    closed = trades[trades["실현손익"].notna() & (trades["수량"] > 0)]
    if closed.empty:
        return pd.DataFrame(), pd.DataFrame()

    def _agg(g):
        w = g[g["실현손익"] > 0]
        l = g[g["실현손익"] < 0]
        aw = w["실현손익"].mean() if len(w) else 0.0
        al = l["실현손익"].mean() if len(l) else 0.0
        return pd.Series({
            "거래횟수": len(g),
            "승률": len(w) / len(g) if len(g) else 0.0,
            "평균수익률": g["수익률"].mean(),
            "손익합": g["실현손익"].sum(),
            "손익비": abs(aw / al) if al else np.nan,
            "평균보유일": g["보유일"].mean(),
        })

    by_level = closed.groupby("구간", sort=False).apply(
        _agg, include_groups=False).reset_index()
    by_tier = closed.groupby(["구간", "티어"], sort=False).apply(
        _agg, include_groups=False).reset_index()
    return by_level, by_tier


# ══════════════════════════════════════════════════════════
# 오늘의 주문표
# ══════════════════════════════════════════════════════════
def _extend_trading_day(last_date, steps: int) -> pd.Timestamp:
    """마지막 거래일에서 steps 거래일 뒤 날짜 (데이터 밖 구간 연장용)."""
    d = pd.Timestamp(last_date)
    for _ in range(max(int(steps), 0)):
        d = _next_trading_day(d)
    return d


def _next_trading_day(last_date) -> pd.Timestamp:
    """마지막 거래일 다음 미국 영업일(공휴일 제외).

    streamlit 없이도 동작해야 한다 — 텔레그램 자동발송(GitHub Actions)은
    streamlit 을 설치하지 않으므로 dss_engine 의 NYSE 달력을 먼저 쓰고,
    없으면 common.data, 그것도 없으면 주말만 건너뛴다.
    """
    d = pd.Timestamp(last_date).normalize() + pd.Timedelta(days=1)
    try:
        from dss_engine import _is_us_trading_day
        for _ in range(30):
            if _is_us_trading_day(d.date()):
                return d
            d += pd.Timedelta(days=1)
        return d
    except Exception:
        pass
    try:
        from common.data import next_trading_date
        return pd.Timestamp(next_trading_date(d.date()))
    except Exception:
        while d.weekday() >= 5:
            d += pd.Timedelta(days=1)
        return d



def ladder_orders(seed: float, bid: float, tier: int, lp: LevelParam,
                  p: ManseParams, cash: float = None) -> list:
    """당일 추가(사다리) 매수 주문 [(가격, 수량), ...] — 시트 EXTRA 탭 Q:R / T:U.

    원본 시트 ORDER·BOARD 탭은 본 주문(1회시드÷주문가) 아래에 이 주문들을 깐다.
      · 없음 : 최대 티어(=시드분할수) · 정량매수 · 1회시드가 예수금으로 제한된 날
      · 건수 고정 : 간격 = INT((시드/하단가 − 시드/주문가) / 건수)
                   가격k = ROUNDDOWN(시드 / (본수량 + k×간격), 2),  k = 1..건수
      · 갯수 고정 : 가격k = ROUNDDOWN(시드 / (본수량 + k×간격), 2) 가 하단가 이상인 동안
    ※ 체결 시뮬레이션(calc_qty)은 시트 RECORD 를 따르므로 건수 고정에서 마지막
      한 칸을 세지 않는다 — 주문표(시트 ORDER)와 백테스트(시트 RECORD)의 원본 차이.
    """
    if bid is None or bid <= 0 or seed <= 0:
        return []
    if tier >= lp.split or lp.fixed_qty:
        return []
    if cash is not None and seed >= cash - 1e-9:
        return []
    q0 = sheet_int(seed / bid)
    bot = floor2(bid * (1.0 + p.extra_range))
    if q0 <= 0 or bot <= 0:
        return []
    out = []
    if p.order_type == "추가 주문 건수 고정":
        n = int(p.extra_count)
        if n <= 0:
            return []
        step = sheet_int((seed / bot - seed / bid) / n)
        if step <= 0:
            return []
        for k in range(1, n + 1):
            out.append((floor2(seed / (q0 + k * step)), step))
    else:
        step = int(p.extra_step)
        if step <= 0:
            return []
        for k in range(1, 51):
            px = floor2(seed / (q0 + k * step))
            if px < bot:
                break
            out.append((px, step))
    return out


def build_order_plan(prices: dict, p: ManseParams, bt_result: dict = None,
                     capital: float = None, held: list = None) -> dict:
    """다음 거래일 주문 계산.

    bt_result 가 있으면 백테스트 마지막 상태(투자금·예수금·보유 포지션)를 이어받고,
    없으면 capital / held 인자로 직접 상태를 지정한다.

    held: [{"tier": 1, "sell_target": 12.34, "stop_date": Timestamp}, ...]
    """
    tk = p.ticker.upper()
    src = prices.get(tk)
    if src is None or len(src) == 0:
        return {"error": f"{tk} 가격 데이터가 없습니다."}
    close_s = (src["Close"] if "Close" in getattr(src, "columns", []) else pd.Series(src))
    close_s = pd.Series(close_s).dropna().sort_index().round(2)
    last_date = close_s.index[-1]
    last_close = float(close_s.values[-1])

    mode_frame = (bt_result or {}).get("mode_frame")
    if mode_frame is None:
        mode_frame = build_mode_frame(p, prices)
    mode_by_week = build_mode_by_week(mode_frame)

    nxt = _next_trading_day(last_date)

    # 다음 거래일이 속한 주의 모드 — 아직 확정 전이면 마지막 판정을 이어씀
    mode = mode_by_week.get(week_key(nxt), "")
    if not mode and len(mode_frame):
        mode = str(mode_frame["판정"].iloc[-1])

    # 상태 복원
    if bt_result and "df" in bt_result:
        bdf = bt_result["df"]
        cash = float(bdf["예수금"].iloc[-1])
        seed_base = float(bdf["투자금갱신"].iloc[-1])
        tr = bt_result.get("trades")
        open_pos = []
        if tr is not None and len(tr):
            op = tr[tr["매도일"].isna()]
            for _, r in op.iterrows():
                open_pos.append({"tier": int(r["티어"]),
                                 "qty": int(r["수량"]),
                                 "buy_px": float(r["매수가"]),
                                 "sell_target": float(r["매도목표가"]),
                                 "stop_date": r["손절예정"]})
        held = open_pos if held is None else held
    else:
        cash = float(capital if capital is not None else p.principal)
        seed_base = cash
        held = held or []

    lp = p.levels.get(mode)
    out = {"기준일": last_date, "전일종가": last_close, "주문일": nxt,
           "모드": mode, "예수금": cash, "투자금": seed_base,
           "보유": held, "orders": [], "note": "", "message": ""}
    pre = (bt_result or {}).get("prestart")
    if pre is not None and nxt.normalize() < pd.Timestamp(pre).normalize():
        out["message"] = (f"시작일({pd.Timestamp(pre).date()}) 전입니다 — "
                          f"{nxt.date()} 주문은 없습니다.")
        return out

    def _stop_ts(h):
        """손절예정일 → Timestamp (미지정/NaT 이면 None)."""
        v = h.get("stop_date")
        if v is None or pd.isna(v):
            return None
        try:
            return pd.Timestamp(v).normalize()
        except (TypeError, ValueError):
            return None

    # ── 보유 포지션 매도 주문 (모드와 무관하게 항상 유지) ──
    def _add_sell_orders():
        """보유 포지션의 다음 거래일 매도 주문.

        시트의 매도일 탐색 구간은 `매수일 < S < 손절예정일` 이다.
          · 손절예정일이 곧 다음 거래일  → 탐색 구간이 비어 있음
            → 목표가 도달 여부와 무관하게 **그날 종가로 청산(MOC)**
          · 손절예정일이 더 뒤          → 목표가 도달 시 청산이므로
            **LOC 매도**(종가가 매도목표가 이상이면 체결)
        특히 손절일수 = 1 인 티어는 항상 다음날 MOC 다.
        """
        nd = nxt.normalize()
        for h in held:
            if not h.get("qty"):
                continue          # 0주 체결(티어 통과) 자리 — 팔 주식 없음
            stop = _stop_ts(h)
            is_moc = stop is not None and stop <= nd
            tier = h.get("tier")
            qty = h.get("qty")
            out["orders"].append({
                "구분": (f"매도 MOC (티어{tier})" if is_moc
                        else f"매도 LOC (티어{tier})"),
                "티어": tier,
                # MOC 는 시장가 청산이라 지정가가 없다 (참고용 목표가는 별도 표기)
                "주문가": None if is_moc else h["sell_target"],
                "수량": qty,
                "금액": (None if is_moc or not qty
                        else round(h["sell_target"] * qty, 2)),
                "손절예정": stop,
                "매도목표가": h["sell_target"],
            })

    if lp is None:
        out["message"] = f"모드('{mode}') 파라미터가 없어 신규 매수를 계산할 수 없습니다."
        _add_sell_orders()
        return out

    held_tiers = [h["tier"] for h in held]
    if p.tier_method == "보유":
        tier = len(held_tiers) + 1
    else:
        occupied = set(held_tiers)
        free = [t for t in range(1, lp.split + 1) if t not in occupied]
        tier = free[0] if free else len(held_tiers) + 1

    tp = lp.tier(tier)
    out["티어"] = tier
    if tp is None or tier > lp.split:
        out["message"] = f"티어 {tier} 는 시드분할수({lp.split})를 초과 — 신규 매수 없음"
        _add_sell_orders()
        return out

    seed = min(seed_base * tp.seed_w, cash)
    odp = floor2(last_close * (1.0 + tp.buy_gap))
    if p.min_one_share and 0 < seed < odp <= cash:
        seed = odp            # 백테스트와 같은 규칙: 1주는 산다
    bid = odp
    note = ""
    if odp > seed and not p.zero_share_hold:
        bid = None
        note = "1회 시드로 1주도 살 수 없음"
    elif lp.no_buy_on_sell_day:
        wt = [h["sell_target"] for h in held]
        mocd = sum(1 for h in held if _stop_ts(h) == nxt.normalize())
        if not wt and mocd == 0:
            bid = odp
        elif (wt and mocd == 0) or (lp.moc_day_buy and mocd > 0):
            bid = min(odp, min(wt) - 0.01)
            note = "매도날 매수X → 최저 매도목표 -0.01 로 제한"
        else:
            bid = None
            note = "MOC(손절)일 매수 금지"

    out["1회시드"] = seed
    out["매수주문가"] = bid
    out["note"] = note
    if bid is not None and p.zero_share_hold and bid > seed:
        # 실제 주문 없음 — 종가가 주문가 이하면 0주 체결로 보고 다음 날 다음 티어로
        out["예상수량"] = 0
        out["note"] = (f"티어{tier} 시드 ${seed:,.2f} < 1주 — 주문 없음 "
                       f"(종가 ≤ ${bid:,.2f} 이면 0주 체결로 티어 통과)")
        bid = None
    if bid is not None:
        est_qty = calc_qty(seed, bid, bid, tier, lp, p)
        out["예상수량"] = est_qty
        out["orders"].append({
            "구분": f"매수 LOC (티어{tier})", "티어": tier, "주문가": bid,
            "수량": est_qty, "금액": round(bid * est_qty, 2),
            "손절예정": None,
        })
        for k, (px, q) in enumerate(ladder_orders(seed, bid, tier, lp, p, cash), 1):
            out["orders"].append({
                "구분": f"매수 LOC (티어{tier}·추가{k})", "티어": tier, "주문가": px,
                "수량": q, "금액": round(px * q, 2), "손절예정": None,
            })
    _add_sell_orders()
    return out


# ══════════════════════════════════════════════════════════
# 가상 선행 진입 — 오래 돌린 모델에 합류 (웹 주문표 · 자동발송 공용)
#   새로 시작한 모델은 1티어(스위치)가 '오늘 막 산' 임의 상태라, 몇 달 돌린 모델과
#   박자가 다르다. 합류일의 lead_days 거래일 전부터 돌린 모델에 올라타면
#   그 차이가 없어진다 (3개월 이상이면 결과 동일 — reports/t16/README.md).
#   사용자는 합류일과 실제 넣을 돈만 입력하고, 엔진 시작 자본은 여기서 역산한다.
# ══════════════════════════════════════════════════════════
LEAD_DAYS = 126          # 약 6개월
_LEAD_PX_CAP = 1.10      # 합류 매수 LOC 지정가 상한 (전일 종가 대비)


def _lead_capital(prices: dict, p: ManseParams, start, end, target: float,
                  mode_frame) -> float:
    """end 종가의 총자산이 target 이 되는 엔진 시작 자본 (정수 주식이라 반복해서 맞춘다)."""
    cap = float(target)
    best, best_err = cap, float("inf")
    for _ in range(6):
        r = run_backtest(prices, replace(p, principal=cap), start=start, end=end,
                         mode_frame=mode_frame)
        if "error" in r:
            raise ValueError(r["error"])
        eq = float(r["df"]["총자산"].iloc[-1])
        if eq <= 0:
            break
        err = abs(eq / target - 1.0)
        if err < best_err:               # 정수 주식 때문에 ±0.1% 쯤 흔들린다 → 가장 가까운 값
            best, best_err = cap, err
        if err < 1e-6:
            break
        cap *= target / eq
    return best


def lead_account(prices: dict, p: ManseParams, join, capital: float,
                 lead_days: int = LEAD_DAYS, cash_flows: dict = None,
                 end=None) -> tuple:
    """가상 선행 계좌의 시뮬레이션 + 다음 거래일 주문 → (res, plan).

    join     : 합류일 = 사용자의 첫 주문일
    capital  : 합류 시점에 실제로 넣는 돈 (사용자 입력 그대로)

    금액 기준(anchor)
      · 합류일 종가가 아직 없으면 → 마지막 종가의 모델 총자산 = capital (잠정)
      · 합류일 종가가 나오면      → 합류일 종가의 모델 총자산 = capital (확정, 이후 불변)
    합류일 주문표
      · 모델이 들고 있던 물량은 내 계좌에 없다 → 매도 주문을 뺀다
      · 모델이 합류일 뒤에도 들고 갈 물량은 '합류 매수'(LOC, 매도목표 -0.01)로 맞춘다
        (종가가 매도목표 이상이면 모델은 팔고 나는 안 사게 되어 같은 상태)
      · 합류일 종가에 청산(MOC)될 물량은 따라 사지 않는다
      · 합류 매수 지정가는 전일 종가 +10% 까지 — 지정가 기준 주문금액이 시작 자본을
        넘으면 (증권사가 지정가로 증거금을 잡는다) 합류 매수 수량을 비율대로 줄인다
    res["df"] / res["trades"] / res["metrics"] 는 합류일부터만 남기고,
    전체는 res["df_full"] / res["trades_full"] 에 둔다. res["lead"] 에 계산 내역.
    자본 조정(cash_flows)은 합류일 **다음 날부터** 반영한다.
    """
    def _err(msg):
        return {"error": msg}, {"error": msg}

    tk = p.ticker.upper()
    src = prices.get(tk)
    if src is None or len(src) == 0:
        return _err(f"{tk} 가격 데이터가 없습니다.")
    close_s = (src["Close"] if "Close" in getattr(src, "columns", []) else pd.Series(src))
    idx = pd.Series(close_s).dropna().sort_index().index
    if end is not None:
        idx = idx[idx <= pd.Timestamp(end)]
    join = pd.Timestamp(join).normalize()
    lead_days = max(int(lead_days or 0), 1)
    target = float(capital)
    jpos = int((idx < join).sum())             # 합류 거래일의 위치 (종가가 아직 없으면 len(idx))
    if jpos == 0 or target <= 0:
        return _err("가상 선행: 합류일 이전 종가가 없거나 시작 자본이 0 입니다.")
    joined = jpos < len(idx)
    spos = max(0, jpos - lead_days)
    apos = jpos if joined else len(idx) - 1
    mode_frame = build_mode_frame(p, prices)
    try:
        cap = _lead_capital(prices, p, idx[spos], idx[apos], target, mode_frame)
    except ValueError as e:
        return _err(str(e))
    q = replace(p, principal=cap)
    flows = {d: f for d, f in (cash_flows or {}).items()
             if pd.Timestamp(d).normalize() > join}
    res = run_backtest(prices, q, start=idx[spos], end=end, mode_frame=mode_frame,
                       cash_flows=flows)
    if "error" in res:
        return _err(res["error"])
    plan = build_order_plan(prices, q, bt_result=res)
    if "error" in plan:
        return res, plan

    df, tr = res["df"], res["trades"]
    if joined:
        view = df[df.index >= idx[jpos]].copy()
        for c in ("실현손익", "당일실현", "매도일", "매도체결"):   # 합류일의 매도는 합류 전 물량
            if c in view.columns:
                view.iloc[0, view.columns.get_loc(c)] = None
        tview = (tr[tr["매도일"].isna() | (pd.to_datetime(tr["매도일"]) > idx[jpos])]
                 if len(tr) else tr)
    else:
        view = df.iloc[[-1]].copy()
        tview = tr[tr["매도일"].isna()] if len(tr) else tr
    res["df_full"], res["trades_full"] = df, tr
    res["df"], res["trades"] = view, tview
    res["metrics"] = _calc_metrics(
        view, tview, replace(p, principal=float(view["총자산"].iloc[0])), view.index)
    res["by_level"], res["by_tier"] = _calc_breakdown(tview)
    res["lead"] = {"join": join, "capital": target, "days": lead_days,
                   "engine_start": idx[spos], "engine_capital": cap,
                   "anchor": idx[apos], "joined": joined}

    if not joined:
        nxt = pd.Timestamp(plan["주문일"]).normalize()
        if nxt < join:
            plan["orders"] = []
            plan["message"] = (f"가상 선행 합류일({join.date()}) 전입니다 — "
                               f"{nxt.date()} 주문은 없습니다.")
            return res, plan
        cap_px = floor2(float(plan["전일종가"]) * _LEAD_PX_CAP)
        buys = [o for o in plan["orders"] if "매수" in str(o.get("구분", ""))]
        extra, n_moc, n_sell = [], 0, 0
        for h in (plan.get("보유") or []):
            qty = int(h.get("qty") or 0)
            if qty <= 0:
                continue
            n_sell += 1
            stop = h.get("stop_date")
            stop = None if stop is None or pd.isna(stop) else pd.Timestamp(stop).normalize()
            if stop is not None and stop <= nxt:
                n_moc += 1               # 오늘 종가에 청산될 물량 — 사자마자 파는 셈이라 생략
                continue
            px = min(round(float(h["sell_target"]) - 0.01, 2), cap_px)
            extra.append({"구분": f"매수 LOC (합류·티어{h.get('tier')})",
                          "티어": h.get("tier"), "주문가": px, "수량": qty,
                          "금액": round(px * qty, 2), "손절예정": None})
        budget = target - sum(float(o.get("금액") or 0) for o in buys)
        need = sum(o["금액"] for o in extra)
        cut = 1.0
        if extra and need > budget > 0:
            cut = budget / need
            for o in extra:
                o["수량"] = int(o["수량"] * cut)
                o["금액"] = round(o["주문가"] * o["수량"], 2)
            extra = [o for o in extra if o["수량"] > 0]
        plan["orders"] = buys + extra
        plan["예수금"] = target          # 합류일의 내 계좌는 전액 현금 (모델 예수금이 아니라)
        msg = [f"🚀 가상 선행 합류일 — {lead_days}거래일 전부터 돌린 모델에 오늘 종가로 합류합니다."]
        if n_sell:
            msg.append(f"모델 보유 {n_sell}건의 매도 주문은 뺐습니다 (내 계좌에 없는 물량).")
        if extra:
            msg.append(f"'합류' 매수 {len(extra)}건 = 모델이 계속 들고 갈 물량을 오늘 종가에 맞춰 사는 주문.")
        if cut < 1.0:
            msg.append(f"지정가 기준 주문금액이 시작 자본을 넘어 합류 매수 수량을 {(1 - cut) * 100:.0f}% 줄였습니다.")
        if n_moc:
            msg.append(f"모델이 오늘 종가에 파는 {n_moc}건은 따라 사지 않습니다 — 내일부터 같은 상태.")
        if not plan["orders"]:
            msg.append("오늘은 주문이 없습니다.")
        plan["message"] = " ".join(msg)
    return res, plan
