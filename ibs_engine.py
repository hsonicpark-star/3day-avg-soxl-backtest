"""
IBS 매매 엔진 (연구용 → 웹 등록 예정)

IBS = (종가 − 저가) ÷ (고가 − 저가)      0 = 저가 마감 · 1 = 고가 마감
주문가 = 저가 + IBS기준 × (고가 − 저가)  → 마감 직전 LOC 주문 (종가가 이 값 이하/이상이면 종가 체결)

두 가지 구조:
  run_mode() : 모드형 — 모드 종목(QQQ) 종가가 N일선 위/아래에 따라 분할수·보유기간·매수/매도 IBS 를 바꾼다.
               매수 = IBS ≤ 매수기준, 종가에 (전일 총자산 ÷ 분할수) 만큼. 매도 = IBS ≥ 매도기준 인 날 전량,
               아니면 첫 매수 후 최대보유기간째 날 종가에 전량(MOC). 원본 시트 수식 1:1 이식.
  run_hl()   : 고점저점형 — 매수가 = MAX(매수 IBS 가격, 최근 n일 최저 종가), 매도가 = MIN(매도 IBS 가격, 최근 m일 최고 종가).
               매도 수량 = 보유 × (최소매도율 + 진행률 × (1 − 최소매도율)), 투자금은 R거래일마다 실현손익 반영.

가격은 무배당조정 OHLC (야후 auto_adjust=False — 액면분할만 반영).
"""
from dataclasses import dataclass
import numpy as np
import pandas as pd


def ibs_of(high, low, close, ndigits=4):
    rng = high - low
    with np.errstate(divide="ignore", invalid="ignore"):
        v = np.where(rng > 0, (close - low) / np.where(rng > 0, rng, 1.0), 0.5)
    return np.round(v, ndigits) if ndigits is not None else v


def bull_flags(mode_close: pd.Series, sma: int = 200) -> pd.Series:
    """모드 종목 종가 ≥ N일 단순이동평균 → True(상승장). 이평이 없는 초반은 NaN."""
    ma = mode_close.rolling(sma).mean()
    out = (mode_close >= ma).astype(float)
    out[ma.isna()] = np.nan
    return out


@dataclass
class ModeParams:
    up_split: int = 3
    up_hold: int = 6
    up_buy: float = 0.2757
    up_sell: float = 0.9509
    dn_split: int = 3
    dn_hold: int = 6
    dn_buy: float = 0.3710
    dn_sell: float = 0.6019
    fee: float = 0.0
    sec: float = 0.0


def run_mode(close, ibs, bull_prev, p: ModeParams, capital=50000.0, detail=False):
    """close·ibs: 거래일 배열. bull_prev[i]: i일에 적용할 모드(전일 판정, True=상승장).
    반환: 종가 기준 총자산 배열 (detail=True 면 (자산, 거래목록))"""
    n = len(close)
    eq = np.empty(n)
    cash, sh, cost = float(capital), 0, 0.0
    moc = -1                     # 이번 묶음의 MOC 청산일 (거래일 인덱스)
    prev_eq = float(capital)
    trades = []
    for i in range(n):
        up = bool(bull_prev[i])
        split, hold = (p.up_split, p.up_hold) if up else (p.dn_split, p.dn_hold)
        b_thr, s_thr = (p.up_buy, p.up_sell) if up else (p.dn_buy, p.dn_sell)
        c, v = close[i], ibs[i]
        budget = min(prev_eq / split, cash)
        proceeds, moc_exit = 0.0, False
        if sh > 0 and (v >= s_thr or i >= moc):
            moc_exit = not (v >= s_thr)
            proceeds = sh * c * (1 - p.fee - p.sec)
            if detail:
                trades.append((i, "매도" if not moc_exit else "MOC", sh, c, proceeds - cost))
            sh, cost = 0, 0.0
        if v <= b_thr and not moc_exit:
            q = int(budget / c)
            if q >= 1:
                if sh == 0:
                    moc = i + hold
                pay = q * c * (1 + p.fee)
                cash -= pay
                cost += pay
                sh += q
                if detail:
                    trades.append((i, "매수", q, c, 0.0))
        cash += proceeds
        prev_eq = cash + sh * c
        eq[i] = prev_eq
    return (eq, trades) if detail else eq


@dataclass
class HLParams:
    lo_n: int = 2            # 저점: 전일까지 n일 최저 종가
    hi_n: int = 5            # 고점: 전일까지 m일 최고 종가
    split: int = 5
    min_sell: float = 0.5
    buy_ibs: float = 0.15
    sell_ibs: float = 0.80
    renew: int = 10
    fee: float = 0.0
    sec: float = 0.0
    use_lo: bool = True      # False 면 저점 조건 없이 IBS 만
    use_hi: bool = True
    use_ibs: bool = True     # False 면 IBS 없이 저점·고점만 (장 시작 전 주문 가능)


def hl_prices(high, low, close, p: HLParams):
    """그날의 매수 주문가·매도 주문가 배열 (LOC). 저점·고점은 전일까지의 종가로 계산."""
    c = pd.Series(close)
    rng = high - low
    bpx = low + p.buy_ibs * rng if p.use_ibs else np.full(len(close), -np.inf)
    spx = low + p.sell_ibs * rng if p.use_ibs else np.full(len(close), np.inf)
    if p.use_lo:
        lo = c.rolling(p.lo_n).min().shift(1).values
        bpx = np.where(np.isnan(lo), bpx, np.maximum(bpx, lo))
    if p.use_hi:
        hi = c.rolling(p.hi_n).max().shift(1).values
        spx = np.where(np.isnan(hi), spx, np.minimum(spx, hi))
    return bpx, spx


def run_hl(high, low, close, p: HLParams, capital=10000.0, start=0, detail=False):
    """start: 매매 시작 인덱스 (그 앞 구간은 저점·고점 계산에만 사용). 반환: start 부터의 총자산 배열.

    하루 순서: 매도 판정 → 매수 판정 (같은 날 둘 다 체결될 수 있다). 수량은 주문가 기준, 체결은 종가.
    진행률 = 1 − 잔여 예수금 ÷ 사이클 투자금 (그날 주문 전 예수금 기준).
    원본 성과표(SOXL 2/5/5/50%/15%/80%) 와 2010~2025 연도별 수익률 0.1%p 이내 일치."""
    n = len(close)
    bpx_a, spx_a = hl_prices(high, low, close, p)
    eq = np.empty(n - start)
    cash, sh, cost = float(capital), 0, 0.0
    cyc = float(capital)             # 사이클 투자금
    pend = 0.0                       # 아직 투자금에 반영 안 된 실현손익
    trades = []
    for i in range(start, n):
        if (i - start) % p.renew == 0 and i > start:
            cyc += pend
            pend = 0.0
        c, bpx, spx = close[i], bpx_a[i], spx_a[i]
        remain = max(min(cash, cyc), 0.0)                # 잔여 예수금 (사이클 한도 안)
        if sh > 0 and c >= spx:
            prog = min(max(1 - remain / cyc, 0.0), 1.0) if cyc > 0 else 1.0
            q = min(sh, max(int(sh * (p.min_sell + prog * (1 - p.min_sell)) + 1e-9), 1))
            got = q * c * (1 - p.fee - p.sec)
            part = cost * q / sh
            pend += got - part
            cash += got
            cost -= part
            sh -= q
            if detail:
                trades.append((i, "매도", q, c, got - part))
        if c <= bpx and remain > 0:
            amt = min(cyc / p.split, remain)
            q = int(amt / (bpx * (1 + p.fee))) if bpx > 0 else 0
            if q >= 1:
                pay = q * c * (1 + p.fee)
                cash -= pay
                cost += pay
                sh += q
                if detail:
                    trades.append((i, "매수", q, c, 0.0))
        eq[i - start] = cash + sh * c
    return (eq, trades) if detail else eq


def metrics(eq, index, capital=None):
    """CAGR(달력 기준) · MDD · Calmar. eq 는 종가 기준 총자산, index 는 날짜."""
    eq = np.asarray(eq, dtype=float)
    base = float(capital) if capital else eq[0]
    years = (index[-1] - index[0]).days / 365.0
    cagr = (eq[-1] / base) ** (1 / years) - 1 if years > 0 and eq[-1] > 0 else np.nan
    peak = np.maximum.accumulate(np.maximum(eq, base))
    mdd = (eq / peak - 1).min()
    return cagr, mdd, (cagr / abs(mdd) if mdd < 0 else np.nan)


def load_ohlc(ticker, start="2009-01-01"):
    """야후 무배당조정 OHLC (장중 미확정 봉 제외)."""
    import yfinance as yf
    d = yf.download(ticker, start=start, progress=False, auto_adjust=False)
    if isinstance(d.columns, pd.MultiIndex):
        d.columns = d.columns.get_level_values(0)
    d.index = pd.to_datetime(d.index).tz_localize(None)
    d = d[["Open", "High", "Low", "Close"]].astype(float).dropna()
    now = pd.Timestamp.now(tz="America/New_York")
    if now < now.replace(hour=16, minute=30, second=0, microsecond=0):
        d = d[d.index.normalize() < pd.Timestamp(now.date())]
    return d


# ══════════════════════════════════════════════════════════════
# 웹 앱용 — 고점저점형 상세 백테스트 · 오늘 주문 계산
# ══════════════════════════════════════════════════════════════
DEFAULTS = dict(lo_n=3, hi_n=3, split=5, min_sell=0.5, buy_ibs=0.15, sell_ibs=0.80, renew=10,
                fee=0.00023, sec=0.0000278,
                tier_k=0, tier_w1=0.2, tier_g=1.0, depth=0.0, cap=1.0, vsplit=1.0)
# 확장 손잡이 (모두 기본값이면 원래 규칙과 같다)
#   tier_k  : 최대 회차 (0 = 회차 없이 투자금 ÷ 분할수). 회차 n 의 매수금 = 투자금 × tier_w1 × tier_g^(n−1).
#             매도가 체결되면 다음 거래일부터 1차로 되돌아간다.
#   depth   : IBS 깊이 가중 d — 매수 IBS 구간을 4칸으로 나눠 깊이 내려갈수록 매수금 × (1−0.75d · 1−0.25d · 1+0.25d · 1+0.75d)
#             → 실제 주문은 같은 날 LOC 매수 최대 4줄 (기본 1줄 + 더 낮은 가격 3줄).
#   cap     : 총 매수 원가 한도 (투자금 대비, 장 시작 시점 원가 기준)
#   vsplit  : 변동성 레짐(V1) 위험 달에는 매수금 ÷ vsplit  (판정: 월말 SOXX 변동성 — dss_engine 과 같은 식)
EXT_KEYS = ("tier_k", "tier_w1", "tier_g", "depth", "cap", "vsplit")
DEPTH_STEPS = 4
# 원본 성과표 값 (저점 2 · 고점 5) — 원본 대조는 이 값 + 수수료 0 으로
SHEET_PARAMS = dict(lo_n=2, hi_n=5, split=5, min_sell=0.5, buy_ibs=0.15, sell_ibs=0.80, renew=10,
                    fee=0.0, sec=0.0)
PRESETS = {
    "🎯 기준선 (3·3·5분할)": dict(lo_n=3, hi_n=3, split=5, min_sell=0.5, buy_ibs=0.15, sell_ibs=0.80, renew=10),
    "🔥 4분할 (수익 ↑ · 낙폭 ↑)": dict(lo_n=3, hi_n=3, split=4, min_sell=0.5, buy_ibs=0.15, sell_ibs=0.80, renew=10),
    "🛡️ 8분할 (수익 ↓ · 낙폭 ↓)": dict(lo_n=3, hi_n=3, split=8, min_sell=0.5, buy_ibs=0.15, sell_ibs=0.80, renew=10),
    "📜 원본값 (저점 2 · 고점 5)": dict(lo_n=2, hi_n=5, split=5, min_sell=0.5, buy_ibs=0.15, sell_ibs=0.80, renew=10),
    "🧱 버팀형 (SOXL · 7회차)": dict(lo_n=3, hi_n=2, split=5, min_sell=0.30, buy_ibs=0.30, sell_ibs=0.80, renew=5,
                                tier_k=7, tier_w1=0.11, tier_g=1.4, depth=0.6, cap=0.9, vsplit=2.0),
    "⛰️ 꼭대기형 (SOXL · 6회차)": dict(lo_n=3, hi_n=2, split=5, min_sell=0.55, buy_ibs=0.30, sell_ibs=0.90, renew=10,
                                 tier_k=6, tier_w1=0.12, tier_g=1.4, depth=0.6, cap=1.0, vsplit=2.0),
}


def _ext(params: dict) -> dict:
    d = {k: DEFAULTS[k] for k in EXT_KEYS}
    d.update({k: v for k, v in (params or {}).items() if k in EXT_KEYS and v is not None})
    return dict(tier_k=int(d["tier_k"]), tier_w1=float(d["tier_w1"]), tier_g=float(d["tier_g"]),
                depth=float(d["depth"]), cap=float(d["cap"]), vsplit=float(d["vsplit"]))


def is_ext(params: dict) -> bool:
    x = _ext(params)
    return bool(x["tier_k"] or x["depth"] or x["cap"] < 1.0 or x["vsplit"] != 1.0)


def regime_months(need_period=None) -> dict:
    """{월 Period: '위험'|'안정'|'승부'} — DSS 변동성 레짐(V1)과 같은 판정 (SOXX)."""
    import types
    import dss_engine as DE
    return DE._regime_months_for(types.SimpleNamespace(vol_risk_pct=0.70), None, need_period)


def next_trading_day(last_date):
    import dss_engine as DE
    return DE.next_us_trading_days(pd.Timestamp(last_date), 1)[0]      # 기준일 다음 날부터 센다


def base_budget(x: dict, split: int, cyc: float, tier: int, risk: bool) -> float:
    """그날의 기준 매수금 (깊이 가중·한도 적용 전). tier = 지금까지 이어 산 횟수 (0 이면 1차)."""
    if x["tier_k"]:
        amt = cyc * x["tier_w1"] * x["tier_g"] ** tier if tier < x["tier_k"] else 0.0
    else:
        amt = cyc / split
    if risk and x["vsplit"] > 0:
        amt /= x["vsplit"]
    return amt


def depth_factor(depth: float, j: int) -> float:
    """깊이 칸 j (0 = 매수가 바로 아래 … 3 = 저가 근처) 의 매수금 배수."""
    return 1.0 + depth * (-0.75 + 0.5 * j) if depth else 1.0


def depth_prices(low: float, rng: float, buy_ibs: float) -> list:
    """깊이 칸 경계 가격 (칸 1·2·3 의 상단) — 매수 IBS 가격의 75% · 50% · 25% 지점."""
    return [low + buy_ibs * rng * (1 - j / DEPTH_STEPS) for j in range(1, DEPTH_STEPS)]


def ladder_qty(base: float, depth: float, bpx: float, fee: float, remain: float, room: float) -> list:
    """깊이 칸별 누적 매수 수량 [칸0, 칸1, 칸2, 칸3]."""
    out = []
    for j in range(DEPTH_STEPS if depth else 1):
        amt = min(base * depth_factor(depth, j), remain, room)
        out.append(int(amt / (bpx * (1 + fee))) if bpx > 0 and amt > 0 else 0)
    return out


def _hlp(params: dict) -> HLParams:
    d = dict(DEFAULTS)
    d.update({k: v for k, v in (params or {}).items() if k in DEFAULTS and v is not None})
    return HLParams(lo_n=int(d["lo_n"]), hi_n=int(d["hi_n"]), split=int(d["split"]), min_sell=float(d["min_sell"]),
                    buy_ibs=float(d["buy_ibs"]), sell_ibs=float(d["sell_ibs"]), renew=int(d["renew"]),
                    fee=float(d["fee"]), sec=float(d["sec"]))


def sell_ratio(cash, cyc, min_sell):
    """매도 비율 = 최소매도율 + 진행률 × (1 − 최소매도율) · 진행률 = 1 − 잔여 예수금 ÷ 사이클 투자금."""
    remain = max(min(cash, cyc), 0.0)
    prog = min(max(1 - remain / cyc, 0.0), 1.0) if cyc > 0 else 1.0
    return min_sell + prog * (1 - min_sell), prog


def run_backtest(df: pd.DataFrame, params: dict, capital: float = 10000.0, start=None, end=None, adj=None,
                 regime: dict = None) -> dict:
    """고점저점형 상세 백테스트. df: 무조정 OHLC (High·Low·Close, DatetimeIndex).

    반환 dict: log(일별) · trades(체결) · state(마지막 종가 이후 상태 — 다음 거래일 주문 계산용).
    adj: 자본 조정 [(날짜, 금액), ...] — 그 날짜(휴장일이면 다음 거래일) 주문 전에 예수금·사이클 투자금에 더한다.
    run_hl() 과 같은 규칙 (조정이 없으면 총자산 일치). 확장 손잡이(EXT_KEYS)가 켜져 있으면 회차·깊이·한도·위험 달 규칙 적용.
    regime: 월 Period → 레짐. vsplit 을 쓰는데 None 이면 SOXX 로 직접 판정한다."""
    p = _hlp(params)
    x = _ext(params)
    use_reg = x["vsplit"] != 1.0
    d = df if end is None else df[df.index <= pd.Timestamp(end)]
    H, L, C = d["High"].to_numpy(float), d["Low"].to_numpy(float), d["Close"].to_numpy(float)
    idx = d.index
    s0 = int(idx.searchsorted(pd.Timestamp(start))) if start is not None else 0
    s0 = max(s0, 0)
    bpx_a, spx_a = hl_prices(H, L, C, p)
    ibs = ibs_of(H, L, C)
    cash, sh, cost, cyc, pend = float(capital), 0, 0.0, float(capital), 0.0
    rows, trades = [], []
    tier = 0
    if use_reg and regime is None and len(idx):
        regime = regime_months(idx[-1].to_period("M"))
    risk_a = (np.array([regime.get(pp) == "위험" for pp in idx.to_period("M")]) if use_reg and regime
              else np.zeros(len(idx), bool))
    flows = sorted((pd.Timestamp(d), float(a)) for d, a in (adj or []) if float(a) != 0.0)
    fi, cum_real = 0, 0.0
    for i in range(s0, len(C)):
        if (i - s0) % p.renew == 0 and i > s0:
            cyc += pend
            pend = 0.0
        flow = 0.0
        while fi < len(flows) and flows[fi][0] <= idx[i]:
            flow += flows[fi][1]
            fi += 1
        if flow:
            cash += flow
            cyc = max(cyc + flow, 0.0)
        c, bpx, spx = C[i], bpx_a[i], spx_a[i]
        ratio, prog = sell_ratio(cash, cyc, p.min_sell)
        remain = max(min(cash, cyc), 0.0)
        room = cyc * x["cap"] - cost if x["cap"] < 1.0 else np.inf      # 장 시작 시점 원가 기준
        base = base_budget(x, p.split, cyc, tier, bool(risk_a[i]))
        bq = sq = 0
        pnl = 0.0
        if sh > 0 and c >= spx:
            sq = min(sh, max(int(sh * ratio + 1e-9), 1))
            got = sq * c * (1 - p.fee - p.sec)
            part = cost * sq / sh
            pnl = got - part
            avg = cost / sh
            pend += pnl
            cum_real += pnl
            cash += got
            cost -= part
            sh -= sq
            trades.append((idx[i], "매도", sq, c, got, pnl, ratio * 100, avg))
        if c <= bpx and remain > 0 and room > 0 and base > 0:
            j = sum(c <= t for t in depth_prices(L[i], H[i] - L[i], p.buy_ibs)) if x["depth"] else 0
            amt = min(base * depth_factor(x["depth"], j), remain, room)
            bq = int(amt / (bpx * (1 + p.fee))) if bpx > 0 else 0
            if bq >= 1:
                pay = bq * c * (1 + p.fee)
                cash -= pay
                cost += pay
                sh += bq
                trades.append((idx[i], "매수", bq, c, pay, 0.0, np.nan, np.nan))
            else:
                bq = 0
        if x["tier_k"]:                                   # 매도가 나오면 다음 거래일부터 1차
            tier = 0 if (sq or sh == 0) else tier + (1 if bq else 0)
        rows.append((idx[i], H[i], L[i], c, ibs[i], bpx, spx, bq, sq, sh, (cost / sh if sh else np.nan),
                     cash, sh * c, cash + sh * c, cyc, prog * 100, pnl, cum_real, flow))
    log = pd.DataFrame(rows, columns=["날짜", "고가", "저가", "종가", "IBS", "매수주문가", "매도주문가", "매수수량", "매도수량",
                                      "보유수량", "평단", "예수금", "평가금", "총자산", "투자금", "진행률", "실현손익", "누적실현", "입출금"])
    tr = pd.DataFrame(trades, columns=["날짜", "구분", "수량", "가격", "금액", "실현손익", "매도비율", "평단"])
    n_done = len(C) - s0
    renew_next = n_done % p.renew == 0 and n_done > 0        # 다음 거래일이 갱신일인가
    pending_flow = sum(a for _, a in flows[fi:])              # 아직 반영 안 된(미래 날짜) 조정
    risk_next = False
    if use_reg and regime and len(idx):
        try:
            risk_next = regime.get(next_trading_day(idx[-1]).to_period("M")) == "위험"
        except Exception:
            risk_next = bool(risk_a[-1])
    state = dict(cash=cash, shares=int(sh), cost=cost, cyc=cyc + (pend if renew_next else 0.0), cum_realized=cum_real,
                 tier=int(tier), risk=bool(risk_next),
                 pending_flow=pending_flow,
                 pend=0.0 if renew_next else pend, days=n_done,
                 last_date=idx[-1] if len(idx) else None,
                 lo_point=float(C[-p.lo_n:].min()) if len(C) >= p.lo_n else np.nan,
                 hi_point=float(C[-p.hi_n:].max()) if len(C) >= p.hi_n else np.nan,
                 last_close=float(C[-1]) if len(C) else np.nan)
    return dict(log=log, trades=tr, state=state)


def plan_today(state: dict, params: dict, high: float = None, low: float = None,
               shares: int = None, cash: float = None) -> dict:
    """다음 거래일 주문 계획. high·low(마감 직전 당일 고가·저가)를 주면 최종 주문가까지 계산.

    shares·cash 를 주면 모델 대신 실제 보유 수량·예수금으로 계산한다."""
    p = _hlp(params)
    sh = int(state["shares"] if shares is None else shares)
    ca = float(state["cash"] if cash is None else cash)
    cyc = float(state["cyc"])
    ratio, prog = sell_ratio(ca, cyc, p.min_sell)
    remain = max(min(ca, cyc), 0.0)
    x = _ext(params)
    tier, risk = int(state.get("tier", 0) or 0), bool(state.get("risk", False))
    cost0 = float(state.get("cost", 0.0) or 0.0)
    if shares is not None and state.get("shares"):          # 실제 보유 수량으로 볼 때는 원가도 비례로
        cost0 = cost0 * sh / state["shares"]
    room = cyc * x["cap"] - cost0 if x["cap"] < 1.0 else np.inf
    base = base_budget(x, p.split, cyc, tier, risk)
    budget = max(min(base * depth_factor(x["depth"], 0), remain, room), 0.0)     # 기본(첫 줄) 매수금
    out = dict(tier=(tier + 1 if x["tier_k"] else None), tier_k=x["tier_k"], risk=risk, base=base, ladder=None,lo_point=state["lo_point"], hi_point=state["hi_point"], budget=budget, sell_ratio=ratio, progress=prog,
               sell_qty=(min(sh, max(int(sh * ratio + 1e-9), 1)) if sh > 0 else 0), shares=sh, cash=ca, cyc=cyc,
               buy_ibs_px=None, sell_ibs_px=None, buy_px=None, sell_px=None, buy_qty=None,
               high=high, low=low)
    if high is not None and low is not None and high >= low > 0:
        rng = high - low
        out["buy_ibs_px"] = low + p.buy_ibs * rng
        out["sell_ibs_px"] = low + p.sell_ibs * rng
        out["buy_px"] = max(out["buy_ibs_px"], state["lo_point"])
        out["sell_px"] = min(out["sell_ibs_px"], state["hi_point"])
        out["buy_qty"] = int(budget / (out["buy_px"] * (1 + p.fee))) if budget > 0 else 0
        if x["depth"] and budget > 0:
            cum = ladder_qty(base, x["depth"], out["buy_px"], p.fee, remain, room)
            px = [out["buy_px"]] + depth_prices(low, rng, p.buy_ibs)
            lad, prev = [], 0
            for pj, qj in zip(px, cum):
                if qj - prev > 0 and pj <= out["buy_px"] + 1e-9:
                    lad.append((pj, qj - prev))
                    prev = qj
            out["ladder"] = lad
    return out


def compute_stats(log: pd.DataFrame, capital: float) -> dict:
    eq = log["총자산"].to_numpy(float)
    idx = pd.DatetimeIndex(log["날짜"])
    cagr, mdd, cal = metrics(eq, idx, capital)
    return dict(CAGR=cagr * 100, MDD=mdd * 100, Calmar=cal, 최종자산=eq[-1], 수익률=(eq[-1] / capital - 1) * 100)


def yearly_returns(log: pd.DataFrame, capital: float) -> pd.DataFrame:
    """연도별 수익률(전년 말 대비) · 연중 최대 낙폭."""
    s = pd.Series(log["총자산"].to_numpy(float), index=pd.DatetimeIndex(log["날짜"]))
    ye = s.groupby(s.index.year).last()
    r = ye.pct_change() * 100
    r.iloc[0] = (ye.iloc[0] / capital - 1) * 100
    dd = (s / np.maximum(s.cummax(), capital) - 1).groupby(s.index.year).min() * 100
    px = pd.Series(log["종가"].to_numpy(float), index=s.index)
    pe = px.groupby(px.index.year).last()
    br = pe.pct_change() * 100
    br.iloc[0] = (pe.iloc[0] / px.iloc[0] - 1) * 100
    return pd.DataFrame({"연도": ye.index, "수익률(%)": r.values, "연중 낙폭(%)": dd.values, "보유 수익률(%)": br.values})


# ══════════════════════════════════════════════
# 계좌 단위 계산 · 텔레그램 문구 (웹 · 12시 자동 발송 공용)
# ══════════════════════════════════════════════
def px_floor(v) -> float:
    """매수 주문가: 센트 내림 (야후 가격의 부동소수 꼬리는 먼저 정리)."""
    return float(np.floor(round(float(v), 4) * 100 + 1e-6) / 100)


def px_ceil(v) -> float:
    """매도 주문가: 센트 올림."""
    return float(np.ceil(round(float(v), 4) * 100 - 1e-6) / 100)


def account_model(df: pd.DataFrame, acct: dict) -> dict:
    """계좌 설정(os_start · os_capital · capital_adj_history · params) → 모델 결과.

    반환: log · trades · state(다음 거래일 주문 전 상태) · P(엔진 파라미터) · fresh(아직 매매 내역 없음).
    아직 반영 안 된(주문일 이후 날짜) 자본 조정은 다음 주문 전 상태에 미리 더한다."""
    P = {k: (acct.get("params") or {}).get(k, v) for k, v in DEFAULTS.items()}
    cap = float(acct.get("os_capital", 10000.0) or 10000.0)
    adj = []
    for it in acct.get("capital_adj_history") or []:
        try:
            adj.append((str(pd.Timestamp(it.get("날짜")).date()), float(it.get("조정금액", 0))))
        except Exception:
            continue
    r = run_backtest(df, P, cap, start=str(acct.get("os_start")), adj=adj)
    state, fresh = r["state"], False
    if not len(r["log"]):                                   # 시작일이 아직 오지 않음
        fresh = True
        state = dict(cash=cap + sum(a for _, a in adj), shares=0, cost=0.0, cyc=cap, cum_realized=0.0,
                     pending_flow=0.0, pend=0.0, days=0, last_date=df.index[-1], tier=0, risk=False,
                     lo_point=float(df["Close"].iloc[-int(P["lo_n"]):].min()),
                     hi_point=float(df["Close"].iloc[-int(P["hi_n"]):].max()),
                     last_close=float(df["Close"].iloc[-1]))
        if _ext(P)["vsplit"] != 1.0:
            try:
                nd = next_trading_day(df.index[-1])
                state["risk"] = regime_months(nd.to_period("M")).get(nd.to_period("M")) == "위험"
            except Exception:
                pass
    elif state.get("pending_flow"):
        state = dict(state, cash=state["cash"] + state["pending_flow"],
                     cyc=max(state["cyc"] + state["pending_flow"], 0.0))
    return dict(log=r["log"], trades=r["trades"], state=state, P=P, fresh=fresh, capital=cap)


def build_order_text(name: str, ticker: str, order_day, pre: dict, P: dict, pl: dict = None,
                     state: dict = None, prev_ibs: float = None) -> str:
    """텔레그램(HTML) 문구. pl 이 없으면 장 시작 전 기준값, 있으면 마감 직전 최종 주문까지."""
    L = [f"🕯️ <b>IBS 매매 — {name} ({ticker})</b>", f"주문일 {order_day}"]
    if state is not None:
        tail = f" · IBS {prev_ibs:.2f}" if prev_ibs is not None else ""
        L.append(f"전일 종가 ${state['last_close']:,.2f}{tail}")
    L += ["", "<b>📌 오늘의 기준값</b>",
          f"저점 POINT <b>${pre['lo_point']:,.2f}</b> · 고점 POINT <b>${pre['hi_point']:,.2f}</b>",
          f"회당 매수 예산 ${pre['budget']:,.0f}"
          + (f" ({pre['tier']}차/{pre['tier_k']})" if pre.get("tier") else "")
          + (" · ⚠️ 변동성 위험 달 (매수 축소)" if pre.get("risk") else ""),
          f"매도 수량 {pre['sell_qty']:,}주 (보유의 {pre['sell_ratio'] * 100:.0f}% · 진행률 {pre['progress'] * 100:.0f}%)",
          "", "<b>📐 마감 10~15분 전 계산</b>",
          f"매수가 = MAX(저가 + {P['buy_ibs'] * 100:g}% × (고가−저가), {pre['lo_point']:,.2f})",
          f"매도가 = MIN(저가 + {P['sell_ibs'] * 100:g}% × (고가−저가), {pre['hi_point']:,.2f})"]
    if pl and pl.get("buy_px"):
        L += ["", f"<b>🕓 마감 직전 주문</b> (고가 ${pl['high']:,.2f} · 저가 ${pl['low']:,.2f})"]
        if pl.get("buy_qty"):
            L.append(f"🔴 매수 LOC ${px_floor(pl['buy_px']):,.2f} × {pl['buy_qty']:,}주")
            for px, q in (pl.get("ladder") or [])[1:]:
                L.append(f"🔴 매수 LOC ${px_floor(px):,.2f} × {q:,}주 (깊이 추가)")
        if pl.get("sell_qty"):
            L.append(f"🔵 매도 LOC ${px_ceil(pl['sell_px']):,.2f} × {pl['sell_qty']:,}주")
        if not pl.get("buy_qty") and not pl.get("sell_qty"):
            L.append("주문 없음")
    else:
        L += ["", "<b>🌅 미리 걸어 둘 기본 주문</b> (마감 직전에 위 식으로 정정)"]
        n = 0
        if pre["budget"] > 0:
            q = int(pre["budget"] / (pre["lo_point"] * (1 + P["fee"])))
            L.append(f"🔴 매수 LOC ${px_floor(pre['lo_point']):,.2f} × {q:,}주")
            n += 1
        if pre["sell_qty"] > 0:
            L.append(f"🔵 매도 LOC ${px_ceil(pre['hi_point']):,.2f} × {pre['sell_qty']:,}주")
            n += 1
        if not n:
            L.append("주문 없음 (보유 없음 · 예수금 없음)")
    L += ["", "<b>💼 계좌 (모델)</b>"]
    if state is not None and pre["shares"] > 0 and state.get("cost"):
        avg = state["cost"] / state["shares"] if state["shares"] else 0.0
        L.append(f"보유 {pre['shares']:,}주" + (f" · 평단 ${avg:,.2f}" if avg else ""))
    else:
        L.append(f"보유 {pre['shares']:,}주")
    L.append(f"예수금 ${pre['cash']:,.0f}"
             + (f" · 총자산 ${pre['cash'] + pre['shares'] * state['last_close']:,.0f}" if state is not None else ""))
    return "\n".join(L)


ORDER_MARK = "IBS 주문 기준값"


def write_order_sheet(gc, gs_url: str, ws_name: str, acct_name: str, ticker: str = "", order_day="",
                      pre: dict = None, P: dict = None, pl: dict = None, source: str = "웹", error: str = "") -> int:
    """주문 탭 A1 부터 기준값(+ 주문)을 기록 (6~21행 기준값 · 23행 머리글 · 24행~ 주문). gc = gspread client. 반환 = 주문 줄 수.

    - 탭이 없으면 새로 만들고, 이미 있는데 A1 이 표식(ORDER_MARK)이 아니면 쓰지 않는다 (다른 탭 덮어쓰기 방지).
    - error 가 있으면 상태를 ERROR 로 적고 기준값·주문을 비운다 — 자동화가 어제 값을 오늘 값으로 쓰지 않게.
    - pl(고가·저가 반영 계획)이 없으면 저점·고점 POINT 가격의 기본 주문을 적는다."""
    import gspread
    sh = gc.open_by_url(gs_url)
    try:
        ws = sh.worksheet(ws_name)
        a1 = (ws.acell("A1").value or "").strip()
        if a1 and a1 != ORDER_MARK:
            raise ValueError(f"'{ws_name}' 탭에는 이미 다른 내용이 있습니다 — IBS 전용 탭 이름을 지정하세요.")
    except gspread.WorksheetNotFound:
        ws = sh.add_worksheet(title=ws_name, rows=40, cols=8)
    now = pd.Timestamp.now(tz="Asia/Seoul").strftime("%Y-%m-%d %H:%M:%S")
    head = [[ORDER_MARK, acct_name], ["상태", "ERROR" if error else "OK", error or ""],
            ["업데이트 (KST)", now, source], ["주문일", str(order_day)], ["종목", ticker]]
    n = 0
    if error or pre is None:
        rows = head
    else:
        rows = head + [
            ["저점 POINT", round(pre["lo_point"], 4)], ["고점 POINT", round(pre["hi_point"], 4)],
            ["매수 IBS", P["buy_ibs"]], ["매도 IBS", P["sell_ibs"]],
            ["회당 매수 예산", round(pre["budget"], 2)], ["수수료 (편도)", P["fee"]],
            ["보유 수량", int(pre["shares"])], ["예수금", round(pre["cash"], 2)],
            ["매도 비율", round(pre["sell_ratio"], 4)], ["매도 수량", int(pre["sell_qty"])],
            ["오늘 매수 회차", (pre.get("tier") or ""), (f"최대 {pre['tier_k']}" if pre.get("tier") else "")],
            ["변동성 위험 달", "Y" if pre.get("risk") else "N"],
            ["기준 매수금 (깊이 전)", round(pre.get("base", pre["budget"]), 2)],
            ["깊이 가중", (P.get("depth", 0) or 0), "칸 경계 = 저가 + 매수IBS × (고가−저가) × 75% · 50% · 25%"],
            ["매수가 식", "MAX(저가 + 매수IBS × (고가 − 저가), 저점 POINT)"],
            ["매도가 식", "MIN(저가 + 매도IBS × (고가 − 저가), 고점 POINT)"],
            [""],
            ["구분", "주문", "주문가", "수량", "당일 고가", "당일 저가", "비고"]]
        if pl and pl.get("buy_px"):
            if pl.get("buy_qty"):
                rows.append(["매수", "LOC", px_floor(pl["buy_px"]), int(pl["buy_qty"]), pl["high"], pl["low"], "마감 직전 계산"])
                n += 1
                for px, q in (pl.get("ladder") or [])[1:]:
                    rows.append(["매수", "LOC", px_floor(px), int(q), pl["high"], pl["low"], "깊이 추가"])
                    n += 1
            if pl.get("sell_qty"):
                rows.append(["매도", "LOC", px_ceil(pl["sell_px"]), int(pl["sell_qty"]), pl["high"], pl["low"], "마감 직전 계산"])
                n += 1
        else:
            if pre["budget"] > 0:
                rows.append(["매수", "LOC", px_floor(pre["lo_point"]),
                             int(pre["budget"] / (pre["lo_point"] * (1 + P["fee"]))), "", "", "기본 주문 (고가·저가 미입력)"])
                n += 1
            if pre["sell_qty"] > 0:
                rows.append(["매도", "LOC", px_ceil(pre["hi_point"]), int(pre["sell_qty"]), "", "", "기본 주문 (고가·저가 미입력)"])
                n += 1
    ws.batch_clear(["A1:G40"])
    ws.update(range_name="A1", values=rows, value_input_option="RAW")
    return n
