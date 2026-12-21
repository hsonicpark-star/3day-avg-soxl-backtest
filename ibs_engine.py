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
