"""
IBS 매매법 사전 검토 (2026-12-21)

IBS = (종가 − 저가) ÷ (고가 − 저가)   0 = 저가에서 마감, 1 = 고가에서 마감
규칙: IBS < lo 인 날 매수(전액) → IBS > hi 인 날 매도(전액). 그 사이는 보유.

체결 방식 3가지 — 신호는 '그날 종가'가 나와야 알 수 있다는 점이 핵심:
  same  : 신호가 난 그날 종가에 체결 (장 마감 직전 주문이 필요 — 이론값)
  open  : 다음 거래일 시가에 체결 (장 시작 전 주문 가능)
  close : 다음 거래일 종가에 체결 (장 시작 전 주문 가능)

가격: 야후 무조정 OHLC · 수수료 편도 0.023% + SEC 0.00278%(매도) · 체결 오차 없음
출력: ibs_grid.csv (전 조합) · ibs_yearly.csv (대표 조합 연도별)
"""
import os, sys, warnings
warnings.filterwarnings("ignore")
HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
R = os.path.join(HERE, "reports")
import numpy as np
import pandas as pd

FEE, SEC = 0.00023, 0.0000278
LOS = (0.10, 0.15, 0.20, 0.25, 0.30, 0.40)
HIS = (0.50, 0.60, 0.70, 0.80, 0.90)
EXECS = ("same", "open", "close")
STARTS = {"SOXL": "2011-01-03", "TQQQ": "2011-01-03", "QQQ": "2000-01-03", "SPY": "2000-01-03"}
SPLIT = {"SOXL": "2019-01-01", "TQQQ": "2019-01-01", "QQQ": "2013-01-01", "SPY": "2013-01-01"}


def load(ticker):
    import yfinance as yf
    d = yf.download(ticker, start="1993-01-01", progress=False, auto_adjust=False)
    if isinstance(d.columns, pd.MultiIndex):
        d.columns = d.columns.get_level_values(0)
    d.index = pd.to_datetime(d.index).tz_localize(None)
    d = d[["Open", "High", "Low", "Close"]].astype(float).dropna()
    now = pd.Timestamp.now(tz="America/New_York")
    if now < now.replace(hour=16, minute=30, second=0, microsecond=0):
        d = d[d.index.normalize() < pd.Timestamp(now.date())]
    rng = (d["High"] - d["Low"])
    d["IBS"] = np.where(rng > 0, (d["Close"] - d["Low"]) / rng.replace(0, np.nan), 0.5)
    return d


def sim(d, lo, hi, ex, i0, ma=None):
    """반환: 자산 배열(종가 시점, i0 부터) · 거래 수익률 목록 · 보유일 수"""
    o, c, ibs = d["Open"].values, d["Close"].values, d["IBS"].values
    n = len(d)
    eq = np.ones(n - i0)
    cash, sh, cost = 1.0, 0.0, 0.0
    trades, held = [], 0
    want = 0                                    # 전일 종가에서 정한 오늘의 행동: +1 매수 · −1 매도
    for i in range(i0, n):
        if ex == "open" and want:
            if want > 0 and sh == 0:
                sh, cost, cash = cash / (o[i] * (1 + FEE)), cash, 0.0
            elif want < 0 and sh > 0:
                cash = sh * o[i] * (1 - FEE - SEC); trades.append(cash / cost - 1); sh = 0.0
            want = 0
        if ex == "close" and want:
            if want > 0 and sh == 0:
                sh, cost, cash = cash / (c[i] * (1 + FEE)), cash, 0.0
            elif want < 0 and sh > 0:
                cash = sh * c[i] * (1 - FEE - SEC); trades.append(cash / cost - 1); sh = 0.0
            want = 0
        sig = 0
        ok = True if ma is None else (c[i] > ma[i])
        if sh == 0 and ibs[i] < lo and ok:
            sig = 1
        elif sh > 0 and ibs[i] > hi:
            sig = -1
        if ex == "same":
            if sig > 0:
                sh, cost, cash = cash / (c[i] * (1 + FEE)), cash, 0.0
            elif sig < 0:
                cash = sh * c[i] * (1 - FEE - SEC); trades.append(cash / cost - 1); sh = 0.0
        else:
            # 다음 날 체결: 오늘 체결로 상태가 바뀐 뒤의 신호를 다시 본다
            if sh == 0 and ibs[i] < lo and ok:
                want = 1
            elif sh > 0 and ibs[i] > hi:
                want = -1
        if sh > 0:
            held += 1
        eq[i - i0] = cash + sh * c[i]
    return eq, trades, held


def met(eq, idx, s=None, e=None):
    x = pd.Series(eq, index=idx)
    if s is not None:
        base = x[x.index < s]
        x = x[x.index >= s] / (base.iloc[-1] if len(base) else 1.0)
    if e is not None:
        x = x[x.index < e]
    if len(x) < 50:
        return np.nan, np.nan, np.nan
    cagr = x.iloc[-1] ** (252 / len(x)) - 1
    mdd = (x / np.maximum(x.cummax(), 1.0) - 1).min()
    return cagr * 100, mdd * 100, (cagr / abs(mdd) if mdd else np.nan)


def main():
    rows, eqs = [], {}
    for tk, st in STARTS.items():
        d = load(tk)
        i0 = int(d.index.searchsorted(pd.Timestamp(st)))
        idx = d.index[i0:]
        ma200 = d["Close"].rolling(200).mean().values
        bh = d["Close"].values[i0:] / d["Close"].values[i0 - 1]
        b = met(bh, idx)
        print(f"\n━━ {tk}  {idx[0].date()} ~ {idx[-1].date()} · {len(idx)}거래일 · 보유(B&H) CAGR {b[0]:.1f}% / MDD {b[1]:.1f}% / Calmar {b[2]:.2f}")
        ibs = d["IBS"].iloc[i0:]
        nxt_c = d["Close"].pct_change().shift(-1).iloc[i0:] * 100
        nxt_o = (d["Open"].shift(-1) / d["Close"] - 1).iloc[i0:] * 100
        bk = pd.cut(ibs, [-0.01, 0.1, 0.2, 0.4, 0.6, 0.8, 0.9, 1.01], labels=["~0.1", "0.1~0.2", "0.2~0.4", "0.4~0.6", "0.6~0.8", "0.8~0.9", "0.9~"])
        t = pd.DataFrame({"일수": ibs.groupby(bk, observed=False).size(), "다음날(종가→종가)": nxt_c.groupby(bk, observed=False).mean(),
                          "밤사이(종가→시가)": nxt_o.groupby(bk, observed=False).mean(),
                          "다음날 승률": nxt_c.groupby(bk, observed=False).apply(lambda v: (v > 0).mean() * 100)})
        print("  IBS 구간별 다음 날 평균 수익률(%)")
        print(t.round(2).T.to_string())
        rows.append(dict(종목=tk, 체결="보유", lo=np.nan, hi=np.nan, 추세=0, CAGR=b[0], MDD=b[1], Calmar=b[2],
                         앞Calmar=met(bh, idx, None, SPLIT[tk])[2], 뒤Calmar=met(bh, idx, SPLIT[tk])[2]))
        for ex in EXECS:
            for tf in (0, 1):
                for lo in LOS:
                    for hi in HIS:
                        eq, tr, held = sim(d, lo, hi, ex, i0, ma200 if tf else None)
                        m, a, z = met(eq, idx), met(eq, idx, None, SPLIT[tk]), met(eq, idx, SPLIT[tk])
                        r = np.array(tr) * 100
                        rows.append(dict(종목=tk, 체결=ex, lo=lo, hi=hi, 추세=tf, CAGR=m[0], MDD=m[1], Calmar=m[2],
                                         앞CAGR=a[0], 앞MDD=a[1], 앞Calmar=a[2], 뒤CAGR=z[0], 뒤MDD=z[1], 뒤Calmar=z[2],
                                         거래=len(r), 승률=(r > 0).mean() * 100 if len(r) else np.nan, 평균=r.mean() if len(r) else np.nan,
                                         최악=r.min() if len(r) else np.nan, 보유비율=held / len(idx) * 100))
                        if (lo, hi, tf) == (0.2, 0.8, 0):
                            eqs[f"{tk} {ex}"] = pd.Series(eq, index=idx)
        eqs[f"{tk} 보유"] = pd.Series(bh, index=idx)
    g = pd.DataFrame(rows)
    g.to_csv(os.path.join(R, "ibs_grid.csv"), index=False, encoding="utf-8-sig")
    f2 = lambda v: f"{v:.2f}"
    cols = ["체결", "lo", "hi", "CAGR", "MDD", "Calmar", "앞Calmar", "뒤Calmar", "거래", "승률", "평균", "최악", "보유비율"]
    for tk in STARTS:
        x = g[(g["종목"] == tk) & (g["추세"] == 0)]
        print(f"\n━━ {tk} — 기준 조합 (lo 0.2 / hi 0.8) 체결 방식별 · 추세 필터 없음")
        print(x[(x["lo"] == 0.2) & (x["hi"] == 0.8) | (x["체결"] == "보유")][cols].to_string(index=False, float_format=f2))
        for ex in EXECS:
            y = g[(g["종목"] == tk) & (g["체결"] == ex)]
            for tf in (0, 1):
                z = y[y["추세"] == tf]
                bh = g[(g["종목"] == tk) & (g["체결"] == "보유")].iloc[0]
                print(f"   {ex:5s} 추세필터 {'O' if tf else 'X'}: Calmar 중앙값 {z['Calmar'].median():.2f} (최소 {z['Calmar'].min():.2f} ~ 최대 {z['Calmar'].max():.2f}) · "
                      f"CAGR 중앙값 {z['CAGR'].median():.1f}% · MDD 중앙값 {z['MDD'].median():.1f}% · "
                      f"보유보다 Calmar 높은 조합 {int((z['Calmar'] > bh['Calmar']).sum())}/{len(z)} · 앞·뒤 모두 높은 조합 "
                      f"{int(((z['앞Calmar'] > bh['앞Calmar']) & (z['뒤Calmar'] > bh['뒤Calmar'])).sum())}/{len(z)}")
        for ex in EXECS:
            y = g[(g["종목"] == tk) & (g["체결"] == ex) & (g["추세"] == 0)]
            print(f"   {ex} Calmar 표 (행 lo · 열 hi)")
            print(y.pivot(index="lo", columns="hi", values="Calmar").round(2).to_string())
    ys = {}
    for k, s in eqs.items():
        ye = s.groupby(s.index.year).last()
        yr = ye.pct_change() * 100
        yr.iloc[0] = (ye.iloc[0] - 1) * 100
        ys[k] = yr
    y = pd.DataFrame(ys).round(1)
    y.to_csv(os.path.join(R, "ibs_yearly.csv"), encoding="utf-8-sig")
    print("\n━━ 연도별 수익률 (%) — lo 0.2 / hi 0.8")
    print(y[[c for c in y.columns if c.startswith(("SOXL", "TQQQ"))]].loc[2011:].T.to_string())


if __name__ == "__main__":
    main()
