"""
종사시팔 (종가에 사서 다음 날 시가에 팔기) — SOXL (2026-11-29)

규칙: 당일 종가가 전일 종가보다 T% 이상 내리면 종가(LOC)에 매수 → 다음 거래일 시가(MOO)에 전량 매도.
  사다리형 : T · 2T · 3T 하락마다 예수금의 1/3씩 (T=10 이면 −10% / −20% / −30%)
  한번에형 : T 하락이면 예수금 전부
가격: 야후 무조정 OHLC (분할만 반영) · 수수료 매수 0.04% · 매도 0.04% + SEC 0.00278% · 체결 오차 없음 가정
출력: jsss_grid.csv (기준별 성과) · jsss_yearly.csv (연도별) · jsss_bucket.csv (전일 등락 구간별 밤사이 수익)
"""
import os, sys, warnings
warnings.filterwarnings("ignore")
HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
R = os.path.join(HERE, "reports")
import numpy as np
import pandas as pd

FEE, SEC = 0.0004, 0.0000278
T0 = "2011-01-03"


def load(ticker="SOXL"):
    import yfinance as yf
    d = yf.download(ticker, start="2010-03-01", progress=False, auto_adjust=False)
    if isinstance(d.columns, pd.MultiIndex):
        d.columns = d.columns.get_level_values(0)
    d.index = pd.to_datetime(d.index).tz_localize(None)
    d = d.dropna(subset=["Open", "Close"])
    now = pd.Timestamp.now(tz="America/New_York")
    if now < now.replace(hour=16, minute=30, second=0, microsecond=0):
        d = d[d.index.normalize() < pd.Timestamp(now.date())]
    return d[["Open", "Close"]].astype(float)


def sim(d, T, ladder=True, i0=1):
    """반환: 자산 Series(종가 시점, 밤사이 손익은 다음 날에 반영) · 거래 목록 [(매수일, 비중, 수익률)]"""
    o, c = d["Open"].values, d["Close"].values
    eq = np.ones(len(d))
    cash, pos_val, pos_frac = 1.0, 0.0, 0.0   # pos_val = 매수에 쓴 돈(수수료 포함), 주식 수 = shares
    shares, buy_i = 0.0, -1
    trades = []
    for i in range(i0, len(d)):
        if shares > 0:                                   # 시가에 전량 매도
            net = shares * o[i] * (1 - FEE - SEC)
            trades.append((d.index[buy_i], pos_frac, net / pos_val - 1))
            cash += net
            shares = 0.0
        drop = 1 - c[i] / c[i - 1]
        if drop >= T:
            frac = min(3, int(drop / T + 1e-12)) / 3 if ladder else 1.0
            pos_val = cash * frac
            shares = pos_val / (c[i] * (1 + FEE))
            cash -= pos_val
            pos_frac, buy_i = frac, i
        eq[i] = cash + shares * c[i]
    return pd.Series(eq, index=d.index), trades


def stats(eq, trades, s=T0):
    e = eq[eq.index >= s]
    e = e / eq[eq.index < s].iloc[-1]
    n = len(e)
    cagr = (e.iloc[-1] ** (252 / n) - 1) * 100
    mdd = (e / e.cummax().clip(lower=1) - 1).min() * 100
    tr = [t for t in trades if t[0] >= pd.Timestamp(s)]
    r = np.array([t[2] for t in tr]) * 100
    return dict(CAGR=cagr, MDD=mdd, 거래=len(r), 승률=(r > 0).mean() * 100 if len(r) else np.nan,
                평균=r.mean() if len(r) else np.nan, 최악=r.min() if len(r) else np.nan, 최고=r.max() if len(r) else np.nan,
                기말배수=e.iloc[-1])


def yearly(eq):
    ye = eq.groupby(eq.index.year).last()
    return (ye.pct_change() * 100).loc[2011:]


def main():
    d = load()
    print(f"SOXL {d.index[0].date()} ~ {d.index[-1].date()} · {len(d)}거래일")
    c, o = d["Close"], d["Open"]
    day = c.pct_change() * 100                       # 당일 등락 (종가→종가)
    night = (o.shift(-1) / c - 1) * 100              # 그날 종가 → 다음 날 시가
    nxt = (c.shift(-1) / o.shift(-1) - 1) * 100      # 다음 날 시가 → 종가
    df = pd.DataFrame(dict(day=day, night=night, nxt=nxt)).dropna()
    df = df[df.index >= T0]

    # ① 전일 등락 구간별 밤사이 수익
    bins = [-100, -15, -10, -7, -5, -3, 0, 3, 5, 7, 10, 100]
    labs = ["−15% 이하", "−15~−10", "−10~−7", "−7~−5", "−5~−3", "−3~0", "0~+3", "+3~+5", "+5~+7", "+7~+10", "+10% 이상"]
    df["구간"] = pd.cut(df["day"], bins=bins, labels=labs, right=False)
    rows = []
    for per, m in (("2011~2019", df.index.year <= 2019), ("2020~2025", (df.index.year >= 2020) & (df.index.year <= 2025)),
                   ("2026", df.index.year == 2026), ("전체", df.index.year > 0)):
        g = df[m].groupby("구간", observed=False)
        for lab in labs:
            x = g.get_group(lab) if lab in g.groups else df.iloc[:0]
            rows.append(dict(기간=per, 당일등락=lab, 일수=len(x), 밤사이평균=x["night"].mean(), 밤사이승률=(x["night"] > 0).mean() * 100,
                             다음날장중평균=x["nxt"].mean()))
    b = pd.DataFrame(rows)
    b.to_csv(os.path.join(R, "jsss_bucket.csv"), index=False, encoding="utf-8-sig")
    print("\n━━ ① 당일 등락 구간별 '종가 → 다음 날 시가' 평균 수익률(%) / 승률(%) / 일수")
    pv = b.pivot(index="당일등락", columns="기간", values="밤사이평균").loc[labs, ["2011~2019", "2020~2025", "2026", "전체"]]
    pw = b.pivot(index="당일등락", columns="기간", values="밤사이승률").loc[labs, ["2011~2019", "2020~2025", "2026", "전체"]]
    pn = b.pivot(index="당일등락", columns="기간", values="일수").loc[labs, ["2011~2019", "2020~2025", "2026", "전체"]]
    out = pd.DataFrame({k: [f"{a:+.2f} / {w:.0f} / {int(n)}" if n else "—" for a, w, n in zip(pv[k], pw[k], pn[k])] for k in pv.columns}, index=labs)
    print(out.to_string())
    print(f"\n매일 종가에 사서 시가에 팔면 (조건 없음): 평균 {df['night'].mean():+.3f}% · 2026년 {df[df.index.year == 2026]['night'].mean():+.3f}%")

    # ② 기준별 성과
    rows, ys = [], {}
    for ladder in (True, False):
        for T in (3, 5, 7, 10, 12, 15):
            eq, tr = sim(d, T / 100, ladder)
            nm = f"{'사다리' if ladder else '한번에'} {T}%"
            st = stats(eq, tr)
            y26 = stats(eq, tr, "2026-01-02")
            rows.append(dict(이름=nm, **st, **{"2026 수익률": (y26["기말배수"] - 1) * 100, "2026 MDD": y26["MDD"], "2026 거래": y26["거래"], "2026 승률": y26["승률"]}))
            ys[nm] = yearly(eq)
    # 비교: 매일 밤 보유 · SOXL 보유
    eqn = (1 + (o.shift(-1) / c - 1).shift(1).fillna(0) - (2 * FEE + SEC) * 1).cumprod()
    ys["매일 밤 보유"] = yearly(eqn)
    ys["SOXL 보유"] = yearly(c)
    g = pd.DataFrame(rows)
    g.to_csv(os.path.join(R, "jsss_grid.csv"), index=False, encoding="utf-8-sig")
    print("\n━━ ② 기준별 성과 (2011-01-03~, 자산 전체를 이 전략에만 쓴다고 가정)")
    print(g.to_string(index=False, float_format=lambda v: f"{v:.2f}"))
    y = pd.DataFrame(ys).round(1)
    y.to_csv(os.path.join(R, "jsss_yearly.csv"), encoding="utf-8-sig")
    print("\n━━ ③ 연도별 수익률 (%)")
    print(y.T.to_string())

    # ④ 10% 사다리의 2026년 거래 내역 · 하반기
    eq, tr = sim(d, 0.10, True)
    print("\n━━ ④ 사다리 10% — 2026년 거래")
    for dt, fr, r in tr:
        if dt.year == 2026:
            print(f"  {dt.date()}  당일 {day[dt]:+.1f}%  비중 {fr * 100:.0f}%  밤사이 {r * 100:+.2f}%  (다음 날 장중 {nxt[dt]:+.1f}%)")
    print("\n━━ ⑤ 사다리 10% — 연도별 거래 수 · 승률 · 평균")
    t = pd.DataFrame(tr, columns=["d", "f", "r"])
    t["y"] = t["d"].dt.year
    print(t[t["y"] >= 2011].groupby("y")["r"].agg(거래="count", 승률=lambda x: (x > 0).mean() * 100, 평균=lambda x: x.mean() * 100, 최악=lambda x: x.min() * 100).round(2).T.to_string())


if __name__ == "__main__":
    main()
