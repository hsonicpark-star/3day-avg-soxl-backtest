"""
만능 스위치 성과 분석 장표 (2026-11-29) — 배포 엔진(manse_engine.run_backtest) 결과를 한 장짜리 HTML 로

  perf_만능_TQ모멘텀5T.html   🚀 TQ 모멘텀 5T (TQQQ)   — 앱 프리셋 그대로 (정량매수)
  perf_만능_TQ5T최적화.html   🧪 TQ 5T 최적화 (실험)   — 2015~2026-09 에 맞춘 값

TQQQ · 원금 $50,000 · 2015-01-02 ~ 최신 종가 · 복리 100%/100% · 무조정 종가(로컬 DB + 야후 최신분) — 앱 소개 탭과 같은 조건.
장표 틀은 dssn_perf_2026-11.py 의 build() 를 그대로 쓴다. CAGR 은 엔진과 같은 정의(달력 연수).
"""
import os, sys, ast, importlib.util, warnings
warnings.filterwarnings("ignore")
HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(HERE, "reports"))
import numpy as np
import pandas as pd
from manse_engine import ManseParams, LevelParam, TierParam, run_backtest
from common import pricedb

_sp = importlib.util.spec_from_file_location("dssn_perf", os.path.join(HERE, "reports", "dssn_perf_2026-11.py"))
PF = importlib.util.module_from_spec(_sp)
_sp.loader.exec_module(PF)

START, CAP, FIT_END = "2015-01-02", 50000.0, "2026-09-30"


def presets():
    """strategies/manse.py 의 _MANSE_PRESETS 리터럴 (Streamlit 을 띄우지 않고 읽기)"""
    src = open(os.path.join(HERE, "strategies", "manse.py"), encoding="utf-8").read()
    for node in ast.walk(ast.parse(src)):
        if isinstance(node, ast.Assign) and any(isinstance(t, ast.Name) and t.id == "_MANSE_PRESETS" for t in node.targets):
            return {p["label"]: p for p in ast.literal_eval(node.value)}
    raise KeyError("_MANSE_PRESETS")


def to_params(pre):
    """strategies.manse.preset_to_params 와 같은 변환"""
    p = ManseParams(ticker=pre.get("ticker", "TQQQ"), principal=CAP)
    for k in ("mode_basis", "profit_comp", "loss_comp", "renew_cycle", "extra_range", "order_type", "extra_step", "extra_count",
              "ma_ticker", "ma_days", "ma_low", "ma_high", "center_ticker", "center_low", "center_high",
              "rsi_ticker", "rsi_period", "rsi_low", "rsi_high", "mom_ticker", "mom_days", "mom_low", "mom_high", "min_one_share", "tier_method"):
        if k in pre:
            setattr(p, k, pre[k])
    p.levels = {lv: LevelParam(split=sp, fixed_qty=fq, no_buy_on_sell_day=nb, moc_day_buy=mb, tiers=[TierParam(*t) for t in tiers])
                for lv, (sp, fq, nb, mb, tiers) in pre["levels"].items()}
    return p


def stats(res, p):
    df, trd = res["df"], res["trades"]
    eq = df["총자산"].astype(float)
    dates, n, eqa = eq.index, len(eq), eq.values
    ret = eq.pct_change(); ret.iloc[0] = eq.iloc[0] / CAP - 1
    dd = eq / np.maximum(eq.cummax(), CAP) - 1
    uw = np.zeros(n, dtype=int)
    for k in range(n):
        uw[k] = 0 if dd.iloc[k] >= 0 else (uw[k - 1] + 1 if k else 1)
    g = eqa[-1] / CAP
    years = (dates[-1] - dates[0]).days / 365.25
    cagr, mdd = g ** (1 / years) - 1, float(dd.min())
    dsd = np.sqrt((np.minimum(ret, 0) ** 2).mean()) * np.sqrt(252)
    ml = eq.groupby(eq.index.to_period("M")).last()
    mret = ml.pct_change(); mret.iloc[0] = ml.iloc[0] / CAP - 1
    yl = eq.groupby(eq.index.year).last()
    yret = yl.pct_change(); yret.iloc[0] = yl.iloc[0] / CAP - 1
    tr = trd[trd["실현손익"].notna()].copy()
    tr["pnl"], tr["r"] = tr["실현손익"].astype(float), tr["수익률"].astype(float)
    tr["days"] = (pd.to_datetime(tr["매도일"]) - pd.to_datetime(tr["매수일"])).dt.days
    win, los = tr[tr["pnl"] > 0], tr[tr["pnl"] <= 0]
    ipk, itr = int(np.argmax(eqa)), int(np.argmin(dd.values))
    ipk_mdd = int(np.argmax(eqa[:itr + 1]))
    yrows = []
    for y in yl.index:
        m = ret[ret.index.year == y]; d = dd[dd.index.year == y]; mm = mret[mret.index.year == y]
        sd = np.sqrt((np.minimum(m, 0) ** 2).mean()) * np.sqrt(252)
        yrows.append(dict(y=int(y), ret=float(yret[y]) * 100, mdd=float(d.min()) * 100, add=float(d.mean()) * 100,
                          sharpe=float(m.mean() / m.std() * np.sqrt(252)) if m.std() else 0.0, sortino=float(m.mean() * 252 / sd) if sd else 0.0,
                          dwin=float((m > 0).mean()) * 100, mwin=f"{int((mm > 0).sum())}/{len(mm)}", end=float(yl[y]), part=len(mm) < 12))
    mtab = {}
    for per, v in mret.items():
        mtab.setdefault(per.year, {})[per.month] = float(v) * 100
    fees = float((tr["매도가"].astype(float) * tr["수량"].astype(float)).sum() * p.sec_fee + trd["매수대금"].astype(float).sum() * p.fee)
    after = eq[eq.index > FIT_END]
    base = float(eq[eq.index <= FIT_END].iloc[-1])
    return dict(dates=[str(d.date()) for d in dates], eq=[round(float(x), 2) for x in eqa], dd=[round(float(x) * 100, 2) for x in dd.values],
                uw=[int(x) for x in uw], n=n, g=g, cagr=cagr * 100, mdd=mdd * 100, calmar=cagr / abs(mdd), cagr_cap="달력 연수 기준 연복리 (엔진 정의)",
                sharpe=float(ret.mean() / ret.std() * np.sqrt(252)), sortino=float(ret.mean() * 252 / dsd), dsd=dsd * 100,
                add=float(dd.mean()) * 100, uwmax=int(uw.max()), uwmax_i=int(np.argmax(uw)), uwnow=int(uw[-1]),
                mavg=float(mret.mean()) * 100, mwin=int((mret > 0).sum()), mn=len(mret), mwavg=float(mret[mret > 0].mean()) * 100, mlavg=float(mret[mret <= 0].mean()) * 100,
                mbest=(str(mret.idxmax()), float(mret.max()) * 100), mworst=(str(mret.idxmin()), float(mret.min()) * 100),
                dwin=int((ret > 0).sum()), uwdays=int((dd < 0).sum()), hold=int((df["보유"].astype(float) > 0).sum()),
                pf=float(win["pnl"].sum() / -los["pnl"].sum()), payoff=float(win["r"].mean() / -los["r"].mean()),
                wavg=float(win["r"].mean()) * 100, lavg=float(los["r"].mean()) * 100, twin=float(len(win) / len(tr)) * 100, tdays=float(tr["days"].mean()),
                buys=len(trd), sells=len(tr), fees=fees, yrows=yrows, mtab=mtab,
                pk=(str(dates[ipk].date()), float(eqa[ipk])), mddpk=(str(dates[ipk_mdd].date()), float(eqa[ipk_mdd])), tr=(str(dates[itr].date()), float(eqa[itr])),
                ddnow=float(dd.iloc[-1]) * 100, end=str(dates[-1].date()), last=float(eqa[-1]), mddi=itr, pki=ipk,
                after=(float(after.iloc[-1]) / base - 1) * 100, after_mdd=float((after / np.maximum(after.cummax(), base) - 1).min()) * 100,
                open_n=int(len(trd) - len(tr)))


def level_html(p):
    """구간(바닥·중간·천장)별 티어 표"""
    rows = ""
    for lv in ("바닥", "중간", "천장"):
        L = p.levels[lv]
        for i, t in enumerate(L.tiers):
            v = list(vars(t).values())
            rows += (f"<tr><td class='k'>{lv if i == 0 else ''}</td><td>{i + 1}</td><td>{v[0] * 100:.1f}%</td><td>{v[1] * 100:+.2f}%</td>"
                     f"<td>{v[2] * 100:+.2f}%</td><td>{int(v[3])}일</td></tr>")
    return (f"<h2>설정값</h2><p class='sum'>모드 판정: <b>{p.mom_ticker} {p.mom_days}거래일 모멘텀(ROC)</b> — {p.mom_low * 100:.1f}% 미만 바닥 · {p.mom_high * 100:.1f}% 초과 천장 · 그 사이 중간 (주 단위 판정)"
            f" · 이익복리 {p.profit_comp * 100:.0f}% / 손실복리 {p.loss_comp * 100:.0f}% · 투자금 갱신 {p.renew_cycle}거래일 · 구간마다 5티어 · 정량매수</p>"
            "<div class='tw'><table class='yt' style='max-width:640px'><thead><tr><th>구간</th><th>티어</th><th>시드 비중</th><th>매수 조건</th><th>매도 조건</th><th>손절 일수</th></tr></thead>"
            f"<tbody>{rows}</tbody></table></div><p class='cap'>매수 조건 = 전일 종가 대비 주문가 · 매도 조건 = 매수가 대비 목표가 · 손절 일수 = 그때까지 못 팔면 종가 청산 (거래일)</p>")


def main():
    P = presets()
    A = to_params(P["🚀 TQ 모멘텀 5T (TQQQ)"])
    B = to_params(P["🧪 TQ 5T 최적화 (실험)"])
    prices = {tk: pricedb.load_prices_resilient(tk) for tk in ("TQQQ", "QQQ")}
    for tk, d in prices.items():
        print(tk, d.index[0].date(), "~", d.index[-1].date(), d.attrs.get("source"))
    ra, rb = run_backtest(prices, A, start=START), run_backtest(prices, B, start=START)
    a, b = stats(ra, A), stats(rb, B)
    for nm, s in (("TQ 모멘텀 5T", a), ("TQ 5T 최적화", b)):
        print(nm, f"CAGR {s['cagr']:.2f} MDD {s['mdd']:.2f} Calmar {s['calmar']:.2f} Sharpe {s['sharpe']:.2f} Sortino {s['sortino']:.2f} PF {s['pf']:.2f} 손익비 {s['payoff']:.2f} "
              f"승률 {s['twin']:.1f} 거래 {s['sells']} 보유 {s['tdays']:.1f}일 월승률 {s['mwin']}/{s['mn']} 최장미회복 {s['uwmax']} 기말DD {s['ddnow']:.1f} "
              f"2026 {s['yrows'][-1]['ret']:.1f}/{s['yrows'][-1]['mdd']:.1f} | {FIT_END} 이후 {s['after']:+.1f}% / {s['after_mdd']:.1f}% 미청산 {s['open_n']}")
        print("   연도별", " ".join(f"{r['y']}:{r['ret']:+.0f}/{r['mdd']:.0f}" for r in s["yrows"]))
    meta = lambda s: (f"{s['dates'][0]} — {s['end']} · {s['n']:,}거래일 · TQQQ 무조정 종가 · 초기 자산 {PF.money(CAP)} · 종가 체결 · 수수료 0% + SEC 0.00278% (앱 프리셋과 같은 조건)")
    foot = "과거 종가로 계산한 백테스트입니다. 세금 · 체결 오차 · 호가 영향은 빠져 있어 실전에서 기대할 값이 아닙니다. 배포 엔진(manse_engine) 결과입니다."
    cmp_ = (f"{FIT_END} 이후(처음 보는 구간): 기본 프리셋 {a['after']:+.1f}% / MDD {a['after_mdd']:.1f}%, 실험 프리셋 {b['after']:+.1f}% / MDD {b['after_mdd']:.1f}%.")
    PF.build("TQ 모멘텀 5T (TQQQ)", "만능 스위치 · 모멘텀 모드 (QQQ ROC80) · 바닥 / 중간 / 천장 각 5티어 · 정량매수 · 복리 100% / 100%",
             f"<div class='note'><b>실운용 기본 프리셋입니다.</b> 원본 시트 파라미터 그대로(정량매수)이고, 값을 다시 맞추지 않았습니다. {cmp_}</div>",
             a, "perf_만능_TQ모멘텀5T.html", extra=level_html(A), meta=meta(a), unit="티어", head="만능 스위치", cap=CAP, foot=foot)
    PF.build("TQ 5T 최적화 (실험)", "만능 스위치 · 모멘텀 모드 (QQQ ROC80) · 바닥 / 중간 / 천장 각 5티어 · 정량매수 · 복리 100% / 100% · 최소 1주 매수",
             f"<div class='note'><b>읽을 때 주의:</b> 기본 프리셋의 티어 값을 2015~2026-09 성과가 가장 좋게 나오도록 다시 맞춘 실험용 값입니다. 그래서 그 기간의 숫자는 '맞춘 결과'입니다. "
             f"{cmp_} 같은 방식으로 2015~2022년에만 맞췄을 때는 2023년 이후 검증에서 무너진 적이 있습니다. "
             f"전체 기간: 기본 프리셋 CAGR {a['cagr']:+.1f}% / MDD {a['mdd']:.1f}%, 이 설정 {b['cagr']:+.1f}% / {b['mdd']:.1f}%.</div>",
             b, "perf_만능_TQ5T최적화.html", extra=level_html(B), meta=meta(b), unit="티어", head="만능 스위치", cap=CAP, foot=foot)


if __name__ == "__main__":
    main()
