"""
dual_sniper_mode_update.py — 듀얼스나이퍼 오늘 모드 자동 업데이트 (스케줄 실행)

매일 아침(GitHub Actions cron, 10:00 KST) 실행:
  1) 원본 ASTRA/Rocket 시트(L4:O 주문)를 읽어
  2) 주문가에서 공격/방어 모드를 역산하고
  3) 중앙 공유 시트(모드공유 탭)에 (날짜, 모드) 기록.
→ 앱의 '오늘 원전략 모드' 배너 + 원전략 소스 계좌가 이 값을 자동 사용.

모드 결정 원칙 (decide_mode) — 2026-11-27 오기록 사고 뒤 정리:
  · 모드는 **그 주의 첫 거래일**(보통 월요일, 휴장이면 화요일)에만 정해진다.
    나머지 날은 역산 결과와 무관하게 **그 주의 모드를 그대로** 기록한다.
  · 주 첫 거래일: 원본 매수가가 후보가와 맞으면(확실한 역산) 그 모드,
    아니면 역설계 규칙(SOXL 주간RSI) 모드.
  · 원본 매수가가 어느 후보가와도 안 맞으면 시트가 아직 옛 주문이라는 뜻 → 역산하지 않는다.
  · 이미 기록된 날짜도, 더 확실한 결정이 나오면 고쳐 쓴다. 빠진 거래일은 채운다.

필요 환경변수 (GitHub Secrets):
  GCP_SERVICE_ACCOUNT_JSON  — 서비스 계정 JSON (문자열)
  DS_ORIGIN_SHEET_URL       — 원본 Rocket 시트 URL
  DS_ORIGIN_TAB             — 원본 탭 이름 (기본 Rocket)
  DS_SHARE_SHEET_URL        — 중앙 공유 시트 URL (서비스계정 쓰기권한 필요)
  DS_SHARE_TAB              — 공유 탭 이름 (기본 모드공유)
"""
import os
import json
import math
import sys
from datetime import datetime

import gspread
from google.oauth2.service_account import Credentials
import yfinance as yf
import pandas as pd

_SCOPES = ["https://www.googleapis.com/auth/spreadsheets"]


def _nth_weekday(y, mo, wd, n):
    from datetime import date as D, timedelta as T
    first = D(y, mo, 1)
    return first + T(days=(wd - first.weekday()) % 7 + 7 * (n - 1))


def _last_weekday(y, mo, wd):
    from datetime import date as D, timedelta as T
    last = (D(y + 1, 1, 1) if mo == 12 else D(y, mo + 1, 1)) - T(days=1)
    return last - T(days=(last.weekday() - wd) % 7)


def _easter(y):
    from datetime import date as D
    a = y % 19; b, c = divmod(y, 100); d, e = divmod(b, 4)
    f = (b + 8) // 25; g = (b - f + 1) // 3
    h = (19 * a + b - d - g + 15) % 30; i, k = divmod(c, 4)
    l = (32 + 2 * e + 2 * i - h - k) % 7
    m = (a + 11 * h + 22 * l) // 451
    mo, da = divmod(h + l - 7 * m + 114, 31)
    return D(y, mo, da + 1)


def _us_holidays(y):
    from datetime import date as D, timedelta as T
    hs = {D(y, 1, 1), _nth_weekday(y, 1, 0, 3), _nth_weekday(y, 2, 0, 3),
          _easter(y) - T(days=2), _last_weekday(y, 5, 0), D(y, 6, 19), D(y, 7, 4),
          _nth_weekday(y, 9, 0, 1), _nth_weekday(y, 11, 3, 4), D(y, 12, 25)}
    obs = set()
    for h in hs:
        if h.weekday() == 5:
            obs.add(h - T(days=1))
        elif h.weekday() == 6:
            obs.add(h + T(days=1))
    return hs | obs


def _is_trading_day(d):
    return d.weekday() < 5 and d not in _us_holidays(d.year)


def _prev_trading_day(d):
    """d 직전 NYSE 거래일."""
    from datetime import timedelta as T
    cur = d - T(days=1)
    for _ in range(15):
        if _is_trading_day(cur):
            return cur
        cur -= T(days=1)
    return cur


def _is_week_first(d):
    """d 가 그 주의 첫 거래일인가 (보통 월요일, 월요일 휴장이면 화요일)."""
    return _prev_trading_day(d).isocalendar()[:2] != d.isocalendar()[:2]


def decide_mode(apply_date, inferred, conf, rule_mode, prev_mode):
    """적용 거래일의 모드 결정. 반환 (mode, source, notes).

    inferred/conf : 원본 주문 역산 결과와 확신도 ('buy' = 매수가가 후보가와 일치, 'sells' = 매도 패턴 추정, None)
    rule_mode     : 역설계 규칙(SOXL 주간RSI)이 내는 적용일 모드
    prev_mode     : 직전 거래일에 기록된 모드
    source        : '주중 유지' / '원본 역산' / '규칙' / '매도 패턴' — '주중 유지'·'원본 역산'은 기존 기록도 고쳐 쓴다
    """
    notes = []
    if not _is_week_first(apply_date):
        if prev_mode in ("공격", "방어"):
            if inferred and inferred != prev_mode:
                notes.append(f"역산({inferred}, {conf})이 이번 주 모드({prev_mode})와 다름 → 무시 "
                             "(원전략은 주 첫 거래일에만 전환 — 원본 시트 미갱신/역산 오류)")
            return prev_mode, "주중 유지", notes
        notes.append("직전 거래일 기록 없음 → 주중이지만 규칙/역산으로 결정")
    if conf == "buy" and inferred:
        if rule_mode and rule_mode != inferred:
            notes.append(f"원본 역산({inferred}) ≠ 규칙({rule_mode}) — 원전략 규칙 변경 가능성. 확인 필요!")
        return inferred, "원본 역산", notes
    if rule_mode in ("공격", "방어"):
        if inferred and inferred != rule_mode:
            notes.append(f"매도 패턴 추정({inferred})은 확신도가 낮아 규칙({rule_mode})을 따름")
        return rule_mode, "규칙", notes
    if inferred:
        return inferred, "매도 패턴", notes
    return None, None, notes


def _next_trading_day(d):
    """d 다음 NYSE 거래일."""
    from datetime import timedelta as T
    cur = d + T(days=1)
    for _ in range(15):
        if cur.weekday() < 5 and cur not in _us_holidays(cur.year):
            return cur
        cur += T(days=1)
    return cur

# 원전략 기본 파라미터 (모드 역산용 — 표준 듀얼스나이퍼 값)
AG_BUY_PCT = 8.0
SF_BUY1 = -0.6
SF_BUY2 = 5.5
SF_MA_BASE = 3
SF_SELL = 0.7


def _gc():
    info = json.loads(os.environ["GCP_SERVICE_ACCOUNT_JSON"])
    creds = Credentials.from_service_account_info(info, scopes=_SCOPES)
    return gspread.authorize(creds)


def _read_origin_orders(gc, url, tab):
    ws = gc.open_by_url(url).worksheet(tab)
    vals = ws.get_all_values()
    rows = []
    for r in range(3, min(len(vals), 20)):
        row = vals[r]
        g = row[11].strip() if len(row) > 11 else ""
        m = row[12].strip() if len(row) > 12 else ""
        pr = row[13].strip() if len(row) > 13 else ""
        if g in ("매수", "매도"):
            rows.append((g, m, pr))
    return rows


def _soxl_last2(gc=None):
    df = yf.download("SOXL", period="1mo", auto_adjust=False, progress=False)
    if isinstance(df.columns, pd.MultiIndex):
        df.columns = df.columns.get_level_values(0)
    closes = df["Close"].dropna()
    # 장중(미국 16:30 ET 이전)이면 오늘 행은 확정 종가가 아니다 → 제외.
    # (2026-12-01: 지연 실행이 장중에 돌아 장중가 44.53 을 종가로 썼고, 적용일도 하루 밀렸다)
    now_et = pd.Timestamp.now(tz="America/New_York")
    if (now_et.hour, now_et.minute) < (16, 30):
        closes = closes[closes.index.normalize() < pd.Timestamp(now_et.date())]
    _settled_until = (pd.Timestamp(now_et.date()) if (now_et.hour, now_et.minute) >= (16, 30)
                      else pd.Timestamp(now_et.date()) - pd.Timedelta(days=1))
    # 야후 일봉 지연 보충: 보조 종가 DB(구글시트)가 더 최신이면 병합
    try:
        share_path = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                                  "dual_sniper_share.json")
        with open(share_path, encoding="utf-8") as f:
            cfg = json.load(f)
        db_url = cfg.get("price_db_url", "").strip()
        if gc is not None and db_url:
            vals = gc.open_by_url(db_url).worksheet(cfg.get("price_db_tab", "DB")).get_all_values()
            ser = {}
            for r in vals:
                if len(r) < 6 or not r[4].strip() or not r[5].strip():
                    continue
                try:
                    dt = pd.to_datetime("20" + r[4].split("(")[0].strip(), format="%Y.%m.%d")
                    ser[dt.normalize()] = float(r[5].replace(",", ""))
                except Exception:
                    continue
            if ser:
                db = pd.Series(ser).sort_index()
                newer = db[(db.index > closes.index[-1]) & (db.index <= _settled_until)]
                if len(newer):
                    closes = pd.concat([closes, newer])
                    print(f"[db] 야후 누락 보충: {[str(d.date()) for d in newer.index]}")
    except Exception as e:
        print(f"[db] 보조 DB 사용 불가 (야후만 사용): {e}")
    return float(closes.iloc[-1]), float(closes.iloc[-2]), closes.index[-1].date()


def _infer_mode(rows, c1, c2):
    """원본 주문 → (모드, 근거, 확신도). 확신도: 'buy'(매수가 = 후보가) / 'sells'(매도 패턴) / None."""
    def f(x):
        try:
            return float(str(x).replace(",", ""))
        except Exception:
            return None
    buys = [f(p) for (g, m, p) in rows if g == "매수" and m != "MOC" and f(p)]
    sells = [f(p) for (g, m, p) in rows if g == "매도" and m != "MOC" and f(p)]
    ag_plus = math.floor(c1 * (1 + AG_BUY_PCT / 100) * 100) / 100
    ag_minus = math.floor(c1 * 0.999 * 100) / 100
    f1 = 1 + SF_BUY1 / 100
    cond1 = (f1 * (c1 + c2)) / (SF_MA_BASE - f1)
    cond2 = c1 * (1 + SF_BUY2 / 100)
    sf_k = round(min(cond1, cond2), 2)
    if buys:
        bp = buys[0]
        detail = {"buy": bp, "ag+": ag_plus, "ag-": ag_minus, "sf": sf_k}
        cands = [("방어", sf_k), ("공격", ag_plus), ("공격", ag_minus)]
        best = min(cands, key=lambda c: abs(c[1] - bp))
        if abs(best[1] - bp) < 0.15:
            # 다른 모드의 후보가도 똑같이 가까우면(1센트 이내 차이) 가릴 수 없다 → 역산하지 않음
            other = min(abs(c[1] - bp) for c in cands if c[0] != best[0])
            if other - abs(best[1] - bp) < 0.0101:
                detail["ambiguous"] = True
                return None, detail, None
            return best[0], detail, "buy"
        # 매수가가 어느 후보가와도 안 맞음 = 원본 시트가 아직 이전 거래일 주문 (미갱신).
        # 예전에는 여기서 매도 패턴으로 넘어가 '공격'으로 오판했다 (2026-11-27 사고).
        detail["stale"] = True
        return None, detail, None
    if len(sells) >= 2:
        # 방어 시그니처 = 동일 가격 매도 2건 이상(그룹 MA청산). 공격 잔여 익절(다른 가격)이
        # 섞여도 오판하지 않도록 max-min 대신 동일가 최대 그룹으로 판정. (2026-07-30 오판 수정)
        from collections import Counter
        _same_max = max(Counter(round(s, 2) for s in sells).values())
        return ("방어" if _same_max >= 2 else "공격"), {"sells": sells}, "sells"
    if len(sells) == 1:
        fs = 1 + SF_SELL / 100
        sf_sell = (fs * (c1 + c2)) / (SF_MA_BASE - fs)
        return (("방어" if abs(sells[0] - sf_sell) < 0.15 else "공격"),
                {"sell": sells[0], "sf_sell": sf_sell}, "sells")
    return None, {}, None


def _bundle_path():
    return os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                        "dual_sniper_modes.csv")


def _read_bundle():
    try:
        df = pd.read_csv(_bundle_path())
        return {str(d): m for d, m in zip(df["date"].astype(str), df["mode"])}
    except Exception:
        return {}


def _append_shared(gc, url, tab, date_str, mode, overwrite=False):
    """공유 시트에 (날짜, 모드) 기록. 이미 있으면 skip — overwrite=True 이고 모드가 다르면 고쳐 쓴다."""
    sh = gc.open_by_url(url)
    try:
        ws = sh.worksheet(tab)
    except gspread.WorksheetNotFound:
        ws = sh.add_worksheet(title=tab, rows=3000, cols=4)
        ws.append_row(["date", "mode", "기록시각"])
    vals = ws.get_all_values()
    now = datetime.now().strftime("%Y-%m-%d %H:%M")
    for i, r in enumerate(vals[1:], start=2):
        if r and r[0].strip() == date_str:
            old = r[1].strip() if len(r) > 1 else ""
            if old == mode or not overwrite:
                print(f"[skip] {date_str} 이미 기록됨 ({old})")
                return False
            ws.update(range_name=f"B{i}:C{i}", values=[[mode, f"{now} (정정: {old}→{mode})"]])
            print(f"[fix] {date_str} 공유 시트 정정: {old} → {mode}")
            return True
    ws.append_row([date_str, mode, now])
    print(f"[ok] {date_str} → {mode} 기록 완료")
    return True


def _append_bundle_csv(date_str, mode, overwrite=False):
    """로컬 번들 CSV(dual_sniper_modes.csv)에 (날짜,모드) 누적 → 2016~오늘 연속 연결 유지.
    중복 날짜면 skip — overwrite=True 이고 모드가 다르면 고쳐 쓴다. 정렬 보장."""
    csv_path = _bundle_path()
    try:
        df = pd.read_csv(csv_path)
    except Exception:
        df = pd.DataFrame(columns=["date", "mode"])
    hit = df["date"].astype(str) == date_str
    if hit.any():
        old = str(df.loc[hit, "mode"].iloc[0])
        if old == mode or not overwrite:
            print(f"[bundle skip] {date_str} 이미 번들에 있음 ({old})")
            return False
        df.loc[hit, "mode"] = mode
        df.to_csv(csv_path, index=False)
        print(f"[bundle fix] {date_str} 번들 정정: {old} → {mode}")
        return True
    df = pd.concat([df, pd.DataFrame([{"date": date_str, "mode": mode}])], ignore_index=True)
    df["date"] = pd.to_datetime(df["date"])
    df = df.sort_values("date").drop_duplicates("date", keep="last")
    df["date"] = df["date"].dt.strftime("%Y-%m-%d")
    df.to_csv(csv_path, index=False)
    print(f"[bundle ok] {date_str} → {mode} 번들 CSV 누적 (총 {len(df)}행)")
    return True


def backfill_plan(bundle: dict, apply_date, rule_by_date: dict) -> list:
    """번들 마지막 기록일 ~ 적용일 전날 사이에 빠진 거래일 → [(날짜, 모드)].
    주 첫 거래일이면 규칙 모드, 아니면 직전 거래일 모드 (지연·장중 실행으로 하루가 빠지는 경우 대비)."""
    if not bundle:
        return []
    from datetime import date as D
    known = dict(bundle)
    last = max(D.fromisoformat(d) for d in known)
    out, d = [], _next_trading_day(last)
    while d < apply_date:
        ds = str(d)
        if ds not in known:
            prev = known.get(str(_prev_trading_day(d)))
            m = (rule_by_date.get(ds) or prev) if _is_week_first(d) else (prev or rule_by_date.get(ds))
            if m in ("공격", "방어"):
                known[ds] = m
                out.append((ds, m))
        d = _next_trading_day(d)
    return out


def main():
    origin_url = os.environ.get("DS_ORIGIN_SHEET_URL", "").strip()
    origin_tab = os.environ.get("DS_ORIGIN_TAB", "Rocket").strip() or "Rocket"
    share_url = os.environ.get("DS_SHARE_SHEET_URL", "").strip()
    share_tab = os.environ.get("DS_SHARE_TAB", "모드공유").strip() or "모드공유"
    if not origin_url or not share_url:
        print("[error] DS_ORIGIN_SHEET_URL / DS_SHARE_SHEET_URL 미설정")
        sys.exit(1)

    gc = _gc()
    rows = _read_origin_orders(gc, origin_url, origin_tab)
    print(f"원본 주문: {rows}")
    c1, c2, last_date = _soxl_last2(gc)
    inferred, detail, conf = _infer_mode(rows, c1, c2)
    apply_date = _next_trading_day(last_date)   # 모드가 적용되는 다음 거래일
    print(f"종가기준일 {last_date} (종가 {c1:.2f}/{c2:.2f}) → 적용거래일 {apply_date} "
          f"역산={inferred} 확신도={conf} 근거={detail}")
    if detail.get("stale"):
        print("[stale] 원본 매수가가 어느 후보가와도 맞지 않음 → 원본 시트가 아직 이전 주문 (역산 안 함)")

    # ── 역설계 원전략 규칙(SOXL 주간RSI, 2016~ 562주 100% 일치) ──
    rule_mode, rule_by_date = None, {}
    try:
        sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
        import dual_sniper_engine as _E
        _px = _E.load_price_data("SOXL")
        _px = _px[_px.index.date <= last_date]
        _rm = _E.build_rule_mode_map(_px)
        rule_by_date = {str(pd.Timestamp(k).date()): v for k, v in _rm.items()}
        rule_mode = _E.forward_rule_mode(_px, prev_mode=_rm[_px.index[-1]])
        print(f"[rule] 역설계 규칙 모드 = {rule_mode}")
    except Exception as e:
        print(f"[warn] 규칙 계산 생략: {e}")

    # ── 빠진 거래일 채우기 (적용일 전까지) ──
    bundle = _read_bundle()
    for ds, m in backfill_plan(bundle, apply_date, rule_by_date):
        print(f"[backfill] {ds} 기록 누락 → {m}")
        _append_shared(gc, share_url, share_tab, ds, m)
        _append_bundle_csv(ds, m)
        bundle[ds] = m

    # ── 모드 결정: 주 첫 거래일에만 새로 정하고, 주중에는 그 주 모드를 유지 ──
    prev_mode = bundle.get(str(_prev_trading_day(apply_date)))
    mode, source, notes = decide_mode(apply_date, inferred, conf, rule_mode, prev_mode)
    for n in notes:
        print(f"[⚠️ WARNING] {n}")
    if mode is None:
        print("[error] 모드 결정 실패 (역산·규칙·직전 기록 모두 없음)")
        sys.exit(2)
    print(f"[decide] {apply_date} ({'주 첫 거래일' if _is_week_first(apply_date) else '주중'}) "
          f"→ {mode} (근거: {source})")

    # '주중 유지'·'원본 역산'은 확실한 결정이라 기존 기록이 달라도 고쳐 쓴다
    overwrite = source in ("주중 유지", "원본 역산")
    _append_shared(gc, share_url, share_tab, str(apply_date), mode, overwrite=overwrite)
    _append_bundle_csv(str(apply_date), mode, overwrite=overwrite)   # 로컬 번들 CSV에도 누적 (2016~오늘 연속)


if __name__ == "__main__":
    main()
