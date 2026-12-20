"""Yahoo 일봉의 두 가지 알려진 결함을 좁게 보정한다. 확신이 없으면 입력을 그대로 돌려준다.

1) USD/KRW(KRW=X): Yahoo 의 '끝난 일봉' Close 는 서울 15:30 값이 아니다.
   2026-12-15 실제 사례 — 일봉 Close 1323.24, 같은 날 15:00~15:30 KST 30분봉 Close 1344.28.
   그래서 30분봉을 한국 날짜로 묶어 15:00 봉(15:00~15:30)의 Close 를 그날 값으로 쓴다.
   그 봉이 없거나, 아직 끝나지 않았거나, 값이 이상하면 그 날짜는 일봉 Close 를 그대로 둔다.
   일봉에 없는 날짜는 만들지 않는다(행을 더하지 않는다). 이웃한 두 날의 기준이 다르면
   (한쪽은 15:30 값, 한쪽은 일봉 Close) 뒤쪽 행의 source 글자에 그 사실을 적는다 — 그 두 값의
   차이는 같은 시각끼리의 하루 변화가 아니다. src/compute.py 는 그 글자(is_mixed_basis)를 보고
   최신 값의 하루 변화(change_abs·change_pct)를 비운다.
   한계: 30분봉을 통째로 못 받았거나 한 날도 보정하지 못한 응답은 받은 일봉 그대로 돌려준다(예전 동작).
   그때는 기준 표시도 거래일 누락 표시도 붙지 않는다.
   한계: '끝난 봉'은 요청을 시작한 시각으로 판정한다. 공급자가 봉 중간까지만 집계해 보낸 경우는
   가려내지 못한다(정규 오후 회차는 16:05 뒤라 15:00 봉이 끝난 지 35분 뒤다).
2) 미국 지수(^GSPC 등): 장이 끝난 뒤에도 마지막 일봉 Close 가 null 로 오는 때가 있다
   (2026-12-15 사례 — meta.regularMarketPrice 6893.46 은 있었다). 그때만, 거래일·정규장 종료
   뒤 시각·당일 고저 범위가 모두 맞을 때 meta 의 정규장 가격으로 마지막 Close 를 채운다.
   한계: 미국 거래 달력이 없어 조기 폐장일(13:00 종료)을 따로 가리지 않는다. 판정은 meta 시각이
   뉴욕 16:00 이후인가뿐이다 — 조기 폐장일에 13:00 대 시각이 오면 채우지 않고, 16:00 이후
   시각이 오면 다른 조건이 맞을 때 채운다(그 값도 그날의 정규장 가격이다).

이 모듈의 함수는 네트워크를 쓰지 않는다. 호출하는 쪽(src/kis/client.py)이 어떤 예외든 잡아
기존 동작(일봉 Close 그대로)으로 돌아간다. 날짜·값을 새로 만들지 않는다: 쓰는 값은 모두
Yahoo 가 준 봉의 Close 또는 meta 의 가격이고, 어느 길로 냈는지는 source 글자에 남긴다.
"""
from __future__ import annotations

from datetime import date, datetime, time, timedelta, timezone
from typing import Any, Dict, Optional, Tuple

import math
import re

import pandas as pd

from ..session_dates import is_session
from ..utils import KST

SESSION_BAR_START = time(15, 0)      # 15:00~15:30 KST 봉
SESSION_CLOSE = time(15, 30)
MAX_DEVIATION = 0.05                 # 그날의 보정 전 일봉 Close 대비 허용 차이(정확히 5% 는 허용)
DEVIATION_SLACK = 1e-9               # 정확히 5% 인 값이 부동소수 오차로 갈리지 않게 두는 여유
US_TIMEZONE = "America/New_York"
US_REGULAR_CLOSE = time(16, 0)
RANGE_TOLERANCE = 1e-6

FX_DAILY_SOURCE = "YahooFinance({symbol})"
FX_SESSION_SOURCE = "YahooFinance({symbol} 30m 15:30KST)"
# 이웃한 앞 행과 기준이 다를 때(혼합): 이 행과 앞 행의 차이는 같은 시각끼리의 변화가 아니다.
FX_SESSION_AFTER_DAILY_SOURCE = "YahooFinance({symbol} 30m 15:30KST / prev daily close)"
FX_DAILY_AFTER_SESSION_SOURCE = "YahooFinance({symbol} / prev 30m 15:30KST)"
# 두 행 모두 15:30 값이지만 그 사이에 국내 거래일의 행이 빠져 있다: 차이는 하루 변화가 아니다.
FX_SESSION_AFTER_GAP_SOURCE = "YahooFinance({symbol} 30m 15:30KST / prev row skips a session)"
# 두 행 모두 일봉 Close 이고(보정되지 않음) 그 사이에 국내 거래일의 행이 빠져 있다. 보정이 하나라도 된 응답에서만 붙인다.
FX_DAILY_AFTER_GAP_SOURCE = "YahooFinance({symbol} / prev row skips a session)"
_MIXED_FORMS = tuple(re.compile("^" + re.escape(form).replace(re.escape("{symbol}"), r"[^\s()]+") + "$") for form in (
    FX_SESSION_AFTER_DAILY_SOURCE, FX_DAILY_AFTER_SESSION_SOURCE, FX_SESSION_AFTER_GAP_SOURCE,
    FX_DAILY_AFTER_GAP_SOURCE))
US_META_SOURCE = "YahooFinance({symbol} meta regular close)"


def column(data: pd.DataFrame, name: str) -> Optional[pd.Series]:
    """yfinance 가 단일·다중 열 어느 꼴로 주든 한 열을 Series 로 꺼낸다. 없으면 None."""
    if data is None or not isinstance(data, pd.DataFrame) or data.empty:
        return None
    picked: Any = data
    if isinstance(picked.columns, pd.MultiIndex):
        if name not in picked.columns.get_level_values(0):
            return None
        picked = picked.xs(name, axis=1, level=0)
    elif name in picked.columns:
        picked = picked[name]
    else:
        return None
    if isinstance(picked, pd.DataFrame):
        if picked.shape[1] != 1:
            return None
        picked = picked.iloc[:, 0]
    return pd.to_numeric(picked, errors="coerce")


def _finite(value: Any) -> bool:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return False
    return math.isfinite(number) and number > 0


def _aware(now: datetime) -> pd.Timestamp:
    stamp = pd.Timestamp(now)
    if stamp.tzinfo is None:
        raise ValueError("AWARE_NOW_REQUIRED")
    return stamp.tz_convert(KST)


def session_close_points(intraday_close: pd.Series, now: datetime) -> Dict[date, float]:
    """한국 날짜 → 그날 15:00 봉(15:00~15:30 KST)의 Close. 끝난 봉만 쓴다.

    분봉 색인에 시간대가 없으면 쓰지 않는다(어느 시간대인지 추측하지 않는다) — 호출한 쪽이
    예외를 잡아 일봉 Close 그대로 돌아간다.
    """
    now_kst = _aware(now)
    stamps = pd.DatetimeIndex(intraday_close.index)
    if stamps.tz is None:
        raise ValueError("FX_INTRADAY_NAIVE_INDEX")
    series = pd.to_numeric(pd.Series(list(intraday_close), index=stamps.tz_convert(KST)), errors="coerce")
    series = series[~series.index.duplicated(keep="last")].sort_index()
    points: Dict[date, float] = {}
    for stamp, value in series.items():
        if stamp.time() != SESSION_BAR_START or not _finite(value):
            continue
        close_at = KST.localize(datetime.combine(stamp.date(), SESSION_CLOSE))
        if now_kst < close_at:  # 아직 끝나지 않은 봉의 Close 는 15:30 값이 아니다
            continue
        points[stamp.date()] = float(value)
    return points


def is_mixed_basis(source: Any) -> bool:
    """source 글자가 apply_fx_session_close 가 붙이는 네 꼴 가운데 하나와 글자까지 같은가.

    비슷한 글자(다른 공급자, 뒤에 다른 말이 붙은 것)는 해당하지 않는다. 어느 지표에 적용할지는 부르는 쪽이 정한다.
    """
    return isinstance(source, str) and any(form.match(source) for form in _MIXED_FORMS)


def skips_krx_session(earlier: date, later: date) -> bool:
    """두 날짜 사이(양끝 제외)에 국내 거래일이 있는가. 달력을 읽지 못하면 있다고 본다(보수적으로)."""
    try:
        day = earlier + timedelta(days=1)
        while day < later:
            if is_session(day):
                return True
            day += timedelta(days=1)
        return False
    except Exception:
        return True


def within_deviation(value: float, reference: float) -> bool:
    """|value - reference| 가 reference 의 5% 이하인가(정확히 5% 는 허용)."""
    return abs(value - reference) <= MAX_DEVIATION * reference * (1 + DEVIATION_SLACK)


def apply_fx_session_close(frame: pd.DataFrame, intraday_close: pd.Series, symbol: str,
                           now: datetime) -> Tuple[pd.DataFrame, Dict[str, Any]]:
    """일봉 frame(_yf_history 꼴)의 최근 날짜 값을 15:30 KST 값으로 바꾼 사본과 기록을 돌려준다.

    행을 더하거나 빼지 않는다. 비교 기준(5%)은 늘 그날의 보정 전 일봉 Close 다(다른 날 값으로 대신하지 않는다).
    """
    required = {"ts_kst", "source_date", "value", "source", "quality", "url"}
    if frame is None or frame.empty or not required.issubset(frame.columns):
        raise ValueError("FX_DAILY_FRAME_UNUSABLE")
    if intraday_close is None or len(intraday_close) == 0:
        raise ValueError("FX_INTRADAY_EMPTY")
    points = session_close_points(intraday_close, now)
    original = frame.reset_index(drop=True)
    result = original.copy(deep=True)
    info: Dict[str, Any] = {"path": "daily_close", "replaced": [], "rejected": {},
                            "no_daily_row": [], "mixed": []}
    replaced_positions = set()
    for day in sorted(points):
        value = points[day]
        same = original.index[original["source_date"] == day]
        if not len(same):
            info["no_daily_row"].append(day.isoformat())  # 일봉에 없는 날짜는 만들지 않는다
            continue
        # 기준은 그날의 보정 전 일봉 Close 하나뿐이다. 그 값이 0·음수·무한대처럼 쓸 수 없으면
        # 다른 날의 값으로 대신하지 않고 그 날짜의 보정을 거부한다.
        reference = original.at[same[-1], "value"]
        if not _finite(reference) or not within_deviation(value, float(reference)):
            info["rejected"][day.isoformat()] = "deviation_or_no_reference"
            continue
        position = same[-1]
        result.at[position, "value"] = value
        result.at[position, "ts_kst"] = pd.Timestamp(KST.localize(datetime.combine(day, SESSION_CLOSE)))
        result.at[position, "source"] = FX_SESSION_SOURCE.format(symbol=symbol)
        replaced_positions.add(position)
        info["replaced"].append(day.isoformat())
    if not replaced_positions:
        return frame, info  # 바꾼 것이 없으면 받은 frame 그대로(기존 동작)
    # 이웃한 두 행의 기준이 다르면 뒤쪽 행의 source 에 적는다(하루 변화가 같은 시각끼리가 아님을 알린다).
    for position in range(1, len(result)):
        now_session = position in replaced_positions
        before_session = (position - 1) in replaced_positions
        if now_session == before_session:
            # 기준이 같아도(둘 다 15:30 값, 또는 둘 다 일봉) 사이에 국내 거래일의 행이 빠졌으면 하루 변화가 아니다.
            # 둘 다 일봉인 쌍은 보정된 첫 행 뒤의 구간에서만 본다 — 그 앞(분봉 범위 밖)은 예전 동작 그대로 둔다.
            if not now_session and position <= min(replaced_positions):
                continue
            if not skips_krx_session(result.at[position - 1, "source_date"], result.at[position, "source_date"]):
                continue
            template = FX_SESSION_AFTER_GAP_SOURCE if now_session else FX_DAILY_AFTER_GAP_SOURCE
        else:
            template = FX_SESSION_AFTER_DAILY_SOURCE if now_session else FX_DAILY_AFTER_SESSION_SOURCE
        result.at[position, "source"] = template.format(symbol=symbol)
        info["mixed"].append(result.at[position, "source_date"].isoformat())
    info["path"] = "intraday_1530"
    result = result.sort_values("ts_kst", kind="stable").reset_index(drop=True)
    return result, info


def _meta_value(meta: Any, key: str) -> Any:
    try:
        return meta[key] if key in meta else None
    except Exception:
        return None


def _meta_time(value: Any) -> Optional[pd.Timestamp]:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        if not math.isfinite(float(value)):
            return None
        return pd.Timestamp(float(value), unit="s", tz="UTC")
    stamp = pd.Timestamp(value)
    if pd.isna(stamp) or stamp.tzinfo is None:
        return None
    return stamp


def fill_last_close_from_meta(close: pd.Series, high: Optional[pd.Series], low: Optional[pd.Series],
                              meta: Any, symbol: str, now: datetime) -> Tuple[pd.Series, Dict[str, Any]]:
    """마지막 일봉 Close 만 비었을 때, meta 정규장 가격이 그 거래일 종가로 확인되면 채운다."""
    info: Dict[str, Any] = {"path": "daily_close", "reason": None}

    def keep(reason: str):
        info["reason"] = reason
        return close, info

    if close is None or len(close) == 0 or not pd.isna(close.iloc[-1]):
        return keep("not_needed")
    if _meta_value(meta, "symbol") != symbol:
        return keep("meta_symbol_mismatch")
    if _meta_value(meta, "exchangeTimezoneName") != US_TIMEZONE:
        return keep("meta_timezone_not_us")
    price = _meta_value(meta, "regularMarketPrice")
    if not _finite(price):
        return keep("meta_price_missing")
    stamp = _meta_time(_meta_value(meta, "regularMarketTime"))
    if stamp is None:
        return keep("meta_time_missing")
    local = stamp.tz_convert(US_TIMEZONE)
    bar = pd.Timestamp(close.index[-1])
    bar_day = bar.tz_convert(US_TIMEZONE).date() if bar.tzinfo is not None else bar.date()
    if local.date() != bar_day:
        return keep("meta_time_other_day")
    if local.time() < US_REGULAR_CLOSE:
        return keep("meta_time_before_regular_close")
    current = pd.Timestamp(now)
    if current.tzinfo is None:
        current = current.tz_localize(timezone.utc)
    if stamp > current:
        return keep("meta_time_in_future")
    if high is None or low is None or len(high) != len(close) or len(low) != len(close):
        return keep("day_range_missing")
    top, bottom = high.iloc[-1], low.iloc[-1]
    if not _finite(top) or not _finite(bottom):
        return keep("day_range_missing")
    price = float(price)
    if price > float(top) * (1 + RANGE_TOLERANCE) or price < float(bottom) * (1 - RANGE_TOLERANCE):
        return keep("meta_price_outside_day_range")
    filled = close.copy()
    filled.iloc[-1] = price
    info.update({"path": "meta_regular_close", "reason": None, "session": bar_day.isoformat()})
    return filled, info
