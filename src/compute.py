from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Dict, Iterable, List, Optional, Sequence, Callable

import numpy as np
import pandas as pd

from datetime import date, datetime
import logging

from .utils import (
    SCHEMA_COLUMNS,
    clip_numeric,
    coverage_ratio,
    ensure_schema,
    rolling_corr,
    rolling_vol,
    ts_string,
)

from .source_dates import bind_note, latest_source_date
from .session_dates import previous_session
from .sources.yahoo_session import is_mixed_basis
from .sources.vkospi import HIGHEST as VKOSPI_HIGHEST, LOWEST as VKOSPI_LOWEST, URL as VKOSPI_URL
from .time_contract import RAW_NAIVE_TIMEZONE, normalize_kst_times

logger = logging.getLogger(__name__)


def _debug_value(name: str, value: float, validator: Callable[[float], bool]) -> None:
    """간단한 디버깅 헬퍼.

    계산된 값이 기대 범위를 벗어날 경우 로그로 남겨 이후 조사에 활용한다.
    validator는 True/False를 돌려주는 함수이며, False가 나오면 경고를 남긴다.
    """

    if np.isnan(value):
        # NaN은 계산 재료가 부족한 경우이므로 조용히 넘어간다.
        return
    try:
        if not validator(value):
            logger.debug("compute::_debug_value :: %s -> suspicious value %.6f", name, value)
    except Exception as exc:  # pragma: no cover - 방어적 장치
        logger.debug("compute::_debug_value :: validator failure for %s (%s)", name, exc)


REQUIRED_KEYS = [
    "KOSPI:idx",
    "KOSDAQ:idx",
    "KOSPI:advance",
    "KOSPI:decline",
    "KOSPI:unchanged",
    "KOSDAQ:advance",
    "KOSDAQ:decline",
    "KOSDAQ:unchanged",
    "KOSPI:trin",
    "KOSPI:trading_value",
    "KOSPI:limit_up",
    "KOSPI:limit_down",
    "K200:hv30",
    "ES:basis",
    "NQ:basis",
    "SOX:ret_1w",
    "SOX:ret_1m",
    "USD/KRW:spot",
    "DXY:idx",
    "2s10s_US:spread",
    "2s10s_KR:spread",
    "UST2Y:yield",
    "UST10Y:yield",
    "KR3Y:yield",
    "KR10Y:yield",
    "TIPS10Y:yield",
    "WTI:spot",
    "Brent:spot",
    "Gold:spot",
    "Copper:spot",
    "BTC:spot",
    "BTC:corr20",
]


@dataclass
class SeriesBundle:
    asset: str
    field: str
    series: pd.Series
    source: str
    quality: str
    url: str
    source_date: Optional[date] = None


def compute_hv(prices: Sequence[float], window: int) -> float:
    if window <= 0:
        raise ValueError("window must be positive")
    if len(prices) < 2:
        return float("nan")
    log_returns: List[float] = []
    for prev, curr in zip(prices, prices[1:]):
        if prev == 0:
            continue
        log_returns.append(math.log(curr / prev))
    if len(log_returns) < window:
        return float("nan")
    tail = log_returns[-window:]
    mean = sum(tail) / window
    variance = sum((val - mean) ** 2 for val in tail) / window
    return math.sqrt(252 * variance)


def compute_correlation(series_a: Sequence[float], series_b: Sequence[float], window: int) -> float:
    if window <= 1:
        raise ValueError("window must be greater than 1")
    if len(series_a) < window or len(series_b) < window:
        return float("nan")
    tail_a = list(series_a)[-window:]
    tail_b = list(series_b)[-window:]
    mean_a = sum(tail_a) / window
    mean_b = sum(tail_b) / window
    cov = sum((a - mean_a) * (b - mean_b) for a, b in zip(tail_a, tail_b))
    var_a = sum((a - mean_a) ** 2 for a in tail_a)
    var_b = sum((b - mean_b) ** 2 for b in tail_b)
    if var_a == 0 or var_b == 0:
        return float("nan")
    return cov / math.sqrt(var_a * var_b)


def compute_basis(future: float, spot: float) -> float:
    if spot == 0:
        raise ValueError("spot price cannot be zero")
    return (future / spot) - 1


class RecordBuilder:
    def __init__(self, ts: str | datetime) -> None:
        if isinstance(ts, datetime):
            self._ts_kst = ts_string(ts)
        else:
            self._ts_kst = str(ts)

    def make(
        self,
        asset: str,
        key: str,
        value: float,
        *,
        unit: str = "",
        window: str = "",
        change_abs: float | None = None,
        change_pct: float | None = None,
        source: str = "",
        quality: str = "primary",
        url: str = "",
        notes: str = "",
    ) -> Dict[str, object]:
        record: Dict[str, object] = {
            "ts_kst": self._ts_kst,
            "asset": asset,
            "key": key,
            "value": clip_numeric(value),
            "unit": unit,
            "window": window,
            "change_abs": clip_numeric(change_abs) if change_abs is not None else None,
            "change_pct": clip_numeric(change_pct) if change_pct is not None else None,
            "source": source,
            "quality": quality,
            "url": url,
            "notes": notes,
        }
        # ensure optional fields are serialisable
        for column in SCHEMA_COLUMNS:
            record.setdefault(column, None)
        ensure_schema(record)
        return record


def _series_from_raw(raw: Dict[str, pd.DataFrame], asset: str, field: str) -> SeriesBundle:
    frame = raw.get(asset)
    if frame is None or frame.empty:
        return SeriesBundle(asset, field, pd.Series(dtype=float), "", "", "")
    required = {"field", "ts_kst", "value"}
    if not required.issubset(frame.columns):
        return SeriesBundle(asset, field, pd.Series(dtype=float), "", "", "")

    subset = frame[frame["field"] == field].copy().reset_index(drop=True)
    if subset.empty:
        return SeriesBundle(asset, field, pd.Series(dtype=float), "", "", "")
    # Normalize only the selected consumer field after the existing schema
    # boundary. Unused assets/fields and missing schemas are not new hard gates.
    original_times = subset["ts_kst"].copy(deep=True)
    subset["ts_kst"] = normalize_kst_times(
        subset["ts_kst"], asset=asset, naive_timezone=RAW_NAIVE_TIMEZONE)
    subset.sort_values("ts_kst", inplace=True)
    subset["value"] = pd.to_numeric(subset["value"], errors="coerce")
    subset = subset.dropna(subset=["value", "ts_kst"])
    if subset.empty:
        return SeriesBundle(asset, field, pd.Series(dtype=float), "", "", "")
    series = subset.set_index("ts_kst")["value"]
    source = str(subset["source"].iloc[-1]) if "source" in subset else ""
    quality = str(subset["quality"].iloc[-1]) if "quality" in subset else "primary"
    url = str(subset["url"].iloc[-1]) if "url" in subset else ""
    # Retain the existing provider-date precedence, including its original
    # timezone's date fallback when no explicit source_date/notes are present.
    # Only the one actually consumed last row is reviewed; duplicate original
    # indexes cannot select a different row because this copy uses positions.
    last_source_row = subset.tail(1).copy()
    last_source_row["ts_kst"] = [original_times.iloc[subset.index[-1]]]
    return SeriesBundle(asset, field, series, source, quality, url,
                        latest_source_date(last_source_row, field))


def _latest(series: pd.Series) -> float:
    return float(series.iloc[-1]) if not series.empty else float("nan")


def _prev(series: pd.Series) -> float:
    if len(series) < 2:
        return float("nan")
    return float(series.iloc[-2])


def _change(series: pd.Series) -> float:
    return _latest(series) - _prev(series)


def _pct_change(series: pd.Series) -> float:
    prev = _prev(series)
    if np.isnan(prev) or prev == 0:
        return float("nan")
    return _change(series) / prev


def _append_note(base: str, extra: str) -> str:
    """노트를 합치는 간단한 도우미."""

    if not extra:
        return base
    if not base:
        return extra
    if extra in base:
        return base
    return f"{base};{extra}"


def _validate_range(value: float, lower: float | None, upper: float | None) -> bool:
    """값이 지정된 범위 안에 들어가는지 검사한다."""

    if np.isnan(value):
        return True
    if lower is not None and value < lower:
        return False
    if upper is not None and value > upper:
        return False
    return True


def _record(
    ts_kst: str,
    asset: str,
    key: str,
    value: float,
    unit: str,
    window: str,
    change_abs: float,
    change_pct: float,
    source: str,
    quality: str,
    url: str,
    notes: str = "",
) -> Dict:
    return {
        "ts_kst": ts_kst,
        "asset": asset,
        "key": key,
        "value": clip_numeric(value),
        "unit": unit,
        "window": window,
        "change_abs": clip_numeric(change_abs),
        "change_pct": clip_numeric(change_pct),
        "source": source or "KIS",
        "quality": quality or "primary",
        "url": url,
        "notes": notes,
    }


def compute_records(ts, raw: Dict[str, pd.DataFrame], notes: Optional[Dict[str, str]] = None) -> List[Dict]:
    ts_kst = ts_string(ts)
    records: List[Dict] = []
    notes_map = notes or {}
    consumed_dates = {}

    def series_for(asset: str, field: str) -> SeriesBundle:
        bundle = _series_from_raw(raw, asset, field)
        # The same selected/calculated rows supply provenance. No later scan of
        # an unrelated raw asset/field can create a global publication gate.
        consumed_dates[(asset, field)] = bundle.source_date
        return bundle

    def note(asset: str, key: str) -> str:
        return notes_map.get(f"{asset}:{key}", "")

    kospi = series_for("KOSPI", "close")
    kosdaq = series_for("KOSDAQ", "close")
    k200 = series_for("K200", "close")
    spx = series_for("SPX", "close")
    ndx = series_for("NDX", "close")
    sox = series_for("SOX", "close")
    es = series_for("ES", "close")
    nq = series_for("NQ", "close")
    dxy_series = series_for("DXY", "idx")
    usdkrw = series_for("USD/KRW", "close")
    kr3y = series_for("KR3Y", "yield")
    kr10y = series_for("KR10Y", "yield")
    ust2y = series_for("UST2Y", "yield")
    ust10y = series_for("UST10Y", "yield")
    # TIPS10Y는 실질금리로, FRED/MarketWatch 소스에서 들어온 데이터를 그대로 사용한다.
    tips10y = series_for("TIPS10Y", "yield")

    adv_kospi = series_for("KOSPI", "advance")
    dec_kospi = series_for("KOSPI", "decline")
    unch_kospi = series_for("KOSPI", "unchanged")
    limit_up = series_for("KOSPI", "limit_up")
    limit_down = series_for("KOSPI", "limit_down")
    turnover = series_for("KOSPI", "trading_value")
    trin_series = series_for("KOSPI", "trin")

    adv_kosdaq = series_for("KOSDAQ", "advance")
    dec_kosdaq = series_for("KOSDAQ", "decline")
    unch_kosdaq = series_for("KOSDAQ", "unchanged")

    btc = series_for("BTC", "close")
    wti = series_for("WTI", "close")
    brent = series_for("Brent", "close")
    gold = series_for("Gold", "close")
    copper = series_for("Copper", "close")

    records.extend(
        [
            _record(
                ts_kst,
                "KOSPI",
                "idx",
                _latest(kospi.series),
                "pt",
                "1D",
                _change(kospi.series),
                _pct_change(kospi.series),
                kospi.source,
                kospi.quality,
                kospi.url,
                notes=note("KOSPI", "idx"),
            ),
            _record(
                ts_kst,
                "KOSDAQ",
                "idx",
                _latest(kosdaq.series),
                "pt",
                "1D",
                _change(kosdaq.series),
                _pct_change(kosdaq.series),
                kosdaq.source,
                kosdaq.quality,
                kosdaq.url,
                notes=note("KOSDAQ", "idx"),
            ),
        ]
    )

    validation_rules = {
        ("KOSPI", "advance"): (0.0, None),
        ("KOSPI", "decline"): (0.0, None),
        ("KOSPI", "unchanged"): (0.0, None),
        ("KOSPI", "limit_up"): (0.0, None),
        ("KOSPI", "limit_down"): (0.0, None),
        ("KOSPI", "trading_value"): (0.0, None),
        ("KOSPI", "trin"): (0.1, 10.0),
        ("KOSDAQ", "advance"): (0.0, None),
        ("KOSDAQ", "decline"): (0.0, None),
        ("KOSDAQ", "unchanged"): (0.0, None),
        ("DXY", "idx"): (70.0, 130.0),
        ("UST2Y", "yield"): (0.0, 20.0),
        ("UST10Y", "yield"): (0.0, 20.0),
        ("KR3Y", "yield"): (0.0, 20.0),
        ("KR10Y", "yield"): (0.0, 20.0),
        # 실질금리(TIPS10Y)는 0~10% 범위 내에서만 유효한 값으로 본다.
        ("TIPS10Y", "yield"): (0.0, 10.0),
        ("VKOSPI", "idx"): (VKOSPI_LOWEST, VKOSPI_HIGHEST),
        ("2s10s_US", "spread"): (-300.0, 300.0),
        ("2s10s_KR", "spread"): (-300.0, 300.0),
    }

    def add_simple(asset: str, key: str, bundle: SeriesBundle, unit: str = "count") -> None:
        value = _latest(bundle.series)
        change_abs = _change(bundle.series)
        change_pct = _pct_change(bundle.series)
        note_text = note(asset, key)
        if asset == "USD/KRW" and key == "spot" and is_mixed_basis(bundle.source):
            # 마지막 두 값의 기준이 다르다(한쪽은 15:30 KST 값, 한쪽은 일봉 Close). 그 차이는 하루 변화가 아니므로
            # 값은 그대로 두고 변화만 비운다. 어느 쪽이 어느 기준인지는 source 글자가 말한다.
            change_abs = float("nan")
            change_pct = float("nan")
            note_text = _append_note(note_text, "change_basis_mixed")
        bounds = validation_rules.get((asset, key), (None, None))
        if not _validate_range(value, *bounds):
            logger.debug(
                "compute::add_simple :: %s %s out of range (value=%.4f, bounds=%s)",
                asset,
                key,
                value,
                bounds,
            )
            note_text = _append_note(note_text, "range_violation")
            value = float("nan")
            change_abs = float("nan")
            change_pct = float("nan")
        records.append(
            _record(
                ts_kst,
                asset,
                key,
                value,
                unit,
                "1D",
                change_abs,
                change_pct,
                bundle.source,
                bundle.quality,
                bundle.url,
                notes=note_text,
            )
        )

    add_simple("KOSPI", "advance", adv_kospi, unit="issues")
    add_simple("KOSPI", "decline", dec_kospi, unit="issues")
    add_simple("KOSPI", "unchanged", unch_kospi, unit="issues")
    add_simple("KOSDAQ", "advance", adv_kosdaq, unit="issues")
    add_simple("KOSDAQ", "decline", dec_kosdaq, unit="issues")
    add_simple("KOSDAQ", "unchanged", unch_kosdaq, unit="issues")
    add_simple("KOSPI", "limit_up", limit_up, unit="issues")
    add_simple("KOSPI", "limit_down", limit_down, unit="issues")

    trin_value = _latest(trin_series.series)
    trin_note = note("KOSPI", "trin")
    if not np.isnan(trin_value):
        if not _validate_range(trin_value, *validation_rules[("KOSPI", "trin")]):
            trin_note = _append_note(trin_note, "range_violation")
            trin_value = float("nan")
    elif not trin_note:
        trin_note = "upstream_missing:krx_trin"
    records.append(
        _record(
            ts_kst,
            "KOSPI",
            "trin",
            trin_value,
            "ratio",
            "1D",
            float("nan"),
            float("nan"),
            trin_series.source,
            trin_series.quality,
            trin_series.url,
            notes=trin_note,
        )
    )

    trading_note = note("KOSPI", "trading_value")
    trading_value = _latest(turnover.series)
    if not _validate_range(trading_value, *validation_rules[("KOSPI", "trading_value")]):
        trading_note = _append_note(trading_note, "range_violation")
        trading_value = float("nan")
    records.append(
        _record(
            ts_kst,
            "KOSPI",
            "trading_value",
            trading_value,
            "KRW",
            "1D",
            _change(turnover.series),
            _pct_change(turnover.series),
            turnover.source,
            turnover.quality,
            turnover.url,
            notes=trading_note,
        )
    )

    hv30 = rolling_vol(k200.series, 30)
    records.append(
        _record(
            ts_kst,
            "K200",
            "hv30",
            hv30,
            "vol",
            "30D",
            float("nan"),
            float("nan"),
            k200.source,
            k200.quality,
            k200.url,
            notes=note("K200", "hv30"),
        )
    )

    def returns(series: pd.Series, window: int) -> float:
        if len(series) <= window:
            return float("nan")
        return float(series.iloc[-1] / series.iloc[-window - 1] - 1)

    def basis(fut: pd.Series, spot: pd.Series) -> float:
        if fut.empty or spot.empty:
            return float("nan")
        return float(fut.iloc[-1] / spot.iloc[-1] - 1)

    records.extend(
        [
            _record(
                ts_kst,
                "ES",
                "basis",
                basis(es.series, spx.series),
                "ratio",
                "1D",
                float("nan"),
                float("nan"),
                es.source,
                es.quality,
                es.url,
                notes=note("ES", "basis"),
            ),
            _record(
                ts_kst,
                "NQ",
                "basis",
                basis(nq.series, ndx.series),
                "ratio",
                "1D",
                float("nan"),
                float("nan"),
                nq.source,
                nq.quality,
                nq.url,
                notes=note("NQ", "basis"),
            ),
            _record(
                ts_kst,
                "SOX",
                "ret_1w",
                returns(sox.series, 5),
                "return",
                "1W",
                float("nan"),
                float("nan"),
                sox.source,
                sox.quality,
                sox.url,
                notes=note("SOX", "ret_1w"),
            ),
            _record(
                ts_kst,
                "SOX",
                "ret_1m",
                returns(sox.series, 21),
                "return",
                "1M",
                float("nan"),
                float("nan"),
                sox.source,
                sox.quality,
                sox.url,
                notes=note("SOX", "ret_1m"),
            ),
        ]
    )

    if "VKOSPI" in raw:
        # 수집이 물어본 날은 값이 없어도 줄을 남긴다. 원천과 주소를 비워 두면 _record가 'KIS'라고 적으므로 미리 채운다.
        vkospi = series_for("VKOSPI", "close")
        vkospi.source = vkospi.source or "krx"
        vkospi.quality = vkospi.quality or "secondary"
        vkospi.url = vkospi.url or VKOSPI_URL
        days = [stamp.date() for stamp in vkospi.series.index[-2:]]
        if len(days) == 1 or (len(days) == 2 and previous_session(days[1]) != days[0]):
            # 바로 앞 거래일의 값이 빠졌으면 그 차이는 하루 변화가 아니다. 값만 남긴다.
            vkospi.series = vkospi.series.iloc[-1:]
            notes_map = {**notes_map, "VKOSPI:idx": _append_note(note("VKOSPI", "idx"), "previous_session_missing")}
        add_simple("VKOSPI", "idx", vkospi, unit="pt")

    add_simple("USD/KRW", "spot", usdkrw, unit="KRW")
    add_simple("DXY", "idx", dxy_series, unit="idx")

    def yield_record(bundle: SeriesBundle, asset: str) -> None:
        key = "yield"
        base_note = note(asset, key)
        value = _latest(bundle.series)
        change_abs = _change(bundle.series)
        change_pct = _pct_change(bundle.series)
        bounds = validation_rules.get((asset, key), (None, None))
        if not _validate_range(value, *bounds):
            base_note = _append_note(base_note, "range_violation")
            value = float("nan")
            change_abs = float("nan")
            change_pct = float("nan")
        records.append(
            _record(
                ts_kst,
                asset,
                key,
                value,
                "pct",
                "1D",
                change_abs,
                change_pct,
                bundle.source,
                bundle.quality,
                bundle.url,
                notes=base_note,
            )
        )

    yield_record(ust2y, "UST2Y")
    yield_record(ust10y, "UST10Y")
    yield_record(kr3y, "KR3Y")
    yield_record(kr10y, "KR10Y")
    # 10년 만기 TIPS(실질금리)도 동일한 로직으로 기록한다.
    yield_record(tips10y, "TIPS10Y")

    def add_spread(
        asset: str,
        key: str,
        long_leg: SeriesBundle,
        long_name: str,
        short_leg: SeriesBundle,
        short_name: str,
    ) -> None:
        """미국/한국 2s10s 스프레드를 계산하고 디버깅 정보를 남긴다."""

        long_latest = _latest(long_leg.series)
        short_latest = _latest(short_leg.series)
        value = float("nan")
        note_text = note(asset, key)
        missing_parts: list[str] = []
        if np.isnan(long_latest):
            missing_parts.append(long_name)
        if np.isnan(short_latest):
            missing_parts.append(short_name)
        if not missing_parts:
            value = (long_latest - short_latest) * 100.0
            _debug_value(f"{asset}:{key}", value, lambda v: abs(v) < 1000)
            note_text = _append_note(note_text, "ok")
        else:
            note_text = _append_note(
                note_text,
                f"upstream_missing:{'|'.join(sorted(missing_parts))}",
            )
        if not _validate_range(value, *validation_rules[(asset, key)]):
            note_text = _append_note(note_text, "range_violation")
            value = float("nan")

        combined_source = "+".join(
            sorted(
                {
                    src
                    for src in [long_leg.source, short_leg.source]
                    if src
                }
            )
        )
        combined_quality = long_leg.quality or short_leg.quality
        combined_url = " ".join(
            [part for part in [long_leg.url, short_leg.url] if part]
        )

        records.append(
            _record(
                ts_kst,
                asset,
                key,
                value,
                "bp",
                "1D",
                float("nan"),
                float("nan"),
                combined_source or long_leg.source,
                combined_quality,
                combined_url,
                notes=note_text,
            )
        )

    add_spread("2s10s_US", "spread", ust10y, "UST10Y", ust2y, "UST2Y")
    add_spread("2s10s_KR", "spread", kr10y, "KR10Y", kr3y, "KR3Y")

    for bundle, asset, unit in [
        (wti, "WTI", "USD"),
        (brent, "Brent", "USD"),
        (gold, "Gold", "USD"),
        (copper, "Copper", "USD"),
        (btc, "BTC", "USD"),
    ]:
        records.append(
            _record(
                ts_kst,
                asset,
                "spot",
                _latest(bundle.series),
                unit,
                "1D",
                _change(bundle.series),
                _pct_change(bundle.series),
                bundle.source,
                bundle.quality,
                bundle.url,
                notes=note(asset, "spot"),
            )
        )

    # BTC-NQ 20일 상관은 두 시계열이 충분해야 계산 가능하므로,
    # NQ가 비어 있으면 NDX로 폴백하여 값 공백을 줄인다.
    btc_returns = np.log(btc.series).diff().dropna()
    nq_returns = np.log(nq.series).diff().dropna()
    ndx_returns = np.log(ndx.series).diff().dropna()
    corr_note = note("BTC", "corr20")
    btc_corr = rolling_corr(btc_returns, nq_returns, 20)
    corr_source = "+".join({src for src in [btc.source, nq.source] if src})
    corr_quality = nq.quality or btc.quality
    corr_url = " ".join([part for part in [btc.url, nq.url] if part])

    if np.isnan(btc_corr):
        fallback_corr = rolling_corr(btc_returns, ndx_returns, 20)
        if not np.isnan(fallback_corr):
            btc_corr = fallback_corr
            corr_note = _append_note(corr_note, "fallback:ndx")
            corr_source = "+".join({src for src in [btc.source, ndx.source] if src})
            corr_quality = ndx.quality or btc.quality
            corr_url = " ".join([part for part in [btc.url, ndx.url] if part])
        else:
            missing_parts: list[str] = []
            if len(btc_returns) < 20:
                missing_parts.append("BTC")
            if len(nq_returns) < 20:
                missing_parts.append("NQ")
            if missing_parts:
                corr_note = _append_note(
                    corr_note,
                    f"upstream_missing:{'|'.join(sorted(set(missing_parts)))}",
                )
    records.append(
        _record(
            ts_kst,
            "BTC",
            "corr20",
            btc_corr,
            "corr",
            "20D",
            float("nan"),
            float("nan"),
            corr_source or btc.source,
            corr_quality or btc.quality,
            corr_url or btc.url,
            notes=corr_note,
        )
    )

    # ts_kst is observation time for downstream freshness checks. The date of
    # the number itself is separate and survives serialization in notes.
    dependencies = {
        ("ES", "basis"): [("ES", "close"), ("SPX", "close")],
        ("NQ", "basis"): [("NQ", "close"), ("NDX", "close")],
        ("2s10s_US", "spread"): [("UST10Y", "yield"), ("UST2Y", "yield")],
        ("2s10s_KR", "spread"): [("KR10Y", "yield"), ("KR3Y", "yield")],
        ("BTC", "corr20"): [("BTC", "close"),
                           ("NDX" if "fallback:ndx" in corr_note else "NQ", "close")],
    }
    close_keys = {"idx", "spot", "hv30", "ret_1w", "ret_1m"}
    for row in records:
        asset, key = row["asset"], row["key"]
        field = "close" if key in close_keys and asset != "DXY" else key
        legs = dependencies.get((asset, key), [(asset, field)])
        dates = [consumed_dates.get((a, f)) for a, f in legs]
        known = all(day is not None for day in dates)
        same_date = known and len(set(dates)) == 1
        day = dates[0] if same_date else None
        row["notes"] = bind_note(row.get("notes", ""), day)
        if day is None:
            row["notes"] += ";freshness=SOURCE_DATE_UNKNOWN"
        else:
            age = (ts.date() - day).days
            row["notes"] += ";source_age_calendar_days=" + str(age)
            row["notes"] += ";freshness=" + ("PRIOR_DATE_REFERENCE" if age > 0 else "SOURCE_DATE_MATCHES_COLLECTION_DATE")
        if known and not same_date:
            row["notes"] += ";source_dates_mixed=" + "|".join(str(d) for d in dates)
        if any(d is not None and d > ts.date() for d in dates):
            row["value"] = None
            row["change_abs"] = None
            row["change_pct"] = None
            row["notes"] += ";future_source_date_rejected"
    return records


def check_coverage(records: Iterable[Dict]) -> float:
    filled = {
        f"{row.get('asset')}:{row.get('key')}"
        for row in records
        if row.get("value") not in (None, "")
    }
    return len(filled.intersection(set(REQUIRED_KEYS))) / max(1, len(REQUIRED_KEYS))
