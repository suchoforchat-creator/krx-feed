"""미국 2년/10년/10년 TIPS 국채 수익률 수집기(v5+TIPS).

요구 사항
------------
* 선물 프록시(ZT/ZN)는 사용하지 않고 FRED → 재무부 표 → MarketWatch 순으로 시도한다.
* 재무부 표(2026-12-08 수정): 2026-12-01 재무부 금리 페이지 개편 뒤 TextView HTML에는 표 행이
  없다(화면 스크립트가 따로 불러 그린다). 그래서 같은 표를 내려주는 CSV를 먼저 읽는다.
  ① CSV 세 곳(이번 달 · 연도 보관 · 옛 내려받기 주소 — 옛 주소는 개편 뒤 하루 늦게 갱신되는
  것이 관측됨) 가운데 가장 최근 날짜를 쓰고, 같은 날짜에 빠진 만기는 다른 CSV에서 채운다.
  ② CSV가 모두 실패할 때만 옛 TextView HTML을 읽는다. 연도는 조회 날짜 범위와 겹치는 해만
  부른다(연초에만 전년도). 결과 행의 source·quality·notes 표기는 개편 전과 같고, url 은
  TextView 주소 그대로이되 연도는 원천일의 연도다.
* 모든 네트워크 요청은 공통 헤더(User-Agent, Accept-Language, Referer)를 사용하고,
  최대 2회 재시도(총 3회)와 2초→6초 지수 백오프를 적용한다.
* 성공·실패 여부와 파싱 세부 내용은 ``logger.debug``를 통해 출력해 초심자가 직접
  디버깅할 수 있게 했다.
* 값은 퍼센트 단위(예: ``4.21``)이며 0~10% 범위를 벗어나면 ``range_violation``으로
  처리한다.
"""

from __future__ import annotations

import csv
import io
import logging
import time
from dataclasses import dataclass
from datetime import date, datetime, timedelta, time as dtime
from typing import Dict, List, Tuple

import pandas as pd
import requests

from ..utils import KST
from ..source_dates import bind_note, quote_day


logger = logging.getLogger(__name__)


FRED_URL = "https://fred.stlouisfed.org/graph/fredgraph.csv?id={series_id}"
TREASURY_TEXTVIEW_URL = (
    "https://home.treasury.gov/resource-center/data-chart-center/interest-rates/"
    "TextView?type=daily_treasury_yield_curve&field_tdr_date_value={year}"
)
TREASURY_REAL_TEXTVIEW_URL = (
    "https://home.treasury.gov/resource-center/data-chart-center/interest-rates/"
    "TextView?type=daily_treasury_real_yield_curve&field_tdr_date_value={year}"
)
TREASURY_BASE_URL = "https://home.treasury.gov/resource-center/data-chart-center/interest-rates/"
# 재무부 표의 내려받기 주소(2026-12-01 개편 뒤). 위 TextView 주소는 결과 행의 url 표기와
# 마지막 대안(옛 HTML)에만 쓴다.
TREASURY_TABLE_SOURCES = {
    "nominal": {
        "current_month": TREASURY_BASE_URL + "current-month/par-yield-curve/csv/current-month.csv",
        "archive": TREASURY_BASE_URL + "daily-treasury-rate-archives/par-yield-curve-rates-{year}.csv",
        "legacy_csv": (
            TREASURY_BASE_URL
            + "daily-treasury-rates.csv/{year}/all?type=daily_treasury_yield_curve"
            + "&field_tdr_date_value={year}&page=&_format=csv"
        ),
        "html": TREASURY_TEXTVIEW_URL,
    },
    "real": {
        "current_month": TREASURY_BASE_URL + "current-month/par-real-yield-curve/csv/current-month.csv",
        "archive": TREASURY_BASE_URL + "daily-treasury-rate-archives/par-real-yield-curve-rates-{year}.csv",
        "legacy_csv": (
            TREASURY_BASE_URL
            + "daily-treasury-rates.csv/{year}/all?type=daily_treasury_real_yield_curve"
            + "&field_tdr_date_value={year}&page=&_format=csv"
        ),
        "html": TREASURY_REAL_TEXTVIEW_URL,
    },
}
MARKETWATCH_URLS = {
    "UST2Y": "https://www.marketwatch.com/investing/bond/tmubmusd02y",
    "UST10Y": "https://www.marketwatch.com/investing/bond/tmubmusd10y",
    # TIPS 10Y(실질금리) 보조 소스. 페이지 구조가 바뀔 수 있어 실패 시 디버그 로그를 남깁니다.
    "TIPS10Y": "https://www.marketwatch.com/investing/bond/tips10y",
}
DEFAULT_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/123.0 Safari/537.36"
    ),
    "Accept-Language": "en-US,en;q=0.9",
    "Referer": "https://www.marketwatch.com/",
}


@dataclass
class YieldFrame:
    """파이프라인에서 기대하는 DataFrame과 디버깅 노트를 묶어둔다."""

    frame: pd.DataFrame
    note: str


class USTYieldCollector:
    """미국 2Y/10Y/TIPS10Y 수익률을 순차적으로 수집한다."""

    SERIES_IDS = {"UST2Y": "DGS2", "UST10Y": "DGS10", "TIPS10Y": "DFII10"}

    def __init__(self, session: requests.Session | None = None, timeout: int = 30) -> None:
        self._session = session or requests.Session()
        self._session.headers.update(DEFAULT_HEADERS)
        self._timeout = timeout
        self._source_dates = {}

    # ------------------------------------------------------------------
    # 공통 디버그 로거. context 이름과 키워드 인수를 찍어준다.
    # ------------------------------------------------------------------
    def _debug(self, context: str, **extra: object) -> None:
        if logger.isEnabledFor(logging.DEBUG):
            logger.debug("USTYieldCollector::%s %s", context, extra)

    # ------------------------------------------------------------------
    # 공통 요청 헬퍼: 최대 2회 재시도(총 3회), 2초→6초 백오프.
    # ------------------------------------------------------------------
    def _request(self, url: str) -> requests.Response | None:
        delays = [0, 2, 6]
        for attempt, delay in enumerate(delays, start=1):
            if delay:
                self._debug("request_sleep", url=url, delay=delay, attempt=attempt)
                time.sleep(delay)
            try:
                response = self._session.get(url, timeout=self._timeout)
                response.raise_for_status()
                self._debug("request_success", url=url, attempt=attempt)
                return response
            except Exception as exc:  # pragma: no cover - 네트워크 예외
                self._debug("request_failed", url=url, attempt=attempt, error=str(exc))
        return None

    # ------------------------------------------------------------------
    # 1) FRED CSV 파서: 최근 7영업일 내에서 유효한 값을 찾는다.
    # ------------------------------------------------------------------
    def _fetch_fred(self, series_id: str) -> Tuple[float | None, str | None]:
        url = FRED_URL.format(series_id=series_id)
        response = self._request(url)
        if response is None:
            return None, None

        reader = list(csv.DictReader(io.StringIO(response.text)))
        for row in reversed(reader[-7:] or reader):
            raw_value = (row.get(series_id) or "").strip()
            if not raw_value or raw_value in {"NaN", "."}:
                continue
            try:
                value = float(raw_value)
            except ValueError:
                self._debug("fred_value_error", row=row)
                continue
            if 0 < value < 10:
                self._debug("fred_success", series=series_id, value=value)
                self._source_dates[("fred", series_id)] = quote_day(row.get("DATE") or row.get("observation_date"))
                return value, url
            self._debug("fred_range_violation", series=series_id, value=value)
        return None, None

    # ------------------------------------------------------------------
    # 2) 재무부 표: 연도·단계·일자 후퇴 로직 포함(2026-12-08 CSV 우선으로 바꿈).
    # ------------------------------------------------------------------
    def _treasury_tiers(self, kind: str, year: int, target: date) -> List[List[Tuple[str, str]]]:
        """연도 하나에서 부를 주소를 단계별로 돌려준다. 앞 단계에서 값을 찾으면 뒤 단계는 부르지 않는다.

        1단계: CSV 세 곳(이번 달 → 연도 보관 → 옛 내려받기). 셋 중 가장 최근 날짜를 쓴다.
        2단계: 옛 TextView HTML(개편 전 경로. 지금은 표 행이 없어 CSV가 모두 실패할 때만 부른다).
        """
        sources = TREASURY_TABLE_SOURCES[kind]
        first: List[Tuple[str, str]] = []
        if year == target.year:
            first.append(("csv", sources["current_month"]))
        first.append(("csv", sources["archive"].format(year=year)))
        first.append(("csv", sources["legacy_csv"].format(year=year)))
        return [first, [("html", sources["html"].format(year=year))]]

    @staticmethod
    def _treasury_years(target: date, max_days_back: int) -> List[int]:
        """조회 날짜 범위(target - max_days_back ~ target)와 겹치는 연도만 부른다(연초에만 전년도)."""
        earliest = target - timedelta(days=max_days_back)
        return sorted({target.year, earliest.year}, reverse=True)

    def _treasury_tables(self, mode: str, url: str) -> List[pd.DataFrame]:
        """주소 하나를 읽어 표 후보를 돌려준다. 실패하면 빈 목록(다음 주소로 넘어간다)."""
        response = self._request(url)
        if response is None:
            return []
        text = response.text or ""
        if mode == "csv":
            if text.lstrip().startswith("<"):
                # CSV 자리에 HTML(오류·안내 화면)이 오면 표로 읽지 않는다.
                self._debug("treasury_csv_not_csv", url=url)
                return []
            try:
                tables = [pd.read_csv(io.StringIO(text))]
            except Exception as exc:  # pragma: no cover - CSV 구조 변경 대비
                self._debug("treasury_csv_error", url=url, error=str(exc))
                return []
        else:
            try:
                tables = pd.read_html(io.StringIO(text))
            except Exception as exc:  # pragma: no cover - HTML 구조 변경 대비
                self._debug("treasury_read_html_error", url=url, error=str(exc))
                return []
        normalized = []
        for table in tables:
            table = table.copy()
            table.columns = [str(col).strip().lstrip("﻿") for col in table.columns]
            normalized.append(table)
        return normalized

    def _treasury_latest_row(
        self,
        kind: str,
        target: date,
        columns: Dict[str, str],
        max_days_back: int,
        low: float,
    ) -> Tuple[date | None, Dict[str, float]]:
        """target부터 max_days_back일 안에서 값이 있는 가장 최근 날짜의 행을 고른다.

        한 단계 안의 주소(CSV 세 곳)는 모두 읽어 가장 최근 날짜를 쓴다. 같은 날짜면 앞 주소의
        값을 쓰고, 앞 주소에 없던 만기만 같은 날짜의 뒤 주소에서 채운다(원천일은 그대로).
        값 범위는 low < 값 < 10. 결과 행을 만드는 _build_frame 은 별도로 0 < 값 < 10 을 요구한다
        (개편 전부터의 제한 — 실질금리 0 이하는 최종 행에서 빠진다).
        """
        for year in self._treasury_years(target, max_days_back):
            for tier in self._treasury_tiers(kind, year, target):
                best_day: date | None = None
                best_values: Dict[str, float] = {}
                best_urls: Dict[str, str] = {}
                for mode, url in tier:
                    candidate = None
                    for table in self._treasury_tables(mode, url):
                        if "Date" in table.columns and all(col in table.columns for col in columns):
                            candidate = table
                            break
                    if candidate is None:
                        self._debug(f"{kind}_treasury_no_table", url=url)
                        continue
                    candidate = candidate.copy()
                    candidate["Date"] = pd.to_datetime(candidate["Date"], errors="coerce")
                    candidate = candidate.dropna(subset=["Date"]).set_index("Date")
                    for offset in range(0, max_days_back + 1):
                        day = target - timedelta(days=offset)
                        if best_day is not None and day < best_day:
                            break  # 앞 주소가 이미 더 최근 날짜를 찾았다
                        if best_day is not None and day == best_day and len(best_values) == len(columns):
                            break  # 같은 날짜이고 빠진 만기가 없다
                        try:
                            row = candidate.loc[pd.Timestamp(day)]
                        except KeyError:
                            continue
                        if isinstance(row, pd.DataFrame):
                            row = row.iloc[0]
                        values: Dict[str, float] = {}
                        for column, asset in columns.items():
                            try:
                                value = float(row[column])
                            except (TypeError, ValueError):
                                self._debug(f"{kind}_treasury_value_error", url=url, column=column)
                                continue
                            if low < value < 10:
                                values[asset] = value
                            else:
                                self._debug(f"{kind}_treasury_range_violation", column=column, value=value)
                        if not values:
                            continue
                        if best_day is not None and day == best_day:
                            for asset, value in values.items():  # 같은 날짜: 빠진 만기만 채운다
                                if asset not in best_values:
                                    best_values[asset] = value
                                    best_urls[asset] = url
                        else:
                            best_day, best_values = day, values
                            best_urls = {asset: url for asset in values}
                        break
                if best_day is not None:
                    self._debug(
                        f"{kind}_treasury_success",
                        urls=best_urls,
                        days_back=(target - best_day).days,
                        values={k: round(v, 4) for k, v in best_values.items()},
                    )
                    return best_day, best_values
        return None, {}

    def _fetch_treasury_textview(self, target: date) -> Dict[str, float]:
        day, result = self._treasury_latest_row(
            "nominal", target, {"2 Yr": "UST2Y", "10 Yr": "UST10Y"}, max_days_back=5, low=0
        )
        for asset in result:
            self._source_dates[("treasury", asset)] = day
        return result

    # ------------------------------------------------------------------
    # TIPS(실질금리) 전용 재무부 표.
    # 실패해도 호출부에서 다음 폴백(MarketWatch)으로 넘어가므로
    # 여기서는 빈 dict만 반환한다.
    # ------------------------------------------------------------------
    def _fetch_treasury_real_textview(self, target: date) -> Dict[str, float]:
        # TIPS는 음수가 나올 수 있으므로 -10~10 범위를 허용한다. 영업일·휴일을 고려해 최대 7일 탐색.
        day, result = self._treasury_latest_row(
            "real", target, {"10 YR": "TIPS10Y"}, max_days_back=7, low=-10
        )
        for asset in result:
            self._source_dates[("treasury_real", asset)] = day
        return result

    # ------------------------------------------------------------------
    # 3) MarketWatch HTML 파서: CSS 셀렉터 여러 개를 시도한다.
    # ------------------------------------------------------------------
    def _fetch_marketwatch(self, asset: str) -> Tuple[float | None, str | None]:
        url = MARKETWATCH_URLS[asset]
        response = self._request(url)
        if response is None:
            return None, None

        try:
            import bs4  # type: ignore
        except Exception:  # pragma: no cover
            self._debug("marketwatch_missing_bs4")
            return None, None

        soup = bs4.BeautifulSoup(response.text, "lxml")
        candidates = [
            soup.select_one("bg-quote.value"),
            soup.select_one("meta[name='price']"),
        ]
        for node in candidates:
            if node is None:
                continue
            text = node.get("content") if node.name == "meta" else node.text
            if not text:
                continue
            cleaned = text.strip().replace("%", "").replace(",", "")
            try:
                value = float(cleaned)
            except ValueError:
                self._debug("marketwatch_value_error", asset=asset, raw=text)
                continue
            if 0 < value < 10:
                self._debug("marketwatch_success", asset=asset, value=value)
                return value, url
            self._debug("marketwatch_range_violation", asset=asset, value=value)
        return None, None

    # ------------------------------------------------------------------
    # 공통 프레임 생성기. notes는 빈 문자열이 되지 않도록 기본값을 준다.
    # ------------------------------------------------------------------
    def _build_frame(
        self,
        *,
        asset: str,
        value: float | None,
        source: str,
        url: str,
        quality: str,
        note: str,
        target: date,
    ) -> YieldFrame:
        date_key = self.SERIES_IDS[asset] if source == "fred" else asset
        day = self._source_dates.get((source, date_key))
        note = bind_note(note, day)
        ts = datetime.combine(day, dtime(), tzinfo=KST) if day else datetime.now(KST)
        if value is None:
            return YieldFrame(frame=pd.DataFrame(), note=note)
        if not 0 < float(value) < 10:
            self._debug("build_frame_range_violation", asset=asset, value=value)
            return YieldFrame(
                frame=pd.DataFrame(),
                note=f"range_violation:{url},0-10pct",
            )

        frame = pd.DataFrame(
            {
                "ts_kst": [ts],
                "asset": [asset],
                "field": ["yield"],
                "value": [float(value)],
                "unit": ["pct"],
                "window": ["1D"],
                "source": [source],
                "quality": [quality],
                "url": [url],
                "notes": [note or "ok"],
            }
        )
        return YieldFrame(frame=frame, note=note or "ok")

    # ------------------------------------------------------------------
    # 외부 호출 진입점.
    # ------------------------------------------------------------------
    def collect(self, target: date) -> Tuple[Dict[str, pd.DataFrame], Dict[str, str]]:
        self._source_dates = {}
        frames: Dict[str, pd.DataFrame] = {}
        notes: Dict[str, str] = {}

        treasury_values = self._fetch_treasury_textview(target)
        treasury_real_values = self._fetch_treasury_real_textview(target)

        for asset, series_id in self.SERIES_IDS.items():
            note_text = ""
            value: float | None
            source = ""
            url = ""
            quality = "secondary"

            # 1) FRED 시도
            value, url = self._fetch_fred(series_id)
            if value is not None and url is not None:
                source = "fred"
                note_text = "ok:fred"
            else:
                # 2) 재무부 TextView 값 활용
                if asset in treasury_values:
                    value = treasury_values[asset]
                    # 주소의 연도는 원천일의 연도(연초에 전년도 값을 쓰면 전년도 표를 가리킨다).
                    day = self._source_dates.get(("treasury", asset))
                    url = TREASURY_TEXTVIEW_URL.format(year=day.year if day else target.year)
                    source = "treasury"
                    quality = "final"
                    note_text = "fallback:treasury"
                elif asset in treasury_real_values:
                    value = treasury_real_values[asset]
                    day = self._source_dates.get(("treasury_real", asset))
                    url = TREASURY_REAL_TEXTVIEW_URL.format(year=day.year if day else target.year)
                    source = "treasury_real"
                    quality = "final"
                    note_text = "fallback:treasury_real"
                else:
                    # 3) MarketWatch HTML 파싱
                    value, url = self._fetch_marketwatch(asset)
                    if value is not None and url is not None:
                        source = "marketwatch"
                        note_text = "fallback:marketwatch"

            if value is None or url is None:
                failure_url = FRED_URL.format(series_id=series_id)
                notes[f"{asset}:yield"] = f"parse_failed:{failure_url},all_sources_failed"
                self._debug("collect_failure", asset=asset)
                continue

            frame_bundle = self._build_frame(
                asset=asset,
                value=value,
                source=source,
                url=url,
                quality=quality,
                note=note_text,
                target=target,
            )
            if frame_bundle.note:
                notes[f"{asset}:yield"] = frame_bundle.note
            if not frame_bundle.frame.empty:
                frames[asset] = frame_bundle.frame

        return frames, notes
