"""코스피200 변동성지수(VKOSPI)의 일별 종가.

외국인 수급을 볼 때 함께 보는 선택 지표다. 여기서 무엇이 잘못돼도 다른 지표의 수집과
게시를 막지 않는다: 값이 없으면 빈 칸과 정해 둔 까닭 코드만 남긴다.
원천은 KRX 정보데이터시스템의 '파생 및 기타지수 > 개별지수 시세 추이' 표 하나이고,
실행마다 그 표를 한 번만 부른다(공통 도구가 준비 요청 하나와 자료 요청 하나를 보낸다).
다시 시도하지 않고 다른 사이트로 넘어가지 않는다.
"""
from __future__ import annotations

from datetime import date, datetime, time, timedelta
import json
import math
from pathlib import Path
import re

import pandas as pd
import requests

from ..session_dates import KST, is_session
from ..source_dates import bind_note
from .krx_client import KrxClient


ASSET = "VKOSPI"
MENU_ID = "MDC0201010303"
BLD = "dbms/MDC/STAT/standard/MDCSTAT01201"
INDEX_CODE = {"indTpCd": "1", "idxIndCd": "300"}  # 코스피 200 변동성지수
URL = "https://data.krx.co.kr/contents/MDC/MDI/mdiLoader/index.cmd?menuId=" + MENU_ID
LOOKBACK_DAYS = 40
MAX_LOOKBACK_DAYS = 700
# 파생상품 정규장은 15:45에 끝난다. 16시 앞에 받은 그날 줄은 장중 값일 수 있어 쓰지 않는다.
# 그 뒤에 받은 그날 줄은 종가로 보되, 거래소 표가 확정이라고 알려 주는 것은 아니므로 final이라 적지 않는다.
CLOSE_TIME = time(15, 45)
FINAL_AFTER = time(16, 0)
LOWEST, HIGHEST = 5.0, 200.0


class Rejected(ValueError):
    """이 파일에 적어 둔 까닭 코드만 담는다. 응답 본문이나 주소를 담지 않는다."""


def _day(text):
    match = re.fullmatch(r"(\d{4})[/.-]?(\d{2})[/.-]?(\d{2})", str(text or "").strip())
    if not match:
        raise Rejected("ROW_DATE_INVALID")
    try:
        return date(*map(int, match.groups()))
    except ValueError:
        raise Rejected("ROW_DATE_INVALID") from None


def _close(text):
    text = str(text if text is not None else "").strip().replace(",", "")
    if text in {"", "-"}:
        return None
    if not re.fullmatch(r"\d+(?:\.\d+)?", text):
        raise Rejected("CLOSE_INVALID")
    value = float(text)
    if not math.isfinite(value) or not LOWEST <= value <= HIGHEST:
        raise Rejected("CLOSE_OUT_OF_RANGE")
    return value


def parse_rows(payload, observed_at):
    """{거래일: 종가}. 장이 끝나지 않은 그날 줄은 빼고, 모순되면 통째로 거절한다."""
    rows = payload.get("output") if isinstance(payload, dict) else None
    if not isinstance(rows, list) or not rows:
        raise Rejected("EMPTY_RESPONSE")
    closes = {}
    for row in rows:
        if not isinstance(row, dict) or "TRD_DD" not in row or "CLSPRC_IDX" not in row:
            raise Rejected("COLUMNS_CHANGED")
        day = _day(row["TRD_DD"])
        if day > observed_at.date():
            raise Rejected("FUTURE_SOURCE_DATE")
        close = _close(row["CLSPRC_IDX"])
        if close is None:
            continue
        if day == observed_at.date() and observed_at.time() < FINAL_AFTER:
            continue
        try:
            if not is_session(day):
                raise Rejected("NON_SESSION_SOURCE_DATE")
        except Rejected:
            raise
        except ValueError:
            continue  # 달력이 다루지 않는 옛날 줄은 쓰지 않는다.
        if closes.setdefault(day, close) != close:
            raise Rejected("DUPLICATE_DATE_CONFLICT")
    if not closes:
        raise Rejected("NO_COMPLETED_ROW")
    return closes


def _frame(closes, today=None):
    return pd.DataFrame([{
        "ts_kst": datetime.combine(day, CLOSE_TIME, tzinfo=KST), "source_date": day,
        "asset": ASSET, "field": "close", "value": close, "unit": "pt",
        "source": "krx", "quality": "secondary" if day == today else "final", "url": URL, "notes": bind_note("ok", day),
    } for day, close in sorted(closes.items())])


def collect(observed_at, *, client=None, settings=None):
    """(프레임, 검토 기록)을 돌려준다. 예외를 밖으로 내보내지 않는다(설정이 잘못 적힌 것도)."""
    review = {"schema_version": 1, "asset": ASSET, "supplier": "KRX", "table_requests": 0,
              "row_count": 0, "status": "UNAVAILABLE", "reason_code": None, "rows": []}
    try:
        observed_at = observed_at.astimezone(KST)
        days = min(max(int((settings or {}).get("lookback_days", LOOKBACK_DAYS)), 7), MAX_LOOKBACK_DAYS)
        start = observed_at.date() - timedelta(days=days)
        review.update(observed_at=observed_at.isoformat(), start_date=start.isoformat(),
                      table_requests=1)
        payload = (client or KrxClient()).fetch_json(MENU_ID, BLD, {
            "locale": "ko_KR", **INDEX_CODE, "strtDd": start.strftime("%Y%m%d"),
            "endDd": observed_at.strftime("%Y%m%d"), "share": "1", "money": "1",
            "csvxls_isNo": "false"})
        closes = parse_rows(payload, observed_at)
        review.update(status="OK", row_count=len(closes),
                      source_date=max(closes).isoformat(),
                      rows=[[day.isoformat(), close] for day, close in sorted(closes.items())])
        return _frame(closes, observed_at.date()), review
    except Rejected as exc:
        review["reason_code"] = str(exc)
    except requests.Timeout:
        review["reason_code"] = "NETWORK_TIMEOUT"
    except requests.HTTPError as exc:
        status = getattr(exc.response, "status_code", None)
        review["reason_code"] = "ACCESS_RESTRICTED" if status in (401, 403, 429) else "HTTP_NOT_OK"
    except requests.RequestException as exc:
        # requests는 JSON이 아닌 본문(로그인 요구·점검 화면)도 이 갈래로 알린다.
        review["reason_code"] = "NOT_JSON" if isinstance(exc, ValueError) else "NETWORK_ERROR"
    except Exception as exc:  # 선택 지표 하나가 전체 수집을 멈추게 하지 않는다.
        review["reason_code"] = "UNEXPECTED_" + type(exc).__name__
    return pd.DataFrame(), review


def note_of(review):
    return "ok" if review["status"] == "OK" else "unavailable:" + str(review["reason_code"])


def write_review(path, review):
    """진단 기록이 저장되지 않아도 수집은 계속한다."""
    try:
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(review, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    except OSError:
        pass
