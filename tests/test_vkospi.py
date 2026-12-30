"""VKOSPI 수집: 요청 꼴, 날짜 규칙, 실패해도 다른 지표를 막지 않는 것. 네트워크를 쓰지 않는다."""
from datetime import date, datetime
import json
from pathlib import Path
from zoneinfo import ZoneInfo

import pandas as pd
import pytest
import requests

import pipeline
import update_history
from src import compute
from src.session_inputs import history_raw_as_of
from src.source_dates import note_date
from src.sources import vkospi
from tests.test_core_collection_integration import prepare

KST = ZoneInfo("Asia/Seoul")
MORNING = datetime(2026, 11, 16, 7, 31, tzinfo=KST)   # 월요일 아침: 끝난 장은 11/13
EVENING = datetime(2026, 11, 16, 16, 6, tzinfo=KST)   # 같은 날 저녁: 11/16 종가가 나온 뒤
ROWS = {"output": [
    {"TRD_DD": "2026/11/13", "CLSPRC_IDX": "53.18", "FLUC_TP_CD": "2", "CMPPREVDD_IDX": "-0.75"},
    {"TRD_DD": "2026/11/12", "CLSPRC_IDX": "53.93"},
    {"TRD_DD": "2026/11/11", "CLSPRC_IDX": "50.00"},
]}
TODAY = {"TRD_DD": "2026/11/16", "CLSPRC_IDX": "49.10"}


class Client:
    def __init__(self, payload=None, error=None):
        self.payload, self.error, self.calls = payload, error, []

    def fetch_json(self, menu_id, bld, params):
        self.calls.append((menu_id, bld, params))
        if self.error is not None:
            raise self.error
        return self.payload


def rows(*extra):
    return {"output": list(extra) + ROWS["output"]}


def test_one_request_with_the_index_code_and_window():
    client = Client(ROWS)
    frame, review = vkospi.collect(MORNING, client=client)
    assert len(client.calls) == 1
    menu, bld, params = client.calls[0]
    assert (menu, bld) == (vkospi.MENU_ID, "dbms/MDC/STAT/standard/MDCSTAT01201")
    assert (params["indTpCd"], params["idxIndCd"]) == ("1", "300")
    assert (params["strtDd"], params["endDd"]) == ("20261007", "20261116")
    assert list(frame["value"]) == [50.0, 53.93, 53.18] and set(frame["quality"]) == {"final"}
    assert list(frame["source_date"]) == [date(2026, 11, 11), date(2026, 11, 12), date(2026, 11, 13)]
    assert review["status"] == "OK" and review["source_date"] == "2026-11-13"
    assert review["rows"][-1] == ["2026-11-13", 53.18]
    assert vkospi.note_of(review) == "ok"


@pytest.mark.parametrize("clock,last", [((9, 5), date(2026, 11, 13)), ((15, 59), date(2026, 11, 13)),
                                        ((16, 0), date(2026, 11, 16)), ((17, 20), date(2026, 11, 16))])
def test_todays_row_counts_only_after_the_close_is_out(clock, last):
    seen = datetime(2026, 11, 16, *clock, tzinfo=KST)
    frame, _ = vkospi.collect(seen, client=Client(rows(TODAY)))
    assert frame["source_date"].max() == last
    # 그날 저녁에 받은 그날 값만 final이 아니다.
    assert list(frame.loc[frame["quality"] != "final", "source_date"]) == ([last] if last == seen.date() else [])


def test_blank_rows_and_days_outside_the_calendar_are_skipped():
    frame, review = vkospi.collect(MORNING, client=Client(rows(
        {"TRD_DD": "2026/11/10", "CLSPRC_IDX": "-"}, {"TRD_DD": "2026/11/09", "CLSPRC_IDX": ""},
        {"TRD_DD": "2025/01/02", "CLSPRC_IDX": "20.11"})))
    assert review["row_count"] == 3 and frame["source_date"].min() == date(2026, 11, 11)


@pytest.mark.parametrize("payload,code", [
    ({}, "EMPTY_RESPONSE"), ({"output": []}, "EMPTY_RESPONSE"), ({"output": "LOGOUT"}, "EMPTY_RESPONSE"), ([], "EMPTY_RESPONSE"),
    ({"output": [{"TRD_DD": "2026/11/13", "TDD_CLSPRC": "53.18"}]}, "COLUMNS_CHANGED"),
    (rows({"TRD_DD": "2026/11/17", "CLSPRC_IDX": "40"}), "FUTURE_SOURCE_DATE"),
    (rows({"TRD_DD": "2026/11/14", "CLSPRC_IDX": "40"}), "NON_SESSION_SOURCE_DATE"),
    (rows({"TRD_DD": "11/10", "CLSPRC_IDX": "40"}), "ROW_DATE_INVALID"),
    (rows({"TRD_DD": "2026/13/10", "CLSPRC_IDX": "40"}), "ROW_DATE_INVALID"),
    (rows({"TRD_DD": "2026/11/13", "CLSPRC_IDX": "40"}), "DUPLICATE_DATE_CONFLICT"),
    (rows({"TRD_DD": "2026/11/10", "CLSPRC_IDX": "4,012.31"}), "CLOSE_OUT_OF_RANGE"),
    (rows({"TRD_DD": "2026/11/10", "CLSPRC_IDX": "-40.1"}), "CLOSE_INVALID"),
    ({"output": [{"TRD_DD": "2026/11/13", "CLSPRC_IDX": "-"}]}, "NO_COMPLETED_ROW"),
])
def test_an_answer_that_does_not_fit_is_dropped_whole(payload, code):
    frame, review = vkospi.collect(MORNING, client=Client(payload))
    assert frame.empty and review["status"] == "UNAVAILABLE" and review["reason_code"] == code
    assert vkospi.note_of(review) == "unavailable:" + code


def http_error(status):
    response = requests.Response()
    response.status_code = status
    return requests.HTTPError("SECRET", response=response)


@pytest.mark.parametrize("error,code", [
    (requests.Timeout("SECRET"), "NETWORK_TIMEOUT"), (requests.ConnectionError("SECRET"), "NETWORK_ERROR"),
    (http_error(403), "ACCESS_RESTRICTED"), (http_error(502), "HTTP_NOT_OK"),
    (requests.exceptions.JSONDecodeError("SECRET", "LOGOUT", 0), "NOT_JSON"),
    (RuntimeError("SECRET"), "UNEXPECTED_RuntimeError")])
def test_failures_become_a_code_without_text_or_retry(error, code):
    client = Client(error=error)
    frame, review = vkospi.collect(MORNING, client=client)
    assert frame.empty and review["reason_code"] == code and len(client.calls) == 1
    assert "SECRET" not in json.dumps(review)


def core_frame(days=("2026-11-12", "2026-11-13")):
    return pd.DataFrame([{"ts_kst": pd.Timestamp(day + "T15:30:00+09:00"), "source_date": date.fromisoformat(day),
                          "field": "close", "value": 100.0 + i, "source": "fixture", "quality": "final",
                          "url": "https://example.invalid", "notes": ""} for i, day in enumerate(days)])


def record(records):
    found = [r for r in records if (r["asset"], r["key"]) == ("VKOSPI", "idx")]
    assert len(found) == 1
    return found[0]


def test_record_has_value_change_and_source_date():
    frame, review = vkospi.collect(EVENING, client=Client(rows(TODAY)))
    row = record(compute.compute_records(EVENING, {"KOSPI": core_frame(), "VKOSPI": frame},
                                         {"VKOSPI:idx": vkospi.note_of(review)}))
    assert row["value"] == 49.10 and row["unit"] == "pt" and row["source"] == "krx" and row["quality"] == "secondary"
    assert row["change_abs"] == pytest.approx(-4.08, abs=1e-6) and row["change_pct"] == pytest.approx(49.10 / 53.18 - 1, abs=1e-6)
    assert note_date(row["notes"]) == date(2026, 11, 16) and row["notes"].startswith("ok;")


@pytest.mark.parametrize("settings", ["430", 430, ["x"], {"lookback_days": "many"}, {"lookback_days": None}])
def test_a_badly_written_setting_stays_inside(settings):
    frame, review = vkospi.collect(MORNING, client=Client(ROWS), settings=settings)
    assert frame.empty and review["reason_code"].startswith("UNEXPECTED_")


def test_a_wider_window_is_only_a_setting():
    client = Client(ROWS)
    vkospi.collect(MORNING, client=client, settings={"lookback_days": 430})
    assert client.calls[0][2]["strtDd"] == "20250912" and len(client.calls) == 1


def test_a_gap_before_the_last_day_leaves_the_change_blank():
    gap = {"output": [TODAY] + ROWS["output"][1:]}      # 11/13이 빠졌다
    frame, _ = vkospi.collect(EVENING, client=Client(gap))
    row = record(compute.compute_records(EVENING, {"KOSPI": core_frame(), "VKOSPI": frame}, {"VKOSPI:idx": "ok"}))
    assert row["value"] == 49.10 and row["change_abs"] is None and row["change_pct"] is None
    assert "previous_session_missing" in row["notes"] and note_date(row["notes"]) == date(2026, 11, 16)
    alone, _ = vkospi.collect(EVENING, client=Client({"output": [TODAY]}))
    row = record(compute.compute_records(EVENING, {"KOSPI": core_frame(), "VKOSPI": alone}, {"VKOSPI:idx": "ok"}))
    assert row["value"] == 49.10 and row["change_abs"] is None and "previous_session_missing" in row["notes"]


def test_a_missing_answer_leaves_a_blank_row_with_the_reason():
    row = record(compute.compute_records(MORNING, {"KOSPI": core_frame(), "VKOSPI": pd.DataFrame()},
                                         {"VKOSPI:idx": "unavailable:ACCESS_RESTRICTED"}))
    assert row["value"] is None and row["source"] == "krx" and row["url"] == vkospi.URL and row["quality"] == "secondary"
    assert "previous_session_missing" not in row["notes"]
    assert "unavailable:ACCESS_RESTRICTED" in row["notes"] and "source_date=UNKNOWN" in row["notes"]
    assert not [r for r in compute.compute_records(MORNING, {"KOSPI": core_frame()}, {}) if r["asset"] == "VKOSPI"]


def upsert(tmp_path, now, target, frame, note="ok"):
    raw = {"KOSPI": core_frame(("2026-11-12", "2026-11-13", "2026-11-16")),
           "KOSDAQ": core_frame(("2026-11-12", "2026-11-13", "2026-11-16")), "VKOSPI": frame}
    picked, _ = history_raw_as_of(raw, target)
    pipeline.mark_eod(pd.DataFrame(compute.compute_records(now, picked, {"VKOSPI:idx": note}))).to_csv(tmp_path / "in.csv", index=False)
    update_history.upsert_from_latest(tmp_path / "in.csv", tmp_path / "history.csv", now=now, target_date=target,
                                      require_source_dates=True)
    return pd.read_csv(tmp_path / "history.csv", dtype=str, keep_default_na=False)


def test_history_takes_only_that_sessions_close(tmp_path):
    evening, _ = vkospi.collect(EVENING, client=Client(rows(TODAY)))
    history = upsert(tmp_path, EVENING, date(2026, 11, 13), evening)
    assert list(history["vkospi"]) == ["53.18"]          # 저녁에 받은 11/16 값이 11/13 줄로 새지 않는다
    assert "metric_date.vkospi=2026-11-13" in history.iloc[0]["src_tag"].split("|")
    old = vkospi._frame({date(2026, 11, 12): 53.93})
    nextday = datetime(2026, 11, 17, 7, 31, tzinfo=KST)
    history = upsert(tmp_path, nextday, date(2026, 11, 16), old)
    assert list(history["vkospi"]) == ["53.18", ""]      # 앞날 값을 빌려 채우지 않는다
    assert "vkospi" not in history.iloc[1]["src_tag"]
    history = upsert(tmp_path, nextday, date(2026, 11, 16), evening)
    assert list(history["vkospi"]) == ["53.18", "49.1"]  # 나중에 받으면 채워진다
    history = upsert(tmp_path, nextday, date(2026, 11, 16), pd.DataFrame(), "unavailable:NETWORK_TIMEOUT")
    assert list(history["vkospi"]) == ["53.18", "49.1"]  # 받지 못한 회차가 있던 값을 지우지 않는다


def test_history_column_sits_before_the_tags():
    columns = update_history.HISTORY_COLUMNS
    assert columns[-4:] == ["vix", "vkospi", "src_tag", "quality"] and len(columns) == len(set(columns)) == 26


@pytest.mark.parametrize("answer,value", [(Client(ROWS), 53.18), (Client(error=requests.Timeout("SECRET")), None)])
def test_real_entry_publishes_everything_else_either_way(monkeypatch, tmp_path, answer, value):
    prepare(monkeypatch, tmp_path, now=datetime(2026, 11, 16, 8, tzinfo=KST), phase="0730")
    monkeypatch.setattr(vkospi, "KrxClient", lambda: answer)
    assert pipeline.main() == 0
    assert len(answer.calls) == 1
    latest = pd.read_csv("out/latest.csv")
    row = latest.query("asset == 'VKOSPI' and key == 'idx'").iloc[0]
    history = pd.read_csv("out/history.csv", dtype=str, keep_default_na=False)
    assert history.iloc[-1]["kospi"] == "101.0" and latest.query("asset == 'KOSPI' and key == 'idx'").iloc[0].value == 101
    review = json.loads(Path("debug/0730/vkospi_source.json").read_text(encoding="utf-8"))
    if value is None:
        assert pd.isna(row.value) and "unavailable:NETWORK_TIMEOUT" in row.notes
        assert history.iloc[-1]["vkospi"] == "" and review["status"] == "UNAVAILABLE"
    else:
        assert row.value == value and note_date(row.notes) == date(2026, 11, 13)
        assert history.iloc[-1]["vkospi"] == "53.18" and review["rows"][-1] == ["2026-11-13", 53.18]


def test_year_end_evening_then_new_year_morning(monkeypatch, tmp_path):
    """12/30 16:06(0730 단계)과 1/4 07:31을 잇는다. 그날 값은 latest에 먼저, 이력에는 다음 실행이."""
    def answer(*days):
        return {"output": [{"TRD_DD": day, "CLSPRC_IDX": value} for day, value in days]}
    before = (("2026/12/29", "42.02"), ("2026/12/28", "41.52"))
    evening = datetime(2026, 12, 30, 16, 6, tzinfo=KST)
    prepare(monkeypatch, tmp_path, now=evening, phase="0730", primary_days=("2026-12-28",), target_day="2026-12-29")
    monkeypatch.setattr(vkospi, "KrxClient", lambda: Client(answer(("2026/12/30", "43.10"), *before)))
    assert pipeline.main() == 0
    row = pd.read_csv("out/latest.csv").query("asset == 'VKOSPI'").iloc[0]
    assert (row.value, note_date(row.notes), row.quality) == (43.10, date(2026, 12, 30), "secondary")
    history = pd.read_csv("out/history.csv", dtype=str, keep_default_na=False)
    assert list(zip(history["time_kst"].str[:10], history["vkospi"])) == [("2026-12-29", "42.02")]
    morning = datetime(2027, 1, 4, 7, 31, tzinfo=KST)
    prepare(monkeypatch, tmp_path, now=morning, phase="0730", primary_days=("2026-12-29",), target_day="2026-12-30")
    monkeypatch.setattr(vkospi, "KrxClient", lambda: Client(answer(("2026/12/30", "43.10"), *before)))
    assert pipeline.main() == 0
    row = pd.read_csv("out/latest.csv").query("asset == 'VKOSPI'").iloc[0]
    assert (row.value, note_date(row.notes), row.quality) == (43.10, date(2026, 12, 30), "final")
    history = pd.read_csv("out/history.csv", dtype=str, keep_default_na=False)
    assert list(zip(history["time_kst"].str[:10], history["vkospi"])) == [("2026-12-29", "42.02"), ("2026-12-30", "43.1")]
