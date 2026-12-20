"""USD/KRW 15:30 KST 값과 미국 지수 빈 종가 보정. 2026-12-16 에 받아 둔 Yahoo 응답만 쓴다(네트워크 없음)."""
from datetime import date, datetime
from pathlib import Path
import json

import numpy as np
import pandas as pd
import pytest

from src import compute
from src.kis import client as kis_client
from src.kis import market
from src.kis.client import KISClient
from src.session_inputs import history_raw_as_of
from src.sources import yahoo_session
from src.utils import KST

FIXTURE = json.loads((Path(__file__).parent / "fixtures" / "yahoo_krw_us_20261216.json").read_text(encoding="utf-8"))
CAPTURED = KST.localize(datetime(2026, 12, 16, 22, 14))
CONFIG = {"kis": {"mode": "simulation"}, "fallback": {
    "indexes": {"KOSPI": "^KS11", "SPX": "^GSPC", "NDX": "^NDX", "SOX": "^SOX"},
    "fx": {"USDKRW": "KRW=X"}}}
DAILY_KWARGS = dict(period="1y", interval="1d", progress=False, auto_adjust=False, threads=False)
INTRADAY_KWARGS = dict(period="5d", interval="30m", progress=False, auto_adjust=False, threads=False)
FX_1530 = "YahooFinance(KRW=X 30m 15:30KST)"
FX_1530_AFTER_DAILY = "YahooFinance(KRW=X 30m 15:30KST / prev daily close)"   # 앞 행은 일봉 Close(혼합)
FX_DAILY = "YahooFinance(KRW=X)"
FX_DAILY_AFTER_1530 = "YahooFinance(KRW=X / prev 30m 15:30KST)"               # 앞 행은 15:30 값(혼합)
FX_1530_AFTER_GAP = "YahooFinance(KRW=X 30m 15:30KST / prev row skips a session)"   # 둘 다 15:30 값, 사이의 거래일 행이 빠짐
FX_DAILY_AFTER_GAP = "YahooFinance(KRW=X / prev row skips a session)"                # 둘 다 일봉, 사이의 거래일 행이 빠짐
HALF_HOUR = pd.Timedelta(minutes=30)


def numbers(values):
    return [np.nan if value is None else float(value) for value in values]


def krw_daily(last_day=None, last_close=None, multi=False):
    """yfinance 일봉 꼴: 시간대 없는 날짜 색인."""
    bars = FIXTURE["krw_1d"]
    frame = pd.DataFrame({"Close": numbers(bars["close"])},
                         index=pd.to_datetime(bars["t"], unit="s"))
    if last_day is not None:
        frame = frame.loc[frame.index <= pd.Timestamp(last_day)].copy()
    if last_close is not None:
        frame.iloc[-1, 0] = last_close
    if multi:
        frame.columns = pd.MultiIndex.from_tuples([("Close", "KRW=X")])
    return frame


def krw_intraday(multi=False, edit=None):
    """yfinance 분봉 꼴: UTC 시간대가 붙은 색인."""
    bars = FIXTURE["krw_30m"]
    series = pd.Series(numbers(bars["close"]), index=pd.to_datetime(bars["t"], unit="s", utc=True))
    if edit is not None:
        series = edit(series)
    frame = pd.DataFrame({"Close": series})
    if multi:
        frame.columns = pd.MultiIndex.from_tuples([("Close", "KRW=X")])
    return frame


def finished_by(now):
    """그 시각까지 '끝난' 30분봉만 남긴다(재생 시험이 나중에 굳은 종가를 미리 쓰지 않게)."""
    limit = pd.Timestamp(now).tz_convert("UTC")
    return lambda series: series[series.index + HALF_HOUR <= limit]


def us_daily(symbol, multi=False):
    bars = FIXTURE["us"][symbol]
    index = (pd.to_datetime(bars["t"], unit="s", utc=True).tz_convert("America/New_York")
             .normalize().tz_localize(None))
    frame = pd.DataFrame({"High": numbers(bars["high"]), "Low": numbers(bars["low"]),
                          "Close": numbers(bars["close"])}, index=index)
    if multi:
        frame.columns = pd.MultiIndex.from_tuples([(name, symbol) for name in frame.columns])
    return frame


class Supplier:
    """yf.download / yf.Ticker 자리만 바꾼다. _yf_history 와 보정 코드는 실제 것을 쓴다."""

    def __init__(self, monkeypatch, *, now=CAPTURED, daily=None, intraday=None, meta=None):
        self.calls = []
        self.ticker_calls = []
        self.daily = daily or {}
        self.intraday = intraday
        self.meta = meta or {}
        monkeypatch.setattr(kis_client, "kst_now", lambda: now)
        monkeypatch.setattr(kis_client.yf, "download", self.download)
        monkeypatch.setattr(kis_client.yf, "Ticker", self.ticker)

    def download(self, symbol, **kwargs):
        self.calls.append((symbol, kwargs))
        if kwargs.get("interval") == "30m":
            assert kwargs == INTRADAY_KWARGS
            if isinstance(self.intraday, Exception):
                raise self.intraday
            return self.intraday() if callable(self.intraday) else self.intraday
        assert kwargs == DAILY_KWARGS
        return self.daily[symbol]

    def ticker(self, symbol):
        self.ticker_calls.append(symbol)
        supplied = self.meta.get(symbol)
        if isinstance(supplied, Exception):
            raise supplied

        class Fake:
            @staticmethod
            def get_history_metadata():
                return supplied
        return Fake()


def by_day(frame):
    return {row.source_date: row for row in frame.itertuples()}


def plain_daily_frame(daily):
    """보정 전 _yf_history 결과(기존 동작)."""
    holder = pytest.MonkeyPatch()
    try:
        holder.setattr(kis_client.yf, "download", lambda symbol, **kwargs: daily)
        return KISClient(CONFIG)._yf_history("KRW=X")
    finally:
        holder.undo()


@pytest.mark.parametrize("multi", [False, True])
def test_1215_usdkrw_is_the_1530_kst_bar_not_yahoo_daily_close(monkeypatch, multi):
    supplier = Supplier(monkeypatch, daily={"KRW=X": krw_daily(multi=multi)}, intraday=krw_intraday(multi=multi))
    client = KISClient(CONFIG)
    before = by_day(plain_daily_frame(krw_daily(multi=multi)))
    assert before[date(2026, 12, 15)].value == pytest.approx(1323.24, abs=0.005)  # 12/16 장후가 본 값

    rows = by_day(client.get_fx_series("USDKRW"))

    fixed = rows[date(2026, 12, 15)]
    assert fixed.value == pytest.approx(1344.28, abs=0.005)
    assert fixed.source == FX_1530
    assert fixed.ts_kst == pd.Timestamp(KST.localize(datetime(2026, 12, 15, 15, 30)))
    expected = {date(2026, 12, 10): 1320.61, date(2026, 12, 11): 1327.58, date(2026, 12, 14): 1322.08,
                date(2026, 12, 15): 1344.28, date(2026, 12, 16): 1349.68}
    for day, value in expected.items():
        assert rows[day].value == pytest.approx(value, abs=0.005)
        # 분봉 범위의 첫 날(12/10)은 앞 행(12/9)이 일봉 Close 라 혼합으로 표시된다.
        assert rows[day].source == (FX_1530_AFTER_DAILY if day == date(2026, 12, 10) else FX_1530)
    # 분봉 범위 밖의 날짜는 손대지 않는다.
    for day in (date(2026, 12, 3), date(2026, 12, 9)):
        assert rows[day].value == before[day].value
        assert rows[day].source == FX_DAILY
    assert sorted(rows) == sorted(before)  # 날짜가 늘거나 줄지 않는다
    info = client.yahoo_paths["KRW=X"]
    assert info["path"] == "intraday_1530"
    assert info["mixed"] == ["2026-12-10"]
    assert info["no_daily_row"] == [] and info["rejected"] == {}
    assert "live_appended" not in info
    assert [kwargs for _, kwargs in supplier.calls] == [DAILY_KWARGS, INTRADAY_KWARGS]


def test_completed_session_history_reads_the_1530_value(monkeypatch):
    Supplier(monkeypatch, daily={"KRW=X": krw_daily()}, intraday=krw_intraday())
    raw = {"USD/KRW": market.fx_series(KISClient(CONFIG), "USDKRW")}
    for target, value in ((date(2026, 12, 15), 1344.28), (date(2026, 12, 16), 1349.68)):
        selected, _ = history_raw_as_of(raw, target)
        bundle = compute._series_from_raw(selected, "USD/KRW", "close")
        assert bundle.source_date == target
        assert float(bundle.series.iloc[-1]) == pytest.approx(value, abs=0.005)
        assert bundle.source == FX_1530
    # 하루 변화도 같은 기준(15:30 끼리)으로 계산된다: 12/15 대비 12/16.
    selected, _ = history_raw_as_of(raw, date(2026, 12, 16))
    series = compute._series_from_raw(selected, "USD/KRW", "close").series
    assert float(series.iloc[-1] - series.iloc[-2]) == pytest.approx(1349.68 - 1344.28, abs=0.01)


def test_morning_run_adds_no_row_and_latest_is_the_previous_session_1530(monkeypatch):
    """12/16 07:31 실행: 일봉은 12/15(진행 중인 봉, 그때 값 1340.16)까지. 그 시각까지 끝난 분봉만 준다.

    '오늘' 줄을 더하지 않는다 — 최신 값은 12/15 의 15:30 값이 되고(예전에는 아침 시각의 값이 12/15 날짜로 적혔다)
    날짜는 늘지 않는다.
    """
    now = KST.localize(datetime(2026, 12, 16, 7, 31))
    daily = krw_daily("2026-12-15", 1340.16)
    Supplier(monkeypatch, now=now, daily={"KRW=X": daily}, intraday=krw_intraday(edit=finished_by(now)))
    client = KISClient(CONFIG)
    before = by_day(plain_daily_frame(daily))
    assert before[date(2026, 12, 15)].value == pytest.approx(1340.16, abs=0.005)
    frame = market.fx_series(client, "USDKRW")
    rows = by_day(frame)
    assert sorted(rows) == sorted(before)
    assert date(2026, 12, 16) not in rows
    assert rows[date(2026, 12, 15)].value == pytest.approx(1344.28, abs=0.005)
    assert rows[date(2026, 12, 15)].source == FX_1530
    latest = compute._series_from_raw({"USD/KRW": frame}, "USD/KRW", "close")
    assert latest.source_date == date(2026, 12, 15) and latest.source == FX_1530
    assert float(latest.series.iloc[-1] - latest.series.iloc[-2]) == pytest.approx(1344.28 - 1322.08, abs=0.01)
    selected, counts = history_raw_as_of({"USD/KRW": frame}, date(2026, 12, 15))
    session = compute._series_from_raw(selected, "USD/KRW", "close")
    assert session.source_date == date(2026, 12, 15)
    assert float(session.series.iloc[-1]) == pytest.approx(1344.28, abs=0.005)
    assert counts["assets"]["USD/KRW"]["excluded_after_target_rows"] == 0
    assert client.yahoo_paths["KRW=X"]["replaced"][-1] == "2026-12-15"


@pytest.mark.parametrize("clock, replaced", [
    ((15, 10, 0), False), ((15, 29, 59), False), ((15, 30, 0), True), ((16, 5, 0), True)])
def test_1500_bar_is_used_only_after_it_has_finished(monkeypatch, clock, replaced):
    now = KST.localize(datetime(2026, 12, 16, *clock))
    Supplier(monkeypatch, now=now, daily={"KRW=X": krw_daily()}, intraday=krw_intraday())
    client = KISClient(CONFIG)
    rows = by_day(client.get_fx_series("USDKRW"))
    today = rows[date(2026, 12, 16)]
    if replaced:
        assert today.source == FX_1530
        assert today.value == pytest.approx(1349.68, abs=0.005)
        assert "2026-12-16" in client.yahoo_paths["KRW=X"]["replaced"]
    else:
        # 진행 중인 날은 일봉 값(그때의 값) 그대로이고, 앞 행(12/15)은 15:30 값이라 혼합으로 표시된다.
        assert today.source == FX_DAILY_AFTER_1530
        assert today.value == pytest.approx(1351.82, abs=0.005)
        assert "2026-12-16" not in client.yahoo_paths["KRW=X"]["replaced"]
        assert "2026-12-16" in client.yahoo_paths["KRW=X"]["mixed"]
    assert rows[date(2026, 12, 15)].source == FX_1530


def without_session_bars(series):
    local = series.index.tz_convert(KST)
    return series[[stamp.time() != yahoo_session.SESSION_BAR_START for stamp in local]]


@pytest.mark.parametrize("intraday, reason", [
    (pd.DataFrame(), "error:ValueError"),
    (RuntimeError("SECRET_DO_NOT_LOG"), "error:RuntimeError"),
    (lambda: krw_intraday(edit=lambda s: s * np.nan), "error:ValueError"),
    (lambda: pd.DataFrame({"Open": [1.0]}, index=pd.to_datetime([0], unit="s", utc=True)), "error:ValueError"),
    (lambda: krw_intraday(edit=lambda s: s.tz_localize(None)), "error:ValueError"),   # 시간대 없는 분봉은 쓰지 않는다
    (lambda: krw_intraday(edit=without_session_bars), None),
])
def test_any_intraday_problem_falls_back_to_existing_daily_close(monkeypatch, intraday, reason):
    Supplier(monkeypatch, daily={"KRW=X": krw_daily()}, intraday=intraday)
    client = KISClient(CONFIG)
    frame = client.get_fx_series("USDKRW")
    pd.testing.assert_frame_equal(frame, plain_daily_frame(krw_daily()))
    info = client.yahoo_paths["KRW=X"]
    assert info["path"] == "daily_close"
    assert info.get("reason") == reason
    assert "SECRET" not in json.dumps(info)


def test_naive_intraday_index_is_refused_by_name():
    naive = krw_intraday()["Close"].tz_localize(None)
    with pytest.raises(ValueError, match="FX_INTRADAY_NAIVE_INDEX"):
        yahoo_session.session_close_points(naive, CAPTURED)


def test_implausible_1530_value_keeps_that_days_daily_close_and_marks_both_neighbours(monkeypatch):
    def spike(series):
        series = series.copy()
        target = pd.Timestamp(KST.localize(datetime(2026, 12, 15, 15, 0)))
        series[series.index == target] = 2000.0
        return series
    Supplier(monkeypatch, daily={"KRW=X": krw_daily()}, intraday=krw_intraday(edit=spike))
    client = KISClient(CONFIG)
    rows = by_day(client.get_fx_series("USDKRW"))
    assert rows[date(2026, 12, 15)].value == pytest.approx(1323.24, abs=0.005)
    assert rows[date(2026, 12, 15)].source == FX_DAILY_AFTER_1530        # 12/14 는 15:30, 12/15 는 일봉
    assert rows[date(2026, 12, 14)].source == FX_1530
    assert rows[date(2026, 12, 16)].source == FX_1530_AFTER_DAILY        # 12/15 는 일봉, 12/16 은 15:30
    info = client.yahoo_paths["KRW=X"]
    assert info["rejected"] == {"2026-12-15": "deviation_or_no_reference"}
    assert info["mixed"] == ["2026-12-10", "2026-12-15", "2026-12-16"]


def small_daily(values, days=("2026-12-14", "2026-12-15", "2026-12-16")):
    stamps = [pd.Timestamp(KST.localize(datetime.fromisoformat(day + "T09:00:00"))) for day in days]
    return pd.DataFrame({"ts_kst": stamps, "source_date": [date.fromisoformat(day) for day in days],
                         "value": list(values), "source": [FX_DAILY] * len(days),
                         "quality": ["secondary"] * len(days), "url": ["u"] * len(days)})


def session_bars(values_by_day):
    index = pd.DatetimeIndex([pd.Timestamp(KST.localize(datetime.fromisoformat(day + "T15:00:00"))) for day in values_by_day])
    return pd.Series(list(values_by_day.values()), index=index.tz_convert("UTC"))


@pytest.mark.parametrize("value, accepted", [
    (1049.99, True), (1050.0, True), (1050.01, False), (950.0, True), (949.99, False)])
def test_five_percent_boundary_is_inclusive(value, accepted):
    assert yahoo_session.within_deviation(value, 1000.0) is accepted
    frame, info = yahoo_session.apply_fx_session_close(
        small_daily([1000.0, 1000.0, 1000.0]), session_bars({"2026-12-16": value}), "KRW=X", CAPTURED)
    assert (info["replaced"] == ["2026-12-16"]) is accepted
    assert frame["value"].iloc[-1] == (value if accepted else 1000.0)


def test_deviation_is_measured_against_the_uncorrected_daily_close_of_the_same_day():
    # 12/15 를 1049 로 바꾼 뒤에도 12/16 의 기준은 12/16 의 보정 전 일봉 Close(1000)다: 1100 은 10% 라 거부.
    frame, info = yahoo_session.apply_fx_session_close(
        small_daily([1000.0, 1000.0, 1000.0]),
        session_bars({"2026-12-15": 1049.0, "2026-12-16": 1100.0}), "KRW=X", CAPTURED)
    assert info["replaced"] == ["2026-12-15"]
    assert info["rejected"] == {"2026-12-16": "deviation_or_no_reference"}
    assert list(frame["value"]) == [1000.0, 1049.0, 1000.0]
    assert list(frame["source"]) == [FX_DAILY, FX_1530_AFTER_DAILY, FX_DAILY_AFTER_1530]


def test_a_session_bar_for_a_date_missing_from_daily_rows_does_not_create_a_row(monkeypatch):
    daily = krw_daily()
    daily = daily.loc[daily.index != pd.Timestamp("2026-12-14")]
    Supplier(monkeypatch, daily={"KRW=X": daily}, intraday=krw_intraday())
    client = KISClient(CONFIG)
    before = by_day(plain_daily_frame(daily))
    rows = by_day(client.get_fx_series("USDKRW"))
    assert sorted(rows) == sorted(before) and date(2026, 12, 14) not in rows
    assert client.yahoo_paths["KRW=X"]["no_daily_row"] == ["2026-12-14"]
    # 12/15 와 12/11 은 둘 다 15:30 값이지만 사이의 거래일(12/14) 행이 없다: 그 차이는 하루 변화가 아니라고 적는다.
    assert rows[date(2026, 12, 15)].source == FX_1530_AFTER_GAP
    assert rows[date(2026, 12, 14 - 3)].source == FX_1530            # 12/11(금) — 앞 행 12/10 과 이어진다
    assert rows[date(2026, 12, 16)].source == FX_1530
    assert "2026-12-15" in client.yahoo_paths["KRW=X"]["mixed"]


def test_weekend_between_two_session_rows_is_not_a_gap():
    assert yahoo_session.skips_krx_session(date(2026, 12, 11), date(2026, 12, 14)) is False    # 금 → 월
    assert yahoo_session.skips_krx_session(date(2026, 12, 14), date(2026, 12, 16)) is True     # 12/15(화) 가 빠짐
    assert yahoo_session.skips_krx_session(date(2026, 12, 24), date(2026, 12, 28)) is False    # 12/25 는 국내 휴장일
    assert yahoo_session.skips_krx_session(date(2099, 1, 4), date(2099, 1, 8)) is True         # 달력 밖 — 알 수 없으면 빠진 것으로


def test_later_run_without_intraday_writes_the_daily_close_for_the_same_date_and_says_so(monkeypatch):
    """앞 회차는 보정됐고 다음 회차는 분봉을 못 받은 경우: 같은 날짜의 값이 회차마다 달라질 수 있다.

    막지는 못한다(이 모듈은 앞 회차를 기억하지 않는다). 대신 어느 길의 값인지는 source 글자로 구분된다.
    """
    first = Supplier(monkeypatch, now=KST.localize(datetime(2026, 12, 16, 16, 5)),
                     daily={"KRW=X": krw_daily()}, intraday=krw_intraday())
    run1 = by_day(KISClient(CONFIG).get_fx_series("USDKRW"))[date(2026, 12, 16)]
    assert len(first.calls) == 2
    Supplier(monkeypatch, now=KST.localize(datetime(2026, 12, 17, 7, 31)),
             daily={"KRW=X": krw_daily()}, intraday=RuntimeError("down"))
    client = KISClient(CONFIG)
    run2 = by_day(client.get_fx_series("USDKRW"))[date(2026, 12, 16)]
    assert run1.source == FX_1530 and run1.value == pytest.approx(1349.68, abs=0.005)
    assert run2.source == FX_DAILY and run2.value == pytest.approx(1351.82, abs=0.005)
    assert client.yahoo_paths["KRW=X"] == {"path": "daily_close", "reason": "error:RuntimeError"}


@pytest.mark.parametrize("bad", [0.0, -5.0, float("inf"), float("nan")])
def test_unusable_same_day_daily_close_rejects_the_day_instead_of_borrowing_another_day(bad):
    # 그날 일봉 값이 쓸 수 없으면 직전 날(1000)을 기준으로 삼지 않는다: 1049 도 받아들이지 않는다.
    frame, info = yahoo_session.apply_fx_session_close(
        small_daily([1000.0, 1000.0, bad]), session_bars({"2026-12-16": 1049.0}), "KRW=X", CAPTURED)
    assert info["replaced"] == [] and info["rejected"] == {"2026-12-16": "deviation_or_no_reference"}
    assert info["path"] == "daily_close"
    assert list(frame["source"]) == [FX_DAILY] * 3


def test_bar_must_be_finished_when_the_intraday_request_starts(monkeypatch):
    """15:29:59 에 분봉 요청을 시작했고 응답 처리가 15:30 을 넘긴 경우: 그 15:00 봉은 끝난 봉으로 치지 않는다."""
    supplier = Supplier(monkeypatch, daily={"KRW=X": krw_daily()}, intraday=krw_intraday())
    clock = iter([KST.localize(datetime(2026, 12, 16, 15, 29, 59))] + [KST.localize(datetime(2026, 12, 16, 15, 30, 40))] * 5)
    monkeypatch.setattr(kis_client, "kst_now", lambda: next(clock))
    client = KISClient(CONFIG)
    rows = by_day(client.get_fx_series("USDKRW"))
    assert rows[date(2026, 12, 16)].source == FX_DAILY_AFTER_1530
    assert "2026-12-16" not in client.yahoo_paths["KRW=X"]["replaced"]
    assert len(supplier.calls) == 2


@pytest.mark.parametrize("source, mixed", [
    (FX_DAILY, False), (FX_1530, False), (FX_1530_AFTER_DAILY, True), (FX_DAILY_AFTER_1530, True),
    (FX_1530_AFTER_GAP, True), (FX_DAILY_AFTER_GAP, True),
    ("YahooFinance(^GSPC meta regular close)", False), ("NaverFinance(KOSPI)", False), ("a / prev b", False), (None, False),
    ("YahooFinance(DX-Y.NYB / prev something else)", False),                      # 야후의 다른 지표에 비슷한 글자
    ("YahooFinance(KRW=X 30m 15:30KST / prev daily close) extra", False),         # 뒤에 다른 말이 붙음
    ("YahooFinance(KRW=X / prev 30m 15:30KST", False)])
def test_is_mixed_basis_reads_only_the_four_exact_forms(source, mixed):
    assert yahoo_session.is_mixed_basis(source) is mixed


def test_fx_helper_never_raises_on_unusable_daily_frame(monkeypatch):
    Supplier(monkeypatch, intraday=krw_intraday())
    client = KISClient(CONFIG)
    broken = pd.DataFrame({"value": [1.0]})
    assert client._fx_session_close("KRW=X", broken) is broken
    assert client.yahoo_paths["KRW=X"] == {"path": "daily_close", "reason": "error:ValueError"}


# ---------------------------------------------------------------- 미국 지수 빈 종가
def us_meta(ticker, **changes):
    meta = dict(FIXTURE["us"][ticker]["meta"])
    meta.update(changes)
    return meta


@pytest.mark.parametrize("symbol, name, price, multi", [
    ("^GSPC", "SPX", 6893.46, False), ("^GSPC", "SPX", 6893.46, True), ("^SOX", "SOX", 8840.187, False)])
def test_1215_empty_last_close_is_filled_from_regular_market_meta(monkeypatch, symbol, name, price, multi):
    supplier = Supplier(monkeypatch, daily={symbol: us_daily(symbol, multi=multi)}, meta={symbol: us_meta(symbol)})
    client = KISClient(CONFIG)
    frame = client.get_index_series(name)
    last = frame.iloc[-1]
    assert last["source_date"] == date(2026, 12, 15)
    assert last["value"] == pytest.approx(price)
    assert last["source"] == f"YahooFinance({symbol} meta regular close)"
    assert set(frame["source"].iloc[:-1]) == {f"YahooFinance({symbol})"}
    assert frame.iloc[-2]["source_date"] == date(2026, 12, 14)
    assert supplier.ticker_calls == [symbol]
    assert client.yahoo_paths[symbol] == {"path": "meta_regular_close", "reason": None, "session": "2026-12-15"}


def test_formatted_meta_timestamp_is_accepted(monkeypatch):
    stamp = pd.Timestamp(FIXTURE["us"]["^GSPC"]["meta"]["regularMarketTime"], unit="s", tz="UTC").tz_convert("America/New_York")
    Supplier(monkeypatch, daily={"^GSPC": us_daily("^GSPC")}, meta={"^GSPC": us_meta("^GSPC", regularMarketTime=stamp)})
    frame = KISClient(CONFIG).get_index_series("SPX")
    assert frame.iloc[-1]["value"] == pytest.approx(6893.46)


DAY = 86400
GSPC_TIME = FIXTURE["us"]["^GSPC"]["meta"]["regularMarketTime"]     # 2026-12-15 16:34:59 뉴욕


@pytest.mark.parametrize("meta, reason", [
    (RuntimeError("SECRET_DO_NOT_LOG"), "error:RuntimeError"),
    (None, "meta_symbol_mismatch"),
    ({}, "meta_symbol_mismatch"),
    (us_meta("^GSPC", symbol="^DJI"), "meta_symbol_mismatch"),
    (us_meta("^GSPC", exchangeTimezoneName="Asia/Seoul"), "meta_timezone_not_us"),
    (us_meta("^GSPC", regularMarketPrice=None), "meta_price_missing"),
    (us_meta("^GSPC", regularMarketPrice=float("nan")), "meta_price_missing"),
    (us_meta("^GSPC", regularMarketTime=None), "meta_time_missing"),
    (us_meta("^GSPC", regularMarketTime=GSPC_TIME - DAY), "meta_time_other_day"),
    (us_meta("^GSPC", regularMarketTime=GSPC_TIME + DAY), "meta_time_other_day"),
    (us_meta("^GSPC", regularMarketTime=GSPC_TIME - 35 * 60 - 1), "meta_time_before_regular_close"),  # 15:59:58
    (us_meta("^GSPC", regularMarketPrice=7100.0), "meta_price_outside_day_range"),
    (us_meta("^GSPC", regularMarketPrice=6800.0), "meta_price_outside_day_range"),
])
def test_unverified_meta_keeps_existing_behaviour(monkeypatch, meta, reason):
    """기존 동작 = 빈 마지막 행을 버려 12/14 가 최신이 된다(12/16 16:05 세대에서 본 그대로)."""
    Supplier(monkeypatch, daily={"^GSPC": us_daily("^GSPC")}, meta={"^GSPC": meta})
    client = KISClient(CONFIG)
    frame = client.get_index_series("SPX")
    assert frame.iloc[-1]["source_date"] == date(2026, 12, 14)
    assert frame.iloc[-1]["value"] == pytest.approx(6984.58, abs=0.005)
    assert set(frame["source"]) == {"YahooFinance(^GSPC)"}
    assert client.yahoo_paths["^GSPC"]["path"] == "daily_close"
    assert client.yahoo_paths["^GSPC"]["reason"] == reason
    assert "SECRET" not in json.dumps(client.yahoo_paths["^GSPC"])


def test_meta_time_in_future_is_rejected(monkeypatch):
    now = KST.localize(datetime(2026, 12, 16, 6, 0))     # 뉴욕 12/15 16:00 — meta 시각(16:34)보다 앞
    Supplier(monkeypatch, now=now, daily={"^GSPC": us_daily("^GSPC")}, meta={"^GSPC": us_meta("^GSPC")})
    client = KISClient(CONFIG)
    assert client.get_index_series("SPX").iloc[-1]["source_date"] == date(2026, 12, 14)
    assert client.yahoo_paths["^GSPC"]["reason"] == "meta_time_in_future"


def test_missing_day_range_is_rejected(monkeypatch):
    daily = us_daily("^GSPC")[["Close"]]
    Supplier(monkeypatch, daily={"^GSPC": daily}, meta={"^GSPC": us_meta("^GSPC")})
    client = KISClient(CONFIG)
    assert client.get_index_series("SPX").iloc[-1]["source_date"] == date(2026, 12, 14)
    assert client.yahoo_paths["^GSPC"]["reason"] == "day_range_missing"


def test_meta_is_not_requested_when_close_exists_or_symbol_is_not_a_us_index(monkeypatch):
    complete = us_daily("^GSPC").iloc[:-1]
    korean = us_daily("^GSPC")                      # 마지막 Close 가 빈 같은 꼴을 국내 지수 심볼로
    supplier = Supplier(monkeypatch, daily={"^GSPC": complete, "^KS11": korean},
                        meta={"^KS11": us_meta("^GSPC", symbol="^KS11")})
    client = KISClient(CONFIG)
    assert client.get_index_series("SPX").iloc[-1]["source_date"] == date(2026, 12, 14)
    assert client.get_index_series("KOSPI").iloc[-1]["source_date"] == date(2026, 12, 14)
    assert supplier.ticker_calls == []
    assert client.yahoo_paths == {}


def test_ndx_is_filled_too(monkeypatch):
    """고정 자료에는 ^NDX 가 없어 ^GSPC 봉에 심볼만 ^NDX 로 바꿔 쓴다(길이 같은지 보는 시험)."""
    supplier = Supplier(monkeypatch, daily={"^NDX": us_daily("^GSPC")}, meta={"^NDX": us_meta("^GSPC", symbol="^NDX")})
    client = KISClient(CONFIG)
    last = client.get_index_series("NDX").iloc[-1]
    assert last["source_date"] == date(2026, 12, 15)
    assert last["source"] == "YahooFinance(^NDX meta regular close)"   # 일봉 Close 가 아니라 정규장 가격 대체값임이 글자로 구분된다
    assert supplier.ticker_calls == ["^NDX"]


def test_regular_close_boundary_is_exactly_1600_new_york(monkeypatch):
    at_1600 = GSPC_TIME - 34 * 60 - 59          # 16:00:00
    for stamp, filled in ((at_1600, True), (at_1600 - 1, False)):
        Supplier(monkeypatch, daily={"^GSPC": us_daily("^GSPC")}, meta={"^GSPC": us_meta("^GSPC", regularMarketTime=stamp)})
        client = KISClient(CONFIG)
        last = client.get_index_series("SPX").iloc[-1]
        assert (last["source_date"] == date(2026, 12, 15)) is filled
        assert client.yahoo_paths["^GSPC"]["path"] == ("meta_regular_close" if filled else "daily_close")


def test_early_close_day_is_not_filled(monkeypatch):
    """조기 폐장일(13:00 종료)에는 meta 시각이 16:00 앞이라 채우지 않는다 — 기존 동작(그 행을 버림)으로 남는다.

    조기 폐장일을 달력으로 가려 채우는 일은 하지 않는다(저장소에 미국 거래 달력이 없다). 한계로 둔다.
    """
    at_1305 = GSPC_TIME - (3 * 3600 + 29 * 60 + 59)   # 13:05:00
    Supplier(monkeypatch, daily={"^GSPC": us_daily("^GSPC")}, meta={"^GSPC": us_meta("^GSPC", regularMarketTime=at_1305)})
    client = KISClient(CONFIG)
    assert client.get_index_series("SPX").iloc[-1]["source_date"] == date(2026, 12, 14)
    assert client.yahoo_paths["^GSPC"]["reason"] == "meta_time_before_regular_close"


def test_meta_after_1600_is_filled_whether_or_not_the_day_closed_early(monkeypatch):
    """거래 달력이 없어 조기 폐장일을 가리지 않는다: meta 시각이 16:00 이후이기만 하면(여기서는 16:05) 채운다.

    조기 폐장일에 야후가 16:00 이후 시각을 붙여 보내면 그 값(그날의 정규장 가격)으로 채워진다는 뜻이다.
    출처 글자는 일봉 Close 가 아니라 정규장 가격 대체값임을 말한다.
    """
    at_1605 = GSPC_TIME - 29 * 60 - 59          # 16:05:00
    Supplier(monkeypatch, daily={"^GSPC": us_daily("^GSPC")}, meta={"^GSPC": us_meta("^GSPC", regularMarketTime=at_1605)})
    client = KISClient(CONFIG)
    last = client.get_index_series("SPX").iloc[-1]
    assert last["source_date"] == date(2026, 12, 15)
    assert last["source"] == "YahooFinance(^GSPC meta regular close)"


def summer_daily():
    index = pd.DatetimeIndex(["2026-07-06", "2026-07-07"])
    return pd.DataFrame({"High": [6010.0, 6050.0], "Low": [5950.0, 5990.0], "Close": [6000.0, np.nan]}, index=index)


@pytest.mark.parametrize("local_time, filled", [("16:00:01", True), ("15:59:59", False)])
def test_summer_time_uses_new_york_local_clock(monkeypatch, local_time, filled):
    """서머타임(EDT, UTC-4) 날짜: 16:00 판정은 뉴욕 현지 시각으로 한다(만든 자료)."""
    stamp = pd.Timestamp("2026-07-07 " + local_time, tz="America/New_York")
    assert stamp.utcoffset().total_seconds() == -4 * 3600
    meta = {"symbol": "^GSPC", "exchangeTimezoneName": "America/New_York",
            "regularMarketPrice": 6020.0, "regularMarketTime": int(stamp.timestamp())}
    Supplier(monkeypatch, now=KST.localize(datetime(2026, 7, 8, 7, 31)), daily={"^GSPC": summer_daily()}, meta={"^GSPC": meta})
    client = KISClient(CONFIG)
    last = client.get_index_series("SPX").iloc[-1]
    assert (last["source_date"] == date(2026, 7, 7)) is filled
    if filled:
        assert last["value"] == pytest.approx(6020.0)
        assert client.yahoo_paths["^GSPC"]["session"] == "2026-07-07"
    else:
        assert last["source_date"] == date(2026, 7, 6)
        assert client.yahoo_paths["^GSPC"]["reason"] == "meta_time_before_regular_close"


def test_a_response_without_the_empty_last_row_never_gains_a_row_from_meta(monkeypatch):
    """마지막 빈 행이 아예 없는 응답: meta 가 더 새 거래일을 말해도 행을 만들지 않고 meta 를 부르지도 않는다."""
    complete = us_daily("^GSPC").iloc[:-1]
    supplier = Supplier(monkeypatch, daily={"^GSPC": complete}, meta={"^GSPC": us_meta("^GSPC")})
    client = KISClient(CONFIG)
    frame = client.get_index_series("SPX")
    assert frame.iloc[-1]["source_date"] == date(2026, 12, 14)
    assert len(frame) == len(complete.dropna(subset=["Close"]).tail(120))
    assert supplier.ticker_calls == [] and client.yahoo_paths == {}


# ---------------------------------------------------------------- 실제 main() 재생(네트워크 없음)
# 운영 회차와 같은 인자로 돌린다(.github/workflows/data-pipeline.yml):
#   07:31 수동·07:47 예약  → --phase 0730 (완료 세션 = 전 거래일)
#   16:05·16:20 수동        → --phase 0730 (오후에도 수동 시작은 phase=0730 — 완료 세션은 여전히 전 거래일)
#   17:17 예약              → --phase 1700 (완료 세션 = 당일)
# 날짜는 인자로 넘긴 기대값을 pipeline.checked_target 이 실제 달력으로 다시 계산해 대조한다.
# 일봉의 마지막 값(그 회차에 진행 중이던 값)의 근거:
#   기록 — 그 회차의 실제 산출물(우리 시장 세대의 최신 원/달러)에 남은 값: 12/16 07:31 → 1340.16, 12/16 16:05 → 1349.80
#   가정 — 기록이 없는 회차(16:20·17:17·11:45)는 가까운 기록값이나 받아 둔 응답의 값(1351.82)을 넣었다.
#           이 시험들이 입증하는 것은 날짜 결정·인자·끝난 분봉의 사용이고, 그 시각의 일봉 값 자체는 아니다.
RECORDED_0731 = 1340.16
RECORDED_1605 = 1349.80
ASSUMED_LATE = 1349.80      # 16:20·17:17 (가정: 16:05 기록값과 같다고 둠)
ASSUMED_1145 = 1351.82      # 11:45 (가정: 받아 둔 응답의 마지막 값)


def replay(monkeypatch, tmp_path, *, now, phase, target_day, primary_days, krw, intraday_edit=None, intraday_error=None):
    """다른 공급자는 기존 통합 시험의 대역을 그대로 쓰고, 환율 길만 실제 코드로 되돌린다. 분봉은 그 시각까지 끝난 봉만."""
    import pipeline
    from tests.test_core_collection_integration import prepare

    real_fx_series = pipeline.market.fx_series
    prepare(monkeypatch, tmp_path, now=now, phase=phase, target_day=target_day, primary_days=primary_days)
    index_download = kis_client.yf.download
    config = dict(CONFIG)

    def download(symbol, **kwargs):
        if symbol != "KRW=X":
            return index_download(symbol, **kwargs)
        if kwargs.get("interval") == "30m":
            assert kwargs == INTRADAY_KWARGS
            if intraday_error is not None:
                raise intraday_error
            cut = finished_by(now)
            return krw_intraday(edit=(lambda s: cut(intraday_edit(s))) if intraday_edit else cut)
        assert kwargs == DAILY_KWARGS
        return krw
    monkeypatch.setattr(kis_client.yf, "download", download)
    monkeypatch.setattr(kis_client, "kst_now", lambda: now)
    monkeypatch.setattr(pipeline, "load_yaml", lambda path: config)
    monkeypatch.setattr(pipeline.market, "fx_series", real_fx_series)
    assert pipeline.completed_session(now, phase).isoformat() == target_day   # 운영과 같은 날짜 결정
    assert pipeline.main() == 0
    latest = pd.read_csv("out/latest.csv")
    spot = latest.loc[(latest.asset == "USD/KRW") & (latest.key == "spot")].iloc[0]
    history = pd.read_csv("out/history.csv", dtype=str, keep_default_na=False)
    return spot, history


def history_row(history, day):
    rows = history.loc[history.time_kst == day + " 15:30:00"]
    assert len(rows) == 1
    return rows.iloc[0]


@pytest.mark.parametrize("clock", [(16, 5), (16, 20)])
def test_afternoon_manual_run_phase_0730(monkeypatch, tmp_path, clock):
    """16:05·16:20 수동 회차(--phase 0730): 최신 값은 당일 15:30, 이력은 전 거래일(12/15) 줄을 15:30 값으로."""
    from zoneinfo import ZoneInfo
    now = datetime(2026, 12, 16, *clock, tzinfo=ZoneInfo("Asia/Seoul"))
    last_daily = RECORDED_1605 if clock == (16, 5) else ASSUMED_LATE
    spot, history = replay(monkeypatch, tmp_path, now=now, phase="0730", target_day="2026-12-15",
                           primary_days=("2026-12-14", "2026-12-15"), krw=krw_daily(last_close=last_daily))
    assert spot.value == pytest.approx(1349.68, abs=0.005)
    assert spot.change_abs == pytest.approx(1349.68 - 1344.28, abs=0.01)   # 그 회차의 실제 산출물은 +26.56 이었다(1349.80 - 1323.24)
    assert spot.source == FX_1530
    assert "change_basis_mixed" not in spot.notes
    assert "source_date=2026-12-16" in spot.notes
    assert "freshness=SOURCE_DATE_MATCHES_COLLECTION_DATE" in spot.notes
    assert list(history.time_kst) == ["2026-12-15 15:30:00"]            # 당일(12/16) 줄은 이 회차가 만들지 않는다
    row = history_row(history, "2026-12-15")
    assert float(row.usdkrw) == pytest.approx(1344.28, abs=0.005)       # 12/16 장후가 받은 값은 1323.24 였다
    assert "metric_date.usdkrw=2026-12-15" in row.src_tag.split("|")
    assert FX_1530.lower() in row.src_tag.split("|")


def test_scheduled_closing_run_phase_1700(monkeypatch, tmp_path):
    """17:17 예약 회차(--phase 1700): 최신 값과 당일(12/16) 이력 줄이 모두 15:30 값."""
    from zoneinfo import ZoneInfo
    now = datetime(2026, 12, 16, 17, 17, tzinfo=ZoneInfo("Asia/Seoul"))
    spot, history = replay(monkeypatch, tmp_path, now=now, phase="1700", target_day="2026-12-16",
                           primary_days=("2026-12-15", "2026-12-16"), krw=krw_daily(last_close=ASSUMED_LATE))
    assert spot.value == pytest.approx(1349.68, abs=0.005)
    assert spot.change_abs == pytest.approx(1349.68 - 1344.28, abs=0.01)
    assert spot.source == FX_1530
    assert "source_date=2026-12-16" in spot.notes
    assert "freshness=SOURCE_DATE_MATCHES_COLLECTION_DATE" in spot.notes
    row = history_row(history, "2026-12-16")
    assert float(row.usdkrw) == pytest.approx(1349.68, abs=0.005)
    assert "metric_date.usdkrw=2026-12-16" in row.src_tag.split("|")
    assert FX_1530.lower() in row.src_tag.split("|")


def test_morning_run_phase_0730(monkeypatch, tmp_path):
    """07:31 회차(--phase 0730): 최신 값도 이력도 전 거래일(12/15)의 15:30 값. '오늘' 줄은 없다."""
    from zoneinfo import ZoneInfo
    now = datetime(2026, 12, 16, 7, 31, tzinfo=ZoneInfo("Asia/Seoul"))
    spot, history = replay(monkeypatch, tmp_path, now=now, phase="0730", target_day="2026-12-15",
                           primary_days=("2026-12-14", "2026-12-15"), krw=krw_daily("2026-12-15", RECORDED_0731))
    assert spot.value == pytest.approx(1344.28, abs=0.005)
    assert spot.change_abs == pytest.approx(1344.28 - 1322.08, abs=0.01)
    assert spot.source == FX_1530
    assert "source_date=2026-12-15" in spot.notes
    assert "freshness=PRIOR_DATE_REFERENCE" in spot.notes
    row = history_row(history, "2026-12-15")
    assert float(row.usdkrw) == pytest.approx(1344.28, abs=0.005)
    assert "metric_date.usdkrw=2026-12-15" in row.src_tag.split("|")


def test_run_before_1530_publishes_live_daily_value_without_a_daily_change(monkeypatch, tmp_path):
    """15:30 앞의 수동 실행(운영 회차는 아니다): 당일 값은 일봉(그때 값 — 가정) 그대로, 하루 변화는 비우고 혼합임을 적는다."""
    from zoneinfo import ZoneInfo
    now = datetime(2026, 12, 16, 11, 45, tzinfo=ZoneInfo("Asia/Seoul"))
    spot, history = replay(monkeypatch, tmp_path, now=now, phase="0730", target_day="2026-12-15",
                           primary_days=("2026-12-14", "2026-12-15"), krw=krw_daily(last_close=ASSUMED_1145))
    assert spot.value == pytest.approx(ASSUMED_1145, abs=0.005)
    assert spot.source == FX_DAILY_AFTER_1530
    assert pd.isna(spot.change_abs) and pd.isna(spot.change_pct)
    assert "change_basis_mixed" in spot.notes
    assert float(history_row(history, "2026-12-15").usdkrw) == pytest.approx(1344.28, abs=0.005)


def test_failed_correction_of_the_previous_day_blanks_the_daily_change(monkeypatch, tmp_path):
    """12/15 만 보정에 실패한 17:17 회차: 12/16 값(15:30)은 내되, 12/15 일봉 Close(1323.24)와의 차이 +26.44 는 내지 않는다."""
    from zoneinfo import ZoneInfo

    def spike(series):
        series = series.copy()
        series[series.index == pd.Timestamp(KST.localize(datetime(2026, 12, 15, 15, 0)))] = 2000.0
        return series
    now = datetime(2026, 12, 16, 17, 17, tzinfo=ZoneInfo("Asia/Seoul"))
    spot, history = replay(monkeypatch, tmp_path, now=now, phase="1700", target_day="2026-12-16",
                           primary_days=("2026-12-15", "2026-12-16"), krw=krw_daily(last_close=ASSUMED_LATE),
                           intraday_edit=spike)
    assert spot.value == pytest.approx(1349.68, abs=0.005)
    assert spot.source == FX_1530_AFTER_DAILY
    assert pd.isna(spot.change_abs) and pd.isna(spot.change_pct)
    assert "change_basis_mixed" in spot.notes
    row = history_row(history, "2026-12-16")
    assert float(row.usdkrw) == pytest.approx(1349.68, abs=0.005)
    assert FX_1530_AFTER_DAILY.lower() in row.src_tag.split("|")


def test_a_different_live_daily_value_can_flip_the_five_percent_check(monkeypatch, tmp_path):
    """그 회차의 진행 중인 일봉 값이 15:30 값과 5% 넘게 다르면(가정한 값) 보정이 거부된다: 일봉 값을 내고 변화는 비운다."""
    from zoneinfo import ZoneInfo
    now = datetime(2026, 12, 16, 16, 5, tzinfo=ZoneInfo("Asia/Seoul"))
    far = round(1349.68 * 1.06, 2)
    spot, history = replay(monkeypatch, tmp_path, now=now, phase="0730", target_day="2026-12-15",
                           primary_days=("2026-12-14", "2026-12-15"), krw=krw_daily(last_close=far))
    assert spot.value == pytest.approx(far, abs=0.005)
    assert spot.source == FX_DAILY_AFTER_1530
    assert pd.isna(spot.change_abs) and "change_basis_mixed" in spot.notes
    assert float(history_row(history, "2026-12-15").usdkrw) == pytest.approx(1344.28, abs=0.005)


def test_missing_previous_session_row_blanks_the_daily_change(monkeypatch, tmp_path):
    """직전 거래일(12/15)의 일봉 행만 빠진 17:17 회차: 12/16 과 12/14 는 둘 다 15:30 값이지만 +27.60 을 하루 변화로 내지 않는다."""
    from zoneinfo import ZoneInfo
    daily = krw_daily(last_close=ASSUMED_LATE)
    daily = daily.loc[daily.index != pd.Timestamp("2026-12-15")]
    now = datetime(2026, 12, 16, 17, 17, tzinfo=ZoneInfo("Asia/Seoul"))
    spot, history = replay(monkeypatch, tmp_path, now=now, phase="1700", target_day="2026-12-16",
                           primary_days=("2026-12-15", "2026-12-16"), krw=daily)
    assert spot.value == pytest.approx(1349.68, abs=0.005)
    assert spot.source == FX_1530_AFTER_GAP
    assert pd.isna(spot.change_abs) and pd.isna(spot.change_pct)
    assert "change_basis_mixed" in spot.notes


def test_gap_between_two_uncorrected_days_is_marked_when_any_day_was_corrected(monkeypatch, tmp_path):
    """최근 두 날짜(12/14·12/16)는 보정에 실패했고 그 사이 거래일(12/15) 줄도 빠진 17:17 회차.

    다른 날(12/10·12/11)은 보정됐으므로 거래일 누락을 표시하고 변화를 비운다(일봉끼리의 이틀 치 차이를 하루 변화로 내지 않는다).
    한 날도 보정하지 못한 응답(분봉 전체 실패 포함)에는 이 보호가 없다 — 바로 아래 시험.
    """
    from zoneinfo import ZoneInfo

    def spikes(series):
        series = series.copy()
        for day in (14, 16):
            series[series.index == pd.Timestamp(KST.localize(datetime(2026, 12, day, 15, 0)))] = 2000.0
        return series
    daily = krw_daily(last_close=ASSUMED_LATE)
    daily = daily.loc[daily.index != pd.Timestamp("2026-12-15")]
    now = datetime(2026, 12, 16, 17, 17, tzinfo=ZoneInfo("Asia/Seoul"))
    spot, _ = replay(monkeypatch, tmp_path, now=now, phase="1700", target_day="2026-12-16",
                     primary_days=("2026-12-15", "2026-12-16"), krw=daily, intraday_edit=spikes)
    assert spot.value == pytest.approx(ASSUMED_LATE, abs=0.005)
    assert spot.source == FX_DAILY_AFTER_GAP
    assert pd.isna(spot.change_abs) and pd.isna(spot.change_pct)
    assert "change_basis_mixed" in spot.notes


def monday_daily(sunday_live=None):
    """월요일(12/14) 아침에 받는 일봉: 금요일(12/11)까지. sunday_live 를 주면 일요일(12/13) 날짜의 진행 중인 줄을 하나 더한다(가정)."""
    daily = krw_daily("2026-12-11")
    if sunday_live is not None:
        daily = pd.concat([daily, pd.DataFrame({"Close": [sunday_live]}, index=pd.DatetimeIndex(["2026-12-13"]))])
    return daily


def test_monday_morning_with_friday_as_the_last_daily_row(monkeypatch, tmp_path):
    """주말 뒤 첫 아침(12/14 월 07:31), 야후 일봉이 금요일까지만 있는 경우: 최신 값도 금요일 이력도 금요일 15:30 값."""
    from zoneinfo import ZoneInfo
    now = datetime(2026, 12, 14, 7, 31, tzinfo=ZoneInfo("Asia/Seoul"))
    spot, history = replay(monkeypatch, tmp_path, now=now, phase="0730", target_day="2026-12-11",
                           primary_days=("2026-12-10", "2026-12-11"), krw=monday_daily())
    assert spot.value == pytest.approx(1327.58, abs=0.005)
    assert spot.change_abs == pytest.approx(1327.58 - 1320.61, abs=0.01)
    assert spot.source == FX_1530
    assert "source_date=2026-12-11" in spot.notes and "source_age_calendar_days=3" in spot.notes
    assert "freshness=PRIOR_DATE_REFERENCE" in spot.notes and "change_basis_mixed" not in spot.notes
    assert float(history_row(history, "2026-12-11").usdkrw) == pytest.approx(1327.58, abs=0.005)


@pytest.mark.parametrize("case", ["thursday_correction_failed", "thursday_row_missing"])
def test_monday_morning_value_is_corrected_but_change_is_blank_when_thursday_is_not_comparable(monkeypatch, tmp_path, case):
    """월요일(12/14) 아침, 금요일 값 자체는 15:30 으로 보정됐지만 그 앞(목요일 12/10)이 같은 기준이 아닌 두 경우.

    ① 목요일 보정만 실패(일봉 종가로 남음) ② 목요일 일봉 줄이 빠짐. 둘 다 최신 값은 금요일 15:30(1327.58)이고 하루 변화는 비며,
    출처 글자는 '15:30 값이지만 앞 줄은 일봉'임을 말한다. 최신 값의 보정 성공과 하루 변화의 계산 가능 여부는 따로 판정해야 한다.
    """
    from zoneinfo import ZoneInfo
    now = datetime(2026, 12, 14, 7, 31, tzinfo=ZoneInfo("Asia/Seoul"))
    daily = monday_daily()
    edit = None
    if case == "thursday_correction_failed":
        def edit(series):
            series = series.copy()
            series[series.index == pd.Timestamp(KST.localize(datetime(2026, 12, 10, 15, 0)))] = 2000.0
            return series
    else:
        daily = daily.loc[daily.index != pd.Timestamp("2026-12-10")]
    spot, history = replay(monkeypatch, tmp_path, now=now, phase="0730", target_day="2026-12-11",
                           primary_days=("2026-12-10", "2026-12-11"), krw=daily, intraday_edit=edit)
    assert spot.value == pytest.approx(1327.58, abs=0.005)
    assert spot.source == FX_1530_AFTER_DAILY and spot.source.startswith("YahooFinance(KRW=X 30m 15:30KST")
    assert pd.isna(spot.change_abs) and pd.isna(spot.change_pct) and "change_basis_mixed" in spot.notes
    assert "source_date=2026-12-11" in spot.notes
    assert float(history_row(history, "2026-12-11").usdkrw) == pytest.approx(1327.58, abs=0.005)


def test_plain_daily_source_on_the_latest_row_does_not_mean_nothing_was_corrected(monkeypatch, tmp_path):
    """최신 출처가 예전 그대로(YahooFinance(KRW=X))여도 앞 날짜는 보정됐을 수 있다 — 두 경우.

    ① 12/16 17:17, 최근 두 거래일(12/15·12/16)만 보정 실패: 두 값 모두 일봉이고 사이에 빠진 거래일이 없어 최신 출처·변화는 예전 방식 그대로다.
       그 앞 날짜(12/14 등)는 보정돼 있다. 최신 행의 출처만으로 '고침이 먹지 않았다'고 단정하면 안 된다.
    """
    from zoneinfo import ZoneInfo

    def spikes(series):
        series = series.copy()
        for day in (15, 16):
            series[series.index == pd.Timestamp(KST.localize(datetime(2026, 12, day, 15, 0)))] = 2000.0
        return series
    now = datetime(2026, 12, 16, 17, 17, tzinfo=ZoneInfo("Asia/Seoul"))
    spot, history = replay(monkeypatch, tmp_path, now=now, phase="1700", target_day="2026-12-16",
                           primary_days=("2026-12-15", "2026-12-16"), krw=krw_daily(last_close=ASSUMED_LATE),
                           intraday_edit=spikes)
    assert spot.source == FX_DAILY
    assert spot.value == pytest.approx(ASSUMED_LATE, abs=0.005)
    assert spot.change_abs == pytest.approx(ASSUMED_LATE - 1323.24, abs=0.01)   # 일봉끼리의 차이(예전 방식 그대로)
    assert "change_basis_mixed" not in spot.notes
    assert FX_DAILY.lower() in history_row(history, "2026-12-16").src_tag.split("|")


def test_monday_morning_sunday_row_with_friday_correction_failed(monkeypatch, tmp_path):
    """② 월요일(12/14) 아침, 일요일 줄이 있고 금요일(12/11) 보정만 실패(가정): 일요일·금요일이 모두 일봉이라 변화가 비지 않는다.

    최신 출처는 예전 그대로이고, 금요일 이력 줄은 일봉 종가다(출처가 '일봉, 앞 줄은 15:30'이라고 말한다).
    """
    from zoneinfo import ZoneInfo

    def spike(series):
        series = series.copy()
        series[series.index == pd.Timestamp(KST.localize(datetime(2026, 12, 11, 15, 0)))] = 2000.0
        return series
    now = datetime(2026, 12, 14, 7, 31, tzinfo=ZoneInfo("Asia/Seoul"))
    spot, history = replay(monkeypatch, tmp_path, now=now, phase="0730", target_day="2026-12-11",
                           primary_days=("2026-12-10", "2026-12-11"), krw=monday_daily(sunday_live=1329.0),
                           intraday_edit=spike)
    assert spot.source == FX_DAILY and spot.value == pytest.approx(1329.0, abs=0.005)
    assert not pd.isna(spot.change_abs) and "change_basis_mixed" not in spot.notes
    friday = history_row(history, "2026-12-11")
    assert float(friday.usdkrw) == pytest.approx(1325.91, abs=0.005)            # 금요일의 일봉 종가(15:30 값 1327.58 이 아니다)
    assert FX_DAILY_AFTER_1530.lower() in friday.src_tag.split("|")


def test_monday_morning_with_a_live_sunday_row(monkeypatch, tmp_path):
    """같은 아침인데 야후가 일요일 날짜의 진행 중인 줄을 따로 준 경우(값은 가정): 최신 값은 그 줄(일봉)이고 변화는 비운다.

    이때 최신 값의 뜻은 '전 거래일 15:30 값'이 아니라 '주말 밤의 진행 중인 값'이다. 금요일 이력 줄은 여전히 금요일 15:30 값이다.
    """
    from zoneinfo import ZoneInfo
    now = datetime(2026, 12, 14, 7, 31, tzinfo=ZoneInfo("Asia/Seoul"))
    spot, history = replay(monkeypatch, tmp_path, now=now, phase="0730", target_day="2026-12-11",
                           primary_days=("2026-12-10", "2026-12-11"), krw=monday_daily(sunday_live=1329.0))
    assert spot.value == pytest.approx(1329.0, abs=0.005)
    assert spot.source == FX_DAILY_AFTER_1530
    assert pd.isna(spot.change_abs) and pd.isna(spot.change_pct) and "change_basis_mixed" in spot.notes
    assert "source_date=2026-12-13" in spot.notes and "source_age_calendar_days=1" in spot.notes
    assert float(history_row(history, "2026-12-11").usdkrw) == pytest.approx(1327.58, abs=0.005)


def test_monday_morning_friday_last_row_with_only_friday_correction_failed(monkeypatch, tmp_path):
    """9차 검토 A7 ① 월요일(12/14) 아침, 일봉이 금요일까지만 있고 금요일(12/11) 보정만 실패(가정 — 목요일 12/10 은 보정됨).

    최신 값은 금요일 일봉 종가(1325.91), 출처는 '일봉, 앞 줄은 15:30'. 앞 줄(목요일)이 15:30 값이라 기준이 섞여 하루 변화는 빈다.
    금요일 이력 줄도 일봉 종가다. 변화가 비는지는 목요일의 보정 여부에 달려 있다(목요일도 일봉이면 ② 처럼 남는다).
    """
    from zoneinfo import ZoneInfo

    def spike(series):
        series = series.copy()
        series[series.index == pd.Timestamp(KST.localize(datetime(2026, 12, 11, 15, 0)))] = 2000.0
        return series
    now = datetime(2026, 12, 14, 7, 31, tzinfo=ZoneInfo("Asia/Seoul"))
    spot, history = replay(monkeypatch, tmp_path, now=now, phase="0730", target_day="2026-12-11",
                           primary_days=("2026-12-10", "2026-12-11"), krw=monday_daily(), intraday_edit=spike)
    assert spot.value == pytest.approx(1325.91, abs=0.005)
    assert spot.source == FX_DAILY_AFTER_1530
    assert pd.isna(spot.change_abs) and pd.isna(spot.change_pct) and "change_basis_mixed" in spot.notes
    assert "source_date=2026-12-11" in spot.notes and "source_age_calendar_days=3" in spot.notes
    friday = history_row(history, "2026-12-11")
    assert float(friday.usdkrw) == pytest.approx(1325.91, abs=0.005)            # 15:30 값 1327.58 이 아니다
    assert FX_DAILY_AFTER_1530.lower() in friday.src_tag.split("|")


def test_monday_morning_friday_last_row_with_total_intraday_failure(monkeypatch, tmp_path):
    """9차 검토 A7 ② 같은 아침, 분봉을 통째로 못 받음(목·금 모두 일봉): 최신 값은 금요일 일봉, 출처는 예전 그대로이고
    하루 변화는 비지 않는다 — 금요일 일봉 − 목요일 일봉(1325.91 − 1317.10, 15:30 끼리의 변화가 아니다). 금요일 이력 줄도 일봉 종가."""
    from zoneinfo import ZoneInfo
    now = datetime(2026, 12, 14, 7, 31, tzinfo=ZoneInfo("Asia/Seoul"))
    spot, history = replay(monkeypatch, tmp_path, now=now, phase="0730", target_day="2026-12-11",
                           primary_days=("2026-12-10", "2026-12-11"), krw=monday_daily(),
                           intraday_error=RuntimeError("down"))
    assert spot.value == pytest.approx(1325.91, abs=0.005)
    assert spot.source == FX_DAILY
    assert spot.change_abs == pytest.approx(1325.91 - 1317.10, abs=0.01)
    assert "change_basis_mixed" not in spot.notes
    assert "source_date=2026-12-11" in spot.notes and "source_age_calendar_days=3" in spot.notes
    friday = history_row(history, "2026-12-11")
    assert float(friday.usdkrw) == pytest.approx(1325.91, abs=0.005)
    assert FX_DAILY.lower() in friday.src_tag.split("|")


def monday_daily_without_friday(sunday_live=None):
    """12차 검토 A7: 월요일(12/14) 아침에 받는 일봉에서 금요일(12/11) 줄 자체가 빠진 경우(가정). sunday_live 를 주면 일요일 줄을 더한다."""
    daily = krw_daily("2026-12-11")
    daily = daily.loc[daily.index != pd.Timestamp("2026-12-11")]
    if sunday_live is not None:
        daily = pd.concat([daily, pd.DataFrame({"Close": [sunday_live]}, index=pd.DatetimeIndex(["2026-12-13"]))])
    return daily


def test_monday_morning_without_friday_daily_row_with_sunday_row(monkeypatch, tmp_path):
    """12차 검토 A7 ① 금요일 일봉 줄이 없고 일요일 줄은 있음: 금요일 15:30 분봉이 있어도 그 날짜를 만들지 않는다.

    최신 값은 일요일 줄(원천일 12/13), 앞 줄은 목요일 15:30 값이라 하루 변화는 빈다. 금요일(완료 거래일) 이력 줄에는
    목요일 15:30 값이 들어가고 원/달러의 지표 날짜가 목요일(12/10)로 적힌다 — 원천일을 대조하면 '금요일 보정 실패'와 '금요일 자료 부재'를 가를 수 있다.
    """
    from zoneinfo import ZoneInfo
    now = datetime(2026, 12, 14, 7, 31, tzinfo=ZoneInfo("Asia/Seoul"))
    spot, history = replay(monkeypatch, tmp_path, now=now, phase="0730", target_day="2026-12-11",
                           primary_days=("2026-12-10", "2026-12-11"), krw=monday_daily_without_friday(sunday_live=1329.0))
    assert spot.value == pytest.approx(1329.0, abs=0.005)
    assert spot.source == FX_DAILY_AFTER_1530
    assert pd.isna(spot.change_abs) and "change_basis_mixed" in spot.notes
    assert "source_date=2026-12-13" in spot.notes and "source_age_calendar_days=1" in spot.notes
    friday = history_row(history, "2026-12-11")
    assert float(friday.usdkrw) == pytest.approx(1320.61, abs=0.005)            # 목요일 15:30 값
    tags = friday.src_tag.split("|")
    assert "metric_date.usdkrw=2026-12-10" in tags and FX_1530_AFTER_DAILY.lower() in tags


def test_monday_morning_without_friday_daily_row_and_no_sunday_row(monkeypatch, tmp_path):
    """12차 검토 A7 ② 금요일 일봉 줄도 일요일 줄도 없음: 최신 값은 목요일 15:30(원천일 12/10, 나흘 된 값), 하루 변화는 빈다.

    금요일 이력 줄에도 목요일 15:30 값이 지표 날짜 12/10 로 들어간다(금요일 값이 아니다).
    """
    from zoneinfo import ZoneInfo
    now = datetime(2026, 12, 14, 7, 31, tzinfo=ZoneInfo("Asia/Seoul"))
    spot, history = replay(monkeypatch, tmp_path, now=now, phase="0730", target_day="2026-12-11",
                           primary_days=("2026-12-10", "2026-12-11"), krw=monday_daily_without_friday())
    assert spot.value == pytest.approx(1320.61, abs=0.005)
    assert spot.source == FX_1530_AFTER_DAILY
    assert pd.isna(spot.change_abs) and "change_basis_mixed" in spot.notes
    assert "source_date=2026-12-10" in spot.notes and "source_age_calendar_days=4" in spot.notes
    friday = history_row(history, "2026-12-11")
    assert float(friday.usdkrw) == pytest.approx(1320.61, abs=0.005)
    assert "metric_date.usdkrw=2026-12-10" in friday.src_tag.split("|")


def monday_afternoon_daily(sunday_live):
    """월요일(12/14) 오후에 받는 일봉: 금요일(12/11), 일요일 날짜의 줄(가정 — 남아 있다고 둠), 월요일(진행 중 — 받아 둔 값 그대로)."""
    daily = krw_daily("2026-12-14")
    sunday = pd.DataFrame({"Close": [sunday_live]}, index=pd.DatetimeIndex(["2026-12-13"]))
    return pd.concat([daily.loc[daily.index < pd.Timestamp("2026-12-13")], sunday, daily.loc[daily.index > pd.Timestamp("2026-12-13")]])


@pytest.mark.parametrize("clock, phase, target", [((16, 5), "0730", "2026-12-11"), ((17, 17), "1700", "2026-12-14")])
def test_monday_afternoon_with_a_leftover_sunday_row_blanks_the_change(monkeypatch, tmp_path, clock, phase, target):
    """일요일 날짜의 일봉 줄이 월요일 오후에도 남아 있는 경우(가정): 월요일 15:30 값은 내지만 하루 변화는 비운다.

    행을 더하거나 빼지 않기로 했으므로 바로 앞 행은 일요일 일봉이고, 그 차이는 금요일 대비 변화가 아니다(의도한 처리 — 틀린 값을 내지 않는다).
    금요일·월요일 이력 줄은 각각 그날 15:30 값이다.
    """
    from zoneinfo import ZoneInfo
    now = datetime(2026, 12, 14, *clock, tzinfo=ZoneInfo("Asia/Seoul"))
    days = ("2026-12-10", "2026-12-11") if phase == "0730" else ("2026-12-11", "2026-12-14")
    spot, history = replay(monkeypatch, tmp_path, now=now, phase=phase, target_day=target,
                           primary_days=days, krw=monday_afternoon_daily(1329.0))
    assert spot.value == pytest.approx(1322.08, abs=0.005)
    assert spot.source == FX_1530_AFTER_DAILY
    assert pd.isna(spot.change_abs) and pd.isna(spot.change_pct) and "change_basis_mixed" in spot.notes
    assert "source_date=2026-12-14" in spot.notes
    expected = 1327.58 if target == "2026-12-11" else 1322.08
    assert float(history_row(history, target).usdkrw) == pytest.approx(expected, abs=0.005)


def test_monday_afternoon_leftover_sunday_row_with_monday_correction_failed(monkeypatch, tmp_path):
    """10차 검토 A9 ① 일요일 줄이 남은 월요일(12/14) 17:17, 월요일 보정만 실패(가정 — 금요일은 보정됨).

    최신 값은 월요일 일봉, 바로 앞 줄(일요일)도 일봉이라 기준이 섞이지 않고 사이에 국내 거래일도 없어 하루 변화가 남는다
    — 일요일 일봉 대비 변화이지 금요일 15:30 대비가 아니다. 월요일 이력 줄도 일봉이다.
    """
    from zoneinfo import ZoneInfo

    def spike(series):
        series = series.copy()
        series[series.index == pd.Timestamp(KST.localize(datetime(2026, 12, 14, 15, 0)))] = 2000.0
        return series
    now = datetime(2026, 12, 14, 17, 17, tzinfo=ZoneInfo("Asia/Seoul"))
    spot, history = replay(monkeypatch, tmp_path, now=now, phase="1700", target_day="2026-12-14",
                           primary_days=("2026-12-11", "2026-12-14"), krw=monday_afternoon_daily(1329.0), intraday_edit=spike)
    assert spot.value == pytest.approx(1323.32, abs=0.005)
    assert spot.source == FX_DAILY
    assert spot.change_abs == pytest.approx(1323.32 - 1329.0, abs=0.01)
    assert "change_basis_mixed" not in spot.notes
    monday = history_row(history, "2026-12-14")
    assert float(monday.usdkrw) == pytest.approx(1323.32, abs=0.005)
    assert FX_DAILY.lower() in monday.src_tag.split("|")


def test_monday_afternoon_leftover_sunday_row_with_total_intraday_failure(monkeypatch, tmp_path):
    """10차 검토 A9 ② 같은 17:17, 분봉을 통째로 못 받음: ①과 같은 모습(월요일 일봉, 일요일 일봉 대비 변화가 남음, 이력도 일봉)."""
    from zoneinfo import ZoneInfo
    now = datetime(2026, 12, 14, 17, 17, tzinfo=ZoneInfo("Asia/Seoul"))
    spot, history = replay(monkeypatch, tmp_path, now=now, phase="1700", target_day="2026-12-14",
                           primary_days=("2026-12-11", "2026-12-14"), krw=monday_afternoon_daily(1329.0),
                           intraday_error=RuntimeError("down"))
    assert spot.value == pytest.approx(1323.32, abs=0.005)
    assert spot.source == FX_DAILY
    assert spot.change_abs == pytest.approx(1323.32 - 1329.0, abs=0.01)
    assert "change_basis_mixed" not in spot.notes
    monday = history_row(history, "2026-12-14")
    assert float(monday.usdkrw) == pytest.approx(1323.32, abs=0.005)
    assert FX_DAILY.lower() in monday.src_tag.split("|")


def test_total_intraday_failure_reproduces_the_old_daily_change(monkeypatch, tmp_path):
    """분봉을 통째로 못 받은 16:05 회차(12/16 기록값 1349.80): 두 값 모두 일봉이라 혼합 표시가 없고, 예전의 +26.56 이 그대로 나온다.

    이것은 고쳐지지 않는 한계다(예전 동작 그대로). 출처 글자가 일봉(YahooFinance(KRW=X))이면 그 변화는 15:30 끼리의 변화가 아니다.
    """
    from zoneinfo import ZoneInfo
    now = datetime(2026, 12, 16, 16, 5, tzinfo=ZoneInfo("Asia/Seoul"))
    spot, _ = replay(monkeypatch, tmp_path, now=now, phase="0730", target_day="2026-12-15",
                     primary_days=("2026-12-14", "2026-12-15"), krw=krw_daily(last_close=RECORDED_1605),
                     intraday_error=RuntimeError("down"))
    assert spot.source == FX_DAILY
    assert spot.value == pytest.approx(1349.80, abs=0.005)
    assert spot.change_abs == pytest.approx(1349.80 - 1323.24, abs=0.01)      # 실제 12/16 16:05 세대가 낸 값(+26.56)
    assert "change_basis_mixed" not in spot.notes


def test_mixed_marker_on_another_asset_does_not_blank_its_change():
    """계산 코드의 비우기는 원/달러 spot 에만 걸린다: 다른 지표의 출처에 같은 글자가 있어도 변화는 그대로다."""
    from zoneinfo import ZoneInfo
    stamps = [pd.Timestamp(KST.localize(datetime(2026, 12, day, 15, 30))) for day in (15, 16)]
    def frame(asset, source):
        return pd.DataFrame({"ts_kst": stamps, "source_date": [date(2026, 12, 15), date(2026, 12, 16)], "value": [100.0, 110.0],
                             "asset": asset, "field": "close", "unit": "pt", "source": [FX_1530, source],
                             "quality": "secondary", "url": "u"})
    records = compute.compute_records(datetime(2026, 12, 16, 17, 17, tzinfo=ZoneInfo("Asia/Seoul")),
                                      {"USD/KRW": frame("USD/KRW", FX_1530_AFTER_DAILY), "KOSPI": frame("KOSPI", FX_1530_AFTER_DAILY)})
    fx = next(r for r in records if r["asset"] == "USD/KRW" and r["key"] == "spot")
    kospi = next(r for r in records if r["asset"] == "KOSPI" and r["key"] == "idx")
    assert fx["value"] == 110.0 and fx["change_abs"] is None and "change_basis_mixed" in fx["notes"]
    assert kospi["change_abs"] == pytest.approx(10.0) and "change_basis_mixed" not in kospi["notes"]


def test_stored_history_value_of_one_date_follows_each_run(monkeypatch, tmp_path):
    """이력 파일을 이어 쓰는 연속 회차: 같은 날짜(12/16)의 저장값은 회차마다 그 회차가 낸 값으로 다시 적힌다.

    ① 12/16 17:17 정상 → 15:30 값. ② 12/17 07:31 에 분봉을 못 받음 → 일봉 Close 로 다시 적힘(출처 글자도 일봉).
    ③ 같은 아침 분봉을 받은 실행 → 다시 15:30 값. '한 번 끝난 15:30 값은 그대로'는 보정이 성공한 회차끼리만 맞다.
    """
    from zoneinfo import ZoneInfo
    seoul = ZoneInfo("Asia/Seoul")
    _, history = replay(monkeypatch, tmp_path, now=datetime(2026, 12, 16, 17, 17, tzinfo=seoul), phase="1700",
                        target_day="2026-12-16", primary_days=("2026-12-15", "2026-12-16"),
                        krw=krw_daily(last_close=ASSUMED_LATE))
    first = history_row(history, "2026-12-16")
    assert float(first.usdkrw) == pytest.approx(1349.68, abs=0.005)
    morning = datetime(2026, 12, 17, 7, 31, tzinfo=seoul)       # 12/16 일봉은 진행 중 — 받아 둔 응답의 값 1351.82(가정)
    spot, history = replay(monkeypatch, tmp_path, now=morning, phase="0730", target_day="2026-12-16",
                           primary_days=("2026-12-15", "2026-12-16"), krw=krw_daily(),
                           intraday_error=RuntimeError("down"))
    second = history_row(history, "2026-12-16")
    assert spot.source == FX_DAILY
    assert float(second.usdkrw) == pytest.approx(1351.82, abs=0.005)
    assert FX_DAILY.lower() in second.src_tag.split("|") and FX_1530.lower() not in second.src_tag.split("|")
    _, history = replay(monkeypatch, tmp_path, now=morning.replace(minute=47), phase="0730", target_day="2026-12-16",
                        primary_days=("2026-12-15", "2026-12-16"), krw=krw_daily())
    third = history_row(history, "2026-12-16")
    assert float(third.usdkrw) == pytest.approx(1349.68, abs=0.005)
    assert FX_1530.lower() in third.src_tag.split("|")
