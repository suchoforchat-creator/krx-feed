"""2026-12-01 재무부 금리 페이지 개편 대응(2026-12-08): TextView HTML에 표 행이 없어
CSV(이번 달·연도 보관 → 옛 CSV → 옛 HTML 순)로 읽는다. 네트워크 없이 고정 문자열만 쓴다."""
from datetime import date
from types import SimpleNamespace

import pytest

from src.source_dates import note_date
from src.sources import us_yields
from src.sources.us_yields import (
    TREASURY_REAL_TEXTVIEW_URL,
    TREASURY_TABLE_SOURCES,
    TREASURY_TEXTVIEW_URL,
    USTYieldCollector,
)

NOMINAL_HEADER = 'Date,"1 Mo","1.5 Month","2 Mo","3 Mo","4 Mo","6 Mo","1 Yr","2 Yr","3 Yr","5 Yr","7 Yr","10 Yr","20 Yr","30 Yr"\n'
ROW_1204 = '12/04/2026,4.28,4.30,4.34,4.34,4.44,4.51,4.67,4.79,4.81,4.85,4.91,5.01,5.42,5.37\n'
ROW_1203 = '12/03/2026,4.29,4.30,4.35,4.34,4.45,4.52,4.71,4.86,4.89,4.92,4.99,5.08,5.47,5.42\n'
REAL_HEADER = 'Date,"5 YR","7 YR","10 YR","20 YR","30 YR"\n'
REAL_1204 = '12/04/2026,2.73,2.81,2.90,3.13,3.26\n'
REAL_1203 = '12/03/2026,2.77,2.85,2.95,3.17,3.30\n'
# 개편 뒤 TextView: 표 행 없이 "불러오는 중" 안내만 있다.
REDESIGNED_HTML = '<!doctype html><html><body><p>Loading selected Treasury rates.</p></body></html>'

N = TREASURY_TABLE_SOURCES['nominal']
R = TREASURY_TABLE_SOURCES['real']


def serve(collector, monkeypatch, pages):
    """pages: url → 본문(None 이면 요청 실패). 목록에 없는 주소는 요청 실패로 본다."""
    seen = []

    def fake_request(url):
        seen.append(url)
        text = pages.get(url)
        return None if text is None else SimpleNamespace(text=text)

    monkeypatch.setattr(collector, '_request', fake_request)
    return seen


def test_current_month_csv_used_and_html_not_requested(monkeypatch):
    c = USTYieldCollector()
    seen = serve(c, monkeypatch, {
        N['current_month']: NOMINAL_HEADER + ROW_1204 + ROW_1203,
        N['archive'].format(year=2026): NOMINAL_HEADER + ROW_1204 + ROW_1203,
    })
    result = c._fetch_treasury_textview(date(2026, 12, 7))
    assert result == {'UST2Y': 4.79, 'UST10Y': 5.01}
    assert c._source_dates[('treasury', 'UST2Y')] == date(2026, 12, 4)
    assert c._source_dates[('treasury', 'UST10Y')] == date(2026, 12, 4)
    assert TREASURY_TEXTVIEW_URL.format(year=2026) not in seen   # CSV가 되면 옛 HTML은 부르지 않는다
    assert all('2025' not in u for u in seen)                     # 날짜 범위 밖의 해는 부르지 않는다


def test_newer_day_wins_within_first_tier(monkeypatch):
    c = USTYieldCollector()
    serve(c, monkeypatch, {
        N['current_month']: NOMINAL_HEADER + ROW_1203,           # 하루 늦은 사본
        N['archive'].format(year=2026): NOMINAL_HEADER + ROW_1204 + ROW_1203,
    })
    result = c._fetch_treasury_textview(date(2026, 12, 7))
    assert result == {'UST2Y': 4.79, 'UST10Y': 5.01}
    assert c._source_dates[('treasury', 'UST2Y')] == date(2026, 12, 4)


def test_legacy_csv_used_only_when_new_sources_fail(monkeypatch):
    c = USTYieldCollector()
    seen = serve(c, monkeypatch, {
        N['legacy_csv'].format(year=2026): NOMINAL_HEADER + ROW_1203,
    })
    result = c._fetch_treasury_textview(date(2026, 12, 7))
    assert result == {'UST2Y': 4.86, 'UST10Y': 5.08}
    assert c._source_dates[('treasury', 'UST10Y')] == date(2026, 12, 3)
    assert TREASURY_TEXTVIEW_URL.format(year=2026) not in seen


def test_old_html_table_still_read_as_last_resort(monkeypatch):
    c = USTYieldCollector()
    html = ('<table><tr><th>Date</th><th>2 Yr</th><th>10 Yr</th></tr>'
            '<tr><td>12/04/2026</td><td>4.79</td><td>5.01</td></tr></table>')
    serve(c, monkeypatch, {
        N['current_month']: REDESIGNED_HTML,          # CSV 자리에 HTML → 표로 읽지 않음
        N['archive'].format(year=2026): REDESIGNED_HTML,
        N['legacy_csv'].format(year=2026): REDESIGNED_HTML,
        TREASURY_TEXTVIEW_URL.format(year=2026): html,
    })
    assert c._fetch_treasury_textview(date(2026, 12, 7)) == {'UST2Y': 4.79, 'UST10Y': 5.01}


def test_redesigned_page_only_gives_nothing(monkeypatch):
    c = USTYieldCollector()
    serve(c, monkeypatch, {
        N['current_month']: REDESIGNED_HTML,
        N['archive'].format(year=2026): REDESIGNED_HTML,
        N['legacy_csv'].format(year=2026): REDESIGNED_HTML,
        TREASURY_TEXTVIEW_URL.format(year=2026): REDESIGNED_HTML,
    })
    assert c._fetch_treasury_textview(date(2026, 12, 7)) == {}
    assert ('treasury', 'UST2Y') not in c._source_dates


def test_bom_header_is_normalized(monkeypatch):
    c = USTYieldCollector()
    serve(c, monkeypatch, {N['current_month']: '﻿' + NOMINAL_HEADER + ROW_1204})
    assert c._fetch_treasury_textview(date(2026, 12, 7)) == {'UST2Y': 4.79, 'UST10Y': 5.01}


def test_real_yield_csv_and_negative_values_allowed(monkeypatch):
    """표 읽기 단계만의 검사다. 결과 행을 만드는 _build_frame 은 개편 전부터 0 < 값 < 10 을 요구해
    0 이하 실질금리는 최종 행에서 빠진다(update_history 의 tips10y 범위도 0~10). 이번 수정 범위 밖."""
    c = USTYieldCollector()
    serve(c, monkeypatch, {R['current_month']: REAL_HEADER + '12/04/2026,-0.40,-0.20,-0.05,0.30,0.50\n'})
    assert c._fetch_treasury_real_textview(date(2026, 12, 7)) == {'TIPS10Y': -0.05}
    assert c._source_dates[('treasury_real', 'TIPS10Y')] == date(2026, 12, 4)


def test_real_yield_archive_newer_than_current_month(monkeypatch):
    c = USTYieldCollector()
    serve(c, monkeypatch, {
        R['current_month']: REAL_HEADER + REAL_1203,
        R['archive'].format(year=2026): REAL_HEADER + REAL_1204 + REAL_1203,
    })
    assert c._fetch_treasury_real_textview(date(2026, 12, 7)) == {'TIPS10Y': 2.90}


def test_year_boundary_reads_previous_year_archive(monkeypatch):
    c = USTYieldCollector()
    serve(c, monkeypatch, {
        N['current_month']: NOMINAL_HEADER,                       # 새해 첫날: 이번 달 행 없음
        N['archive'].format(year=2027): NOMINAL_HEADER,
        N['archive'].format(year=2026): NOMINAL_HEADER + '12/31/2026,4.1,4.1,4.1,4.1,4.1,4.1,4.1,4.20,4.3,4.4,4.5,4.60,4.9,4.95\n',
    })
    assert c._fetch_treasury_textview(date(2027, 1, 4)) == {'UST2Y': 4.20, 'UST10Y': 4.60}
    assert c._source_dates[('treasury', 'UST2Y')] == date(2026, 12, 31)


def test_out_of_range_value_is_skipped(monkeypatch):
    c = USTYieldCollector()
    serve(c, monkeypatch, {
        N['current_month']: NOMINAL_HEADER + '12/04/2026,4.28,4.30,4.34,4.34,4.44,4.51,4.67,47.9,4.81,4.85,4.91,5.01,5.42,5.37\n',
    })
    assert c._fetch_treasury_textview(date(2026, 12, 7)) == {'UST10Y': 5.01}


def test_collect_restores_treasury_rows_when_fred_fails(monkeypatch):
    c = USTYieldCollector()
    serve(c, monkeypatch, {
        N['current_month']: NOMINAL_HEADER + ROW_1204 + ROW_1203,
        R['current_month']: REAL_HEADER + REAL_1204 + REAL_1203,
    })
    monkeypatch.setattr(c, '_fetch_fred', lambda series_id: (None, None))

    def no_marketwatch(asset):
        raise AssertionError('MarketWatch 까지 내려가면 안 된다')

    monkeypatch.setattr(c, '_fetch_marketwatch', no_marketwatch)
    frames, notes = c.collect(date(2026, 12, 7))
    assert set(frames) == {'UST2Y', 'UST10Y', 'TIPS10Y'}
    expect = {'UST2Y': 4.79, 'UST10Y': 5.01, 'TIPS10Y': 2.90}
    for asset, value in expect.items():
        row = frames[asset].iloc[0]
        assert row['value'] == pytest.approx(value)
        assert row['quality'] == 'final'
        assert note_date(row['notes']) == date(2026, 12, 4)
    # 결과 행의 원천 표기는 개편 전과 같다(소비자 계약 유지).
    assert frames['UST2Y'].iloc[0]['source'] == 'treasury'
    assert frames['UST2Y'].iloc[0]['url'] == TREASURY_TEXTVIEW_URL.format(year=2026)
    assert 'fallback:treasury' in frames['UST10Y'].iloc[0]['notes']
    assert frames['TIPS10Y'].iloc[0]['source'] == 'treasury_real'
    assert frames['TIPS10Y'].iloc[0]['url'] == TREASURY_REAL_TEXTVIEW_URL.format(year=2026)
    assert all('parse_failed' not in n for n in notes.values())


def test_same_day_missing_maturity_filled_from_other_csv(monkeypatch):
    # 외부 검토 A2: 이번 달 CSV의 2년물이 범위 밖이어도 같은 날 보관 CSV의 2년물로 채운다.
    c = USTYieldCollector()
    serve(c, monkeypatch, {
        N['current_month']: NOMINAL_HEADER + '12/04/2026,4.28,4.30,4.34,4.34,4.44,4.51,4.67,47.9,4.81,4.85,4.91,5.01,5.42,5.37\n',
        N['archive'].format(year=2026): NOMINAL_HEADER + ROW_1204 + ROW_1203,
    })
    assert c._fetch_treasury_textview(date(2026, 12, 7)) == {'UST2Y': 4.79, 'UST10Y': 5.01}
    assert c._source_dates[('treasury', 'UST2Y')] == date(2026, 12, 4)


def test_legacy_csv_newer_than_new_csvs_wins(monkeypatch):
    # 외부 검토 A4: 월초에 새 CSV 둘이 전월 말까지만 있고 옛 CSV에 당월 첫 값이 있으면 그것을 쓴다.
    c = USTYieldCollector()
    serve(c, monkeypatch, {
        N['current_month']: NOMINAL_HEADER,
        N['archive'].format(year=2026): NOMINAL_HEADER + '11/30/2026,4.2,4.2,4.2,4.2,4.2,4.2,4.5,4.74,4.8,4.8,4.9,4.93,5.3,5.3\n',
        N['legacy_csv'].format(year=2026): NOMINAL_HEADER + '12/01/2026,4.2,4.2,4.2,4.2,4.2,4.2,4.5,4.80,4.8,4.8,4.9,5.00,5.3,5.3\n',
    })
    assert c._fetch_treasury_textview(date(2026, 12, 2)) == {'UST2Y': 4.80, 'UST10Y': 5.00}
    assert c._source_dates[('treasury', 'UST2Y')] == date(2026, 12, 1)


def test_outage_request_count_mid_year_and_year_start(monkeypatch):
    # 외부 검토 A1: 재무부가 모두 실패할 때 부르는 주소 수(연중 8개, 연초 14개). 개편 전 판은 6개였다.
    c = USTYieldCollector()
    seen = serve(c, monkeypatch, {})
    assert c._fetch_treasury_textview(date(2026, 12, 7)) == {}
    assert c._fetch_treasury_real_textview(date(2026, 12, 7)) == {}
    assert len(seen) == 8
    seen.clear()
    assert c._fetch_treasury_textview(date(2027, 1, 4)) == {}
    assert c._fetch_treasury_real_textview(date(2027, 1, 4)) == {}
    assert len(seen) == 14
    assert all(('2027' in u or '2026' in u or 'current-month' in u) for u in seen)


def test_treasury_outage_still_reaches_fred(monkeypatch):
    # 외부 검토 A1: 재무부가 모두 실패해도 FRED가 되면 그 값으로 세 행을 만든다.
    c = USTYieldCollector()
    serve(c, monkeypatch, {})
    fred = {'DGS2': 4.70, 'DGS10': 4.95, 'DFII10': 2.85}

    def fake_fred(series_id):
        c._source_dates[('fred', series_id)] = date(2026, 12, 4)
        return fred[series_id], us_yields.FRED_URL.format(series_id=series_id)

    monkeypatch.setattr(c, '_fetch_fred', fake_fred)
    frames, notes = c.collect(date(2026, 12, 7))
    assert {k: frames[k].iloc[0]['value'] for k in frames} == {'UST2Y': 4.70, 'UST10Y': 4.95, 'TIPS10Y': 2.85}
    assert all(frames[k].iloc[0]['source'] == 'fred' for k in frames)


def test_year_start_row_url_points_to_source_year(monkeypatch):
    # 외부 검토 A5: 연초에 전년도 값을 쓰면 결과 행의 TextView 주소도 전년도다.
    c = USTYieldCollector()
    serve(c, monkeypatch, {
        N['archive'].format(year=2026): NOMINAL_HEADER + '12/31/2026,4.1,4.1,4.1,4.1,4.1,4.1,4.1,4.20,4.3,4.4,4.5,4.60,4.9,4.95\n',
        R['archive'].format(year=2026): REAL_HEADER + '12/31/2026,2.5,2.6,2.70,2.9,3.0\n',
    })
    monkeypatch.setattr(c, '_fetch_fred', lambda series_id: (None, None))
    monkeypatch.setattr(c, '_fetch_marketwatch', lambda asset: (None, None))
    frames, _ = c.collect(date(2027, 1, 4))
    assert frames['UST10Y'].iloc[0]['url'] == TREASURY_TEXTVIEW_URL.format(year=2026)
    assert frames['TIPS10Y'].iloc[0]['url'] == TREASURY_REAL_TEXTVIEW_URL.format(year=2026)
    assert note_date(frames['UST2Y'].iloc[0]['notes']) == date(2026, 12, 31)


def test_sources_are_treasury_hosts_only():
    for group in TREASURY_TABLE_SOURCES.values():
        for url in group.values():
            assert url.startswith('https://home.treasury.gov/resource-center/data-chart-center/interest-rates/')
    assert us_yields.FRED_URL.startswith('https://fred.stlouisfed.org/')
