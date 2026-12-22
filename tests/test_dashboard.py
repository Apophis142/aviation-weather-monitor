import json

import pytest
from streamlit.testing.v1 import AppTest

from src.dashboard import COLORS, airport_map, snapshots, table_rows, trend, visibility


@pytest.fixture(autouse=True)
def demo_mode(monkeypatch):
    monkeypatch.setenv("DASHBOARD_MODE", "demo")


def test_dashboard_filters():
    app = AppTest.from_file("../src/dashboard.py", default_timeout=15).run()
    assert not app.exception
    assert not app.tabs
    assert app.selectbox[0].label == "Аэропорт"
    assert "Амстердам, Схипхол (EHAM)" in app.selectbox[0].options
    assert len(app.get("plotly_chart")) == 6
    assert [s.value for s in app.subheader] == ["Амстердам, Схипхол (EHAM)"]
    app.selectbox[0].select("EDDF").run()
    assert any("≥ 9656 м" in item.value for item in app.markdown)
    app.selectbox[0].select("EBBR").run()
    assert not app.exception
    assert any("Брюссель (EBBR)" in heading.value for heading in app.subheader)
    app.selectbox[1].select(3).run()
    assert not app.exception
    assert len(app.get("plotly_chart")) == 3
    assert any("Нет данных за этот период" in item.value for item in app.caption)


def test_map_layers():
    latest, _, alerts = snapshots()
    outer, inner, markers = json.loads(airport_map(latest, alerts, "EHAM").to_json())["layers"]
    other, _, unchanged = json.loads(airport_map(latest, alerts, "EGLL").to_json())["layers"]
    assert markers == unchanged
    assert markers["getRadius"] == 5
    assert markers["pickable"]
    assert outer["data"][0]["position"] == [4.77, 52.31]
    assert other["data"][0]["position"] == [-0.46, 51.47]
    assert outer["data"][0]["color"][3] < inner["data"][0]["color"][3]
    assert {point["status"] for point in markers["data"]} == set(COLORS)
    for point in markers["data"]:
        assert point["color"][:3] == COLORS[point["status"]]
        assert point["color"][3] < 255
    assert markers["data"][2]["visibility"] == "≥ 9656 м"


def test_map_selection(monkeypatch):
    from types import SimpleNamespace

    from src import dashboard

    state = {
        "airport": "EHAM",
        "airport_codes": ["EHAM", "EGLL"],
        "weather-map": SimpleNamespace(airport="EGLL"),
    }
    monkeypatch.setattr(dashboard.st, "session_state", state)
    dashboard.select_from_map()
    assert state["airport"] == "EGLL"
    state["airport-table"] = SimpleNamespace(airport="EDDF")
    state["airport_codes"].append("EDDF")
    dashboard.open_airport()
    assert state["airport"] == "EDDF"
    assert state["view"] == "Карта"


def test_airport_table():
    app = AppTest.from_file("../src/dashboard.py", default_timeout=15).run()
    app.selectbox[1].select(3).run()
    app.radio[0].set_value("Все аэропорты").run()
    assert not app.exception
    assert app.caption[-1].value == "Показано 6 из 6"
    component = app.get("bidi_component")[0].proto
    assert component.component_name == "airport_table"
    assert "overflow-wrap:anywhere" in component.css_content
    latest, _, alerts = snapshots()
    table = table_rows(latest, alerts).set_index("airport_id")
    assert [item["text"] for item in table.loc["EHAM", "details"]] == [
        "Низкая облачность 200 фут. < 1000 фут.",
        "Туман (FG)",
        "Порывы 35 уз. ≥ 35 уз.",
        "Видимость 800 м < 1000 м",
    ]
    assert table.loc["EDDF", "details"] == []
    app.multiselect[0].select("Есть предупреждение").run()
    assert app.caption[-1].value == "Показано 3 из 6"
    app.multiselect[1].select("low_visibility").run()
    assert app.caption[-1].value == "Показано 1 из 6"
    app.text_input[0].set_value("eham").run()
    assert app.caption[-1].value == "Показано 1 из 6"
    app.text_input[0].set_value("zzzz").run()
    assert app.info
    app.radio[0].set_value("Карта").run()
    assert app.selectbox[1].value == 3
    assert not app.exception


def test_visibility():
    assert visibility(0, False) == "0 м"
    assert visibility(None, False) == "Нет данных"
    _, stats, _ = snapshots()
    chart = trend(stats[stats.airport_id == "EDDF"], "min_visibility_m", "#ffffff")
    assert chart.data[0].y[-1] == 9656
    assert chart.data[0].text[-1] == "≥ "


def test_demo_severity():
    from types import SimpleNamespace

    from src.dashboard import alert_color

    for rule, orange, red in [
        ("low_visibility", 500, 499),
        ("strong_wind", 34, 35),
        ("wind_gust", 44, 45),
    ]:
        assert alert_color(SimpleNamespace(rule=rule, value=orange)) == "orange"
        assert alert_color(SimpleNamespace(rule=rule, value=red)) == "red"


@pytest.mark.parametrize("mode, message", [("live", "warning"), ("invalid", "error")])
def test_dashboard_mode(monkeypatch, mode, message):
    import psycopg

    from src import db_sink

    def missing_table():
        raise psycopg.errors.UndefinedTable()

    monkeypatch.setattr(db_sink, "connect", missing_table)
    monkeypatch.setenv("DASHBOARD_MODE", mode)
    app = AppTest.from_file("../src/dashboard.py", default_timeout=15).run()
    assert not app.exception
    assert app.get(message)
    assert not app.get("plotly_chart")
    assert not app.get("bidi_component")


def test_flight_categories_and_weather():
    from src.dashboard import category_text, cloud_text, weather_text, wind_text

    latest, _, alerts = snapshots()
    table = table_rows(latest, alerts).set_index("airport_id")
    assert table.loc["EDDH", "status"] == "Есть предупреждение"
    assert table.loc["EDDH", "category"] == "IFR"
    assert table.loc["EBBR", "category"] == "Нет данных"
    assert category_text(None) == category_text("null") == "Нет данных"
    assert wind_text(table.loc["EHAM"]) == "20 уз., З (270°)"
    assert wind_text(table.loc["EBBR"]) == "Штиль"
    assert "800 фут." in cloud_text(table.loc["EGLL", "cloud_layers"])
    assert "1600 фут." in cloud_text(table.loc["EGLL", "cloud_layers"])
    assert weather_text("FG") == "Туман"
    assert weather_text("XYZ") == "XYZ"
    assert "Дымка" in weather_text("-SN BR")
    app = AppTest.from_file("../src/dashboard.py", default_timeout=15).run()
    assert not app.exception
    assert any("Лётные условия: LIFR" in item.value for item in app.markdown)
    app.selectbox[0].select("EBBR").run()
    assert not app.exception
    assert any("Лётные условия: Нет данных" in item.value for item in app.markdown)


def test_parameter_help_and_direction():
    from types import SimpleNamespace

    from src.dashboard import PARAMETER_HELP, wind_text

    app = AppTest.from_file("../src/dashboard.py", default_timeout=15).run()
    assert not app.exception
    assert {c.value for c in app.caption if c.proto.help} >= PARAMETER_HELP.keys()
    assert len([m for m in app.markdown if m.proto.help]) == 7
    wind = SimpleNamespace(wind_speed_kt=5, wind_dir_degrees=360, wind_variable=False)
    assert wind_text(wind) == "5 уз., С (360°)"
    wind.wind_dir_degrees = 225
    assert wind_text(wind) == "5 уз., ЮЗ (225°)"
    wind.wind_variable = True
    assert wind_text(wind) == "5 уз., переменный"


def test_weather_alert_rules():
    from src.dashboard_demo import weather_alerts

    layers = [{"cover": "SCT", "base_ft_agl": 200}, {"cover": "BKN", "base_ft_agl": 1000}]
    assert not list(weather_alerts(layers, "BR VCTS -RA"))
    layers.append({"cover": "OVC", "base_ft_agl": 499})
    assert list(weather_alerts(layers, "+TSRA TS")) == [
        ("low_ceiling", 499, 1000, "ft_agl", None),
        ("thunderstorm", None, None, None, "+TSRA"),
        ("heavy_precipitation", None, None, None, "+TSRA"),
    ]
    assert [a[0] for a in weather_alerts([], "-FZRA FZFG")] == ["freezing_rain", "fog"]


def test_pilot_report_range_and_intensity():
    from datetime import timedelta

    from src.dashboard import pilot_warnings
    from src.dashboard_demo import END, pilot_reports

    reports = pilot_reports()
    start = reports[0]["event_time"]
    reports[0]["turbulence"] = [{"intensity": "NEG"}, {"intensity": "LGT-MOD"}]
    reports.append(dict(reports[0], event_time=END))
    warnings = list(pilot_warnings(reports, start, END))
    assert len(warnings) == 1
    assert warnings[0][1:] == ("Турбулентность (умеренная)", "orange")
    assert list(pilot_warnings(reports, END - timedelta(minutes=130), END))[-1][1:] == (
        "Обледенение (сильное)",
        "red",
    )


def test_six_independent_series():
    from src.dashboard import CHART_HELP

    _, stats, _ = snapshots()
    data = stats[stats.airport_id == "EHAM"]
    assert len(CHART_HELP) == 6
    for field in CHART_HELP:
        chart = trend(data, field, "#333333")
        assert len(chart.data) == 1
        assert list(chart.data[0].y) == list(data[field])
    assert stats.loc[stats.airport_id == "EBBR", "max_wind_gust_kt"].isna().all()


def test_new_alert_filters_and_period():
    app = AppTest.from_file("../src/dashboard.py", default_timeout=15).run()
    title = "Предупреждения пилотов за выбранный период"
    assert app.expander[0].label == title
    assert len(app.expander[0].text) == 4
    assert any("Сдвиг ветра" in item.value for item in app.expander[0].markdown)
    assert any("Обледенение" in item.value for item in app.expander[0].markdown)
    app.selectbox[1].select(3).run()
    assert app.expander[0].label == title
    assert not any("Обледенение" in item.value for item in app.expander[0].markdown)
    assert any("Турбулентность" in item.value for item in app.expander[0].markdown)
    app.radio[0].set_value("Все аэропорты").run()
    app.multiselect[1].select("low_ceiling").run()
    assert app.caption[-1].value == "Показано 2 из 6"
    app.multiselect[1].select("thunderstorm").run()
    assert app.caption[-1].value == "Показано 3 из 6"
    assert not app.exception


def test_no_global_reports_without_airport(monkeypatch):
    from contextlib import nullcontext

    from src import db_sink

    monkeypatch.setenv("DASHBOARD_MODE", "live")
    monkeypatch.setattr(db_sink, "connect", nullcontext)
    monkeypatch.setattr(db_sink, "read_reports", lambda *_: pytest.fail("No airport"))
    monkeypatch.setattr(db_sink, "read_latest", lambda *_: [])
    app = AppTest.from_file("../src/dashboard.py", default_timeout=15).run()
    assert not app.exception
    assert not app.expander
    assert not app.get("plotly_chart")


def test_table_severity_and_count():
    latest, _, alerts = snapshots()
    # Leave only orange warnings for London, and reverse input order.
    alerts = alerts[alerts.rule != "thunderstorm"].iloc[::-1]
    rows = table_rows(latest, alerts)
    assert rows.level.tolist() == ["red", "red", "orange", "green", "green", "blue"]
    assert rows.airport_id.tolist()[:3] == ["EHAM", "EDDH", "EGLL"]
    assert [item["color"] for item in rows.iloc[0].details] == ["red", "orange", "orange", "orange"]
    assert rows.airport_id.iloc[-1] == "EBBR"


def test_periods_cover_midnight():
    from datetime import timedelta

    from src.dashboard import PERIODS
    from src.dashboard_demo import END

    app = AppTest.from_file("../src/dashboard.py", default_timeout=15).run()
    assert app.selectbox[1].value == 24
    assert app.selectbox[1].options == [
        "Последние 24 часа",
        "Последние 12 часов",
        "Последние 6 часов",
        "Последние 3 часа",
    ]
    _, stats, _ = snapshots()
    for _, data in stats.groupby("airport_id"):
        assert data.window_start.is_unique
        assert data.is_final.sum() == 23
        for hours in PERIODS:
            assert len(data[data.window_start >= END - timedelta(hours=hours)]) == hours
    app.selectbox[1].select(12).run()
    assert not app.exception
    assert len(json.loads(app.get("plotly_chart")[0].proto.spec)["data"][0]["x"]) == 12


def test_live_airports_without_processor(monkeypatch):
    from contextlib import nullcontext

    from src import airports, db_sink
    from src.dashboard import live_stations

    latest, _, _ = snapshots()
    records = latest.iloc[:2].drop(columns=["country", "municipality"]).to_dict("records")
    for record in records:
        record.update(ingested_at=record["event_time"], raw_text=record["airport_id"])
    records[1].update(wind_speed_kt=10, wind_gust_kt=None, wx_string=None)
    records[0].update(lat=None, lon=None)
    directory = {
        "EHAM": dict(
            name="Amsterdam Airport Schiphol",
            city="Haarlemmermeer",
            country="NL",
            iata="AMS",
            elevation=-11,
            lat=52.31,
            lon=4.77,
        )
    }
    stations = live_stations(records, directory)
    assert (stations.iloc[0].lat, stations.iloc[0].lon) == (52.31, 4.77)
    assert stations.iloc[1]["name"] == "EGLL"
    assert stations.iloc[1].lat == records[1]["lat"]
    monkeypatch.setenv("DASHBOARD_MODE", "live")
    monkeypatch.setattr(db_sink, "connect", nullcontext)
    monkeypatch.setattr(db_sink, "read_reports", lambda *_: [])
    monkeypatch.setattr(db_sink, "read_latest", lambda *_: records)
    monkeypatch.setattr(airports, "lookup", lambda *_: directory)
    monkeypatch.setattr(db_sink, "read_stats", lambda *_: [])
    monkeypatch.setattr(db_sink, "read_alerts", lambda *_: [])
    app = AppTest.from_file("../src/dashboard.py", default_timeout=15).run()
    assert not app.exception
    assert app.subheader[0].value == "Amsterdam Airport Schiphol (EHAM / AMS)"
    assert all("OurAirports" not in item.value for item in app.caption)
    assert any("Туман" in m.value for m in app.markdown)
    assert not app.get("plotly_chart")
    assert len([m for m in app.caption if "Нет данных за этот период" in m.value]) == 6
    app.selectbox[0].select("EGLL").run()
    assert app.subheader[0].value == "EGLL"
    assert any("Без предупреждений" in m.value for m in app.markdown)
    app.radio[0].set_value("Все аэропорты").run()
    for query in ("AMS", "haarlemmermeer", "nl"):
        app.text_input[0].set_value(query).run()
        assert app.caption[-1].value == "Показано 1 из 2"
    app.text_input[0].set_value("").run()
    app.multiselect[2].select("NL").run()
    assert app.caption[-1].value == "Показано 1 из 2"
    assert not app.exception


def test_live_processor_results_with_gap(monkeypatch):
    from contextlib import nullcontext
    from datetime import timedelta

    from src import airports, db_sink

    latest, stats, alerts = snapshots()

    def partial_stats(db, code, start, end):
        assert code == "EHAM"
        rows = stats[stats.airport_id == code].tail(2).to_dict("records")
        for delta, row in zip((2, 0), rows, strict=True):
            row["window_start"] = end.replace(minute=0, second=0, microsecond=0) - timedelta(
                hours=delta
            )
        return rows

    monkeypatch.setenv("DASHBOARD_MODE", "live")
    monkeypatch.setattr(db_sink, "connect", nullcontext)
    monkeypatch.setattr(db_sink, "read_reports", lambda *_: [])
    monkeypatch.setattr(db_sink, "read_latest", lambda *_: latest.head(1).to_dict("records"))
    monkeypatch.setattr(airports, "lookup", lambda *_: {})
    monkeypatch.setattr(db_sink, "read_stats", partial_stats)
    monkeypatch.setattr(db_sink, "read_alerts", lambda *_: alerts.to_dict("records"))
    app = AppTest.from_file("../src/dashboard.py", default_timeout=15).run()
    assert not app.exception
    assert len(app.get("plotly_chart")) == 6
    assert any("Туман" in m.value for m in app.markdown)
    assert app.subheader[0].value == "EHAM"
    trace = json.loads(app.get("plotly_chart")[0].proto.spec)["data"][0]
    assert not trace["connectgaps"]
    assert len(trace["x"]) == 24


def test_table_country_and_municipality():
    from src.dashboard import search_stations

    latest, _, alerts = snapshots()
    table = table_rows(latest, alerts)
    table.loc[table.airport_id == "EHAM", "municipality"] = "Example / Delta"
    assert set(search_stations(table, "de").airport_id) == {"EDDF", "EDDH"}
    assert search_stations(table, " DELTA ").airport_id.tolist() == ["EHAM"]
    assert search_stations(table, "EGLL").country.tolist() == ["GB"]
    assert search_stations(table, "[").empty
    app = AppTest.from_file("../src/dashboard.py", default_timeout=15).run()
    app.radio[0].set_value("Все аэропорты").run()
    app.multiselect[2].select("DE").select("NL").run()
    assert app.caption[-1].value == "Показано 3 из 6"
    app.text_input[0].set_value("EHAM").run()
    assert app.caption[-1].value == "Показано 1 из 6"


def test_live_and_showcase_reports_are_separate():
    from src.dashboard import current_reports

    rows = [
        {"event_id": name}
        for name in ("showcase-a-pirep", "showcase-b-pirep", "pirep-real", "demo-p1")
    ]
    assert current_reports(rows, "metar-real") == [rows[2]]
    assert current_reports(rows, "showcase-b-EHAM-1234") == [rows[1]]


def test_status_distinguishes_incomplete_and_warning():
    from src.dashboard import status

    latest, _, _ = snapshots()
    station = latest[latest.airport_id == "EBBR"].iloc[0]
    assert status(station, set()) == "Неполные данные"
    assert status(station, {station.event_id}) == "Есть предупреждение"


def test_pilot_counts_by_radius():
    from src.dashboard import pilot_counts

    stations = [dict(lat=-0.1, lon=179.9), dict(lat=None, lon=0)]
    reports = [dict(lat=0.1, lon=-179.9), dict(lat=None, lon=179), dict(lat=3, lon=179.9)]
    assert list(pilot_counts(stations, reports, 50)) == [1, None]
    assert list(pilot_counts(stations, reports, 5)) == [0, None]
