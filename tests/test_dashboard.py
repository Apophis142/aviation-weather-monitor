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
    assert len(app.get("plotly_chart")) == 3
    assert [s.value for s in app.subheader] == ["Амстердам, Схипхол (EHAM)"]
    app.selectbox[0].select("EDDF").run()
    assert any("≥ 9656 м" in item.value for item in app.markdown)
    app.selectbox[0].select("EBBR").run()
    assert not app.exception
    assert any("Брюссель (EBBR)" in heading.value for heading in app.subheader)
    app.selectbox[1].select(1).run()
    assert not app.exception
    assert len(app.get("plotly_chart")) == 2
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
    assert "white-space:pre-line" in component.css_content
    latest, _, alerts = snapshots()
    table = table_rows(latest, alerts).set_index("airport_id")
    assert table.loc["EHAM", "details"].splitlines() == [
        "Порывы 35 уз. ≥ 35 уз.",
        "Видимость 800 м < 1000 м",
    ]
    assert table.loc["EDDF", "details"] == ""
    app.multiselect[0].select("Есть предупреждение").run()
    assert app.caption[-1].value == "Показано 2 из 6"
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
    assert table.loc["EDDH", "status"] == "Без предупреждений"
    assert table.loc["EDDH", "category"] == "IFR"
    assert table.loc["EBBR", "category"] == "Нет данных"
    assert category_text(None) == category_text("null") == "Нет данных"
    assert "→" in wind_text(table.loc["EHAM"])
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
