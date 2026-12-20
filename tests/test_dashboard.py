import json

from streamlit.testing.v1 import AppTest

from src.dashboard import COLORS, airport_map, snapshots, trend, visibility


def test_dashboard_filters():
    app = AppTest.from_file("../src/dashboard.py", default_timeout=15).run()
    assert not app.exception
    assert not app.tabs
    assert app.selectbox[0].label == "Аэропорт"
    assert "Амстердам · Схипхол (EHAM)" in app.selectbox[0].options
    assert len(app.get("plotly_chart")) == 3
    assert [s.value for s in app.subheader] == ["Амстердам · Схипхол (EHAM)"]
    app.selectbox[0].select("EDDF").run()
    assert any("≥ 9656 м" in item.value for item in app.caption)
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
    from src import dashboard

    objects = {"airports": [{"code": "EGLL"}]}
    state = {"airport": "EHAM", "weather-map": {"selection": {"objects": objects}}}
    monkeypatch.setattr(dashboard.st, "session_state", state)
    dashboard.select_from_map()
    assert state["airport"] == "EGLL"
    objects.clear()
    dashboard.select_from_map()
    assert state["airport"] == "EGLL"


def test_visibility():
    assert visibility(0, False) == "0 м"
    assert visibility(None, False) == "Нет данных"
    _, stats, _ = snapshots()
    chart = trend(stats[stats.airport_id == "EDDF"], "min_visibility_m", "#ffffff")
    assert chart.data[0].y[-1] == 9656
    assert chart.data[0].text[-1] == "≥ "
