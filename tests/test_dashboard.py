from streamlit.testing.v1 import AppTest


def test_dashboard_filters():
    app = AppTest.from_file("../src/dashboard.py", default_timeout=15).run()
    assert not app.exception
    assert [v.value for v in app.metric] == ["6", "72", "3", "4"]
    app.selectbox[0].select("EBBR").run()
    assert not app.exception
    assert [v.value for v in app.metric] == ["1", "12", "0", "4"]
    assert app.dataframe[0].value.iloc[0]["Видимость, м"] == "—"
    app.selectbox[1].select(1).run()
    assert not app.exception
    assert [v.value for v in app.metric] == ["1", "2", "0", "2"]
    app.multiselect[0].set_value(["error"]).run()
    app.multiselect[1].set_value(["icing"]).run()
    assert not app.exception
    assert any("Нет сообщений" in v.value for v in app.info)
