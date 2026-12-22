import os
from datetime import UTC, datetime, timedelta
from unittest.mock import Mock

import pytest

from src import db_sink, nlp_worker
from src.dashboard import distance_nm, nearby, pilot_details
from src.schemas import EnrichedPirep, Pirep

NOW = datetime.now(UTC)
REPORT = Pirep(
    event_id="p",
    event_time=NOW,
    ingested_at=NOW,
    lat=0,
    lon=0,
    airport_id=None,
    raw_text="UA /TB MOD /RM SEV TURB ON FINAL",
    remarks="SEV TURB ON FINAL",
    turbulence=[{"intensity": "MOD"}],
)


def test_only_remarks_and_failure(monkeypatch):
    assert nlp_worker.enrich(REPORT.model_copy(update={"remarks": None})).status == "skipped"
    assert not nlp_worker.enrich(REPORT.model_copy(update={"remarks": "NO TURB"})).hazards
    monkeypatch.setattr(nlp_worker, "analyze_remarks", Mock(side_effect=RuntimeError))
    error = nlp_worker.enrich(REPORT)
    assert error.status == "error" and not error.hazards and error.flight_phase == "unknown"


@pytest.mark.parametrize("error", [None, "failed"])
def test_delivery(error):
    consumer, producer, message = Mock(), Mock(), Mock()
    message.error.return_value = None
    message.key.return_value = b"p"
    message.value.return_value = REPORT.model_dump_json()
    consumer.commit.return_value = []
    producer.flush.return_value = 0
    producer.produce.side_effect = lambda *args, **kwargs: kwargs["on_delivery"](error, None)
    if error:
        with pytest.raises(RuntimeError):
            nlp_worker.process(consumer, producer, message)
        consumer.commit.assert_not_called()
        return
    nlp_worker.process(consumer, producer, message)
    consumer.commit.assert_called_once_with(message=message, asynchronous=False)
    args, kwargs = producer.produce.call_args
    result = EnrichedPirep.model_validate_json(kwargs["value"])
    assert args == ("pirep.enriched",) and kwargs["key"] == b"p"
    assert result.hazards == ["turbulence"] and result.flight_phase == "approach"


def test_geography_and_unique_hazards():
    raw = REPORT.model_dump()
    raw["nlp"] = nlp_worker.enrich(REPORT).model_dump()
    items = list(pilot_details([raw], NOW, NOW + timedelta(hours=1), raw))
    assert items[0]["hazards"] == {"turbulence": "moderate"}
    assert nearby(items[0], 5)
    assert nearby({"distance": 20}, 20) and not nearby({"distance": 20.01}, 20)
    assert distance_nm(raw, dict(raw, lat=None)) is None
    assert distance_nm(raw, dict(raw, lat=1)) == pytest.approx(60.04, abs=0.01)
    assert distance_nm(dict(raw, lon=179.9), dict(raw, lon=-179.9)) < 13


@pytest.mark.skipif(os.getenv("TEST_PIREP_POSTGRES") != "1", reason="requires local PostgreSQL")
def test_enrichment_before_raw_and_retry():
    with db_sink.connect() as db:
        db.execute("SET search_path TO pg_temp")
        db_sink.initialize(db)
        ok = nlp_worker.enrich(REPORT)
        for event in (
            ok,
            ok,
            REPORT,
            EnrichedPirep(
                **REPORT.model_dump(),
                status="error",
                model_version="lark-v2",
                processed_at=ok.processed_at + timedelta(seconds=1),
            ),
        ):
            db_sink.store(db, event)
        rows = db_sink.read_reports(db, NOW, NOW + timedelta(seconds=1))
        assert len(rows) == 1 and rows[0]["nlp"]["status"] == "ok"


def test_dashboard_default_area(monkeypatch):
    from streamlit.testing.v1 import AppTest

    from src import dashboard_demo

    end = dashboard_demo.END
    rows = []
    for minutes, lon in [(60, 4.77), (61, 5.4), (1, 10), (2, None)]:
        report = REPORT.model_copy(
            update=dict(
                event_time=end - timedelta(minutes=minutes),
                lat=52.31,
                lon=lon,
                remarks="LLWS ON FINAL",
                raw_text="UA /TB MOD /RM LLWS ON FINAL",
            )
        )
        rows.append(dict(report.model_dump(), nlp=nlp_worker.enrich(report).model_dump()))
    monkeypatch.setenv("DASHBOARD_MODE", "demo")
    monkeypatch.setattr(dashboard_demo, "pilot_reports", lambda: rows)
    app = AppTest.from_file("../src/dashboard.py", default_timeout=15).run()
    app.selectbox[0].select("EHAM").run()
    assert not app.exception
    assert not any("за последний час" in m.value for m in app.markdown)
    assert any("Сдвиг ветра" in m.value for m in app.markdown)
    assert any("Заход на посадку" in m.value for m in app.markdown)
    assert len(app.expander[0].text) == 2
    assert app.slider[0].value == 50 and not app.expander[0].checkbox
    app.slider[0].set_value(10).run()
    assert len(app.expander[0].text) == 1
    app.selectbox[0].select("EGLL").run()
    assert app.slider[0].value == 10
    assert not app.expander[0].text
    app.selectbox[0].select("EHAM").run()
    assert len(app.expander[0].text) == 1
    app.expander[0].multiselect[0].select("icing").run()
    assert not app.exception and not app.expander[0].text
