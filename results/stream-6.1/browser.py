import json
import os
import sys
from datetime import datetime
from pathlib import Path

from playwright.sync_api import sync_playwright

root = Path(os.getenv("E2E61_DIR", "data/local/e2e-6.1"))
phase = sys.argv[1]
port = os.getenv("STREAMLIT_SERVER_PORT", "18561")
url = f"http://127.0.0.1:{port}/"
first = json.loads((root / "metar-open.jsonl").read_text().splitlines()[1])
last = first if phase == "open" else json.loads((root / "metar-close.jsonl").read_text())
observation_time = datetime.fromisoformat(last["event_time"])
window_time = datetime.fromisoformat(first["event_time"])
hour = window_time.strftime("%H:00")
with sync_playwright() as playwright:
    browser = playwright.chromium.launch(args=["--no-sandbox"])
    page = browser.new_page(viewport={"width": 1500, "height": 1000})
    page.route(
        "**/*",
        lambda route: route.continue_() if route.request.url.startswith(url) else route.abort(),
    )
    page.goto(url, wait_until="domcontentloaded")
    page.get_by_text("ПО ДАННЫМ POSTGRESQL", exact=False).wait_for(timeout=25000)
    page.get_by_text("Предупреждения пилотов (PIREP) за выбранный период").click()
    page.get_by_text("Турбулентность (лёгкая)", exact=True).wait_for()
    page.wait_for_function("document.querySelectorAll('.js-plotly-plot').length === 6")
    body = page.locator("body").inner_text()
    (root / f"screen-{phase}.txt").write_text(body)
    page.screenshot(path=root / f"screen-{phase}.png", full_page=True)
    for label in (
        "EHAM",
        "ПО ДАННЫМ POSTGRESQL",
        "METAR: 1",
        "Последнее наблюдение",
        f"{observation_time:%d.%m.%Y, %H:%M} UTC",
        "2 °C",
        "20 уз.",
        "35 уз.",
        "800 м",
        "1010 гПа",
        "Видимость 800 м < 1000 м",
        "Порывы 35 уз. ≥ 35 уз.",
        "Координаты неизвестны, высота ВС: 9000 фут.",
    ):
        assert label in body, label
    for label in ("Видимость 800 м < 1000 м", "Порывы 35 уз. ≥ 35 уз.", "Турбулентность (лёгкая)"):
        assert page.get_by_text(label, exact=True).count() == 1, label
    points = page.locator(".js-plotly-plot").evaluate_all(
        """(graphs, hour) => graphs.map(graph => {
      const trace = graph.data[0];
      const index = Array.from(trace.x).indexOf(hour);
      return [trace.x[index], trace.customdata[index], graph._fullData[0].y[index], trace.marker.symbol[index]];
    })""",
        hour,
    )
    expected = [
        [hour, window_time.strftime("%d.%m"), value, "circle-open" if phase == "open" else "circle"]
        for value in (3, 20, 800, 2.5, 35, 1011)
    ]
    assert points == expected, points
    print(f"{phase}: {last['event_id']}, points={points}; two METAR alerts; one raw PIREP warning")
