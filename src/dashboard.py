"""Run from the repository root with python -m streamlit run src/dashboard.py."""

import json
import math
import os
from datetime import UTC, datetime, timedelta
from itertools import batched

import pandas as pd
import plotly.graph_objects as go
import psycopg
import pydeck as pdk
import streamlit as st
from dotenv import dotenv_values
from pydeck.io.html import cdn_picker

from src import airports, db_sink
from src.dashboard_demo import END, pilot_reports, snapshots

NAMES = {
    "EHAM": "Амстердам, Схипхол",
    "EGLL": "Лондон, Хитроу",
    "EDDF": "Франкфурт-на-Майне",
    "LFPG": "Париж, Шарль-де-Голль",
    "EBBR": "Брюссель",
    "EDDH": "Гамбург",
}
COLORS = {
    "Есть предупреждение": [210, 77, 15],
    "Без предупреждений": [0, 125, 108],
    "Неполные данные": [36, 67, 117],
}
PENDING = "Нет оценки"
LIVE_COLORS = {key: value for key, value in COLORS.items() if key != "Без предупреждений"}
LIVE_COLORS[PENDING] = [106, 115, 129]
SELECTED = [124, 58, 237]
OPACITY = 185


def airport_name(code):
    return f"{NAMES[code]} ({code})" if code in NAMES else code


def station_label(code, info):
    if not info:
        return code
    codes = " / ".join(dict.fromkeys(filter(None, (code, info["iata"]))))
    return f"{info['name']} ({codes})"


def live_stations(rows, directory):
    stations = []
    for row in rows:
        code = row["airport_id"]
        info = directory.get(code)
        station = dict(
            row,
            name=station_label(code, info),
            location="",
            municipality=None,
            country=None,
            assessment_pending=True,
        )
        if info:
            station.update(municipality=info["city"], country=info["country"])
            location = [info["city"], info["country"]]
            if info["elevation"] is not None:
                location.append(f"Высота над уровнем моря {info['elevation']} фут.")
            station["location"] = ", ".join(filter(None, location))
            if row["lat"] is None or row["lon"] is None:
                station.update(lat=info["lat"], lon=info["lon"])
        stations.append(station)
    return pd.DataFrame(stations)


def reading(value, unit, bound=False):
    if pd.isna(value):
        return "Нет данных"
    return ("≥ " if bound else "") + f"{value:g} {unit}"


def visibility(meters, bound):
    return reading(round(meters) if pd.notna(meters) else None, "м", bound)


# Demo severity only. The processor supplies the initial alert threshold.
RULES = {
    "low_visibility": ("Видимость", "<", "м", 500),
    "strong_wind": ("Ветер", "≥", "уз.", 35),
    "wind_gust": ("Порывы", "≥", "уз.", 45),
    "low_ceiling": ("Низкая облачность", "<", "фут.", 500),
}
WEATHER_RULES = {
    "thunderstorm": ("Гроза", "red"),
    "freezing_rain": ("Ледяной дождь", "red"),
    "heavy_precipitation": ("Сильные осадки", "orange"),
    "fog": ("Туман", "orange"),
}


def alert_color(alert):
    if alert.rule in WEATHER_RULES:
        return WEATHER_RULES[alert.rule][1]
    _, op, _, severe = RULES[alert.rule]
    red = alert.value < severe if op == "<" else alert.value >= severe
    return "red" if red else "orange"


def alert_text(alert):
    if alert.rule in WEATHER_RULES:
        return f"{WEATHER_RULES[alert.rule][0]} ({alert.wx_code})"
    name, op, unit, _ = RULES[alert.rule]
    return f"{name} {alert.value:g} {unit} {op} {alert.threshold:g} {unit}"


CATEGORY_COLORS = {"VFR": "green", "MVFR": "blue", "IFR": "red", "LIFR": "violet"}
COVER = {
    "FEW": "Малооблачно",
    "SCT": "Рассеянная",
    "BKN": "Значительная",
    "OVC": "Сплошная",
    "OVX": "Небо скрыто",
    "CLR": "Ясно",
    "SKC": "Ясно",
}
WEATHER = {
    "FG": "Туман",
    "BR": "Дымка",
    "HZ": "Мгла",
    "RA": "Дождь",
    "SN": "Снег",
    "DZ": "Морось",
    "TS": "Гроза",
    "TSRA": "Гроза с дождём",
    "SHRA": "Ливневый дождь",
    "SHSN": "Снежный заряд",
    "FZRA": "Ледяной дождь",
    "FZFG": "Переохлаждённый туман",
    "RASN": "Дождь со снегом",
    "GR": "Град",
}


def weather_text(value):
    if not value:
        return "Не указаны"
    groups = []
    for group in value.split():
        code = group.lstrip("+-")
        intensity = {"-": "слабая", "+": "сильная"}.get(group[0])
        label = WEATHER.get(code)
        if label and intensity:
            label += f" ({intensity} интенсивность)"
        groups.append(label or group)
    return ", ".join(groups)


def cloud_text(layers):
    parts = []
    for layer in layers:
        cover = layer.get("cover")
        base = layer.get("base_ft_agl")
        label = COVER.get(cover, cover or "")
        if pd.notna(base):
            label = f"{label} {base:g} фут.".strip()
        if label:
            parts.append(label)
    return ", ".join(parts) or "Нет данных"


def wind_text(row):
    speed = reading(row.wind_speed_kt, "уз.")
    if row.wind_speed_kt == 0:
        return "Штиль"
    if row.wind_variable:
        return f"{speed}, переменный"
    degrees = row.wind_dir_degrees
    if pd.isna(degrees):
        return speed
    directions = ("С", "СВ", "В", "ЮВ", "Ю", "ЮЗ", "З", "СЗ")
    direction = directions[int((degrees + 22.5) // 45) % 8]
    return f"{speed}, {direction} ({degrees:g}°)"


PARAMETER_HELP = {
    "Температура": "Температура воздуха у поверхности аэродрома в градусах Цельсия.",
    "Ветер": "Средняя скорость в узлах и направление, откуда дует ветер. "
    "С — север, В — восток, Ю — юг, З — запад. Градусы отсчитываются от истинного севера по часовой стрелке.",
    "Порывы": "Максимальная скорость кратковременного усиления ветра в узлах. "
    "Если порывы не указаны в сводке, их скорость неизвестна.",
    "Видимость": "Горизонтальная видимость на аэродроме в метрах. Знак ≥ означает «не менее».",
    "Точка росы": "Температура, до которой должен остыть воздух для насыщения водяным паром. "
    "Чем она ближе к температуре воздуха, тем выше относительная влажность.",
    "Давление (QNH)": "Давление для настройки высотомера в гектопаскалях. "
    "На земле при этой настройке высотомер показывает высоту аэродрома над уровнем моря.",
    "Облачность": "Доля неба, покрытая облаками, и высота основания каждого слоя "
    "в футах над аэродромом.",
    "Погодные явления": "Явления из сводки METAR, например дождь, снег или туман. "
    "Если явления не указаны, поле остаётся без расшифровки.",
}
CATEGORY_HELP = (
    "Категория из сводки AWC зависит от видимости и высоты нижней границы значительной "
    "или сплошной облачности. От лучших условий к худшим — VFR, MVFR, IFR, LIFR. "
    "Предупреждения проекта рассчитываются отдельно."
)
CHART_HELP = {
    "avg_temperature_c": "Средняя температура по наблюдениям за каждый час.",
    "max_wind_speed_kt": "Наибольшая за час скорость устойчивого ветра без учёта порывов.",
    "avg_dewpoint_c": "Средняя точка росы по наблюдениям за час.",
    "max_wind_gust_kt": "Самый сильный зарегистрированный порыв за час. Пропуски не означают штиль.",
    "avg_altimeter_hpa": "Среднее за час давление QNH в гектопаскалях.",
    "min_visibility_m": "Наименьшая видимость за час. Знак ≥ означает «не менее».",
}


def category_text(value):
    return value if value in CATEGORY_COLORS else "Нет данных"


def indicators(chosen, alerts):
    active = alerts[alerts.event_id == chosen.event_id]
    category = category_text(chosen.get("flight_category"))
    with st.container(horizontal=True):
        if active.empty:
            label = status(chosen, set())
            st.badge(label, color={PENDING: "gray", "Неполные данные": "blue"}.get(label, "green"))
        else:
            for alert in active.itertuples():
                st.badge(alert_text(alert), color=alert_color(alert))
        color = CATEGORY_COLORS.get(category, "gray")
        st.markdown(
            f":{color}-badge[Лётные условия: {category}]", help=CATEGORY_HELP, width="content"
        )


def select_from_map():
    code = st.session_state["weather-map"].airport
    if code in st.session_state["airport_codes"]:
        st.session_state["airport"] = code


@st.cache_resource
def map_component():
    return st.components.v2.component(
        "airport_map",
        html='<iframe title="Карта аэропортов" style="display:block;width:100%;height:405px;border:0"></iframe>',
        js="""
        export default function ({ parentElement, data, setTriggerValue }) {
          const frame = parentElement.querySelector("iframe");
          function draw() {
            const win = frame.contentWindow;
            const container = win.document.getElementById("map");
            const coords = win.document.querySelector("output");
            if (frame.deck) {
              const update = { layers: data.spec.layers };
              if (data.focus && frame.focusCode !== data.focus) {
                update.initialViewState = data.spec.initialViewState;
              }
              win.updateDeck(update, frame.deck);
            } else {
              frame.deck = win.createDeck({
                container, jsonInput: data.spec, tooltip: data.tooltip, showError: true
              });
            }
            frame.focusCode = data.focus;
            frame.deck.setProps({
              onClick: ({ object }) => {
                if (object?.code) setTriggerValue("airport", object.code);
              },
              onHover: ({ coordinate }) => {
                if (!coordinate) return;
                const [lon, lat] = coordinate;
                coords.textContent = lat.toFixed(4) + "°, " + lon.toFixed(4) + "°";
                coords.hidden = false;
              }
            });
            container.onpointerleave = () => { coords.hidden = true; };
          }
          if (frame.deck) draw();
          else {
            frame.onload = draw;
            if (!frame.hasAttribute("srcdoc")) frame.srcdoc = data.document;
          }
        }
        """,
    )


@st.cache_data
def map_document():
    # Use the JS shipped with Pydeck. The standard HTML template adds CDN scripts.
    return """<!doctype html><meta charset="utf-8"><style>
    body {margin:0; overflow:hidden}
    #map {position:relative; height:100vh}
    .maplibregl-canvas {position:absolute; left:0; top:0}
    .maplibregl-control-container {display:none}
    output,footer {position:absolute; bottom:5px; background:#ffffffe6; color:#183046;
        padding:3px 6px; border-radius:5px; z-index:5; font:11px sans-serif}
    output {left:6px; pointer-events:none; font:12px monospace}
    footer {right:6px}
    </style><div id="map"></div><output hidden></output>
    <footer><a href="https://www.openstreetmap.org/copyright" target="_blank">© OSM</a>
   , <a href="https://carto.com/attributions" target="_blank">© CARTO</a></footer>
    """ + cdn_picker(offline=True)


def legend(colors):
    entries = []
    for label, rgb in colors.items():
        color = f"rgba({','.join(map(str, rgb))},{OPACITY / 255:.3f})"
        entries.append(
            f'<span><i style="display:inline-block;width:10px;height:10px;'
            f'border-radius:50%;background:{color}"></i> {label}</span>'
        )
    rgb = ",".join(map(str, SELECTED))
    entries.append(
        f'<span><i style="display:inline-block;width:10px;height:10px;border-radius:50%;'
        f"background:rgb({rgb});box-shadow:0 0 0 3px rgba({rgb},.8),"
        f'0 0 0 6px rgba({rgb},.2)"></i>  Выбранный аэропорт</span>'
    )
    st.html(
        '<div style="display:flex;flex-wrap:wrap;gap:12px 26px;font-size:14px;padding:4px 6px">'
        + "".join(entries)
        + "</div>"
    )


def status(row, warned):
    if row.event_id in warned:
        return "Есть предупреждение"
    if pd.isna(row.visibility_m) or pd.isna(row.wind_speed_kt) or pd.isna(row.temperature_c):
        return "Неполные данные"
    return PENDING if getattr(row, "assessment_pending", False) else "Без предупреждений"


def airport_map(latest, alerts, selected):
    warned = set(alerts.event_id)
    points = []
    selected_points = []
    for row in latest.dropna(subset=["lat", "lon"]).itertuples():
        label = status(row, warned)
        color = (LIVE_COLORS if "assessment_pending" in latest else COLORS)[label]
        position = [row.lon, row.lat]
        if row.airport_id == selected:
            selected_points.append({"position": position, "color": SELECTED})
        points.append(
            dict(
                position=position,
                name=getattr(row, "name", airport_name(row.airport_id)),
                code=row.airport_id,
                status=label,
                color=[*color, OPACITY],
                temp=reading(row.temperature_c, "°C"),
                wind=wind_text(row),
                category=category_text(row.flight_category),
                visibility=visibility(row.visibility_m, row.visibility_is_lower_bound),
            )
        )
    layers = [
        pdk.Layer(
            "ScatterplotLayer",
            [{**point, "color": [*point["color"], alpha]} for point in selected_points],
            id=f"glow-{radius}",
            get_position="position",
            get_radius=radius,
            radius_units="'pixels'",
            get_fill_color="color",
        )
        for radius, alpha in [(14, 50), (9, 220)]
    ]
    layers.append(
        pdk.Layer(
            "ScatterplotLayer",
            points,
            id="airports",
            get_position="position",
            get_radius=5,
            radius_units="'pixels'",
            get_fill_color="color",
            stroked=True,
            get_line_color=[255, 255, 255, 185],
            line_width_min_pixels=1,
            pickable=True,
        )
    )
    view = dict(latitude=51.45, longitude=4.8, zoom=4.45, min_zoom=4, max_zoom=10)
    if "assessment_pending" in latest:
        lon, lat = selected_points[0]["position"] if selected_points else (0, 20)
        view.update(latitude=lat, longitude=lon, zoom=5 if selected_points else 1, min_zoom=0)
    return pdk.Deck(
        layers=layers,
        map_provider="carto",
        map_style="light",
        initial_view_state=pdk.ViewState(**view),
    )


PERIODS = (24, 12, 6, 3)


def period_label(hours):
    unit = "часа" if hours in (3, 24) else "часов"
    return f"Последние {hours} {unit}"


def trend(data, column, color):
    fig = go.Figure(
        go.Scatter(
            x=data.window_start.dt.strftime("%H:%M"),
            customdata=data.window_start.dt.strftime("%d.%m"),
            y=data[column].round() if column == "min_visibility_m" else data[column],
            mode="lines+markers",
            connectgaps=False,
            line=dict(color=color, width=3),
            marker=dict(size=9, symbol=["circle" if v else "circle-open" for v in data.is_final]),
            text=[
                "≥ " if column == "min_visibility_m" and v else ""
                for v in data.min_visibility_is_lower_bound
            ],
            hovertemplate="%{customdata} %{x} UTC, %{text}%{y}<extra></extra>",
        )
    )
    fig.update_layout(
        height=210,
        margin=dict(l=0, r=8, t=10, b=0),
        xaxis=dict(type="category", nticks=4, title="Время, UTC"),
        yaxis=dict(nticks=4),
    )
    return fig


def table_rows(latest, alerts):
    rows = latest.copy()
    warned = set(alerts.event_id)
    if "name" not in rows:
        rows["name"] = rows.airport_id.map(airport_name)
    rows["category"] = rows.flight_category.map(category_text)
    rows["status"] = [status(row, warned) for row in rows.itertuples()]
    details = {}
    for alert in alerts.itertuples():
        details.setdefault(alert.event_id, []).append(
            {"text": alert_text(alert), "color": alert_color(alert)}
        )
    for items in details.values():
        items.sort(key=lambda item: item["color"] != "red")
    rows["details"] = rows.event_id.map(lambda event: details.get(event, []))
    rows["level"] = [
        items[0]["color"]
        if items
        else {PENDING: "gray", "Неполные данные": "blue"}.get(label, "green")
        for items, label in zip(rows.details, rows.status, strict=True)
    ]
    rows["severity"] = rows.level.map({"red": 3, "orange": 2, "green": 1, "gray": 1, "blue": 0})
    rows["count_alerts"] = rows.details.map(len)
    return rows.sort_values(["severity", "count_alerts", "name"], ascending=[False, False, True])


def open_airport():
    code = st.session_state["airport-table"].airport
    if code in st.session_state["airport_codes"]:
        st.session_state["airport"] = code
        st.session_state["view"] = "Карта"


@st.cache_resource
def table_component():
    return st.components.v2.component(
        "airport_table",
        html='<div class="scroll"><table aria-label="Аэропорты"><thead></thead><tbody></tbody></table></div>',
        css="""
        .scroll {overflow:auto; border:1px solid #8885; border-radius:10px}
        table {border-collapse:collapse; width:100%; font-size:14px; color:inherit}
        th,td {padding:10px 12px; text-align:left; vertical-align:middle; line-height:1.45}
        th {background:#8881; font-weight:500; white-space:nowrap}
        td {border-top:1px solid #8884}
        th + th, td + td {border-left:1px solid #8884}
        td:first-child {min-width:155px}
        td:nth-child(2) {text-align:center}
        .municipality {display:block; margin-top:2px; opacity:.76; font-size:13px}
        td:last-child {min-width:190px; overflow-wrap:anywhere}
        .indicator {display:flex; align-items:baseline; gap:7px}
        .indicator + .indicator {margin-top:4px}
        .indicator::before {content:""; flex:0 0 9px; height:9px; border-radius:50%;
                            background:var(--dot)}
        .red {--dot:#d43343}
        .orange {--dot:#ec8516}
        .green {--dot:#007d6c}
        .blue {--dot:#36609a}
        .gray {--dot:#6a7381}
        td:nth-child(n+5):not(:last-child) {text-align:right; white-space:nowrap}
        button {font:inherit; color:inherit; cursor:pointer; padding:0; border:0;
                background:none; text-align:left}
        tbody tr {cursor:pointer}
        tbody tr:hover, tbody tr:focus-within {background:#7889df20}
        button:hover {text-decoration:underline}
        """,
        js="""
        export default function ({parentElement, data, setTriggerValue}) {
          const table = parentElement.querySelector("table");
          const head = table.tHead;
          const body = table.tBodies[0];
          const bySeverity = key => key === "details" || key === "status";
          function indicator(cell, text, color) {
            const item = document.createElement("div");
            item.className = "indicator " + color;
            item.textContent = text;
            item.title = {red:"Красный уровень", orange:"Оранжевый уровень",
                          gray:"Нет оценки", green:"Без предупреждений", blue:"Неполные данные"}[color];
            cell.append(item);
          }
          function draw(key, direction) {
            table.dataset.key = key;
            table.dataset.direction = direction;
            head.replaceChildren();
            const header = head.insertRow();
            for (const [field, label] of Object.entries(data.columns)) {
              const th = document.createElement("th");
              const active = field === key;
              const button = document.createElement("button");
              button.title = data.hints[field];
              button.textContent = label + (active ? (direction === 1 ? " ↑" : " ↓") : "");
              if (active) th.setAttribute("aria-sort", direction === 1 ? "ascending" : "descending");
              button.onclick = () => draw(field, active ? -direction : (bySeverity(field) ? -1 : 1));
              th.append(button);
              header.append(th);
            }
            const rows = [...data.rows].sort((a,b) => {
              if (bySeverity(key)) {
                return direction * (a.severity - b.severity || a.details.length - b.details.length)
                  || a.name.localeCompare(b.name, "ru");
              }
              const x = a[key], y = b[key];
              if (x == null || y == null) return Number(x == null) - Number(y == null);
              return direction * (typeof x === "number" ? x-y : x.localeCompare(y, "ru"));
            });
            body.replaceChildren();
            for (const row of rows) {
              const tr = body.insertRow();
              tr.onclick = () => setTriggerValue("airport", row.airport_id);
              for (const field of Object.keys(data.columns)) {
                const cell = tr.insertCell();
                if (field === "name") {
                  const link = document.createElement("button");
                  link.textContent = row.name;
                  cell.append(link);
                  if (row.municipality) {
                    const place = document.createElement("span");
                    place.className = "municipality";
                    place.textContent = row.municipality;
                    cell.append(place);
                  }
                } else if (field === "details") {
                  for (const alert of row.details) indicator(cell, alert.text, alert.color);
                } else if (field === "status") {
                  indicator(cell, row.status, row.level);
                } else {
                  cell.textContent = field === "visibility_m" ? row.visibility : row[field] ?? "—";
                }
              }
            }
          }
          draw(table.dataset.key || "details", Number(table.dataset.direction) || -1);
        }
        """,
    )


def search_stations(rows, query):
    query = query.strip()
    if not query:
        return rows
    if len(query) == 2 and rows.country.eq(query.upper()).any():
        return rows[rows.country.eq(query.upper())]
    return rows[
        rows.name.str.contains(query, case=False, regex=False)
        | rows.municipality.fillna("").str.contains(query, case=False, regex=False)
    ]


def airport_table(latest, alerts):
    rows = table_rows(latest, alerts)
    search, states, rules, countries = st.columns([1.5, 1, 1.2, 0.9])
    query = search.text_input(
        "Поиск аэропорта",
        placeholder="Название, город, ICAO, IATA или страна",
        help="Поиск по названию и населённому пункту. Двухбуквенный код страны из списка фильтрует точно, например NL или US.",
    )
    colors = LIVE_COLORS if "assessment_pending" in rows else COLORS
    labels = states.multiselect("Состояние", list(colors), placeholder="Все состояния")
    rule_names = {key: rule[0] for key, rule in (RULES | WEATHER_RULES).items()}
    types = rules.multiselect(
        "Предупреждения",
        list(rule_names),
        placeholder="Все виды предупреждений",
        format_func=rule_names.get,
    )
    selected_countries = countries.multiselect(
        "Страна",
        sorted(rows.country.dropna().unique()),
        placeholder="Все страны",
        help="Двухбуквенный код страны ISO 3166-1. Можно выбрать несколько.",
    )
    rows = search_stations(rows, query)
    if selected_countries:
        rows = rows[rows.country.isin(selected_countries)]
    if labels:
        rows = rows[rows.status.isin(labels)]
    if types:
        events = alerts.loc[alerts.rule.isin(types), "event_id"]
        rows = rows[rows.event_id.isin(events)]
    st.caption(f"Показано {len(rows)} из {len(latest)}")
    if rows.empty:
        st.info("Аэропортов с такими параметрами нет. Попробуйте изменить фильтры.")
        return
    columns = {
        "name": "Аэропорт",
        "country": "Страна",
        "status": "Состояние",
        "category": "Категория",
        "temperature_c": "°C",
        "wind_speed_kt": "Ветер, уз.",
        "wind_gust_kt": "Порывы, уз.",
        "visibility_m": "Видимость, м",
        "details": "Предупреждения",
    }
    # Keep numeric visibility for sorting and its lower-bound notation for display.
    records = rows[[*columns, "airport_id", "municipality", "level", "severity"]].astype(object)
    records["visibility"] = [
        visibility(row.visibility_m, row.visibility_is_lower_bound) for row in rows.itertuples()
    ]
    hints = {
        "name": "Под названием указан населённый пункт, если он известен. Нажмите на строку, чтобы открыть карту.",
        "country": "Двухбуквенный код страны. Прочерк означает, что страна неизвестна.",
        "status": "Состояние по последней сводке и учебным правилам предупреждений.",
        "category": CATEGORY_HELP,
        "temperature_c": PARAMETER_HELP["Температура"],
        "wind_speed_kt": "Средняя скорость ветра в узлах без учёта порывов.",
        "wind_gust_kt": PARAMETER_HELP["Порывы"],
        "visibility_m": PARAMETER_HELP["Видимость"],
        "details": "Сортировка по самому серьёзному предупреждению, затем по количеству предупреждений.",
    }
    table_component()(
        data={
            "columns": columns,
            "hints": hints,
            "rows": records.where(records.notna(), None).to_dict("records"),
        },
        key="airport-table",
        on_airport_change=open_airport,
    )


HAZARDS = {
    "turbulence": "Турбулентность",
    "icing": "Обледенение",
    "wind_shear": "Сдвиг ветра",
    "precipitation": "Осадки",
    "low_visibility": "Низкая видимость",
    "other": "Другие явления",
}
PHASES = {
    "takeoff": "Взлёт",
    "climb": "Набор высоты",
    "cruise": "Крейсерский полёт",
    "descent": "Снижение",
    "approach": "Заход на посадку",
    "landing": "Посадка",
}
SEVERITIES = {
    "trace": "Следы",
    "light": "Слабая",
    "moderate": "Умеренная",
    "severe": "Сильная",
    "extreme": "Экстремальная",
}
LAYER_LEVELS = {
    "TRC": "trace",
    "LGT": "light",
    "MOD": "moderate",
    "SEV": "severe",
    "EXTRM": "extreme",
}
NLP_STATUS = {
    "ok": "NLP",
    "skipped": "Нет комментария",
    "error": "Ошибка NLP",
    "pending": "Нет результата NLP",
}
RADIUS_NM = 50


def distance_nm(report, station):
    if station is None or any(
        pd.isna(point[k]) for point in (station, report) for k in ("lat", "lon")
    ):
        return None
    lat, other = math.radians(station["lat"]), math.radians(report["lat"])
    delta = math.radians(report["lon"] - station["lon"])
    a = (
        math.sin((lat - other) / 2) ** 2
        + math.cos(lat) * math.cos(other) * math.sin(delta / 2) ** 2
    )
    return 2 * (6371.0088 / 1.852) * math.asin(math.sqrt(min(1, a)))


def pilot_details(reports, start, end, station=None):
    for report in reports:
        if not start <= report["event_time"] < end:
            continue
        nlp = report.get("nlp") or {}
        hazards = {}
        for key in ("turbulence", "icing"):
            codes = {
                code
                for layer in report.get(key, [])
                for code in (layer.get("intensity") or "").upper().split("-")
            }
            level = next((LAYER_LEVELS[c] for c in reversed(LAYER_LEVELS) if c in codes), None)
            if level:
                hazards[key] = level
        structured = set(hazards)
        # A report-level intensity cannot be attributed to each of several hazards.
        predicted = nlp.get("hazards", [])
        for key in predicted:
            hazards.setdefault(key, nlp["severity"] if len(predicted) == 1 else "unknown")
        yield dict(
            report=report,
            distance=distance_nm(report, station),
            hazards=hazards,
            structured=structured,
            phase=nlp.get("flight_phase"),
            status=nlp.get("status", "pending"),
        )


def hazard_labels(item):
    for key, level in item["hazards"].items():
        label = HAZARDS[key]
        if level in SEVERITIES:
            adjective = SEVERITIES[level].lower()
            if key == "icing":
                adjective = (
                    adjective.removesuffix("ая") + "ое" if adjective.endswith("ая") else adjective
                )
            elif key == "wind_shear":
                adjective = adjective.replace("ая", "ый")
            elif key == "precipitation":
                adjective = adjective.replace("ая", "ые")
            elif key == "other":
                adjective = f"интенсивность {adjective}"
            label += f" ({adjective})"
        yield key, label, "red" if level in {"severe", "extreme"} else "orange"


def pilot_warnings(reports, start, end):
    for item in pilot_details(reports, start, end):
        for _, label, color in hazard_labels(item):
            yield item["report"], label, color


def nearby(item):
    return item["distance"] is not None and item["distance"] <= RADIUS_NM


def show_report(item, *, compact=False):
    report = item["report"]
    position = "Координаты неизвестны"
    if item["distance"] is not None:
        position = f"{item['distance']:.1f} NM от аэропорта"
    elif pd.notna(report["lat"]) and pd.notna(report["lon"]):
        position = f"{report['lat']:.2f}°, {report['lon']:.2f}°"
    altitude = reading(report["altitude_ft_msl"], "фут.")
    st.caption(f"{report['event_time']:%d.%m %H:%M} UTC, {position}, высота ВС (MSL): {altitude}")
    with st.container(horizontal=True):
        for key, label, color in hazard_labels(item):
            if key not in item["structured"]:
                label += " (NLP)"
            st.badge(label, color=color)
        if item["phase"] in PHASES:
            st.badge(PHASES[item["phase"]], color="blue")
    if not compact:
        if report.get("event_id", "").startswith("showcase-"):
            st.caption("Учебный пример Replay")
        if report.get("raw_text"):
            st.text(report["raw_text"])
        status = NLP_STATUS[item["status"]]
        if item["status"] == "ok":
            status = (
                "Комментарий обработан NLP"
                if report["nlp"]["hazards"]
                else "NLP не выявил явлений в комментарии"
            )
        st.caption(status)


def show_recent(items, end, station):
    with st.container(border=True):
        st.markdown(f"**Сообщения пилотов за последний час в радиусе {RADIUS_NM} NM**")
        if pd.isna(station.lat) or pd.isna(station.lon):
            st.caption("Координаты аэропорта неизвестны. Расстояние определить нельзя.")
            return
        recent = [
            item
            for item in items
            if nearby(item) and item["report"]["event_time"] >= end - timedelta(hours=1)
        ]
        if not recent:
            st.caption("Нет сообщений за последний час.")
            return
        warnings = [item for item in recent if item["hazards"]]
        st.caption(f"Всего сообщений: {len(recent)}, с отмеченными явлениями: {len(warnings)}")
        if warnings:
            with st.popover("Показать сообщения с явлениями"):
                for item in warnings:
                    show_report(item, compact=True)
            with st.container(horizontal=True):
                labels = {}
                for item in warnings:
                    for key, _, color in hazard_labels(item):
                        if labels.get(key) != "red":
                            labels[key] = color
                for key, color in labels.items():
                    st.badge(HAZARDS[key], color=color)


def show_pilot_warnings(items, *, expanded=False, station=None):
    with st.expander("Предупреждения пилотов (PIREP) за выбранный период", expanded=expanded):
        if station is not None and pd.notna(station.lat) and pd.notna(station.lon):
            if st.checkbox(f"Только в радиусе {RADIUS_NM} NM от {station.airport_id}"):
                items = [item for item in items if nearby(item)]
            else:
                st.caption("Все районы полётов")
        cols = st.columns(4)
        hazards = cols[0].multiselect("Явления", HAZARDS.keys(), format_func=HAZARDS.get)
        levels = cols[1].multiselect("Интенсивность", SEVERITIES.keys(), format_func=SEVERITIES.get)
        phases = cols[2].multiselect("Фаза полёта", PHASES.keys(), format_func=PHASES.get)
        statuses = cols[3].multiselect(
            "Обработка /RM", NLP_STATUS.keys(), format_func=NLP_STATUS.get
        )
        rows = [
            item
            for item in items
            if (not phases or item["phase"] in phases)
            and (not statuses or item["status"] in statuses)
            and (
                not (hazards or levels)
                or any(
                    (not hazards or h in hazards) and (not levels or level in levels)
                    for h, level in item["hazards"].items()
                )
            )
        ]
        st.caption(f"Сообщений: {len(rows)}")
        page = 1
        if len(rows) > 25:
            page = st.number_input("Страница", 1, math.ceil(len(rows) / 25), 1)
        for item in rows[(page - 1) * 25 : page * 25]:
            show_report(item)


def disclaimer():
    st.html(
        '<p style="text-align:center;font-size:0.9rem;opacity:0.8">'
        "Это учебный проект. Система предназначена для учебной аналитики, "
        "а не для принятия решений о безопасности полётов.</p>"
    )


@st.fragment(run_every=60)
def live_dashboard():
    end = datetime.now(UTC)
    hours = st.session_state.get("period", PERIODS[0])
    start = end - timedelta(hours=hours)
    try:
        with db_sink.connect() as db:
            reports = db_sink.read_reports(db, start, end)
            observations = db_sink.read_latest(db, start, end)
            directory = airports.lookup(db, [r["airport_id"] for r in observations])
            latest = live_stations(observations, directory)
            st.caption(f"ПО ДАННЫМ POSTGRESQL / {end:%d.%m.%Y, %H:%M} UTC / METAR: {len(latest)}")
            if latest.empty:
                st.selectbox("Период", PERIODS, key="period", format_func=period_label)
                st.info("За выбранный период нет сводок METAR.")
                show_pilot_warnings(list(pilot_details(reports, start, end)), expanded=True)
                return
            alerts = pd.DataFrame(db_sink.read_alerts(db, start, end))
            if alerts.empty:
                alerts = pd.DataFrame(columns=["event_id", "rule"])
            code = st.session_state.get("airport")
            if code not in latest.airport_id.values:
                code = latest.sort_values("name").iloc[0].airport_id
                st.session_state["airport"] = code
            first_hour = end.replace(minute=0, second=0, microsecond=0) - timedelta(hours=hours - 1)
            stats = pd.DataFrame(db_sink.read_stats(db, code, first_hour, end))
    except psycopg.errors.UndefinedTable:
        st.warning("Таблицы ещё не созданы. Запустите python -m src.db_sink.")
        return
    except (psycopg.Error, KeyError, ValueError):
        st.error("Не удалось прочитать данные. Проверьте подключение к PostgreSQL и формат данных.")
        return
    if alerts.empty:
        st.caption("Нет результатов проверки предупреждений METAR. Состояние погоды не оценено.")
    show_dashboard(latest, stats, alerts, reports, end, live=True)


def render():
    st.set_page_config(page_title="Погода в аэропортах", layout="wide")
    st.html("""
        <style>
        [data-testid="stAppDeployButton"],
        [data-testid="stMainMenu"],
        [data-testid="stStatusWidget"] {
            display: none !important;
        }
        </style>
    """)
    mode = os.getenv("DASHBOARD_MODE", dotenv_values(".env").get("DASHBOARD_MODE", "demo"))
    if mode == "demo":
        st.caption(f"ДЕМО / ЗАПАДНАЯ ЕВРОПА / {END:%d.%m.%Y}, {END:%H:%M} UTC")
    st.title("Погода в аэропортах")
    if mode == "live":
        live_dashboard()
    elif mode == "demo":
        show_dashboard(*snapshots(), pilot_reports(), END, live=False)
    else:
        st.error("Неизвестный режим. Проверьте DASHBOARD_MODE в .env.")
    disclaimer()


def show_dashboard(latest, stats, alerts, reports, end, *, live):
    st.radio(
        "Раздел",
        ["Карта", "Все аэропорты"],
        horizontal=True,
        key="view",
        label_visibility="collapsed",
    )
    st.session_state["airport_codes"] = latest.airport_id.tolist()
    if st.session_state.view == "Все аэропорты":
        for key in ("airport", "period"):
            if key in st.session_state:
                st.session_state[key] = st.session_state[key]
        airport_table(latest, alerts)
        return
    names = dict(zip(latest.airport_id, latest.name, strict=True)) if live else {}
    label = names.get if live else airport_name
    selector, period = st.columns([3, 1])
    code = selector.selectbox(
        "Аэропорт",
        sorted(latest.airport_id, key=label),
        format_func=label,
        key="airport",
    )
    hours = period.selectbox("Период", PERIODS, key="period", format_func=period_label)
    deck = airport_map(latest, alerts, code)
    map_component()(
        data={
            "spec": json.loads(deck.to_json()),
            "focus": code if live else None,
            "tooltip": {
                "text": "{name}\n{status}\nЛётные условия: {category}\n{temp}, ветер {wind}\nВидимость: {visibility}"
            },
            "document": map_document(),
        },
        key="weather-map",
        on_airport_change=select_from_map,
    )
    chosen = latest[latest.airport_id == code].iloc[0]
    legend(LIVE_COLORS if live else COLORS)
    st.subheader(label(code))
    if live and chosen.location:
        st.caption(chosen.location)
    indicators(chosen, alerts)
    items = list(pilot_details(reports, end - timedelta(hours=hours), end, chosen))
    show_recent(items, end, chosen)
    if pd.notna(chosen.lat) and pd.notna(chosen.lon):
        st.caption(
            f"Широта {chosen.lat:.4f}°, Долгота {chosen.lon:.4f}°",
            help="Координаты аэродрома в градусах. Отрицательные значения означают южную широту или западную долготу.",
        )
    with st.container(border=True):
        st.markdown(f"**Последнее наблюдение**  {chosen.event_time:%d.%m.%Y, %H:%M} UTC")
        readings = [
            ("Температура", reading(chosen.temperature_c, "°C")),
            ("Ветер", wind_text(chosen)),
            ("Порывы", reading(chosen.wind_gust_kt, "уз.")),
            ("Видимость", visibility(chosen.visibility_m, chosen.visibility_is_lower_bound)),
        ]
        extra = [
            ("Точка росы", reading(chosen.dewpoint_c, "°C")),
            ("Давление (QNH)", reading(chosen.altimeter_hpa, "гПа")),
            ("Облачность", cloud_text(chosen.cloud_layers)),
            ("Погодные явления", weather_text(chosen.wx_string)),
        ]
        hints = PARAMETER_HELP.copy()
        if chosen.wx_string:
            hints["Погодные явления"] += f" Код METAR: {chosen.wx_string}."
        for group in (readings, extra):
            for col, (label, value) in zip(st.columns(4), group, strict=True):
                col.caption(label, help=hints[label])
                col.markdown(f"**{value}**")
    if stats.empty:
        data = stats
        st.caption("Часовая статистика за выбранный период пока не поступила.")
    else:
        data = stats[stats.airport_id == code].sort_values("window_start").tail(hours)
        if live:
            # Missing windows must not be joined by an interpolated line.
            index = pd.date_range(
                end=end.replace(minute=0, second=0, microsecond=0),
                periods=hours,
                freq="h",
                name="window_start",
            )
            data = data.set_index("window_start").reindex(index).reset_index()
            for field in ("is_final", "min_visibility_is_lower_bound"):
                data[field] = data[field].eq(True)
    charts = [
        ("avg_temperature_c", "Средняя температура, °C", "#0c887d"),
        ("max_wind_speed_kt", "Максимальный ветер, уз.", "#4274c0"),
        ("min_visibility_m", "Минимальная видимость, м", "#9263c3"),
        ("avg_dewpoint_c", "Средняя точка росы, °C", "#288ca8"),
        ("max_wind_gust_kt", "Максимальные порывы, уз.", "#ce7134"),
        ("avg_altimeter_hpa", "Среднее давление QNH, гПа", "#6474b8"),
    ]
    for group in batched(charts, 3, strict=True):
        for col, (field, title, color) in zip(st.columns(3), group, strict=True):
            with col.container(border=True):
                st.markdown(
                    f"**{title}**",
                    help=CHART_HELP[field]
                    + " Полая точка означает, что данные за час ещё уточняются.",
                )
                if field in data and data[field].notna().any():
                    st.plotly_chart(trend(data, field, color), config={"displayModeBar": False})
                else:
                    st.caption("Нет данных за этот период")
    show_pilot_warnings(items, station=chosen)


if __name__ == "__main__":
    render()
