"""Run from the repository root with python -m streamlit run src/dashboard.py."""

import json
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

from src import db_sink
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
SELECTED = [124, 58, 237]
OPACITY = 185


def airport_name(code):
    return f"{NAMES[code]} ({code})" if code in NAMES else code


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
            st.badge(label, color="blue" if label == "Неполные данные" else "green")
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
              win.updateDeck({ layers: data.spec.layers }, frame.deck);
            } else {
              frame.deck = win.createDeck({
                container, jsonInput: data.spec, tooltip: data.tooltip, showError: true
              });
            }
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


def legend():
    entries = []
    for label, rgb in COLORS.items():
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
    return "Без предупреждений"


def airport_map(latest, alerts, selected):
    warned = set(alerts.event_id)
    points = []
    selected_points = []
    for row in latest.dropna(subset=["lat", "lon"]).itertuples():
        label = status(row, warned)
        color = COLORS[label]
        position = [row.lon, row.lat]
        if row.airport_id == selected:
            selected_points.append({"position": position, "color": SELECTED})
        points.append(
            dict(
                position=position,
                name=airport_name(row.airport_id),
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
    return pdk.Deck(
        layers=layers,
        map_provider="carto",
        map_style="light",
        initial_view_state=pdk.ViewState(
            latitude=51.45, longitude=4.8, zoom=4.45, min_zoom=4, max_zoom=10
        ),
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
        items[0]["color"] if items else "blue" if label == "Неполные данные" else "green"
        for items, label in zip(rows.details, rows.status, strict=True)
    ]
    rows["severity"] = rows.level.map({"red": 3, "orange": 2, "green": 1, "blue": 0})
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
        td:first-child {min-width:145px}
        td:last-child {min-width:190px; overflow-wrap:anywhere}
        .indicator {display:flex; align-items:baseline; gap:7px}
        .indicator + .indicator {margin-top:4px}
        .indicator::before {content:""; flex:0 0 9px; height:9px; border-radius:50%;
                            background:var(--dot)}
        .red {--dot:#d43343}
        .orange {--dot:#ec8516}
        .green {--dot:#007d6c}
        .blue {--dot:#36609a}
        td:nth-child(n+4):not(:last-child) {text-align:right; white-space:nowrap}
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
                          green:"Без предупреждений", blue:"Неполные данные"}[color];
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


def airport_table(latest, alerts):
    rows = table_rows(latest, alerts)
    search, states, rules = st.columns(3)
    query = search.text_input("Поиск по названию или ICAO").strip()
    labels = states.multiselect("Состояние", list(COLORS), placeholder="Все состояния")
    rule_names = {key: rule[0] for key, rule in (RULES | WEATHER_RULES).items()}
    types = rules.multiselect(
        "Предупреждения",
        list(rule_names),
        placeholder="Все виды предупреждений",
        format_func=rule_names.get,
    )
    if query:
        rows = rows[rows.name.str.contains(query, case=False, regex=False)]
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
        "status": "Состояние",
        "category": "Категория",
        "temperature_c": "°C",
        "wind_speed_kt": "Ветер, уз.",
        "wind_gust_kt": "Порывы, уз.",
        "visibility_m": "Видимость, м",
        "details": "Предупреждения",
    }
    # Keep numeric visibility for sorting and its lower-bound notation for display.
    records = rows[[*columns, "airport_id", "level", "severity"]].astype(object)
    records["visibility"] = [
        visibility(row.visibility_m, row.visibility_is_lower_bound) for row in rows.itertuples()
    ]
    hints = {
        "name": "Название аэропорта и его код ICAO. Нажмите на строку, чтобы открыть карту.",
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


def pilot_warnings(reports, start, end):
    levels = {
        "TRC": ("следы", "следы"),
        "LGT": ("лёгкая", "лёгкое"),
        "MOD": ("умеренная", "умеренное"),
        "SEV": ("сильная", "сильное"),
        "EXTRM": ("экстремальная", "экстремальное"),
    }
    for report in reports:
        if not start <= report["event_time"] < end:
            continue
        for key, name in (("turbulence", "Турбулентность"), ("icing", "Обледенение")):
            for layer in report.get(key, []):
                codes = (layer.get("intensity") or "").upper().split("-")
                level = next((code for code in reversed(levels) if code in codes), None)
                if level:
                    color = "red" if level in {"SEV", "EXTRM"} else "orange"
                    severity = levels[level][1 if key == "icing" else 0]
                    yield report, f"{name} ({severity})", color


def show_pilot_warnings(reports, start, end, *, expanded=False):
    warnings = list(pilot_warnings(reports, start, end))
    with st.expander("Предупреждения пилотов (PIREP) за выбранный период", expanded=expanded):
        st.caption("Все районы полётов. Сообщения не привязаны к выбранному аэропорту.")
        if not warnings:
            st.caption("Нет сообщений о турбулентности или обледенении.")
        for report, label, color in warnings:
            with st.container(horizontal=True):
                st.badge(label, color=color)
                position = "Координаты неизвестны"
                if pd.notna(report["lat"]) and pd.notna(report["lon"]):
                    position = f"{report['lat']:.2f}°, {report['lon']:.2f}°"
                altitude = reading(report["altitude_ft_msl"], "фут.")
                st.caption(
                    f"{report['event_time']:%d.%m %H:%M} UTC, {position}, высота ВС: {altitude}",
                    help="Высота воздушного судна над средним уровнем моря в момент сообщения.",
                )


def disclaimer():
    st.html(
        '<p style="text-align:center;font-size:0.9rem;opacity:0.8">'
        "Это учебный проект. Система предназначена для учебной аналитики, "
        "а не для принятия решений о безопасности полётов.</p>"
    )


@st.fragment(run_every=60)
def live_pireps(hours):
    end = datetime.now(UTC)
    start = end - timedelta(hours=hours)
    try:
        with db_sink.connect() as db:
            reports = db_sink.read_reports(db, start, end)
    except psycopg.errors.UndefinedTable:
        st.warning("Таблица PIREP ещё не создана. Запустите python -m src.db_sink.")
        return
    except (psycopg.Error, KeyError, ValueError):
        st.error("Не удалось прочитать PIREP. Проверьте подключение к PostgreSQL и формат данных.")
        return
    st.caption(f"PIREP / PostgreSQL / {end:%d.%m.%Y, %H:%M} UTC / Сообщений: {len(reports)}")
    show_pilot_warnings(reports, start, end, expanded=True)


def render():
    st.set_page_config(page_title="Погода в аэропортах", layout="wide")
    mode = os.getenv("DASHBOARD_MODE", dotenv_values(".env").get("DASHBOARD_MODE", "demo"))
    if mode != "demo":
        st.title("Погода в аэропортах")
        if mode == "live":
            st.info("Рабочий режим PIREP. Данные METAR пока не подключены.")
            hours = st.selectbox("Период", PERIODS, format_func=period_label)
            live_pireps(hours)
        else:
            st.error("Неизвестный режим. Проверьте DASHBOARD_MODE в .env.")
        disclaimer()
        return
    latest, stats, alerts = snapshots()
    st.caption(f"ДЕМО / ЗАПАДНАЯ ЕВРОПА / {END:%d.%m.%Y}, {END:%H:%M} UTC")
    st.title("Погода в аэропортах")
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
        disclaimer()
        return
    selector, period = st.columns([3, 1])
    code = selector.selectbox(
        "Аэропорт",
        sorted(latest.airport_id, key=airport_name),
        format_func=airport_name,
        key="airport",
    )
    hours = period.selectbox("Период", PERIODS, key="period", format_func=period_label)
    deck = airport_map(latest, alerts, code)
    map_component()(
        data={
            "spec": json.loads(deck.to_json()),
            "tooltip": {
                "text": "{name}\n{status}\nЛётные условия: {category}\n{temp}, ветер {wind}\nВидимость: {visibility}"
            },
            "document": map_document(),
        },
        key="weather-map",
        on_airport_change=select_from_map,
    )
    chosen = latest[latest.airport_id == code].iloc[0]
    legend()
    st.subheader(airport_name(code))
    indicators(chosen, alerts)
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
    data = stats[
        (stats.airport_id == code)
        & (stats.window_start >= END - timedelta(hours=hours))
        & (stats.window_start < END)
    ].sort_values("window_start")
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
    show_pilot_warnings(pilot_reports(), END - timedelta(hours=hours), END)
    disclaimer()


if __name__ == "__main__":
    render()
