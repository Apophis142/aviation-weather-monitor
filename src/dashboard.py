"""Run from the repository root with python -m streamlit run src/dashboard.py."""

from datetime import timedelta

import pandas as pd
import plotly.graph_objects as go
import pydeck as pdk
import streamlit as st

from src.dashboard_demo import END, snapshots

NAMES = {
    "EHAM": "Амстердам · Схипхол",
    "EGLL": "Лондон · Хитроу",
    "EDDF": "Франкфурт-на-Майне",
    "LFPG": "Париж · Шарль-де-Голль",
    "EBBR": "Брюссель",
    "EDDH": "Гамбург",
}
COLORS = {
    "Предупреждение": [210, 77, 15],
    "Без предупреждений": [0, 125, 108],
    "Неполные данные": [36, 67, 117],
}
OPACITY = 185


def airport_name(code):
    return f"{NAMES[code]} ({code})" if code in NAMES else code


def reading(value, unit, bound=False):
    if pd.isna(value):
        return "Нет данных"
    return ("≥ " if bound else "") + f"{value:g} {unit}"


def visibility(meters, bound):
    return reading(round(meters) if pd.notna(meters) else None, "м", bound)


def select_from_map():
    selection = st.session_state["weather-map"]["selection"]
    points = selection["objects"].get("airports", [])
    if points:
        st.session_state["airport"] = points[0]["code"]


def legend(selected_color):
    entries = []
    for label, rgb in COLORS.items():
        color = f"rgba({','.join(map(str, rgb))},{OPACITY / 255:.3f})"
        entries.append(
            f'<span><i style="display:inline-block;width:10px;height:10px;'
            f'border-radius:50%;background:{color}"></i> {label}</span>'
        )
    rgb = ",".join(map(str, selected_color))
    entries.append(
        f'<span><i style="display:inline-block;width:10px;height:10px;border-radius:50%;'
        f"background:rgb({rgb});box-shadow:0 0 0 3px rgba({rgb},.22),"
        f'0 0 0 6px rgba({rgb},.1)"></i>  Выбранный аэропорт</span>'
    )
    st.html(
        '<div style="display:flex;flex-wrap:wrap;gap:12px 26px;font-size:14px;padding:4px 6px">'
        + "".join(entries)
        + "</div>"
    )


def status(row, warned):
    if row.event_id in warned:
        return "Предупреждение"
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
            selected_points.append({"position": position, "color": color})
        points.append(
            dict(
                position=position,
                name=airport_name(row.airport_id),
                code=row.airport_id,
                status=label,
                color=[*color, OPACITY],
                temp=reading(row.temperature_c, "°C"),
                wind=reading(row.wind_speed_kt, "уз."),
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
        for radius, alpha in [(12, 26), (9, 55)]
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
        map_provider=None,
        map_style=None,
        initial_view_state=pdk.ViewState(
            latitude=51.45, longitude=4.8, zoom=4.45, min_zoom=4, max_zoom=10
        ),
        tooltip={"text": "{name}\n{status}\n{temp} · ветер {wind}\nВидимость: {visibility}"},
    )


def trend(data, column, color):
    fig = go.Figure(
        go.Scatter(
            x=data.window_start.dt.strftime("%H:%M"),
            y=data[column].round() if column == "min_visibility_m" else data[column],
            mode="lines+markers",
            connectgaps=False,
            line=dict(color=color, width=3),
            marker=dict(size=9, symbol=["circle" if v else "circle-open" for v in data.is_final]),
            text=[
                "≥ " if column == "min_visibility_m" and v else ""
                for v in data.min_visibility_is_lower_bound
            ],
            hovertemplate="%{x} UTC · %{text}%{y}<extra></extra>",
        )
    )
    fig.update_layout(
        height=185,
        margin=dict(l=0, r=8, t=10, b=0),
        xaxis=dict(type="category", nticks=4),
        yaxis=dict(nticks=4),
    )
    return fig


def render():
    st.set_page_config(page_title="Погода в аэропортах", layout="wide")
    latest, stats, alerts = snapshots()
    st.caption(f"ДЕМО · ЗАПАДНАЯ ЕВРОПА     /     {END:%d.%m.%Y} · {END:%H:%M} UTC")
    st.title("Погода в аэропортах")
    selector, period = st.columns([3, 1])
    code = selector.selectbox(
        "Аэропорт",
        sorted(latest.airport_id, key=airport_name),
        format_func=airport_name,
        key="airport",
    )
    hours = period.selectbox("Период", [6, 3, 1], format_func=lambda n: f"Последние {n} ч")
    st.pydeck_chart(
        airport_map(latest, alerts, code),
        height=405,
        key="weather-map",
        on_select=select_from_map,
        selection_mode="single-object",
    )
    chosen = latest[latest.airport_id == code].iloc[0]
    legend(COLORS[status(chosen, set(alerts.event_id))])
    st.subheader(airport_name(code))
    st.caption(
        f"Наблюдение в {chosen.event_time:%H:%M} UTC · "
        f"температура {reading(chosen.temperature_c, '°C')} · "
        f"ветер {reading(chosen.wind_speed_kt, 'уз.')} · "
        f"видимость {visibility(chosen.visibility_m, chosen.visibility_is_lower_bound)}"
    )
    data = stats[
        (stats.airport_id == code)
        & (stats.window_start >= END - timedelta(hours=hours))
        & (stats.window_start < END)
    ].sort_values("window_start")
    charts = [
        ("avg_temperature_c", "Средняя температура, °C", "#0c887d"),
        ("max_wind_speed_kt", "Максимальный ветер, уз.", "#4274c0"),
        ("min_visibility_m", "Минимальная видимость, м", "#9263c3"),
    ]
    for col, (field, title, color) in zip(st.columns(3), charts, strict=True):
        with col.container(border=True):
            st.markdown(f"**{title}**")
            if data[field].notna().any():
                st.plotly_chart(trend(data, field, color), config={"displayModeBar": False})
            else:
                st.caption("Нет данных за этот период")
    st.caption(
        "Начало часа в UTC. Полая точка — предварительное значение. "
        "Данные синтетические, для учебных целей."
    )


if __name__ == "__main__":
    render()
