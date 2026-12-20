"""Run from the repository root with python -m streamlit run src/dashboard.py."""

from datetime import timedelta

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from src.dashboard_demo import END, snapshots

TEAL, AMBER = "#007d78", "#bf501d"
RULES = {
    "low_visibility": "Низкая видимость",
    "strong_wind": "Сильный ветер",
    "wind_gust": "Порывы",
}
STATUS = {"ok": "Обработано", "skipped": "Нет комментария", "error": "Ошибка модели"}
HAZARDS = {
    "icing": "Обледенение",
    "turbulence": "Турбулентность",
    "wind_shear": "Сдвиг ветра",
    "precipitation": "Осадки",
    "low_visibility": "Низкая видимость",
    "other": "Другое",
}


def visibility(value, bound):
    return "—" if pd.isna(value) else ("≥ " if bound else "") + f"{value:,.0f}".replace(",", " ")


def airport_map(latest, alerts):
    # Schematic coastlines within the demo viewport, no external map tiles.
    fig = go.Figure()
    for x, y in [
        (
            [-4, -4, -1, 0, 1.6, 1.2, 0.5, 1.8, 1.5, 0.2, 0.4, -1, -2, -4],
            [55, 50.2, 50.8, 50.75, 51.15, 51.4, 51.5, 52, 52.8, 53, 53.3, 54.1, 55, 55],
        ),
        (
            [
                -4,
                -4,
                -1.7,
                -1.2,
                0.1,
                1.6,
                1.8,
                3.4,
                4.1,
                4.7,
                5.1,
                5.6,
                6.9,
                8.4,
                8.9,
                8.5,
                9,
                10,
                12,
                12,
            ],
            [
                47,
                48.6,
                49.7,
                49.3,
                49.5,
                50.2,
                50.95,
                51.36,
                51.9,
                52.95,
                53.2,
                53.4,
                53.4,
                53.65,
                53.9,
                54.3,
                55,
                54.5,
                54.2,
                47,
            ],
        ),
    ]:
        fig.add_scatter(
            x=x,
            y=y,
            mode="lines",
            fill="toself",
            line=dict(color="#b6cecc", width=1),
            fillcolor="#edf3ee",
            hoverinfo="skip",
        )
    points = latest.dropna(subset=["lat", "lon"])
    fig.add_scatter(
        x=points.lon,
        y=points.lat,
        mode="markers+text",
        text=points.airport_id,
        textposition="top center",
        textfont=dict(color="#163e4d", size=13),
        marker=dict(
            size=15,
            color=[AMBER if k in set(alerts.event_id) else TEAL for k in points.event_id],
            line=dict(color="white", width=2),
        ),
        customdata=points[["temperature_c", "wind_speed_kt"]],
        hovertemplate="%{text} · %{customdata[0]} °C · %{customdata[1]} уз.<extra></extra>",
    )
    fig.update_xaxes(range=[-2.8, 12], visible=False)
    fig.update_yaxes(range=[47.9, 54.8], visible=False)
    fig.update_layout(
        plot_bgcolor="#d6eaf2", showlegend=False, height=350, margin=dict(l=0, r=0, t=0, b=0)
    )
    return fig


def render():
    st.set_page_config(page_title="Aviation Weather Monitor", layout="wide")
    latest, stats, alerts, reports = snapshots()
    st.caption("AVIATION WEATHER MONITOR   /   ДЕМО · СИНТЕТИЧЕСКИЕ ДАННЫЕ")
    st.title("Погода в аэропортах")
    a, b, c = st.columns([2, 1, 1])
    airport = a.selectbox("Аэропорт", ["Все аэропорты", *sorted(latest.airport_id.unique())])
    hours = b.selectbox("Период", [6, 3, 1], format_func=lambda n: f"{n} ч")
    c.markdown(f"**{END:%d.%m.%Y}**  \n{END.hour - hours:02}:00 – {END:%H:%M} UTC")
    start = END - timedelta(hours=hours)

    def select(frame, field):
        mask = (frame[field] >= start) & (frame[field] < END)
        if airport != "Все аэропорты":
            mask &= frame.airport_id == airport
        return frame[mask]

    latest = select(latest, "event_time")
    stats = select(stats, "window_start")
    alerts = select(alerts, "event_time")
    reports = reports[(reports.event_time >= start) & (reports.event_time < END)]
    for col, (label, value) in zip(
        st.columns(4),
        [
            ("Аэропорты", len(latest)),
            ("Наблюдения", int(stats.observation_count.sum())),
            ("Срабатывания", len(alerts)),
            ("PIREP · все районы", len(reports)),
        ],
        strict=True,
    ):
        col.metric(label, value, border=True)
    overview, history, feed = st.tabs(["Обзор", "Часовые показатели", "Сообщения пилотов"])
    with overview:
        left, right = st.columns([1.55, 1])
        with left:
            st.subheader("Последние наблюдения")
            st.plotly_chart(
                airport_map(latest, alerts), theme=None, config={"displayModeBar": False}
            )
            st.caption(
                "Схема Западной Европы · 🟠 есть срабатывания по последней сводке · 🟢 без срабатываний"
            )
        with right:
            st.subheader("Срабатывания за период")
            rule = st.selectbox(
                "Правило", ["Все правила", *RULES.values()], label_visibility="collapsed"
            )
            shown = alerts if rule == "Все правила" else alerts[alerts.rule.map(RULES) == rule]
            if shown.empty:
                st.info("За этот период срабатываний нет.")
            for r in shown.sort_values("event_time", ascending=False).itertuples():
                unit = "м" if r.unit == "m" else "уз."
                with st.container(border=True):
                    st.markdown(f"**{r.airport_id}** · {RULES[r.rule]} · **{r.value} {unit}**")
                    st.caption(f"{r.event_time:%H:%M} UTC · порог {r.threshold} {unit}")
        table = latest.copy()
        table["event_time"] = table.event_time.dt.strftime("%H:%M")
        table["Видимость, м"] = [
            visibility(r.visibility_m, r.visibility_is_lower_bound) for r in latest.itertuples()
        ]
        st.dataframe(
            table.rename(
                columns={
                    "airport_id": "ICAO",
                    "event_time": "UTC",
                    "temperature_c": "°C",
                    "wind_speed_kt": "Ветер, уз.",
                    "wind_gust_kt": "Порывы, уз.",
                }
            )[["ICAO", "UTC", "°C", "Ветер, уз.", "Порывы, уз.", "Видимость, м"]],
            hide_index=True,
            width="stretch",
        )
    with history:
        if not stats.empty:
            code = st.selectbox("Динамика по аэропорту", sorted(stats.airport_id.unique()))
            data = stats[stats.airport_id == code].sort_values("window_start")
            st.caption(
                "Время начала окна в UTC · полые точки обозначают незакрытые окна. Пропуски не соединяются."
            )
            for column, label in [
                ("avg_temperature_c", "Средняя температура, °C"),
                ("max_wind_speed_kt", "Максимальный ветер, уз."),
                ("min_visibility_m", "Минимальная видимость, м"),
            ]:
                fig = go.Figure(
                    go.Scatter(
                        x=data.window_start.dt.strftime("%H:%M"),
                        y=data[column],
                        mode="lines+markers",
                        connectgaps=False,
                        line=dict(color=TEAL, width=3),
                        marker=dict(
                            size=10,
                            symbol=["circle" if v else "circle-open" for v in data.is_final],
                        ),
                        text=[
                            "≥ " if column == "min_visibility_m" and v else ""
                            for v in data.min_visibility_is_lower_bound
                        ],
                        hovertemplate="%{x} UTC · %{text}%{y}<extra></extra>",
                    )
                )
                fig.update_layout(title=label, height=210, margin=dict(l=10, r=20, t=45, b=15))
                st.plotly_chart(fig)
        else:
            st.info("Нет наблюдений за период.")
    with feed:
        st.caption("Все районы полётов · выбор аэропорта не ограничивает PIREP.")
        left, right = st.columns(2)
        status = left.multiselect("Статус", list(STATUS), format_func=STATUS.get)
        hazard = right.multiselect("Явление", list(HAZARDS), format_func=HAZARDS.get)
        if status:
            reports = reports[reports.status.isin(status)]
        if hazard:
            reports = reports.loc[
                reports.hazards.map(lambda values: bool(set(values) & set(hazard)))
            ]
        if reports.empty:
            st.info("Нет сообщений по выбранным условиям.")
        for r in reports.sort_values("event_time", ascending=False).itertuples():
            with st.container(border=True):
                st.markdown(f"**{r.event_time:%H:%M} UTC** · {STATUS[r.status]}")
                st.text(r.remarks or r.raw_text)
                if r.status == "ok":
                    st.caption(
                        " · ".join([*(HAZARDS[k] for k in r.hazards), r.severity, r.flight_phase])
                    )
    st.caption("Учебный проект. Не использовать для принятия решений о полётах.")


if __name__ == "__main__":
    render()
