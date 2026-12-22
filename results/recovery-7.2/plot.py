"""Plot the compact lag series without requiring a running broker."""

import json
import math
from pathlib import Path

root = Path(__file__).parent
data = json.loads((root / "results.json").read_text())
f = data["fault"]
h = f["history"]
marks = [
    ("SIGKILL", h["kill"]["t"]),
    ("2 реплики", h["two"]["t"]),
    ("Запуск", h["restart"]["t"]),
    ("3 реплики", h["three"]["t"]),
    ("Догнали срез", f["caught_checkpoint"]["seconds"]),
    ("Lag = 0", f["drain_s"]),
]
top = math.ceil(f["peak"] / 5000) * 5000
duration = math.ceil(max(f["drain_s"], data["control"]["drain_s"]) / 10) * 10


def x(t):
    return 84 + 880 * t / duration


def y(n):
    return 380 - 280 * n / top


svg = [
    '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 1040 508" font-family="sans-serif" font-size="14" fill="#17324b"><rect width="100%" height="100%" fill="white"/>'
]


def label(a, b, s, anchor="middle", extra=""):
    svg.append(f'<text x="{a}" y="{b}" text-anchor="{anchor}" {extra}>{s}</text>')


label(28, 36, "METAR   /   1 000 событий в секунду", "start", 'font-size="23" font-weight="bold"')
label(28, 66, "Суммарный lag, событий", "start")
for i in range(0, top + 1, 5000):
    label(72, y(i) + 5, i, "end")
    svg.append(f'<path d="M84 {y(i)}h880" stroke="#d9e3ed"/>')
for i in range(0, duration + 1, 10):
    label(x(i), 403, i)
label(985, 403, "с")
for name, color, title, pos in [
    ("control", "#007975", "Контроль", 595),
    ("fault", "#bc4219", "С отказом", 790),
]:
    points = " ".join(f"{x(t):.1f},{y(n):.1f}" for t, n in data[name]["lag"])
    svg.append(
        f'<polyline points="{points}" fill="none" stroke="{color}" stroke-width="2.2"/><path d="M{pos} 38h36" stroke="{color}" stroke-width="4"/>'
    )
    label(pos + 45, 43, title, "start")
for i, (title, t) in enumerate(marks):
    a = x(t)
    b = 83 if i % 2 == 0 else 111
    svg.append(
        f'<path d="M{a} {b}V380" stroke="#17324b" stroke-dasharray="4 4"/><circle cx="{a}" cy="{b}" r="11" fill="#17324b"/>'
    )
    label(a, b + 5, i + 1, extra='fill="white"')
    label(48 + i % 3 * 328, 448 + 32 * (i // 3), f"{i + 1}    {title}   ·   {t:.2f} с", "start")
(root / "lag.svg").write_text("\n".join(svg + ["</svg>"]))
