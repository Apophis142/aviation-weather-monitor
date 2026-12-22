"""Recheck local read_committed dumps and export compact evidence."""

import hashlib
import json
from collections import defaultdict
from datetime import datetime
from pathlib import Path

from run import PARTS, ROOT, SOURCE

from scripts.replay_metrics import canonical, compare, finalize, measure
from src.schemas import Metar, MetarAlert, MetarStats

OUT = Path(__file__).parent


def digest(data):
    return hashlib.sha256(json.dumps(data, sort_keys=True).encode()).hexdigest()


def rows(directory, topic, model):
    with (directory / f"metar.{topic}.tsv").open("rb") as f:
        for line in f:
            p, offset, k, b = line.split(b"\t", 3)
            r = model.model_validate_json(b, strict=True)
            assert k.decode() == r.airport_id
            yield int(p), int(offset), r


def audit(name):
    directory = ROOT / name
    h = json.loads((directory / "history.json").read_text())
    r = json.loads((directory / "run.json").read_text())
    series = r.pop("lag_samples")
    end = series[-1]
    close = r.pop("closing")["lag_samples"][-1]
    assert end["committed"] == end["end"] == r["partitions"]
    assert close["committed"] == close["end"] == {p: n + 1 for p, n in r["partitions"].items()}
    raw = defaultdict(list)
    for p, o, e in rows(directory, "raw", Metar):
        assert o == len(raw[p])
        raw[p].append(e)
    for p in PARTS:
        assert raw[p].pop().event_id == f"closing-{p}" and len(raw[p]) == r["partitions"][str(p)]
    assert sum(map(len, raw.values())) == 80400
    r["sha256"] = hashlib.sha256(SOURCE.read_bytes()).hexdigest()
    r["order_sha256"] = digest({p: [e.event_id for e in raw[p]] for p in PARTS})
    expected = defaultdict(list)
    with SOURCE.open("rb") as source:
        for line in source:
            event = Metar.model_validate_json(line)
            expected[event.airport_id].append(event.event_id)
    assert expected == {part[0].airport_id: [e.event_id for e in part] for part in raw.values()}
    r["all_delivered_s"] = next(s["seconds"] for s in series if s["end"] == r["partitions"])
    all_stats = [e for _, _, e in rows(directory, "stats", MetarStats)]
    alerts = [e for _, _, e in rows(directory, "alerts", MetarAlert)]
    last = max(e.event_time for part in raw.values() for e in part)
    stats = [e for e in all_stats if e.window_start <= last or e.is_final]
    assert len(all_stats) - len(stats) == 6
    metrics, windows, accepted = measure(
        raw,
        stats,
        [e for e in alerts if not e.event_id.startswith("closing-")],
        {int(p): v for p, v in r["counters"].items()},
        r["drain_s"],
    )
    # Each closing input closes the last open hour of its partition.
    assert all(e.is_final or e.window_start > last for e in all_stats[-12:])
    assert sum(e.is_final for e in all_stats[-12:]) == 6
    metrics["main_finals"] -= 6
    metrics["stats"] -= 6
    metrics["stats_per_s"] = metrics["stats"] / r["drain_s"]
    r.update(metrics)
    r.update(finalize([e for e in stats if e.is_final], windows, accepted))
    r.update(
        all_alerts=canonical(alerts), snapshots=canonical([e for e in all_stats if not e.is_final])
    )
    r.update(
        history=h,
        end=end,
        close=close,
        peak=max(s["total"] for s in series),
        lag=[[round(s["seconds"], 3), s["total"]] for s in series],
    )

    assert h["closed"]["owners"] == h["drained"]["owners"] == h.get("three", h["before"])["owners"]
    if name == "fault":
        verify_transfer(h, r, series, raw, stats)
        r["recovery_log"] = {
            path.name: [
                line
                for line in path.read_text().splitlines()
                if "Recovery successful" in line
                and any(f"[{p}]" in line for p in h["two"]["moved"])
            ]
            for path in sorted(directory.glob("*.log"))
        }
    return r


def verify_transfer(h, r, series, raw, stats):
    kill, two, restart, three = [h[k] for k in ("kill", "two", "restart", "three")]
    assert kill["code"] == -9 and set(two["owners"]) < set(h["before"]["owners"])
    assert set(two["owners"]) < set(three["owners"])
    r["windows"] = {}
    for p in two["moved"]:
        key = str(p)
        a, b = kill["committed"][key], restart["committed"][key]
        assert 0 < a == two["committed"][key] < b
        assert (
            kill["end"][key]
            < two["end"][key]
            < restart["end"][key]
            < three["end"][key]
            < len(raw[p])
        )
        airport = raw[p][0].airport_id
        first = raw[p][0].event_time.replace(minute=0, second=0, microsecond=0)
        versions = [e for e in stats if e.airport_id == airport and e.window_start == first]
        assert versions[-1].is_final and versions[-1].observation_count == len(versions) - 1
        before, after = versions[a - 1 : a + 1]
        assert before.processed_at < datetime.fromisoformat(kill["utc"])
        assert (
            datetime.fromisoformat(kill["utc"])
            < after.processed_at
            < datetime.fromisoformat(restart["utc"])
        )
        r["windows"][key] = [v.model_dump(mode="json") for v in (before, after, versions[-1])]
    for label, event in [("kill_to_two", kill), ("restart_to_three", restart)]:
        r[label] = round((two if event is kill else three)["t"] - event["t"], 3)
    for s in series:
        if s["seconds"] >= three["t"] and all(
            s["committed"][k] >= v for k, v in three["end"].items()
        ):
            r["caught_checkpoint"] = s
            break
    r["zero_after_kill"] = round(r["drain_s"] - kill["t"], 3)


if __name__ == "__main__":
    control, fault = map(audit, ("control", "fault"))
    compare(control, fault)
    checks = {}
    for key in ("finals", "alerts", "all_alerts", "snapshots"):
        assert control[key] == fault[key]
        checks[key] = dict(count=len(control[key]), sha256=digest(control[key]))
        del control[key], fault[key]
    (OUT / "results.json").write_text(
        json.dumps(dict(matches=checks, control=control, fault=fault), separators=(",", ":")) + "\n"
    )
    print(checks)
