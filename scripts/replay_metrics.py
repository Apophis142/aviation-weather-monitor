"""Check committed METAR outputs and measure a bounded replay."""

from collections import Counter, defaultdict
from datetime import timedelta
from math import ceil

from src.processor.core import HourlyState, detect_alerts, window_key


def percentiles(samples):
    ordered = sorted(samples)
    return {
        "n": len(ordered),
        **{
            f"p{q}": ordered[ceil(q * len(ordered) / 100) - 1] if ordered else None
            for q in (50, 95)
        },
    }


def canonical(records):
    return sorted(
        (r.model_dump(mode="json", exclude={"processed_at"}) for r in records),
        key=lambda r: (
            (r["airport_id"], r["window_start"])
            if "window_start" in r
            else (r["event_id"], r["rule"])
        ),
    )


def compare(left, right):
    for field in (
        "sha256",
        "target_rate",
        "partitions",
        "order_sha256",
        "counters",
        "finals",
        "alerts",
    ):
        if left[field] != right[field]:
            raise ValueError(f"mismatch: {field}")


def measure(raw, stats, alerts, counters, elapsed):
    """Reconstruct accepted observations from raw partition order."""
    windows = {}
    accepted = defaultdict(list)
    expected_alerts = []
    for p, events in raw.items():
        seen = set()
        maximum = None
        expected = {"duplicate_count": 0, "late_count": 0}
        for event in events:
            if event.event_id in seen:
                expected["duplicate_count"] += 1
                continue
            seen.add(event.event_id)
            expected_alerts.extend(detect_alerts(event, processed_at=event.ingested_at))
            key = window_key(event)
            maximum = max(maximum or event.event_time, event.event_time)
            if maximum >= key[1] + timedelta(minutes=70):
                expected["late_count"] += 1
                continue
            windows.setdefault(key, HourlyState(key)).add(event)
            accepted[key].append(event.ingested_at)
        if counters[p] != expected:
            raise ValueError(f"counter mismatch on partition {p}: {counters[p]} vs {expected}")
    if canonical(alerts) != canonical(expected_alerts):
        raise ValueError("alert mismatch with core")
    latency = []
    versions = Counter()
    for row in stats:
        if row.is_final:
            continue
        key = row.airport_id, row.window_start
        versions[key] += 1
        if versions[key] != row.observation_count or versions[key] > len(accepted[key]):
            raise ValueError(f"unexpected snapshot {key}")
        latency.append(
            (row.processed_at - accepted[key][row.observation_count - 1]).total_seconds() * 1000
        )
    if versions != {k: len(v) for k, v in accepted.items()}:
        raise ValueError("missing snapshots")
    n = sum(map(len, raw.values()))
    return (
        {
            "processed": n,
            "stats": len(stats),
            "alerts_count": len(alerts),
            "main_finals": len(stats) - len(latency),
            "processed_per_s": n / elapsed,
            "stats_per_s": len(stats) / elapsed,
            "alerts_per_s": len(alerts) / elapsed,
            "processing_ms": percentiles(latency),
            "alerts": canonical(alerts),
            "counters": counters,
            "duplicates": sum(c["duplicate_count"] for c in counters.values()),
            "late": sum(c["late_count"] for c in counters.values()),
        },
        windows,
        accepted,
    )


def finalize(finals, windows, accepted):
    reference = [
        state.to_stats(processed_at=accepted[key][-1], is_final=True)
        for key, state in windows.items()
    ]
    if canonical(finals) != canonical(reference):
        raise ValueError("final window mismatch with core")
    delays = [
        (row.processed_at - accepted[row.airport_id, row.window_start][-1]).total_seconds() * 1000
        for row in finals
    ]
    return {"finals": canonical(finals), "finalization_ms": percentiles(delays)}
