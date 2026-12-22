"""Run from repository root against the dedicated 7.2 broker."""

import os
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from time import monotonic
from uuid import uuid4

from confluent_kafka import ConsumerGroupState

from scripts.measure_replay import PARTS, Probe, closing_events, publish, save
from scripts.prepare_replay_data import build_synthetic, write_jsonl
from src.replay import load_events

ROOT = Path("data/local/recovery-7.2")
BROKER = "127.0.0.1:39172"
SOURCE = ROOT / "input.jsonl"


def prepare():
    events = build_synthetic(load_events(Path("data/replay/metar.baseline.jsonl"), "metar"), 1200)
    hour = events[0].event_time.replace(minute=0, second=0)
    for i, e in enumerate(events[:13400]):
        events[i] = e.model_copy(
            update={
                "event_time": hour + timedelta(milliseconds=i * 250),
                "raw_text": "SYNTHETIC RECOVERY WINDOW",
            }
        )
    write_jsonl(SOURCE, events)


class Experiment(Probe):
    def __init__(self, name):
        self.prefix = f"rec-{uuid4().hex[:12]}-"
        self.directory = ROOT / name
        self.directory.mkdir()
        super().__init__(BROKER, self.prefix)
        self.children = []
        self.history = {}
        self.fault = name == "fault"

    def start(self, slot):
        env = dict(
            os.environ,
            KAFKA_BOOTSTRAP_SERVERS=BROKER,
            PROCESSOR_GROUP=self.group,
            PROCESSOR_TOPIC_PREFIX=self.prefix,
            PROCESSOR_STATE_DIR=str(self.directory / str(slot)),
        )
        with (self.directory / f"{slot}.log").open("a") as log:
            child = subprocess.Popen(
                [sys.executable, "-m", "src.processor"],
                env=env,
                stdout=log,
                stderr=subprocess.STDOUT,
            )
            self.children.append(child)
        return child.pid

    def mark(self, key, **data):
        self.history[key] = dict(
            t=round(monotonic() - self.origin, 3), utc=datetime.now(UTC).isoformat(), **data
        )
        print(key, self.history[key], flush=True)
        save(self.directory / "history.json", self.history)

    def sample(self):
        s = super().sample()
        h = self.history
        if not s or not self.fault or "three" in h:
            return s
        if "kill" not in h:
            if sum(s["end"].values()) >= 5000 and min(s["committed"].values()) > 0:
                child = self.children.pop()
                child.kill()
                code = child.wait(10)
                self.mark("kill", pid=child.pid, code=code, **s)
                assert code == -9
            return s
        if "two" in h and "restart" not in h:
            if all(s["committed"][p] > h["two"]["committed"][p] + 100 for p in self.moved):
                self.mark("restart", pid=self.start(2), **s)
            return s
        group = self.admin.describe_consumer_groups([self.group], request_timeout=10)[
            self.group
        ].result()
        owners = {
            m.member_id: sorted(
                t.partition for t in m.assignment.topic_partitions if t.topic == self.raw
            )
            for m in group.members
        }
        if group.state != ConsumerGroupState.STABLE:
            key = "joining" + str(len(self.children))
            if key not in h:
                self.mark(key, state=group.state.name, **s)
        elif (
            len(owners) == len(self.children)
            and all(owners.values())
            and sorted(sum(owners.values(), [])) == list(PARTS)
        ):
            if len(owners) == 2:
                before = h["before"]["owners"]
                (missing,) = before.keys() - owners.keys()
                self.moved = before[missing]
                self.mark("two", owners=owners, moved=self.moved, **s)
            else:
                self.mark("three", owners=owners, **s)
        return s

    def execute(self):
        report = dict(prefix=self.prefix, target_rate=1000)
        try:
            pids = [self.start(i) for i in range(3)]
            owners = self.ready(self.children)
            self.origin = monotonic()
            self.mark("before", owners=owners, pids=pids)
            publish(self, SOURCE, 1000, self.prefix, report)
            self.mark("drained", owners=self.ready(self.children))
            save(self.directory / "run.json", report)
            topics = [self.raw, self.stats, self.alerts, self.change]
            rows, ends = self.read(topics)
            last = {}
            from src.schemas import Metar

            for msg in rows[self.raw]:
                last[msg.partition()] = [Metar.model_validate_json(msg.value())]
            path = self.directory / "closing.jsonl"
            write_jsonl(path, closing_events(last))
            report["closing"] = {}
            publish(self, path, 1000, self.prefix, report["closing"], report["partitions"])
            tail, _ = self.read(topics[:3], ends)
            from scripts.measure_replay import counts

            report["counters"] = counts(rows[self.change])
            for topic in topics[:3]:
                with (self.directory / (topic.removeprefix(self.prefix) + ".tsv")).open(
                    "wb"
                ) as out:
                    for m in rows[topic] + tail[topic]:
                        out.write(
                            f"{m.partition()}\t{m.offset()}\t".encode()
                            + m.key()
                            + b"\t"
                            + m.value()
                            + b"\n"
                        )
            self.mark("closed", owners=self.ready(self.children))
        finally:
            save(self.directory / "run.json", report)
            for c in self.children:
                c.terminate()
            for c in self.children:
                try:
                    c.wait(30)
                except subprocess.TimeoutExpired:
                    c.kill()
                    c.wait()
            assert all(c.returncode == 0 for c in self.children)


if __name__ == "__main__":
    ROOT.mkdir(parents=True)
    prepare()
    for name in ("fault", "control"):
        Experiment(name).execute()
