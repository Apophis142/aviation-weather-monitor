# Task 7.1 — METAR processor performance with 1 and 3 replicas

Measured 2026-12-22 on branch `feat/stream-processing` at commit
`1c5a3b43c8e2fdd17f081dae6cdb2e9fcc7e16b1`. Application behavior and
inter-component contracts were not changed.

The experiment used the existing `make measure-replay` workflow on an isolated
Kafka 4.2.2 Compose project (`awm-perf-71`, host port `39152`). Three offered
rates were selected from a short pilot: **300, 1,000, and 1,500 events/s**. Each
rate was run sequentially with **1 replica then 3 replicas** against the same
10,050-event input on the same host and broker. All three pairs passed the
existing comparison rules: identical per-partition input order, counters, 5,400
final aggregates, and 1,950 alerts including multiplicity. Duplicates and late
events were zero in every run.

During the 6.7 s replay at 1,500 events/s, three replicas measured 7.46 ms
p50 and 346.86 ms p95, compared with 612.71 ms and 1,017.16 ms for one
replica. During the 1.7 s pilot at 2,000 events/s, three-replica p50 rose
to 210.3 ms. These runs measured the latency response to short bursts.
Sustainable throughput was not measured. For Task 7.2 Recovery, use
**1,000 events/s**: three replicas measured p50 7.19 ms, p95 120.8 ms, peak
sampled lag 855 events, and 11.36 s drain, leaving measured headroom for
rebalance and state restoration.

## Input and partition routing

The input is a deterministic 150x synthetic expansion of the checked-in
67-observation AWC METAR baseline. Every event has a unique `synthetic-*` ID,
and replay preserves source order within each airport key.

Exact generation command:

```bash
UV_CACHE_DIR=/tmp/awm-uv-cache uv run --locked python -m scripts.prepare_replay_data \
  --output-dir data/local/perf-7.1/input-150x --synthetic-multiplier 150
```

| Property | Value |
|---|---|
| Generated input | `data/local/perf-7.1/input-150x/metar.synthetic-150x.jsonl` |
| Events | 10,050 |
| Unique event IDs | 10,050 (`synthetic-*`) |
| Bytes | 6,598,400 |
| SHA-256 | `04e45bdf4a32ed6081bceddcaa8951f48b1f00964bb07fd98d07d42a55bac721` |
| Source snapshot | `data/replay/source/awc-metar-20261221T1658Z.json` |
| Source JSON SHA-256 | `0423d9e25278db66a74fb2903556a9c103a3ca86c6aa82d589419608e96bb9e6` |
| Checked-in baseline | `data/replay/metar.baseline.jsonl` (SHA-256 `22e47609…6a642`) |
| Source order hash | `a30cedbe14a57d638d813c170847682abb508bdf74e162e1440954b4e940c7c2` |

The replay producer keys by `airport_id` with `consistent_random` routing. All
six partitions were non-empty and stable across every run:

| Airport | Partition | Events per run |
|---|---:|---:|
| LFPG | 0 | 1,800 |
| EDDF | 1 | 1,800 |
| EHAM | 2 | 1,800 |
| KDEN | 3 | 1,050 |
| EGLL | 4 | 1,800 |
| KSFO | 5 | 1,800 |

## Environment

| Component | Measured value |
|---|---|
| Host | WSL2 Linux 6.6.87.2, 16 logical CPUs, 7,786,688 kB host RAM |
| Python / uv | Python 3.13.16, uv 0.13.0 |
| Runtime | confluent-kafka 2.15.1, Quix Streams 3.28.2 |
| Docker | Docker Desktop client/server 29.1.3, Compose v2.40.3-desktop.1 |
| Docker VM | 16 CPUs, 7,973,568,512 bytes RAM |
| Kafka | `apache/kafka:4.2.2`, image ID `sha256:1213eb3943d551e5ed1fca7a4e109001cee35770b66a02a0c37a8964efe09b69` |
| Compose project | `awm-perf-71`, Kafka container `7de1b02030c8…`, `127.0.0.1:39152 -> 9092/tcp` |
| Kafka config | 6 partitions, RF 1, `KAFKA_HEAP_OPTS=-Xms256m -Xmx512m`, group initial rebalance delay 0 ms |
| Processor state | 1 or 3 host Python processes, temporary separate RocksDB directory per replica |

All runs used a fresh `bench-<random>-` topic prefix, consumer group, and
changelog set. `measure_replay.py` checked that each group reached `STABLE`, all
six partitions had non-empty assignments, and the assignment did not change
between the start and end of the run.

## Pilot and rate selection

The pilot used the same pair workflow. Rates 200 and 500 used the checked-in
670-event synthetic file; rates 750–2,000 used a 3,350-event local 50x
expansion. The 2,000 events/s run still delivered at the requested rate
(1,996.7/s for three replicas), so the generator was not the limit before the
processor queued.

| Offered events/s | Input events | 1-rep p50 (ms) | 3-rep p50 (ms) | 3-rep peak lag | 3-rep delivered/s | Interpretation |
|---:|---:|---:|---:|---:|---:|---|
| 200 | 670 | 8.3 | 7.7 | 195 | 200.1 | Both keep up |
| 500 | 670 | 95.7 | 12.4 | 417 | 499.1 | Short input; startup/commit dominates |
| 750 | 3,350 | 7.8 | 7.0 | 623 | 749.7 | Both still keep up |
| 1,000 | 3,350 | 186.5 | 7.5 | 916 | 999.2 | One replica begins queueing |
| 1,500 | 3,350 | 300.1 | 8.0 | 1,360 | 1,497.6 | Three replicas stay responsive |
| 2,000 | 3,350 | 801.6 | 210.3 | 2,807 | 1,996.7 | Three replicas also queue |

The full matrix uses 300 events/s (light), 1,000 events/s (Recovery candidate),
and 1,500 events/s (the highest rate in the full matrix).

## Final measurements

`drain_s` is the official harness metric from replay start (including input
validation) until group offsets confirm every input. `All delivered (s)` is
the first lag sample where raw end offsets sum to 10,050; `Post-delivery drain`
is `drain_s` minus that sample time. `Peak lag` is the maximum sampled sum of
raw end minus stable committed group offsets.

| Offered/s | Replicas | Attempts/s | Delivered/s | Delivery s | All delivered s | Post-delivery drain s | Drain s | Peak lag | Lag when all delivered | Processed/s | Stats/s | Alerts/s |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 300 | 1 | 300.00 | 300.00 | 33.50 | 33.87 | 1.04 | 34.91 | 320 | 249 | 287.9 | 442.4 | 55.9 |
| 300 | 3 | 300.00 | 300.01 | 33.50 | 33.80 | 1.05 | 34.84 | 287 | 76 | 288.4 | 443.3 | 56.0 |
| 1,000 | 1 | 999.99 | 999.88 | 10.05 | 10.44 | 1.04 | 11.49 | 1,545 | 176 | 874.9 | 1,344.5 | 169.8 |
| 1,000 | 3 | 999.98 | 999.81 | 10.05 | 10.31 | 1.05 | 11.36 | 855 | 245 | 884.7 | 1,359.6 | 171.7 |
| 1,500 | 1 | 1,499.98 | 1,499.05 | 6.70 | 7.21 | 1.67 | 8.88 | 2,666 | 2,666 | 1,131.3 | 1,738.5 | 219.5 |
| 1,500 | 3 | 1,499.97 | 1,499.29 | 6.70 | 7.05 | 1.05 | 8.10 | 2,059 | 192 | 1,241.0 | 1,907.1 | 240.8 |

`Attempts/s` is the achieved submission rate reported by the replay CLI;
`Delivered/s` uses successful producer callbacks over delivery elapsed time.
Both are recorded separately from the requested rate.

| Offered/s | Replicas | Processing p50 ms | Processing p95 ms | Finalization p50 ms | Finalization p95 ms | Duplicates | Late |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 300 | 1 | 7.643 | 13.617 | 31.193 | 51.228 | 0 | 0 |
| 300 | 3 | 7.725 | 8.885 | 31.229 | 49.653 | 0 | 0 |
| 1,000 | 1 | 8.998 | 314.249 | 19.454 | 323.751 | 0 | 0 |
| 1,000 | 3 | 7.191 | 120.781 | 15.071 | 137.021 | 0 | 0 |
| 1,500 | 1 | 612.705 | 1,017.161 | 620.941 | 1,023.729 | 0 | 0 |
| 1,500 | 3 | 7.457 | 346.861 | 13.111 | 356.762 | 0 | 0 |

Processing latency is `processed_at - ingested_at` for each accepted snapshot;
finalization latency is `processed_at` of each final window minus `ingested_at`
of the last accepted observation in that window. Finalization includes waiting
for event-time window closure and, for the last windows, the closing replay.

### Replica assignments

Exact member IDs and assignments are in `results.json`. The one-replica runs
assigned partitions 0–5 to one member. The three-replica runs repeated this
assignment pattern, with stable ownership through the end of each run:

| Offered/s | Replicas | `member_id → partitions` |
|---:|---:|---|
| 300 | 1 | `rdkafka-a1997dc5-1d68-4a92-abd9-0ff215f19984 → [0,1,2,3,4,5]` |
| 300 | 3 | `7162afcc… → [2,3]`, `3e8f15a8… → [0,1]`, `cce484f0… → [4,5]` |
| 1,000 | 1 | `rdkafka-0deb69ad-ca44-4f45-bd4a-9997eb7f23bc → [0,1,2,3,4,5]` |
| 1,000 | 3 | `abd111d1… → [4,5]`, `a6fa6df8… → [2,3]`, `481f6b7e… → [0,1]` |
| 1,500 | 1 | `rdkafka-886d47cf-fdce-4c3f-ada5-9c0757dd5782 → [0,1,2,3,4,5]` |
| 1,500 | 3 | `fd24e821… → [4,5]`, `5486b6d3… → [2,3]`, `0934ad85… → [0,1]` |

## Chart

![METAR processor scaling and lag over time](scaling.svg)

The top panels compare processing latency (p50 solid, p95 dashed) and peak
sampled lag. The bottom panel plots the full lag series at 1,500 events/s. The
three-replica startup pulse at 1.5–1.8 s is an uncommitted-batch effect: the
group had produced records before replicas completed their first commit. After
startup, three replicas keep lag in a small commit sawtooth; the one-replica
line grows to 2,666 events and remains there after the producer finishes.

## Pair verification

For every rate pair, the checked-in `scripts/replay_metrics.py` rules verified:

- Input SHA-256 matched the 10,050-event file in both runs.
- Raw `order_sha256` matched across 1 and 3 replicas **and** matched the
  independently computed source order per partition.
- Partition counts were `0:1800, 1:1800, 2:1800, 3:1050, 4:1800, 5:1800` in
  every run, covering all six partitions.
- Duplicate and late counters were identical and zero on every partition.
- Final aggregate lists matched exactly and as multisets: 5,400 final windows
  per run, including 5,394 from the main phase and 6 triggered by the closing
  phase.
- Alert lists matched exactly and as multisets: 1,950 alerts per run
  (`low_ceiling`: 1,800; `heavy_precipitation`: 150). The closing phase added
  6 own snapshots, 2 own alerts, and 6 triggered finals, checked by the harness.

The harness also recomputed the final aggregates and alerts from the ordered
raw events with the shared core and rejected any discrepancy.

## Scaling effect

- **300 events/s (light):** both configurations kept up with p50 about 7.7 ms
  and nearly identical drain (34.91 vs 34.84 s). Three replicas improved p95
  from 13.62 to 8.89 ms; throughput scaling is not expected or observed when
  the load is below one replica's capacity.
- **1,000 events/s (medium):** three replicas cut processing p95 by 2.60x
  (314.25 to 120.78 ms), processing p50 by 1.25x (9.00 to 7.19 ms), and peak
  sampled lag by 1.81x (1,545 to 855 events). Official drain changed only from
  11.49 to 11.36 s because `drain_s` includes input validation and the roughly
  one-second commit cadence; `processed_per_s` therefore rose only 1.1%.
- **1,500 events/s (high):** one replica could not keep up: p50 612.71 ms, p95
  1,017.16 ms, peak lag 2,666, and 1.67 s of post-delivery drain. Three
  replicas kept p50 at 7.46 ms, p95 at 346.86 ms, and lag at all-delivered to
  192 events, draining in 8.10 s (0.79 s less official drain and 0.62 s less
  post-delivery drain). The raw 3-replica peak of 2,059 is dominated by the
  initial 1.70 s startup commit pulse rather than sustained queueing.
- **Pilot at 2,000 events/s:** three replicas reached p50 210.34 ms and p95
  605.76 ms. Latency rose while the generator still delivered 1,996.7/s.

Three replicas provide a large latency and queueing advantage at 1,000–1,500
events/s, but the end-to-end drain metric compresses the effect because validation,
commit batching, and monitoring detection contribute fixed second-scale
overhead. The processing p50/p95 distribution and the lag time series are the
more sensitive indicators of scaling in this setup.

## Recovery recommendation

Use **1,000 events/s** for the Task 7.2 Recovery experiment. In the full matrix,
three replicas sustained it with p50 7.19 ms, p95 120.78 ms, peak lag 855, and
drain 11.36 s. That leaves a measured margin below the 1,500 events/s point,
where p95 rose to 346.86 ms and peak lag to 2,059 events, and well below the
2,000 events/s pilot where p50 rose to 210.34 ms. The margin matters because
Recovery adds a replica loss, group rebalance, changelog replay, and state
restoration to the steady-state workload.

## Commands

Isolated broker (WSL 2 with Docker Desktop; on native Linux omit `WSLENV` and
use `docker compose`):

```bash
WSLENV=KAFKA_HOST_PORT: KAFKA_HOST_PORT=39152 \
  docker.exe compose -p awm-perf-71 up -d --wait --wait-timeout 120 kafka
```

Final pairs, each running 1 then 3 replicas sequentially:

```bash
UV_CACHE_DIR=/tmp/awm-uv-cache TEST_METAR_KAFKA=127.0.0.1:39152 \
  make measure-replay REPLAY_ARGS="--input data/local/perf-7.1/input-150x/metar.synthetic-150x.jsonl --rate 300 --out data/local/perf-7.1/final-300"
UV_CACHE_DIR=/tmp/awm-uv-cache TEST_METAR_KAFKA=127.0.0.1:39152 \
  make measure-replay REPLAY_ARGS="--input data/local/perf-7.1/input-150x/metar.synthetic-150x.jsonl --rate 1000 --out data/local/perf-7.1/final-1000"
UV_CACHE_DIR=/tmp/awm-uv-cache TEST_METAR_KAFKA=127.0.0.1:39152 \
  make measure-replay REPLAY_ARGS="--input data/local/perf-7.1/input-150x/metar.synthetic-150x.jsonl --rate 1500 --out data/local/perf-7.1/final-1500"
```

After the experiment:

```bash
WSLENV=KAFKA_HOST_PORT: KAFKA_HOST_PORT=39152 \
  docker.exe compose -p awm-perf-71 stop kafka
```

The Kafka container is stopped; the project volume is retained as documented in
`docs/replay.md`.

## Checks run

```bash
UV_CACHE_DIR=/tmp/awm-uv-cache uv run --locked python -m pytest -q -rs
UV_CACHE_DIR=/tmp/awm-uv-cache uv run --locked ruff check .
UV_CACHE_DIR=/tmp/awm-uv-cache uv run --locked ruff format --check .
WSLENV=KAFKA_HOST_PORT: KAFKA_HOST_PORT=39152 docker.exe compose config --quiet
git diff --check
```

The result artifacts were also validated by parsing `results.json`, checking
all three pair verification blocks, verifying every input hash/order hash, and
parsing `scaling.svg` as XML.

Recorded outcomes: `pytest` reported **111 passed, 12 skipped** (the skipped
tests require local PostgreSQL or live Kafka flags); Ruff lint and format checks
passed; Compose config validation passed; `git diff --check` passed; and the
artifact audit reported 3 valid pairs and 12 pilot runs.

## Raw data and limitations

Raw per-run directories (`result.json`, `comparison.json`, processor logs,
closing input) and the 150x generated input remain under
`data/local/perf-7.1/`; they are ignored by git and are not duplicated in
`results/`. The compact machine-readable report is `results/performance-7.1/results.json`.

Limitations:

- The workload is a synthetic 150x repetition of the 67-event checked-in AWC
  snapshot. It is not live AWC traffic and does not cover every weather code.
- One single-broker Kafka container and the replay generator share the WSL2
  host with the processor processes; PostgreSQL, the UI, and NLP were excluded.
- KDEN has 1,050 events while the other five airports have 1,800, and the
  three-replica assignments give one replica 2,850 events and the other two
  3,600 each. This imbalance is part of the measured setup.
- Lag uses committed group offsets sampled about every 100 ms. Commits happen
  about once per second, so lag includes already-processed but uncommitted
  records, and the first commit/rebalance can produce a startup spike.
- `processed_per_s` is `inputs / drain_s`; because the denominator includes
  whole-file validation and commit detection, it understates the scaling seen
  in processing latency.
- The replay generator was exercised to 2,000 events/s (about 1,995–1,997
  delivered/s). Generator behavior above 2,000 events/s was not measured.
- The pilot runs at 200 and 500 events/s used 670 events. Later pilots used
  3,350 events and the full matrix used 10,050. The performance measurements
  cover short replays. Longer runs would be needed to estimate sustainable
  throughput.
