# CECS 327 – Assignment 8: Distributed End-to-End IoT System

Two students = two smart houses. Each has their own DataNiz account, virtual devices and
NeonDB database. DataNiz sharing replicates a device's **future** data into the teammate's
database. A TCP client/server answers three fixed queries over the *combined* data and
works out, per query, whether the local database is complete or whether pre-sharing history
has to be fetched from the teammate's original database.

```
                    DataNiz (virtual devices, House A + House B)
                       |  own devices            |  own devices
                       v                         v
   ┌──────────── Student A (House A) ──┐   ┌── Student B (House B) ────┐
   │ NeonDB-A: all of A's history      │   │ NeonDB-B: all of B's      │
   │           + B's shared data       │<->│           history + A's   │
   │             (from sharing start)  │   │           shared data     │
   │ TCP server (GCP) ── query engine ─┼───┼─> reads NeonDB-B only for │
   └──────▲────────────────────────────┘   │   pre-sharing history     │
          │ request / reply                 └───────────────────────────┘
      TCP client (accepts only 3 queries)
```

## Files

| File | Role |
|---|---|
| `client.py` | TCP client (Assignment 6 echo client + query validation); only forwards the 3 supported queries |
| `server.py` | TCP server (Assignment 6 echo server, thread per client); re-validates, dispatches to the engine |
| `assignment6_baseline/` | The original Assignment 6 echo client/server, kept for the commit history |
| `engine.py` | Distributed query processing, calculations, unit conversion, formatting |
| `coverage.py` | Query-completeness planner (local vs. peer DB) |
| `registry.py` | Device registry built from DataNiz metadata (kind, name, house, owner DB) |
| `db.py` | PostgreSQL/NeonDB access (parameterised queries) |
| `datastore.py` | `TimeSeries` (sorted array + bisect, k-way merge with dedupe) |
| `protocol.py` | Newline-delimited JSON protocol + the exact supported queries |
| `timeutil.py` | UTC ↔ PST handling |
| `inspect_db.py` | Helper: inspect tables, columns, payload keys, per-device first/last record |
| `config.json` | Table/column names, sharing start, sensor mapping, assumptions |
| `tests/test_core.py` | Unit tests (no database needed) |

## Setup

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env            # fill in LOCAL_DB_URL and PEER_DB_URL
python inspect_db.py local      # list tables/columns, then fill in config.json
python inspect_db.py local YOUR_TABLE                                   # see payload keys
python inspect_db.py local YOUR_TABLE --uid-col asset_uid --ts-col time # first/last per device
```

Edit `config.json`:

* `sharing_start` – the moment sharing was enabled (ISO-8601; no offset = PST).
* `db.*` – table / column names from `inspect_db.py`; `ts_kind` is `timestamptz`,
  `timestamp_utc` or `epoch` depending on the time column.
* `sensors.*.key_regex` – regex matched against payload keys; `convert` is the factor from the
  raw unit to the displayed imperial unit (litres → gallons = 0.264172).
* `water.mode` – `sum` if each reading is water used since the last reading, `max` if it is a
  running total that resets each cycle.
* `electricity.max_gap_seconds` – **must be larger than your sensor sampling interval**,
  otherwise consumption is undercounted.
* `owners` – optional `{asset_uid: "A"|"B"}` override of the automatic house inference.

## Run

```bash
python server.py                    # prompts for a port (or: python server.py --port 5050)
python client.py                    # prompts for the server IP and port, then for queries
python -m unittest discover -s tests -v   # unit tests (no database needed)
```

## Supported queries (anything else is rejected by the client)

1. What is the average moisture inside our kitchen fridges in the past hours, week and month?
2. What is the average water consumption per cycle across our smart dishwashers in the past hour, week and month?
3. Which house consumed more electricity in the past 24 hours, and by how much?

Messages are newline-delimited JSON, because TCP is a byte stream and answers are longer than one `recv()`.
Invalid input prints: *Sorry, this query cannot be processed. Please try one of the supported
queries.* (the server also re-validates). `quit` / `exit` leaves the client.

## How data is retrieved

The server holds two connections' worth of configuration: `LOCAL_DB_URL` (own NeonDB) and
`PEER_DB_URL` (teammate's NeonDB, read-only is enough). The local DB is always queried first.
The peer DB is queried only when the completeness check says the local replica is missing data.
No raw data is exported or merged into a central database – readings are fetched on demand,
merged in memory for the duration of one query, and discarded.

## Distributed query processing and completeness

Forward-only replication gives us three facts:

* local DB = all local-house history **+** peer-house data from `sharing_start` onward;
* peer DB = all peer-house history;
* a replica can never contain data older than `sharing_start`.

For a window `[start, end)` (`coverage.make_plan`):

| Devices | Condition | Source |
|---|---|---|
| local house | always | local DB |
| peer house | `start >= sharing_start` | local DB (replica is complete) |
| peer house | `end <= sharing_start` | peer DB only |
| peer house | `start < sharing_start < end` | peer DB for `[start, sharing_start)` **+** local DB for `[sharing_start, end)` |

Each window of each query (hour / week / month / 24 h) is planned separately, so “past hour”
is answered from the local replica while “past month” triggers a peer fetch. The data is
loaded once for the longest window and sliced with `bisect`. The two halves are split exactly at
`sharing_start`, and any duplicate timestamp that appears in both databases is dropped during the
merge. If the peer DB is unreachable when it is needed, the server refuses with an explicit error
instead of returning a silently partial average. Every reply prints the plan and row counts
(own / replica / peer-DB) so the behaviour is visible in the demo.

## Metadata and data sharing

* **Metadata** (`registry.py`): the DataNiz metadata table of both databases is read at startup.
  Each device's *kind* (fridge / dishwasher) is derived from metadata text (name/type) using the
  keywords in `config.json`, and its *name* is shown in answers. Queries select devices by kind,
  never by hard-coded IDs.
* **House ownership**: a device with local records older than `sharing_start` is a local device
  (replicas cannot contain pre-sharing data); a device first seen at/after `sharing_start`, or
  absent from the local DB, belongs to the peer house. This also tells us which DB holds a
  device's full history (`owner_db`) and whether a record is local or shared.
* **Sharing**: each student shares their devices with the teammate in DataNiz *after* generating
  local-only data, giving a pre-sharing and a post-sharing period.

## Calculations and assumptions (document the real values in the report)

* **Time**: DB timestamps are normalised to UTC; all output is shown in **PST (UTC−8, fixed)**.
* **Moisture**: average of all fridge moisture readings in the window (mean of readings, not mean
  of per-device means), reported in % RH, with a per-house breakdown.
* **Water per cycle**: a cycle = maximal run of readings with value > `cycle_idle_threshold`
  (split if two active readings are > `max_gap_seconds` apart). Cycle volume = sum of its readings
  (`mode: sum`). Litres are converted to gallons. Cycles cut by a window edge are truncated.
* **Electricity**: `kWh = Σ amps × volts × Δt / 3 600 000`, with V = 120 (config), power factor 1,
  left-hold integration, each interval capped at `max_gap_seconds`. Totals are computed per
  house, the difference and percentage are reported, and a house is flagged “unusually high” when
  it uses ≥ `high_usage_ratio` (1.25×) the other house.
* **Data structure**: `TimeSeries` – sorted array with `bisect` windows and a streaming
  `heapq.merge` of the two sources (O(log n) lookups, O(n) merge); see `datastore.py`.

## Known limitations

* The device registry is built at server start; restart the server after adding devices.
* The peer DB must be reachable from the server for any window that starts before `sharing_start`.
* Cycle detection and the 120 V / power-factor-1 assumption are heuristics (configurable).
