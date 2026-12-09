# Environmental Streaming Platform

[![CI](https://github.com/jonas-schaetzle/environmental-streaming-platform/actions/workflows/ci.yml/badge.svg?branch=dev)](https://github.com/jonas-schaetzle/environmental-streaming-platform/actions/workflows/ci.yml)

Environmental data platform that combines OpenAQ station observations with
Open-Meteo model weather for Munich, Stuttgart, and Hamburg. It processes both
feeds through Kafka and Spark Structured Streaming into Apache Iceberg, then
publishes hourly comparisons and data-quality alerts.

The product answers two practical questions: how do selected stations differ over
time, and which readings are reliable enough to compare? Coverage, freshness and
source lineage accompany the values.

![Real PM2.5 and model-temperature series for three stations](docs/assets/historical-comparison.jpg)

The historical 24-hour demo has **24 / 23 / 23 paired air-quality and weather
hours** for Munich, Stuttgart and Hamburg. At the November 21, 12:00 UTC source
timestamp, the PM2.5 readings are 13.23, 9.20 and 1.50 µg/m³. Gaps remain visible.
This compares selected stations and model context; it does not establish a
weather effect or citywide exposure. See the [checked demo and local replay](docs/collection-evidence.md#dense-historical-demo-and-delivery-retry-check).

Operation uses bounded Spark runs and an explicit report refresh. The
[AWS integration and recovery check](docs/aws-integration-verification.md) passed
real API ingestion, host reboot, stop/start and recovery on fresh infrastructure.
Both deployments were removed after verified local exports; no public demo stays
online. OpenAQ latest values were stale during the check and remain labeled so.

## Portfolio Walkthrough

Use the [technical interview walkthrough](docs/interview-walkthrough.md) for three
worked cases covering late data, corrections and data-quality diagnosis.

1. Open the [checked historical view](docs/collection-evidence.md#dense-historical-demo-and-delivery-retry-check),
   select a UTC hour and compare the stations. Coverage counts and chart gaps
   show where the inputs are sparse. Use the [regular refresh commands](#environmental-result-view)
   separately for the latest available data.
2. Expand **Trace this hour** to find the accepted weather record's Kafka topic,
   partition and offset. Download the displayed report with both Iceberg snapshot
   IDs for [reproduction](docs/hourly-environmental-insights.md#snapshots-corrections-and-reproduction).
3. Use the [demo rehearsal](docs/demo-rehearsal.md) for a short presentation,
   and the [architecture](docs/architecture.md) for contracts, replay behavior
   and evidence links. The [AWS runbook](docs/aws-single-host.md) records the
   deployment procedure, state-preserving recovery and teardown.

## Project Documentation

- [Architecture](docs/architecture.md)
- [Roadmap](docs/roadmap.md)
- [Development Workflow](docs/development-workflow.md)
- [Delivery Plan Through 11 December 2026](docs/delivery-plan.md)
- [Free AWS Preflight And Cost Planning](docs/aws-preflight.md)
- [AWS Single-Host Deployment](docs/aws-single-host.md)
- [AWS Integration And Recovery Evidence](docs/aws-integration-verification.md)
- [Local Kafka Storage And Restart](docs/local-kafka.md)
- [Curated Source Coverage And Station History](docs/data-sources.md)
- [Hourly Air-Quality And Weather Insights](docs/hourly-environmental-insights.md)
- [Environmental Result View](docs/environmental-result-view.md)

## Architecture

```mermaid
flowchart TD
    AQ["OpenAQ station observations"] --> AQT["Kafka measurement topic"]
    OM["Open-Meteo model weather"] --> OMT["Kafka weather topic"]
    AQT --> AIR["Spark air quality queries"]
    OMT --> WEATHER["Spark weather queries"]
    AIR --> CANONICAL["Iceberg canonical measurements"]
    AIR --> HOURLY["Iceberg finalized hourly aggregates"]
    WEATHER --> CONTEXT["Iceberg canonical weather"]
    AIR --> QUARANTINE["Separate Iceberg quarantine tables"]
    WEATHER --> QUARANTINE
    CANONICAL --> LATEST["Latest readings"]
    HOURLY --> JOIN["Snapshot-pinned hourly comparison"]
    CONTEXT --> JOIN
    LATEST --> VIEW["Local result view"]
    JOIN --> VIEW
    LATEST --> ALERTS["Data-quality alerts"]
    JOIN --> ALERTS
    QUARANTINE --> ALERTS
```

Kafka offsets and Spark checkpoints make the processing restartable. OpenAQ
measurements are keyed by sensor ID, and the producer persists the latest published
timestamp per sensor to avoid publishing unchanged API results repeatedly.

## Package Structure

```text
src/environmental_streaming/
    ingestion/    # external source clients and producers
    messaging/    # Kafka publishing adapters
    processing/   # canonical models and Spark streaming pipelines
    lakehouse/    # Iceberg table definitions, audit, and maintenance
    products/     # read-only analytical products
    diagnostics/  # operational inspection tools
    runtime/      # Spark and Java runtime configuration
```

Run command-line modules with `python -m environmental_streaming...` after the
editable installation described below. This keeps imports package-safe while source
changes remain immediately available in the virtual environment.

## Current Capabilities

- direct ingestion from the OpenAQ API for one or more locations
- curated configuration for Munich, Stuttgart, and Hamburg stations
- bounded retry with exponential backoff for temporary OpenAQ failures
- per-location failure isolation during multi-location polling
- canonical environmental measurement contract
- producer duplicate suppression with explicit at-least-once delivery limits
- cached sensor metadata during continuous polling
- Kafka delivery verification and sensor-based partition keys
- Spark Structured Streaming with checkpointed Kafka offsets
- canonical, quarantine, and hourly aggregate Apache Iceberg tables
- idempotent Iceberg event writes keyed by Kafka topic, partition, and offset
- retry-deduplicated statistics and immutable finalized hourly windows
- read-only Iceberg maintenance reporting with explicit compaction and snapshot
  expiration actions
- hourly event-time aggregates with a two-hour late-data watermark
- location-level JSON insights with latest values, finalized hourly statistics, and
  configurable data-freshness status
- unit normalization for particulate measurements
- validation with a separate quarantine output and Kafka trace metadata
- local Kafka runtime through Docker Compose

## Local Setup

Create and activate a Python virtual environment, then install the dependencies:

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m pip install --no-deps -e .
```

Create the local environment file, add an OpenAQ API key, and load it into the
current shell:

```bash
cp .env.example .env
set -a
source .env
set +a
```

Spark 4.1.1 requires Java 17 or 21. The project auto-detects common Java
installations, including Homebrew JDK paths on macOS. Java 21 can be installed with:

```bash
brew install openjdk@21
```

For a fresh environment, initialize the persistent Kafka directory and start the
broker, waiting for its API health check:

```bash
mkdir -p data/kafka
docker compose up -d --wait --wait-timeout 120 broker
```

If a Kafka container already exists from the earlier configuration, follow the
[storage migration procedure](docs/local-kafka.md#migrating-the-previous-broker)
**before** running the updated Compose configuration. Replacing an old container
without copying its active log directory can lose its Kafka state. The new broker
stores records and KRaft metadata under ignored `data/kafka/` and publishes port
9092 only on loopback. Producer state and Spark checkpoints stay at their existing
paths. Persistent storage does not extend Kafka retention or provide backups.

Create the canonical measurement topic once:

```bash
docker exec environmental-streaming-kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create \
  --if-not-exists \
  --topic environment.measurements.canonical \
  --partitions 3 \
  --replication-factor 1
```

## Local Collection Run

With the virtual environment active, the OpenAQ key loaded and the local broker
healthy, create both the measurement topic above and the
[weather topic](#weather-kafka-replay). Then run a bounded collection session.

```bash
python scripts/collect_local.py --cycles 8 --interval-seconds 900
```

The runner polls both sources and drains the measurement and weather topics into
Iceberg **in every cycle**, before waiting for the next poll. It uses the existing
producer state and the versioned Spark checkpoints. The default is one cycle.
The interval is a fixed delay after processing, not a latency guarantee. Report
refresh remains a separate command, and hourly results wait for the event-time
watermark. Weather requests overlap the previous six
hours by default, with `--weather-past-hours` available to change the overlap.
OpenAQ polls the latest readings, so run multiple cycles over the period you want
to observe.
The [polling-gap check](docs/polling-gap-verification.md) verifies weather
catch-up within the requested overlap and explains the OpenAQ history boundary.

Run one collection session at a time. Wait for manual producer or Spark jobs in
the same checkout to finish before starting the runner. Each step records its
stdout and stderr under ignored `data/collection/`. A producer failure leaves the
other source and the Spark drain available. The runner exits with a nonzero status
if any step fails. Refresh the [result view](#environmental-result-view) after
the run to see the current coverage.

The distinct-observation hourly query uses the new
`data/checkpoints/iceberg_hourly_measurement_aggregates_distinct_v2` checkpoint.
Keep the previous checkpoint and warehouse. Existing finalized hours are preserved;
this upgrade does not repair historical counts. Read the
[delivery and migration semantics](docs/architecture.md#measurement-retries-and-hourly-upgrade)
before the first run against an existing installation.

## Running The Pipeline

Run one ingestion cycle for the curated locations in
`config/openaq_locations.json`:

```bash
python -m environmental_streaming.ingestion.openaq_producer
```

The active stations are Munich Stachus (2669), Stuttgart Bad Cannstatt (2936), and
Hamburg Sternschanze (3015). Sternschanze replaces the stale Hafen station (3071)
for default polling and current insights. Existing Hafen data and producer-state
entries remain intact, and its historical Hamburg weather mapping is retained.
See [source coverage](docs/data-sources.md) for the dated selection evidence and
the policy for keeping the two station histories distinct. HTTP success and a
location's newest timestamp do not guarantee fresh readings for every parameter.

Poll the configured locations continuously:

```bash
python -m environmental_streaming.ingestion.openaq_producer \
  --poll-interval-seconds 300
```

Each cycle writes one JSON report containing location coverage, fetched and published
event counts, the latest measurement timestamp, freshness in seconds, and any
location-specific request error. A temporary failure at one location does not block
the remaining locations or stop continuous polling.

Repeat `--location-id` to override the location file for an ad hoc run:

```bash
python -m environmental_streaming.ingestion.openaq_producer \
  --location-id 2669 \
  --location-id 2936
```

In another terminal, process all available Kafka events:

```bash
python -m environmental_streaming.processing.measurement_stream
```

Valid measurements are aggregated into one-hour event-time windows per source,
location, parameter, and unit. Each finalized window contains the measurement count,
average, minimum, maximum, and latest measurement timestamp. A two-hour watermark
advances with the latest processed measurement time. The canonical sink retains
valid late records after the hourly window closes. The hourly sink skips Iceberg
writes when a batch has no finalized output. The
[event-time verification](docs/event-time-verification.md) demonstrates this on
Kafka, Spark and Iceberg and compares the result with a read-only recalculation.

Canonical measurements are written to `local.lake.canonical_measurements` in the
local Iceberg warehouse. Each micro-batch is merged by Kafka topic, partition, and
offset, so records imported before the stream starts or replayed after a restart are
not inserted twice.
Invalid records follow the same replay-safe merge strategy in
`local.lake.quarantine_measurements`. Their hidden daily partition uses the Kafka
timestamp because malformed payloads may not contain a usable measurement timestamp.
Finalized hourly windows are merged into
`local.lake.hourly_measurement_aggregates` using their window, source, location,
parameter, and unit as the business key. A replay inserts new windows and updates
existing windows with recalculated metrics instead of creating duplicates.

The aggregate checkpoint owns the window state. Changing the window duration,
watermark delay, or grouping keys requires a deliberate new checkpoint and a
documented rebuild or migration of the Iceberg aggregate table; do not delete or
reuse the existing checkpoint implicitly.

Inspect Kafka events without committing consumer offsets:

```bash
python -m environmental_streaming.diagnostics.kafka_consumer
```

Audit the three OpenAQ Iceberg tables after a pipeline run or backfill:

```bash
python -m environmental_streaming.lakehouse.audit
```

The JSON report includes row and data-file counts, duplicate or incomplete identity
keys, hidden partitioning, freshness timestamps, and snapshot metadata. The command
returns a non-zero exit code when any table fails its identity or partition checks.
Use `--source weather` for both weather tables, or `--source all` for all five
tables. The default remains `--source openaq` so existing OpenAQ-only deployments
do not require weather tables.

Audit timestamps (`latest_timestamp`, `latest_snapshot_at`) now use ISO 8601 UTC
with an explicit `Z`, including available microseconds. Earlier reports contained
host-local timestamps without offsets. Consumers must accept the UTC suffix and
regenerate old reports from Iceberg rather than relabel old timestamp strings.

Inspect small-file and snapshot maintenance needs without changing the tables:

```bash
python -m environmental_streaming.lakehouse.maintenance
```

The report evaluates small-file and file-count compaction triggers within each hidden
partition and shows how many old snapshots are eligible under the configured
retention policy. Maintenance only runs when explicitly requested. Compact all known
tables with Iceberg bin-packing:

```bash
python -m environmental_streaming.lakehouse.maintenance --compact
```

Expire snapshots older than seven days while always retaining the five most recent
snapshots per table:

```bash
python -m environmental_streaming.lakehouse.maintenance --expire-snapshots
```

Use `--table canonical`, `--table quarantine`, or `--table hourly` to restrict an
operation. Compaction preserves logical rows but creates a new snapshot. Snapshot
expiration removes old time-travel history and unreferenced files; it does not alter
Kafka offsets or Spark checkpoints.

Generate a current report for every curated location from the Iceberg tables:

```bash
python -m environmental_streaming.products.air_quality_insights
```

The report contains the latest value per parameter, its measurement age, and the
latest finalized hourly average, minimum, maximum, and count. Configured locations
without measurements remain visible with the status `missing`. Measurements are
`fresh` for up to two hours by default and `stale` afterwards. Override that
operational freshness threshold when needed:

```bash
python -m environmental_streaming.products.air_quality_insights \
  --freshness-threshold-minutes 60
```

These statuses describe data availability, not health risk or regulatory air-quality
classification.

Report times, measurement ages and snapshot-age recommendations are independent
of the Python host timezone. No `TZ=UTC` environment setting is required. Earlier
air-quality reports could label a host-local time as UTC and misclassify freshness;
regenerate those reports as well. Table schemas, stored event times, checkpoints
and producer state are unchanged; no lake migration or replay is needed.

All runtime state, checkpoints, and measurement outputs live under `data/` and are
excluded from version control. Legacy Parquet outputs and checkpoints may remain
there after the Iceberg cutover, but the pipeline no longer updates or deletes them.

## Data-Quality Alerts

Generate the read-only alert report after the streaming jobs:

```bash
python -m environmental_streaming.products.data_quality_alerts
```

The report includes stale or missing selected readings, low hourly coverage and
recent quarantine entries with Kafka lineage. See
[Data-Quality Alerts](docs/data-quality-alerts.md) for thresholds and refresh commands.

## Joint Hourly Environmental Report

Combine finalized hourly air-quality statistics with canonical weather on a
complete station/hour grid:

```bash
python -m environmental_streaming.products.hourly_environmental_insights \
  --parameter pm25 --hours 48
```

The bounded read-only report uses explicit station mappings and UTC, preserves
missing data, and records its Iceberg snapshot inputs. Point weather is labelled
at the start of each hour; precipitation is aligned from its preceding-hour sum
at the end. Later refreshes use accepted weather corrections. Missing finalized
aggregates remain visible even when current measurements exist. All input tables
must already exist; Kafka can remain stopped.

See [Hourly Insights](docs/hourly-environmental-insights.md) for coverage meanings,
station-comparison limits, attribution and reproduction with snapshot IDs.

## Environmental Result View

The local browser view compares station coverage, the latest selected OpenAQ
measurements and aligned hourly air-quality and weather series. Expand
**Trace this hour** for source evidence and the exact hourly JSON displayed.
From the repository root, with the Python environment active:

```bash
mkdir -p data/products/view
cp web/index.html web/view.css web/view.js data/products/view/
python -m environmental_streaming.products.hourly_environmental_insights \
  > data/products/hourly-view.tmp && \
  mv data/products/hourly-view.tmp data/products/view/hourly_environmental_insights.json
python -m environmental_streaming.products.air_quality_insights \
  > data/products/latest-view.tmp && \
  mv data/products/latest-view.tmp data/products/view/air_quality_insights.json
python -m http.server 8765 --bind 127.0.0.1 --directory data/products/view
```

Open [the local view](http://127.0.0.1:8765/) in a browser.
See [Environmental Result View](docs/environmental-result-view.md) for
refresh, time alignment and how to interpret station coverage.

## Weather Source Check

Capture hourly weather for one configured location using the public non-commercial
Open-Meteo endpoint:

```bash
python -m environmental_streaming.ingestion.weather_client \
  --weather-location-id munich
```

Use `stuttgart` or `hamburg` for the other curated locations. The command requires
no OpenAQ key or running Kafka/Spark services. By default it requests the previous
three hours plus the current hour, in UTC with Celsius, metres-per-second wind
speed, and millimetre precipitation. Use `--past-hours 6` to expand the recent range
or `--locations-file path/to/weather_locations.json` for another location file.

Each successful capture creates a timestamped JSON file under `data/weather/` and
prints a JSON report containing the location ID, fetch time, hour count, and file
path. The snapshot preserves requested coordinates, station mappings, source and
dataset labels, the UTC response-receipt time, and the decoded API response.
Existing captures are never overwritten. Convert a saved capture into canonical
JSON Lines events (replace the example filename with the reported capture path):

```bash
python -m environmental_streaming.ingestion.weather_events \
  --capture-file "data/weather/open_meteo_<timestamp>.json"
```

The export creates `<capture-name>_canonical.jsonl` under `data/weather/` without
overwriting existing files. Each line contains one parameter for one UTC hour,
with canonical units, requested and returned grid coordinates, and the original
receipt timestamp. Future hours relative to that timestamp are excluded. The
export uses the saved location metadata, not today's location configuration.
Missing or invalid individual values remain unchanged for downstream validation;
an export is not a guarantee of valid data. Invalid time labels, duplicate hours,
or broken response envelopes fail the conversion before a file is created.
Neither command publishes to Kafka or changes producer state or checkpoints.

### Weather Kafka Replay

Start the local Kafka broker with `docker compose up -d` and create the separate
weather topic once (existing topics are left intact):

```bash
docker exec environmental-streaming-kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --create --if-not-exists \
  --topic environment.weather.canonical --partitions 3 --replication-factor 1

python -m environmental_streaming.ingestion.weather_replay \
  --events-file "data/weather/open_meteo_<timestamp>_canonical.jsonl"

python -m environmental_streaming.diagnostics.kafka_consumer \
  --topic environment.weather.canonical --max-messages 24 \
  --group-id weather-replay-check
```

The replay command checks the entire file for JSON objects, supported
source/dataset identities, non-empty location IDs, and the presence of both
original timestamps before sending anything. It preserves the event payloads,
including receipt times and invalid individual values for downstream quarantine.
Domain validation still belongs to the weather model. Records use the key
`open_meteo:<weather_location_id>`; success is reported only after Kafka delivery
callbacks complete without errors and no records remain queued within 30 seconds.
Use `--bootstrap-servers host:port` to publish to another broker.

Replay is explicit and has no persistent deduplication state. Running it again,
or retrying after partial delivery, can create new Kafka offsets for the same
business keys. Keys group events by location; they do not deduplicate records.
The diagnostic reader starts at the earliest available offsets for its group and
never commits offsets, so its output can include earlier replays. No producer
state or Spark checkpoints are changed. A weather quarantine sink is available
below; canonical weather storage is available through a separate sink.

### Live Weather Ingestion

With Kafka running and the weather topic created, fetch and publish one configured
location directly without intermediate files:

```bash
python -m environmental_streaming.ingestion.weather_producer \
  --weather-location-id munich
```

Use `stuttgart` or `hamburg` for another curated location, `--locations-file` for
an alternative configuration, `--past-hours 6` for a larger recent overlap, and
`--bootstrap-servers host:port` for another broker. The default requests the last
three hours plus the current hour. The command reports the retained hour count,
response-receipt time, topic, and confirmed delivered event count. Unknown IDs,
source/conversion failures, and empty retained ranges fail before publishing.
Delivery failures exit non-zero without a success report; some records may already
have reached Kafka.

Fetch all configured locations in one sequential run:

```bash
python -m environmental_streaming.ingestion.weather_producer --all-locations
```

`--all-locations` and `--weather-location-id` are mutually exclusive. Multi-location
runs continue after an operational failure at one location and emit a JSON summary
with per-location successes and errors. Exit code 0 means all locations succeeded;
exit code 1 means at least one failed. `delivered_count` sums only confirmed
successful batches; failed batches can already have partially reached Kafka and
are not counted. Unexpected exception types propagate rather than becoming
location errors.
The same overlap, broker, and location-file options apply to every location.

Each execution makes a new API request and assigns a new receipt timestamp. No
raw capture is written. Without a state path, repeated calls can republish
unchanged values at new offsets. Automatic polling must be enabled explicitly.
Use the replay command for saved events whose original receipt timestamp
must be retained. Missing values remain null for downstream validation. Existing
OpenAQ state, Spark checkpoints, and lake data are unchanged.

Enable restart-safe, correction-aware deduplication explicitly:

```bash
python -m environmental_streaming.ingestion.weather_producer --all-locations \
  --state-path data/state/weather_kafka_producer.json
```

Content fingerprints exclude only `fetched_at_utc`: unchanged events are skipped,
but changed values or metadata for a known hour are sent again. `skipped_count`
is included only in stateful reports. State is atomically replaced after confirmed
delivery for each successful location, retaining that location's current response
range. Failed locations retain their previous state; persistence failures stop the
run. Corrupt, unsupported, or wrong-broker/topic state fails before fetching data.
Use only one active process per state path, and keep state under `data/state/`.
Use a separate state path for another Kafka destination. A missing state file
publishes the whole first response; it does not infer progress from Kafka history.

A crash after delivery but before saving state can still produce duplicates.
Hours outside the retained range can be republished on a later expanded request;
this is bounded overlap deduplication, not a permanent history or exactly-once
guarantee. Weather Iceberg business-key upserts protect canonical storage. Do not
delete state to force replay; use the explicit saved-event replay command instead.

### Weather Polling

Poll all configured locations with a five-minute delay after each completed cycle:

```bash
python -m environmental_streaming.ingestion.weather_producer --all-locations \
  --state-path data/state/weather_kafka_producer.json --poll-interval-seconds 300
```

Use `--weather-location-id munich` instead of `--all-locations` for a single
location, or add `--max-cycles 2` for a bounded run. Zero interval (the default)
keeps the existing one-shot behavior; positive intervals require `--state-path`.
The polling command prints and flushes one JSON report per cycle, including its
cycle number. It waits only between cycles, never after the final bounded cycle.
Actual start-to-start time includes API/Kafka processing plus the configured delay.

Operational location failures remain isolated and are retried in the next cycle
using the existing HTTP retry policy. A bounded run exits 1 if any cycle had failed
locations, even if a later cycle recovers; otherwise it exits 0. Invalid state and
storage failures stop polling. Ctrl+C exits 130 without clearing progress. Use one
active process per state path; overlapping writers are not supported. Existing
state version, event contracts, and checkpoints are unchanged. This does not add
historical catch-up beyond the configured recent overlap.

### Weather Quarantine

Process all currently available weather Kafka records and store invalid events:

```bash
python -m environmental_streaming.processing.weather_stream
```

The `availableNow` query writes only invalid records to
`local.lake.quarantine_weather_observations`, partitioned by Kafka timestamp day.
Rows retain topic, partition, offset, Kafka timestamp, key, raw payload, parsed
weather fields, and the validation reason. Reprocessing the same Kafka identity
does not insert another row; republishing at a new offset is separate evidence.

The dedicated checkpoint is `data/checkpoints/weather_quarantine`. Existing
checkpoints determine continuation; only a new one starts at the earliest retained
Kafka offsets. `--topic`, `--bootstrap-servers`, and `--checkpoint-path` support
explicit diagnostic or replay runs. Never reuse an OpenAQ or canonical
weather checkpoint, and do not delete progress to force replay. No aggregation
watermark is applied. Existing OpenAQ queries and tables are unchanged.

Valid weather events are not stored by this query. Run the separate canonical
sink below as well. Quarantine progress does not guarantee retention of valid
data; each sink needs sufficient Kafka retention to catch up independently.
Both weather tables can be inspected without changing data or processing state:

```bash
python -m environmental_streaming.lakehouse.audit --source weather
```

Canonical uniqueness uses source, dataset, weather location, parameter, and UTC
hour, not Kafka offsets; quarantine uniqueness uses topic, partition, and offset.
The report includes incomplete identities, partitions, latest event/transport
timestamps, files, and snapshots. Missing tables fail the command rather than
being created or silently skipped. Run both sinks first, even if quarantine is
empty. `healthy` means identity and partition checks passed; it does not certify
coverage of every location/hour, freshness thresholds, or full payload validity.

### Canonical Weather Storage

Store valid weather values with a separate query and checkpoint:

```bash
python -m environmental_streaming.processing.weather_stream --sink canonical
```

The `availableNow` query writes `local.lake.canonical_weather_observations`,
partitioned by day of `measured_at_utc`, and owns
`data/checkpoints/weather_canonical`. The default command still runs quarantine.
Do not share checkpoints between sinks. Both commands support the same explicit
topic, broker, and checkpoint overrides and stop when available input is processed.

The business key is source, dataset, weather location, parameter, and UTC hour.
Within a batch, the newest `fetched_at_utc` wins. Existing rows update only for
a strictly newer receipt; older and identical replays leave the accepted value
and its Kafka lineage unchanged, even at new offsets. The accepted raw payload
and all Kafka metadata are retained. Required canonical payload fields are non-null.

Different canonical content at the same key and receipt time fails the batch
before writing, both within the incoming batch and against the currently stored
revision. Formatting or Kafka lineage differences alone are not content conflicts.
Historical revisions no longer in the latest-value table are not a permanent
conflict ledger. Identical incoming ties choose the smallest topic/partition/offset.
Use only one canonical writer per table. Resolve source conflicts explicitly;
do not delete a checkpoint to skip a failed batch. Existing OpenAQ and quarantine
tables/checkpoints are unchanged, and no schema migration is needed.

Budget driver heap explicitly for notebooks or stress checks that run many queries
in one Spark process; the multi-wave local check used 2 GB. The normal CLI runs
one bounded `availableNow` query and was also verified with the existing defaults.

## Verification

```bash
ruff check .
pytest
```

GitHub Actions runs the same checks with Python 3.11 and Java 21 on pushes to
`dev` and `main`, and on release pull requests targeting `main`.

## Data Model

The canonical event contract, Kafka trace fields, Iceberg merge identities,
partitioning, and state semantics are documented in
[Architecture](docs/architecture.md).

The weather model in `processing/weather_model.py` provides a tested contract for
hourly model data with parameter-specific validation, explicit UTC timestamps, and
invalid-event reasons while preserving input lineage. The Open-Meteo HTTP client
supports raw source checks, and `ingestion/weather_events.py` converts responses
and saved captures into canonical event payloads. Saved events can be replayed to
the dedicated weather Kafka topic. The weather producer fetches and publishes
fresh events in one live call or an explicitly enabled polling loop. Invalid
weather events are stored in Iceberg quarantine; valid values use a separate
latest-response canonical Iceberg sink.

[Weather location configuration](config/weather_locations.json) defines fixed city
reference coordinates for Munich, Stuttgart, and Hamburg and maps the curated
OpenAQ stations to those locations. The loader in `ingestion/weather_locations.py`
validates coordinates and prevents duplicate or ambiguous mappings. These points
provide city-level context rather than weather measured at the OpenAQ stations.

## Roadmap

The environmental product, result view and data-quality alerts are implemented.
AWS integration, host lifecycle and fresh-machine recovery passed on December 8.
The [cloud evidence](docs/aws-integration-verification.md) records bounded workload
limits, stale source values and complete teardown. Final release and delayed-billing
reconciliation remain completion tasks.

Completion is scheduled for **11 December 2026**, with about six maintainer hours
per week. AWS is required for a reproducible single-machine deployment and bounded
integration/demo sessions. Development and data collection remain local; additional
project costs are limited to **EUR 20 total including taxes through completion**,
not per month. Chargeable resources require a concrete estimate and explicit
approval before creation. There is no permanent cloud operation or HA target.

See the [Roadmap](docs/roadmap.md), [delivery plan](docs/delivery-plan.md), and
[free AWS preflight](docs/aws-preflight.md) for milestones, acceptance evidence,
dated account checks and cost assumptions. The approved December 8 session is
complete and its resources are deleted. Any new paid session needs a refreshed
quote and explicit approval; this documentation grants no ongoing cloud authority.
