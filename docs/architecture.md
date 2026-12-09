# Architecture

## Purpose And Scope

The Environmental Streaming Platform turns real environmental observations into
restartable, auditable analytical data products. The current production path uses
OpenAQ as its source, Kafka as the event backbone, Spark Structured Streaming for
validation and event-time processing, and Apache Iceberg for analytical storage.

The platform is local-first today. The verified AWS target is one machine running
the existing Kafka, local-mode Spark and Iceberg stack for bounded integration
and demonstration sessions. State, contracts and operational boundaries remain
explicit; managed Kafka/Spark and high availability are outside the delivery scope.

## Current Data Flow

```text
OpenAQ API
    |
    v
OpenAQ producer ----> producer state
    |
    v
environment.measurements.canonical
    |
    v
Spark Structured Streaming
    |-- valid events ------> local.lake.canonical_measurements
    |-- invalid events ----> local.lake.quarantine_measurements
    `-- hourly windows ----> local.lake.hourly_measurement_aggregates
                                      |
                                      v
                         air-quality insights

Iceberg tables <---- audit and explicit maintenance commands
```

The producer can poll continuously. The Spark job currently uses an
`availableNow` trigger, processes all available Kafka records, commits its
checkpoints, and stops.

## Component Boundaries

| Package | Responsibility |
|---|---|
| `ingestion` | OpenAQ HTTP access, polling, metadata enrichment, and source-side deduplication |
| `messaging` | Kafka serialization, sensor-based keys, and delivery verification |
| `processing` | Canonical measurement rules, validation, normalization, and Spark stream orchestration |
| `lakehouse` | Iceberg table contracts, health audits, compaction, and snapshot expiration |
| `products` | Read-only analytical outputs derived from trusted Iceberg tables |
| `diagnostics` | Operational inspection tools that do not mutate processing state |
| `runtime` | Local Spark, Iceberg catalog, and Java runtime configuration |

The exact module ownership rules are maintained in `AGENTS.md`. External source
clients, transport adapters, domain transformations, and storage operations stay
separate so that a new source does not silently change the canonical contract or
the behavior of an existing sink.

### Local Python Workers

The local Spark factory defaults `PYSPARK_PYTHON` to the running interpreter's
absolute path. Calling `.venv/bin/python` directly therefore also selects that
environment for Python workers, without requiring shell activation or a system
`python3` alias. An explicitly supplied `PYSPARK_PYTHON` remains authoritative.
This runtime selection changes no event schema, Iceberg identity or checkpoint;
no migration or state reset is required.

## Event Contract

The canonical Kafka payload contains the following fields:

| Field | Meaning |
|---|---|
| `source` | Source system, currently `openaq` |
| `location_id` | Source-specific monitoring location identifier |
| `sensor_id` | Source-specific sensor identifier |
| `parameter` | Measured quantity such as `pm25`, `no2`, or `o3` |
| `parameter_display_name` | Human-readable parameter name |
| `value` | Numeric measurement value |
| `unit` | Measurement unit normalized during processing |
| `measured_at_utc` | Observation time in UTC |
| `latitude` | Monitoring location latitude |
| `longitude` | Monitoring location longitude |

Spark preserves the Kafka topic, partition, offset, timestamp, key, and raw value
next to the parsed payload. This trace metadata is part of both the canonical and
quarantine records and connects every stored row to its transport origin.

## Iceberg Tables

| Table | Purpose | Merge identity | Hidden partition |
|---|---|---|---|
| `local.lake.canonical_measurements` | Valid normalized observations | Kafka topic, partition, and offset | Day of `measured_at_utc` |
| `local.lake.quarantine_measurements` | Invalid observations with a validation reason | Kafka topic, partition, and offset | Day of `kafka_timestamp` |
| `local.lake.hourly_measurement_aggregates` | Finalized hourly statistics | Window, source, location, parameter, and unit | Day of `window_start` |

All three measurement tables use insert-only merge behavior: a known identity is
not inserted again or updated. Finalized hourly windows are immutable. Canonical
and quarantine identities are transport identities; the hourly query separately
suppresses identical observations before calculating counts and means.

All tables use Iceberg format version 2 with Parquet data files. The local Hadoop
catalog is named `local`, and its warehouse is stored under `data/warehouse`.

## Time And State Semantics

- OpenAQ observations are keyed in Kafka by sensor ID.
- The Compose broker explicitly writes records and KRaft metadata to
  `/var/lib/kafka/data`, bind-mounted from ignored `data/kafka/`. Its API is
  published only on loopback and has a readiness health check. Existing-container
  migration and restart limits are documented in [Local Kafka](local-kafka.md).
- Producer state records the latest published timestamp per sensor and suppresses
  unchanged API results across producer restarts.
- Spark starts from Kafka's earliest offsets only when no checkpoint exists.
  Existing checkpoints determine continuation after a restart.
- Canonical, quarantine, and aggregate queries own separate checkpoints under
  `data/checkpoints/`.
- One-hour aggregates use `measured_at_utc` as event time and a two-hour watermark.
  Events older than the retained watermark can still enter the canonical table but
  no longer update a finalized aggregate window.
- `foreachBatch` writes use Iceberg `MERGE` operations. Replayed Kafka input is
  therefore safe against duplicate table rows for the defined identities.

This design does not rely on a broad exactly-once claim. It combines checkpointed
source progress with deterministic identities and idempotent sink operations.

### Measurement Retries And Hourly Upgrade

OpenAQ Kafka delivery and the local producer-state write are separate operations.
A crash, partial delivery or persistence failure can republish an observation at
a new Kafka offset. Both deliveries remain in the canonical transport history;
its row count is not a count of distinct source observations.

Within each hourly source/location/parameter/normalized-unit group, the query
collects distinct `(sensor_id, measured_at_utc, value)` combinations. Counts and
means use that set. Equal values from different sensors or times remain distinct;
different values for the same sensor/time also remain distinct. OpenAQ revisions
are not resolved without a reliable revision-order contract. The producer's
timestamp filter can still suppress a changed value at an unchanged timestamp.
This is retry suppression, not a complete source-revision policy.

The set belongs to the existing one-hour aggregation and expires under its
two-hour watermark. There is no second stateful operator or unbounded lifetime
deduplication index, but memory grows with distinct observations in open windows.
Very late deliveries can enter canonical history without reopening a finalized
hour. A globally advancing watermark is not a per-station completeness guarantee.

The aggregation state schema changed on 2026-12-03. Do not reuse the previous
`data/checkpoints/iceberg_hourly_measurement_aggregates` checkpoint. The new
default is `data/checkpoints/iceberg_hourly_measurement_aggregates_distinct_v2`.
No payload, table schema, canonical/quarantine checkpoint or stored row is migrated.
Old checkpoints and lake data remain retained. Do not run old and new writers
concurrently.

The new checkpoint initially reads the Kafka input still retained. Insert-only
hourly merges preserve previously finalized rows, including their legacy counts.
Newly finalized hours use distinct counts. This does not reconstruct expired
Kafka history or correct old duplicate-weighted results. A rebuild requires a
separate reviewed migration with complete source inputs; never clear checkpoints
or overwrite archived hours to make the upgrade run. Use an isolated warehouse
for controlled verification or a uniformly new demonstration dataset. Historical
snapshot-pinned reports keep their original interpretation.

Changing a payload schema, normalization rule, merge identity, event-time window,
watermark, grouping key, or checkpoint path requires an explicit compatibility and
migration decision. Existing checkpoints or lake data must never be deleted merely
to make a changed job start.

## Data Quality And Operations

Malformed or invalid events are routed to quarantine with a machine-readable
validation reason and their Kafka trace metadata. Unit normalization is applied to
valid particulate measurements before they reach the canonical table.

Operational tools have deliberately narrow permissions:

- `environmental_streaming.lakehouse.audit` reads table health, identity
  completeness, duplicates, partitions, freshness, files, and snapshots. Its
  `--source` selector supports `openaq` (the unchanged default), `weather`, or `all`.
- `environmental_streaming.lakehouse.maintenance` reports maintenance needs by
  default. Compaction and snapshot expiration require explicit command flags.
- `environmental_streaming.diagnostics.kafka_consumer` never commits consumer
  offsets.
- `environmental_streaming.products.air_quality_insights` reads trusted tables and
  reports current values, finalized hourly statistics, and data freshness without
  modifying lake state.

### Report Timestamp Boundary

Spark timestamp values are absolute instants, but collecting a `TimestampType`
directly into Python produces a naive datetime in the Python host timezone.
The report boundary transfers these values as epoch microseconds using Spark's
[unix_micros](https://spark.apache.org/docs/4.1.1/api/python/reference/pyspark.sql/api/pyspark.sql.functions.unix_micros.html).
`runtime/timestamps.py` converts them into timezone-aware UTC datetimes without
floating-point rounding or a process-wide timezone change. This covers audit
maxima and snapshot times, maintenance snapshot-age checks, measurement freshness
and hourly labels in air-quality insights. It does not change streaming transforms.

Audit timestamp fields now end in `Z`; their previous host-local strings had no
offset. Air-quality and maintenance JSON field names/shapes are preserved, with
corrected UTC times, ages and recommendations on non-UTC hosts. Regenerate old
reports from the trusted tables; appending `Z` to an old local-time string is not
a migration. Stored events, table schemas/identities and processing state remain
compatible. No replay, data migration or checkpoint reset is needed. Pure report
builders retain their existing convention that caller-supplied naive datetimes
mean UTC; collected Spark values now arrive with an explicit UTC timezone.

Verification on 2026-11-04 produced identical audit, air-quality and report-only
maintenance JSON from the existing five Iceberg tables under UTC, Europe/Berlin
and America/New_York, using one fixed evaluation time. Hashes of all 348 captured
warehouse, producer-state and checkpoint files stayed unchanged. Local evidence is
under ignored `data/verification/utc_reports_20261104/`. Regression tests cover the
repeated DST hour, microseconds, nulls, freshness cutoffs and snapshot-age cutoffs.

Secrets belong in environment variables or the ignored `.env` file. Producer
state, Spark checkpoints, Iceberg data, and downloaded measurements belong under
`data/` and remain untracked.

## Weather Ingestion

The weather event model, location configuration, Open-Meteo HTTP client, and
canonical event conversion are implemented and tested. The client supports
one-shot raw captures, which can be exported as canonical JSON Lines events and
explicitly replayed to Kafka. One-shot live ingestion also connects the client,
event conversion, and publisher without intermediate files. Stateful fixed-delay
polling and separate Iceberg canonical/quarantine weather sinks are implemented,
with table definitions owned by `lakehouse`.

### Source And Coverage

Use [Open-Meteo's Forecast API](https://open-meteo.com/en/docs) at
`https://api.open-meteo.com/v1/forecast` for hourly model-based weather values at
configured coordinates. These values provide environmental context for OpenAQ
stations; they are not weather-station measurements. The initial dataset is
`forecast_best_match`, which records the automatic model-selection policy rather
than claiming that a single underlying model was used.

`config/weather_locations.json` defines weather locations for Munich, Stuttgart,
and Hamburg. `ingestion/weather_locations.py` loads and validates the configuration
as immutable `WeatherLocation` objects. Each
location has a stable, project-owned `weather_location_id`, a city label, requested
coordinates, and an explicit mapping from OpenAQ location IDs. Several OpenAQ
stations may share one weather location. A city-level weather location represents
regional context, not conditions measured at each station. Changing its requested
coordinates requires a new ID so that historical rows retain their spatial meaning.
Preserve the returned grid coordinates separately from the requested coordinates.

The configured city reference coordinates were checked against Open-Meteo's
Geocoding API on 2026-10-05:
[Munich](https://geocoding-api.open-meteo.com/v1/search?name=Munich&count=1&language=en&format=json),
[Stuttgart](https://geocoding-api.open-meteo.com/v1/search?name=Stuttgart&count=1&language=en&format=json),
and [Hamburg](https://geocoding-api.open-meteo.com/v1/search?name=Hamburg&count=1&language=en&format=json).
They are fixed configuration values, not a geocoding lookup on each run.
`openaq_location_ids` must be a non-empty list of positive integer IDs. Each ID
may appear only once across the entire configuration, while one weather location
may cover multiple stations. The loader rejects duplicate weather IDs, empty
labels, non-numeric or non-finite coordinates, and coordinates outside WGS84
latitude/longitude bounds. It trims surrounding whitespace from weather IDs and
city labels before checking uniqueness. It validates mapping structure; it does
not call OpenAQ to verify station existence or require every configured station
to have weather coverage. A repository test checks that every actively polled
station is mapped once and that additional historical IDs are explicitly retained.

Weather IDs identify fixed reference coordinates over time. Editing a city's
reference point requires a new weather ID and an explicit mapping update,
regardless of processing state. Station mappings are static for now; changes
after ingestion starts require a documented historical join policy.

The [curated source policy](data-sources.md#active-selection-and-historical-mapping)
records the 2026-11-04 Hamburg change: active polling uses Sternschanze (3015),
while retired Hafen (3071) remains mapped to the same unchanged `hamburg` weather
reference. Their air-quality IDs, histories and Kafka lineage remain distinct.
The mapping is additive for fixed city context; it does not splice station series
or relabel old rows. Current insights use only the active station configuration.
No event schema, Iceberg identity, checkpoint or producer-state reset is involved.

Request hourly data in UTC with explicit Celsius, metres-per-second, and millimetre
settings. Initially publish only hours at or before the current UTC hour. Future
forecast hours require a separate product decision. Longer historical backfills
using the [Historical Weather API](https://open-meteo.com/en/docs/historical-weather-api)
must carry a separate dataset identity: reanalysis and recent forecast-model data
must not silently replace each other.

The initial portfolio deployment uses the non-commercial API. Keep Open-Meteo
attribution with weather products and respect the applicable
[API usage terms and data licence](https://open-meteo.com/en/pricing).

### HTTP Client And Raw Captures

`ingestion/weather_client.py` owns HTTP access to the Forecast API. Its
`fetch_hourly_weather` function accepts a validated `WeatherLocation` and returns
an `HourlyWeatherResponse` containing the decoded API payload and one timezone-aware
UTC response-receipt timestamp, assigned before JSON decoding and validation.

The request uses the six contract parameters, UTC, ISO 8601 time labels, Celsius,
metres-per-second wind speed, and millimetre precipitation. Default request bounds
are `past_hours=3` and `forecast_hours=1`, covering the recent overlap and current
hour. Automatic model selection supplies the `forecast_best_match` dataset.
The client verifies a zero UTC offset, a non-empty hourly time array, parameter
arrays of matching length, and the expected source units. Raw ISO time labels have
no offset suffix; `ingestion/weather_events.py` explicitly encodes their UTC meaning
as canonical timestamps. It maps source temperature and wind-direction unit
symbols to `degC` and `degree` before event validation.

The HTTP defaults are a 30-second request timeout, at most four attempts, and
exponential retry delays starting at one second. Connection errors, timeouts, and
HTTP 429/500/502/503/504 responses are retried. Other HTTP failures, invalid JSON,
and malformed response envelopes fail without retry. Missing individual values
remain present as nulls; domain validation belongs to the event model.

The one-shot CLI selects a configured weather ID and creates an exclusive,
timestamped snapshot under `data/weather/`. Captures include requested location
metadata, source/dataset identity, the receipt timestamp, and the response with
its returned grid coordinates. They preserve source evidence without advancing
producer progress or Spark offsets. Snapshots are not canonical events and must
be converted before Kafka replay. Automated publishing, overlap deduplication, and
explicit date-range catch-up remain producer work.

### Canonical Event Conversion

`build_canonical_weather_events` in `ingestion/weather_events.py` converts an
`HourlyWeatherResponse` and a `WeatherLocation` into six event payloads per retained
hour. It revalidates the response envelope, accepts source time labels only in
`YYYY-MM-DDTHH:00` format, rejects invalid dates and duplicate hours, and requires
an explicitly UTC receipt timestamp. Hours after receipt time are excluded, not
compared with the current wall clock. Requested coordinates come from location
metadata; returned grid coordinates come from the source payload.

The converter does not replace missing values or repair domain-invalid values.
They remain available to `processing/weather_model.py` for validation and
quarantine routing. Missing grid coordinates likewise remain null. Conversion
does not certify that an event is valid.

The export CLI reads a raw capture with the supported source/dataset identity and
uses its saved location metadata and receipt timestamp. It creates an exclusive
`<capture-name>_canonical.jsonl` file under `data/weather/`. Repeating conversion
with the same input yields identical events, even after configuration changes or
at a later date. It does not fetch new data, publish to Kafka, deduplicate repeated
responses, or advance any processing state. The weather contract and all existing
OpenAQ tables and checkpoints remain unchanged; no migration is required.

### One-Shot Live Ingestion

`ingestion/weather_producer.py` provides `publish_weather_location` and a CLI for
one configured location or all configured locations per execution. It uses the
existing HTTP retry policy, fully converts the response before publishing,
rejects empty retained ranges, and
reports success only after delivery checks complete. It retains nulls and other
domain-invalid values for downstream validation rather than silently repairing
them. Configuration and conversion failures do not publish records; delivery
failures may leave a partially delivered batch.

`publish_weather_locations` processes locations sequentially and isolates expected
HTTP, conversion, and Kafka delivery/queue failures. Its report lists successful
location reports and errors separately; its delivered total includes only
confirmed successful batches, not partial deliveries at failed locations. The
`--all-locations` CLI prints this report and exits 1 if any location failed.
Unexpected exception types propagate. The existing single-location CLI and report
shape remain unchanged, and location configuration is validated before the run.

Live ingestion always makes a new fetch with a new receipt timestamp. Unlike
saved-event replay, it does not preserve an earlier response revision. There is
an opt-in polling loop with per-location failure isolation. By default, repeated
manual calls may publish unchanged values at new Kafka offsets; an explicit
`--state-path` enables fingerprint state.
No existing contracts, table identities, or checkpoint paths change; no migration
is required.

### Weather Event Contract

Publish one event per location, dataset, parameter, and UTC hour. Weather has its
own contract because model data has no OpenAQ sensor identity.

| Field | Meaning |
|---|---|
| `source` | `open_meteo` |
| `source_dataset` | `forecast_best_match` for the initial source |
| `weather_location_id` | Stable configured weather location ID, such as `munich` |
| `city` | Display label; not a join key |
| `latitude`, `longitude` | Requested WGS84 coordinates from location configuration |
| `grid_latitude`, `grid_longitude` | Grid coordinates returned by the API |
| `parameter` | Parameter from the allowlist below |
| `value` | Finite numeric value |
| `unit` | Canonical unit for the parameter |
| `measured_at_utc` | Source's hourly valid-time label, encoded with an explicit UTC offset |
| `fetched_at_utc` | UTC response-receipt time, assigned once per successful HTTP response |

All listed fields are required. Despite its shared name, `measured_at_utc` is a
model valid time, not evidence of a physical measurement. `fetched_at_utc` orders
the responses received by this platform; it is not a model issue time. An actual
model identifier or run time may only be added when the source provides it.

The implemented model accepts `open_meteo` and `forecast_best_match`. Supporting a
historical dataset requires an explicit extension of validation. Timestamp strings
use ISO 8601 with seconds, an optional fraction of up to six digits, and `Z` or
`+00:00`. Missing offsets and local-time offsets are rejected before routing.
`measured_at_utc` must lie on a full UTC hour and must not exceed `fetched_at_utc`.
This rule excludes future hours without comparing replayed data to the wall clock.

| Parameter | Canonical unit | Time meaning |
|---|---|---|
| `temperature_2m` | `degC` | Value at the labelled hour |
| `relative_humidity_2m` | `%` | Value at the labelled hour |
| `precipitation` | `mm` | Total over the preceding hour |
| `wind_speed_10m` | `m/s` | Value at the labelled hour |
| `wind_direction_10m` | `degree` | Value at the labelled hour |
| `pressure_msl` | `hPa` | Value at the labelled hour |

Validation checks required identities, timestamps, coordinate ranges, finite
values, and parameter/unit compatibility. Humidity is between 0 and 100, wind
direction between 0 and 360, precipitation and wind speed are non-negative, and
pressure is positive. Negative Celsius temperatures are valid. Missing source
values remain missing; they must never become zero. Malformed Kafka events enter
weather quarantine with a machine-readable reason and their transport metadata.

`parse_weather_observations` consumes a DataFrame containing JSON in `raw_value`
and preserves its metadata columns. It produces typed canonical fields and a
comma-separated `validation_error`, which is empty for valid rows. The valid and
invalid filter functions form complementary routes; the valid route drops the
error column. Malformed JSON and type errors are marked `invalid_payload`, and
missing, invalid, or unsupported fields receive specific reasons. Raw payloads
remain available even when parsing fails. Units must match the canonical units in
the table; the model does not infer units or convert incompatible quantities.

The pure model does not perform storage operations. `processing/weather_stream.py`
connects both routes to separate Kafka-to-Iceberg queries. The separate contract
does not change the OpenAQ payload schema, existing checkpoints, or table identities.

### Kafka And Iceberg Identities

The implemented one-shot replay uses `environment.weather.canonical` with the Kafka key
`open_meteo:<weather_location_id>`. This groups a location's events in one partition;
it does not deduplicate them. Preserve topic, partition, offset, Kafka timestamp,
key, and raw payload in both weather sinks.

`messaging/kafka_publisher.py` owns both source-specific key functions and shared
serialization and delivery checks. The OpenAQ default topic and sensor key remain
unchanged. Delivery callbacks surface permanent failures even when the producer
queue is empty; a 30-second flush timeout bounds the final delivery wait for both
sources. A failed or timed-out batch may already have delivered some records.

`ingestion/weather_replay.py` preflights the complete JSON Lines file for basic
envelope identities and the presence of original timestamps, then publishes its
unchanged payloads. It does not certify domain validity, assign new receipt times,
fetch data, or write progress state. Explicit replay may create duplicate business
keys at new Kafka offsets. Deduplication and newest-response handling are
canonical sink responsibilities, not guarantees of a Kafka key. The diagnostic
reader accepts a topic argument and never commits consumer offsets.

No OpenAQ payload, Kafka identity, Iceberg schema, or checkpoint changes are
introduced by this publishing extension; no data migration is required.

| Weather table | Purpose | Merge identity | Hidden partition |
|---|---|---|---|
| `local.lake.canonical_weather_observations` (implemented) | Latest accepted weather value per business key | Source, dataset, weather location, parameter, and `measured_at_utc` | Day of `measured_at_utc` |
| `local.lake.quarantine_weather_observations` (implemented) | Invalid weather events and Kafka lineage | Kafka topic, partition, and offset | Day of `kafka_timestamp` |

`lakehouse/tables.py` creates the weather quarantine table independently of the
OpenAQ tables, using Iceberg v2 and Parquet. All payload fields remain nullable so
malformed input is retained. `processing/weather_stream.py` reads the dedicated
Kafka topic, preserves its six trace fields, parses the weather contract, and
writes only invalid rows through `foreachBatch` and insert-only `MERGE`. Incoming
batches are reduced to unique Kafka identities before merging, and empty batches
are skipped. Known offsets do not create duplicate rows, including when replayed
through a different checkpoint. A new Kafka offset remains a new evidence record.

The shared Kafka reader and generic Iceberg merge/write helpers are public in
`measurement_stream.py`; their OpenAQ defaults and merge behavior are unchanged.
The Spark factory accepts an application name without changing its defaults.
Weather query orchestration stops Spark even on failure. No migration is needed
for the existing OpenAQ warehouse or checkpoints. Read-only weather table auditing
is available; weather maintenance integration remains future work.

The weather audit reuses the existing metrics with canonical business-key and
quarantine transport-key specifications. It reports latest valid time for canonical
rows and latest Kafka time for quarantine evidence. Its health status checks only
duplicate/incomplete identities and expected day partitions, not location/hour
coverage, freshness thresholds, or the full weather payload contract. Missing
selected tables fail explicitly; the audit never creates tables, writes snapshots,
or advances Kafka offsets/checkpoints. Existing report fields and the default
OpenAQ table selection remain compatible; no migration is needed.

The canonical business key survives republishing with new Kafka offsets. Insert
new keys and update existing keys only when the incoming `fetched_at_utc` is newer.
An older response or an identical replay cannot overwrite a later accepted row.
Reduce each micro-batch to one newest response per business key before `MERGE`;
conflicting values with equal fetch timestamps must be surfaced as a conflict.
The canonical sink implements this with structured batch validation, deterministic
newest-revision selection, and a conditional Iceberg `MERGE`. Payload fields are
non-null in the canonical table. Conflicting canonical content for equal keys and
receipts fails the batch before merging. Incoming ties are checked across all
revisions in the batch; stored-state checks compare against the currently accepted
revision after refreshing table metadata. Retired revisions are not a permanent
conflict ledger. Identical incoming ties choose the smallest Kafka topic,
partition, and offset; raw JSON formatting and transport metadata do not define
canonical content. Equal or older receipts never replace accepted lineage.
The batch is persisted during validation/merge and unpersisted on success or error.
Run only one canonical writer per table; conflict checks do not support concurrent
independent canonical writers. The existing quarantine CLI remains the default;
`--sink canonical` selects the valid route without changing quarantine processing.
This assumes a single active producer per configured location and a reliable UTC
clock. Multiple writers would require a stronger revision-ordering contract.

Canonical weather rows retain the payload and Kafka lineage of the accepted
response. This is a latest-value table, not a permanent history of every revision.
Older revisions remain available only within Kafka and Iceberg snapshot retention.

### Replay, Progress, And Time

Poll with a configurable overlap, initially the last three hours plus the current
hour, so revised values for an existing hour can be published. Persist a content
fingerprint per business key after confirmed Kafka delivery; exclude
`fetched_at_utc` from the fingerprint so unchanged responses are suppressed.
Republish changed values even when their event time has already been seen.
Keep producer state under `data/state/` and fingerprint retention bounded to the
active polling range. A timestamp-only high-water mark would suppress corrections.

The live producer implements this policy when `--state-path` is supplied.
Version-1 state records the Kafka bootstrap-server string and topic, plus SHA-256
content fingerprints per dataset-aware business key and weather location. Content
uses sorted JSON and excludes only the receipt timestamp. Changes in source
numeric representation or any other metadata may therefore also trigger delivery.
State is validated before a run; destination mismatches, unsupported versions,
and corrupt structures are rejected without resetting progress. A new state file
starts without any knowledge of previously published Kafka records.

Each successful location replaces only its own active response range after all
pending events are confirmed, preserving other locations and failed-location
progress. Unchanged responses skip Kafka publishing. Temporary files are flushed
and fsynced before atomic replacement; a write failure propagates without a
success report. Use one active producer process per state path. Concurrent writers
and shared-state use across different Kafka destinations are unsupported.

The default stateless CLI and report remain compatible; stateful reports add
`skipped_count`. Saved-event replay bypasses producer state and preserves original
receipt times. No OpenAQ state, table identity, or checkpoint migration is needed.
Extending the request beyond the retained range may republish older keys.

`run_weather_polling` repeats the existing multi-location cycle for one or all
configured locations. Positive `--poll-interval-seconds` requires an explicit
state path and uses fixed delay after each completed cycle, not overlapping or
fixed-rate scheduling. Location configuration is loaded once at startup.
`--max-cycles` optionally bounds execution. Each cycle
flushes its JSON report and adds a cycle number; a bounded run remembers failures
across cycles and exits non-zero even after recovery. No sleep follows its last
cycle. HTTP/conversion/Kafka location failures can recover in the next cycle,
whereas invalid state and persistence errors terminate the loop. Ctrl+C exits 130;
previously committed progress remains intact, with the documented duplicate risk
for interruption between delivery and state persistence. State version 1 remains
compatible. Historical catch-up remains separate work.

A crash after Kafka delivery but before state persistence can produce a duplicate;
the sink's business key handles it. Replay saved events with their original fetch
timestamps. A new API fetch is a new response, whereas replaying an existing payload
is not. Corrections outside the overlap and gaps after a longer outage require an
explicit date-range catch-up within source availability; the overlap alone does not
guarantee complete history.

The weather quarantine query owns `data/checkpoints/weather_quarantine`; canonical
storage independently owns `data/checkpoints/weather_canonical`. Both use
`availableNow`. Existing checkpoints own continuation; only a new checkpoint starts
at earliest offsets.
Business-key merges also protect the canonical sink when republished events have
new transport identities. Producer state, checkpoints, and lake data are never
deleted to trigger replay.

The quarantine query consumes valid records without storing them. Its checkpoint
must never be reused for the canonical sink. Keep Kafka retention sufficient for
each query to replay its records from retained earliest offsets;
quarantine progress alone does not preserve them.

Use `measured_at_utc` for event-time alignment and `fetched_at_utc` for ingestion
lineage. The initial weather sinks have no aggregation watermark and accept old
valid rows and newer responses for old hours. The existing two-hour OpenAQ
watermark remains specific to air-quality aggregation. The hourly product refresh
uses the latest accepted weather snapshot; earlier report artifacts stay fixed
and can be reproduced from their retained input snapshots. Future persisted
derived tables must define their own correction/update policy.

Join through the configured location mapping and UTC time, accounting for each
parameter's time meaning. For example, precipitation labelled `11:00Z` describes
the hour from `10:00Z` to `11:00Z`, so it aligns with the air-quality window starting
at `10:00Z`. Temperature labelled `11:00Z` is a point value and must not be presented
as that window's hourly average.

This extension adds topics, tables, and checkpoints without migrating the existing
OpenAQ contract or state. Contract and identity changes after the first weather
deployment require an explicit compatibility and migration decision. A second
stream processor such as Flink remains conditional on a concrete low-latency use
case that justifies another runtime and state model.

## Data-Quality Alert Report

The [data-quality alert product](data-quality-alerts.md) combines existing
freshness and hourly coverage reports with Kafka-timestamp-bounded counts in
both Iceberg quarantine tables. Each alert includes the triggering evidence.
The bounded read creates no sink or checkpoint.

## Joint Hourly Environmental Product

`products/hourly_environmental_insights.py` builds a bounded, read-only comparison
from `hourly_measurement_aggregates` and `canonical_weather_observations`. It pins
each table's `main` snapshot independently, then uses structured Spark joins onto
an explicit active-station/UTC-hour grid. It creates no new sink, checkpoint or
streaming state and changes no source schema, merge identity or watermark.

Air quality uses existing finalized hourly statistics for one selected parameter
and canonical mass unit. Weather point values join at window start; precipitation
joins its preceding-hour total at window end. Every requested station/hour remains
in the result, with nulls and explicit availability statuses when either source
is missing. Missing finalized aggregates can also mean the streaming watermark is
still waiting; the report does not infer that source observations never existed.

The version-1 JSON includes station identities, coverage, weather receipt and Kafka
lineage, attribution and both snapshot IDs. It can refresh accepted weather
corrections without changing old artifacts; optional snapshot IDs reproduce a prior
read while retention permits. It does not create an atomic snapshot across both
source tables. All nested timestamps cross the Spark/Python boundary as epoch
microseconds and are serialized explicitly in UTC.

See [Hourly Environmental Insights](hourly-environmental-insights.md) for CLI
commands, temporal semantics, correction behavior, limits and verification.

The [environmental result view](environmental-result-view.md) presents the joint
hourly JSON and separate latest-measurement JSON using static browser assets in
`web/`. A loopback HTTP server serves a dedicated output directory. Browser
interaction reads the published reports, leaving Spark refreshes as bounded
operator commands.

## Single-Machine AWS Operation

The [delivery plan](delivery-plan.md) records the 2026-12-11 deadline, approximately
six maintainer hours per week, and EUR 20 total additional gross project budget.
The [single-host Terraform configuration](aws-single-host.md) defines the
Frankfurt EC2 host, network and first-boot package setup. The
[December 8 integration](aws-integration-verification.md) verified real API
ingestion, all five sinks, reboot, timer stop/start, fresh provisioning and
restore before complete teardown. The
[free AWS preflight](aws-preflight.md) records the initial checks and approval gate;
no chargeable provisioning is authorized by the architecture description.

The deployment keeps Kafka, bounded sequential Spark queries and the
Hadoop Iceberg catalog on one Linux EC2 host. Local development/data collection
continue between cloud sessions. Existing availableNow processing remains bounded;
a scheduled product refresh must show its last update and data freshness.

Kafka log data, producer state, each independent checkpoint and the warehouse need
durable paths across container restart and host reboot. The Compose broker now has
an explicit persistent data mount and loopback binding. Existing brokers require
the documented data-preserving migration before recreation. Access the local result
view on the host through an SSH tunnel. Resource recreation and recovery of retained
state are distinct checks; both passed on AWS. Fixed `/opt/project` paths were
preserved across a verified sparse data export and fresh-machine restore.
Termination and storage deletion followed explicit approval and checksum checks.

The bounded joint product above can run on the same host after the streaming jobs.
The AWS check ran reports and a loopback view explicitly through SSH, with an
observed minimum 5.46 GiB available memory on the small test workload. There is
no unattended application scheduler or HA target. Regenerating the report picks
up accepted snapshots without another stateful stream join. Any future paid
provisioning requires a new concrete calculation and explicit approval.
