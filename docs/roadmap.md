# Roadmap

## Product Vision

Build a production-oriented environmental streaming platform that continuously
turns real observations into explainable, current information for analysis and
alerting.

```text
real sources -> reliable events -> governed lakehouse data -> useful products
```

The primary product direction is a live air-quality monitor for multiple cities
and monitoring locations. It should make current pollution, trends, data freshness,
and unusual changes visible while preserving the lineage needed to investigate bad
or missing data.

## Phase Overview

The delivery deadline is **2026-12-11**, with about six maintainer hours per week
and **EUR 20 total additional project costs including taxes** through completion.
AWS is required, but development/data collection stay local; cloud use is limited
to explicitly approved integration and demonstration sessions on one machine.
The [delivery plan](delivery-plan.md) defines the dated milestones and acceptance
criteria. The first package is the [free AWS preflight](aws-preflight.md).

| Phase | Outcome | Status |
|---|---|---|
| Phase 0 | Stable real-data foundation | Complete |
| Phase 1 | Resilient multi-location ingestion | Complete |
| Phase 2 | Event-time analytics and Iceberg lakehouse | Complete |
| Phase 3 | Environmental insights and alerts | Complete for the bounded delivery scope |
| Phase 4 | Observable cloud operation | AWS verification complete; final release and billing reconciliation pending |

## Phase 0 - Foundation

Delivered:

- a real OpenAQ-to-Kafka-to-Spark path without tutorial-only pipelines
- a canonical environmental measurement contract
- explicit validation, unit normalization, and quarantine behavior
- local Kafka and Spark runtime support
- persistent producer and streaming state

## Phase 1 - Real Multi-Location Data

Delivered:

- curated OpenAQ locations in Munich, Stuttgart, and Hamburg
- one-shot and continuous polling
- bounded retry with exponential backoff for transient source failures
- per-location failure isolation and source coverage reporting
- cached sensor metadata and restart-safe source deduplication

## Phase 2 - Streaming Analytics And Lakehouse

Delivered:

- one-hour event-time windows with a two-hour late-data watermark
- canonical, quarantine, and hourly aggregate Iceberg tables
- idempotent measurement writes based on Kafka identity
- replay-safe finalized hours based on the window business key
- read-only table and backfill auditing
- explicit data-file compaction and snapshot-expiration workflows
- a package structure that separates ingestion, processing, lakehouse, products,
  diagnostics, and runtime concerns

Phase 2 is complete. Iceberg is the active analytical storage layer; legacy Parquet
outputs may still exist under `data/`, but the pipeline no longer updates them.

## Phase 3 - Environmental Insights And Alerts

Already delivered:

- read-only location freshness and latest-value reporting
- finalized hourly trend statistics for curated locations
- explicit `fresh`, `stale`, and `missing` data-availability states
- a tested weather event model with canonical units, parameter-specific validation,
  explicit UTC time rules, and valid/invalid routing that preserves input lineage
- configured weather reference locations for Munich, Stuttgart, and Hamburg with
  a tested loader and unambiguous mappings from the curated OpenAQ stations
- a tested Open-Meteo HTTP client with bounded retries, explicit request units and
  UTC, response-envelope validation, and one-shot raw captures with receipt lineage
- tested source-to-event conversion and canonical JSON Lines exports from saved
  captures, preserving receipt time and coordinates for deterministic replay
- one-shot replay of saved weather events to a dedicated Kafka topic, with
  location keys, delivery-error checks, and offset-free diagnostic inspection
- one-shot live Open-Meteo-to-Kafka ingestion for a configured location, composing
  the existing client, canonical conversion, and confirmed-delivery publisher
- one-shot multi-location weather ingestion with per-location operational failure
  isolation, coverage reporting, and a non-zero exit status for partial failures
- opt-in restart-safe weather deduplication using destination-bound content
  fingerprints, correction-aware publishing, and bounded per-location retention
- stateful weather polling with fixed-delay pacing, optional cycle limits,
  per-cycle reports, and recovery from operational location failures
- an independent weather Kafka-to-Iceberg quarantine query with validation
  evidence, transport-key idempotency, and a dedicated replay-safe checkpoint
- a canonical weather Iceberg sink with newest-response business-key upserts,
  equal-receipt conflict detection, accepted Kafka lineage, and a separate checkpoint
- read-only weather table auditing with canonical business-key and quarantine
  transport-key checks, day partitions, latest timestamps, files, and snapshots
- timezone-independent report timestamps, air-quality freshness and maintenance
  snapshot-age checks, with explicit UTC audit output
- a [data-quality alert report](data-quality-alerts.md) for latest-value freshness,
  hourly coverage and recent quarantine with Kafka lineage
- a verified active Hamburg source at Sternschanze, retaining Hafen history and
  its city-weather mapping with an explicit station-transition policy
- a bounded hourly air-quality/weather report with UTC alignment, explicit gaps,
  station coverage, accepted weather lineage and snapshot-based reproduction
- a [local result view](environmental-result-view.md) with station coverage,
  latest measurements, UTC time series and a comparison for a shared hour
- distinct-observation hourly statistics with a versioned checkpoint and immutable
  finalized hours; the [December retry drill](collection-evidence.md#dense-historical-demo-and-delivery-retry-check)
  follows a real Kafka redelivery after producer-state persistence fails
- a historical 24-hour comparison with 24/23/23 paired station-hours, preserving
  actual source gaps and separating stale latest values from historical analysis

The scoped free account preflight and real local/cloud checks are complete.
Invoice reconciliation remains unverified; continuous fresh source coverage
is not established by these bounded checks.

### Weather Verification

The [implemented weather architecture](architecture.md#weather-ingestion)
defines Open-Meteo hourly model data, a dedicated event contract, dataset-aware
business identities, and correction and replay semantics. The weather contract,
location configuration, HTTP client, canonical conversion, and their validation
tests are implemented. Raw source checks, event exports, and explicit Kafka
replay, direct live ingestion, stateful polling, and separate canonical/quarantine
weather Iceberg sinks are available.

The implementation and bounded verification are available. Correction, invalid
lineage, polling-gap, reboot and fresh-machine recovery evidence are linked
below. This does not promise complete source coverage during continuous operation.

The [local Kafka verification](local-kafka.md#verification-evidence) records the
2026-11-03 real multi-location ingestion, preserved broker state across migration,
restart and recreation, and unchanged Iceberg snapshots on a second Spark run.
The host-dependent audit/insight timestamp issue is addressed by the
[UTC report boundary](architecture.md#report-timestamp-boundary). The later checks
below cover corrections and a bounded polling gap; continuous fresh source
coverage remains a limitation.

The [source coverage review](data-sources.md) replaces the stale Hamburg Hafen
default with Sternschanze while preserving both identities and historical context.
Some sensors still expose old values even at an otherwise current station;
freshness remains a per-parameter concern, and latest polling does not prove
complete hourly coverage. The [weather correction verification](weather-correction-verification.md)
shows a newer receipt replacing one canonical value for the same hour through
Kafka and Spark. Identical and older replays reach Spark at new offsets and
preserve the accepted row and its lineage.
The [quarantine verification](data-quality-alerts.md#trace-a-weather-alert-to-kafka)
follows a missing weather value from the alert through Iceberg to the exact
Kafka record and checks the preserved payload.
The [polling-gap verification](polling-gap-verification.md) recovered six missing
weather hours per location through the existing producer, Kafka and Spark.

Verification status and remaining source limitations:

1. Host reboot and the deployed Linux/AWS runtime passed the
   [December 8 acceptance](aws-integration-verification.md), including five
   checkpoints on a fresh machine. The weather catch-up check covers a simulated
   gap inside the six-hour overlap. OpenAQ latest polling still needs a separate
   historical retrieval mechanism for observations missed between polls.

Weather verification is complete when real values for the configured locations
reach Iceberg, unchanged or replayed data creates no duplicate business keys,
newer responses update existing keys, older replays cannot revert them, and invalid
events retain their trace metadata in quarantine. The read-only air-quality join
is implemented; its [report contract](hourly-environmental-insights.md) handles
accepted weather corrections on refresh and exposes gaps instead of filling them.
The result view consumes the hourly and latest-measurement reports. The quality
alert report runs separately and records the evidence for each trigger.

Phase 3 is complete when the platform provides a reproducible environmental view
that combines air quality and weather, supports comparison over time, and emits
actionable alerts with traceable evidence.

## Phase 4 - Operations And Cloud

The [December 8 AWS acceptance](aws-integration-verification.md) supersedes
the pending cloud checks in the dated local checks below. Both deployments
were removed after verified export; no permanent endpoint remains. Final
release and invoice reconciliation are still open.

Delivered operational evidence:

- [Single-host Terraform and bootstrap](aws-single-host.md) validated with a mock
  provider and two approved AWS deployments of 11 resources each; both were
  deleted after verified local data exports
- [Local Ubuntu AMD64 bootstrap probe](linux-bootstrap-verification.md) passed
  real package installation, offline systemd unit checks and Spark/Iceberg
  compatibility; cloud-init, active services and host lifecycle also passed on AWS
- [Bounded Linux resource measurement](runtime-sizing.md) completed both live
  source paths and all product reports with Kafka alive: 2.09 GiB cgroup peak
  under a 6 GiB limit, with no OOM; AWS retained at least 5.46 GiB available host
  memory during the small live workload, without establishing load capacity
- [Linux process restart verification](linux-restart-verification.md) preserved
  all five query checkpoints and table contents, including one weather replay
  retained across a broker restart; AWS reboot, timer stop/start and fresh-host
  recovery also preserved the five current query IDs and logical table contents
- durable Kafka data, producer state, Iceberg warehouse, and separate checkpoints
  across process/container restart and reboot
- bounded real API-to-Iceberg runs, restart/replay evidence, and repeatable deployment
- basic operational reports and data-quality alerts, reusing existing audits
- [Local demo rehearsal](demo-rehearsal.md) reproduced the pinned comparison and
  verified lineage, stale cards and visible gaps without modifying the warehouse
- explicit cost approval, aggregate runtime/storage limits, teardown verification,
  and a runbook with known limitations

No Kubernetes, high availability, managed Kafka/Spark, or permanent cloud operation
is planned. Broader monitoring, notification integrations and automated delivery
can follow later; the current Ruff/Pytest CI remains the baseline. Budget alerts
do not impose a hard spending cap. See the [AWS preflight](aws-preflight.md) for
the conservative estimate, unknown billing fields and approval gate.

## Success Criteria

| Dimension | Evidence |
|---|---|
| Product | Multiple real locations, understandable trends, and useful alerts |
| Streaming | Restartable event-time processing with explicit late-data behavior |
| Lakehouse | Idempotent tables, auditable lineage, replay, and controlled maintenance |
| Data quality | Explicit contracts, quarantine reasons, and freshness states |
| Operations | Automated checks, monitoring, deployment, and runbooks |
| Portfolio | Clear engineering decisions and a reproducible end-to-end demonstration |

The roadmap is outcome-driven. New tools are added only when they improve one of
these outcomes rather than serving as isolated technology demonstrations.
