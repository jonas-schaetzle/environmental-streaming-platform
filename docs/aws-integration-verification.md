# AWS Integration And Recovery Verification

Completed on **2026-12-08** for application revision **`39e587e`**. Both
deployments were deleted after verified local exports. Explicit root-volume
and final tagged inventory checks also passed. The final invoice has not been
independently reviewed.

## Scope

Application revision: `39e587e`. Frankfurt, one Linux `t3.large` at a time,
Standard CPU credits, encrypted 40 GiB gp3 root storage at 3,000 IOPS and
125 MiB/s, IMDSv2, operator-only SSH. Kafka and the result view remain on
loopback. Terraform creates 11 managed project resources. Credentials stay
outside Terraform inputs, state and user-data. No Kubernetes or managed data
services are used.

The maintainer explicitly approved the quoted bounded lifecycle on 2026-12-08:
24 aggregate instance/address hours, four aggregate 40 GiB volume-days and
1 GB internet egress, with EUR 10 gross new-spend working allocation inside
EUR 20 total project costs including taxes and prior negligible charges.
No free-tier entitlement or credit is counted. Public prices were refreshed
through the free Price List Query API; no Cost Explorer calls were made.

Raw control-plane responses, private inputs/state/plan and lifecycle logs are
retained under ignored `data/aws/plans/2026-12-08_sue8nuff/`. Account IDs,
operator/host addresses and key values are intentionally absent from this document.

## First Boot And Live Pipeline

The approved saved plan applied successfully. Cloud-init finished; Docker and
the eight-hour stop timer were enabled and active. The actual volume matched
40 GiB/gp3/encrypted/3000 IOPS/125 MiB/s. SSH host identity was checked against
EC2 console fingerprints. After a stop/start IP change, key continuity is checked
against the previously authenticated key of the same EC2 instance; strict SSH
verification remains enabled.

The unprivileged `ubuntu` user ran the exact application revision. Both APIs
were called on EC2 and their real events passed through Kafka, Spark Structured
Streaming and Iceberg. Audit, latest-value, joint hourly and quality-alert reports
were generated. Table audit status was healthy.

| Table | Rows after the live run |
|---|---:|
| Canonical air measurements | 20 |
| Air quarantine | 0 |
| Finalized hourly aggregates | 5 |
| Canonical weather | 126 |
| Weather quarantine | 0 |

Minimum observed available host memory during the bounded pipeline/report run
was 5,861,212,160 bytes (about 5.46 GiB). This is available-memory evidence for
this small workload, not a throughput or large-state capacity benchmark.
Standard credits can throttle CPU; a short vmstat sample reported substantial
steal time during processing. No Unlimited credits were enabled to speed it up.

## Restart Evidence

A no-input rerun read zero records in all five sink queries and retained original
query IDs, table row hashes/counts, Kafka ranges and producer state.

One saved weather event was published unchanged with its original receipt time
and left pending in Kafka. A clean actual EC2 reboot changed the kernel boot ID.
After explicitly restarting the retained Compose broker, both weather queries
processed one record, while all three air queries read zero. Every table's logical
rows/counts, producer-state hashes and the five checkpoint query IDs remained
unchanged. Kafka cluster identity, partition ranges and retained-record hashes
matched the pending inventory. An identical weather replay may create a physical
Iceberg overwrite snapshot; this is not a changed business value or lineage.

This covers graceful host reboot with retained EBS state and pending input.
It does not establish high availability or recovery without retained/exported data.

## Historical Demo

The denser reference window uses retained genuine API captures. It is built on
EC2 through the real publisher and sinks in a separate verification warehouse;
it must not be described as a new live 24-hour collection. The selected period
is November 21 01:00 to November 22 01:00 UTC, with the original source timestamp
and reporting-period limitations in the [collection evidence](collection-evidence.md).

The cloud historical drill delivered 152 distinct source observations as 153
canonical records after a deliberate producer-state persistence failure. The
repeated observation reached two Kafka offsets and counted once in its finalized
hour. The drill also checked no-input continuation and immutable finalized rows.
The paired station-hour counts were **24 / 23 / 23**, with 22 shared three-station
hours. Weather input contained 1,026 saved canonical events. Original captures,
receipt timestamps and real gaps were preserved.

The report pins air snapshot `3762579801526973158` and weather snapshot
`7504445134399149260`. A browser check over SSH verified the coverage, gaps,
stale cards and accepted weather Kafka lineage, with no console errors. At
November 21 12:00 UTC, PM2.5 was 13.23 / 9.20 / 1.50 µg/m³ and temperature
5.9 / 7.8 / 6.6 °C for Munich / Stuttgart / Hamburg.

![AWS-generated historical station comparison](assets/aws-historical-comparison.jpg)

The separate live API call succeeded for all three configured locations in each
source. It does **not** prove fresh air observations: OpenAQ's newest returned
station timestamp was November 23 07:00 UTC and some parameters were older.
All three station cards were stale. For the current 48-hour reporting window,
there were zero finalized air hours and six complete weather hours per station.
The alert report emitted nine alerts: three stale-air, three low-finalized-air-
coverage and three low-complete-weather-coverage alerts. Empty quarantines in
this clean live run do not replace the earlier invalid-lineage drill.

## Timer And Stop/Start

A runtime-only 20-second `/run` timer override actually powered the host off;
EC2 reported `stopped`. After start, the override was absent and the original
`OnBootSec=8h` timer was active again. The new boot ID, five unchanged query IDs,
producer state and logical table contents were verified. All five sink queries
read zero new records.
The accelerated test establishes timer/service/EC2-stop wiring; it does not wait
eight hours or claim that the timer enforces the entire spending limit.

## Export, Fresh Provisioning And Recovery

Both data exports were verified locally against the remote archive digest and
every regular-file digest in the remote manifest before deleting their source
storage. The archives contain Kafka, producer state, every checkpoint, lake data,
reports and the private verification harness, with no API/SSH secret files.

| Export | Bytes | Regular files | SHA-256 |
|---|---:|---:|---|
| First host | 316,337 | 710 | `6c685b45f871f8412ddc140dd74b014f686fc34a3e3e2325a0ef0b0b14822a0e` |
| Replacement | 325,678 | 711 | `b8d1a0d5286ef8ea248f5373d2b2fc12bf3dfb8c36d015abb247954140cd36d1` |

The first destroy plan contained exactly the 11 created managed resources, with
every delete ID matched to the saved created-ID inventory. After teardown,
a fresh reviewed 11-create plan provisioned a distinct replacement instance.
The same application and dependencies were installed; the first archive was
restored at `/opt/project` before starting Kafka.

The replacement preserved the original Kafka cluster, partition ranges and
retained-record hashes, all five query IDs, producer-state hashes and every
table's logical rows/counts. Without publishing input, every sink processed zero
records. Its second verified export preceded the second ID-checked teardown.
See the [export and restore runbook](aws-recovery-runbook.md).

Temporary operator-side harness errors interrupted parts of the run (including
empty successful AWS responses, SSH key continuity after IP changes, a nested
script literal and empty Kafka topic creation). The controller requested a safe
stop on failures and retained data. Those helpers were corrected before the
successful checks; no application source, checkpoint or topic reset was used.
The run establishes an attended procedure, not failure-free autonomous operation.

Absolute Iceberg/checkpoint paths require the fixed checkout path. The recoverable
set includes Kafka logs/metadata, producer state, every checkpoint, the warehouse
and reports. App source and pinned dependencies are installed separately. API and
SSH secrets are excluded from the runtime data archive. Archives and metadata are
retained locally under ignored data/; there is no paid S3 backup service.

## Teardown And Cost Boundary

Both approved deployment lifecycles are closed. The final Terraform state has
**zero managed resources**. Free tagged inventory returned zero active instances,
volumes, public-address resources, VPCs, subnets, security groups, internet
gateways, route tables and SSH-key resources. Both explicitly recorded root
volume IDs were also queried and were absent; this is stronger than tags alone.
This inventory is scoped to the project's created resources, not an account-wide
billing audit.

The conservative instance/address lifetime is **1.1067 aggregate hours**,
and 40 GiB volume lifetime is **1.1058 aggregate hours** (less than
0.047 volume-days). The instance estimate includes stopped intervals and teardown
waits. Total downloaded recovery archives are **642,015 bytes**. Recorded
network counters are sampled lower bounds, not a complete metered egress bill.

Using the refreshed rates, these upper elapsed lifetimes and **the full approved
1 GB egress allowance**, with no credits/free tier, gives approximately
**EUR 0.34 gross** under the assumed 1.25 EUR/USD and 1.30 tax factor.
This session estimate is far below the EUR 10 working allocation and EUR 20 total
project limit; it does not independently establish earlier charges or the final
account exchange/tax rate. Review delayed Billing/invoice figures privately to
reconcile the whole project. No additional paid resources remain for this run.

Stopped EBS still incurs storage charges. Export verification precedes destruction
of each host's root volume. Final billing can be delayed; elapsed-time estimates
and inventory checks are not a settled invoice or an AWS-enforced cost ceiling.

## Validation And Remaining Release Work

Terraform validation and all three mock tests passed before provisioning. The
exact application revision previously passed Ruff and **116 Python tests**, with
[green CI](https://github.com/jonas-schaetzle/environmental-streaming-platform/actions/runs/47139425380).
No tracked application or infrastructure source changed during this cloud run;
the real cloud checks provide the additional runtime/lifecycle evidence.
The broad Python suite was not repeated for private operational helpers.

Remaining project closeout is the final release from dev to main and private
delayed-billing reconciliation. Continuous live coverage, automatic backfill of
missed OpenAQ latest values, unattended source polling, HA, disaster recovery
without a verified export, load/capacity guarantees and a permanent endpoint
remain outside this delivery claim. No new cloud session is needed to present
the retained historical demo.
