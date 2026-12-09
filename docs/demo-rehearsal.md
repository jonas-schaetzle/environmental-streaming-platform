# Demo Rehearsal

## Current December Presentation

Use the [dense historical demo](collection-evidence.md#dense-historical-demo-and-delivery-retry-check)
for the time-series presentation. Its 24-hour window contains 24/23/23 paired
station-hours, with two real source gaps and stale latest-value cards. Serve its
dedicated `view/` directory using the linked command.

1. Explain the question: compare selected station observations with model context
   while showing which hours are actually available.
2. Select November 21 12:00 UTC: PM2.5 is 13.23, 9.20 and 1.50 µg/m³. Trace a
   weather value to its Kafka identity and the two exact report snapshots.
3. Show Stuttgart's missing final hour and Hamburg's missing first hour. Explain
   source timestamp buckets and the upstream one-hour periods; do not describe
   the plot as an official time-weighted exposure series or causal analysis.
4. Explain the delivery failure: 152 source observations produce 153 canonical
   deliveries, while the deliberately repeated observation counts once in its
   finalized hour. Show `report.json` for checkpoint continuation.
5. State the operating boundary: local processing and the
   [December 8 AWS lifecycle](aws-integration-verification.md) are verified for
   the bounded workload. Both cloud deployments are deleted after export.
   Latest OpenAQ values were stale, and this plot remains historical.

The same historical window was rebuilt through Kafka/Spark/Iceberg on EC2 and
checked in the browser over SSH on December 8. Its cloud snapshots are
`3762579801526973158` (air) and `7504445134399149260` (weather).

![AWS-generated historical station comparison](assets/aws-historical-comparison.jpg)

The November rehearsal below remains dated historical evidence.

## November Baseline

The local November rehearsal was completed on 2026-12-01 using application
revision `0b7455e`. No application behavior changed for this check. Ruff, all
112 Python tests and all three Terraform mock tests passed.

## Reproduce And Present

Use the [selected demo-window commands](collection-evidence.md#reproduce-the-selected-demo-window)
to regenerate the pinned hourly report and serve a dedicated view directory.
Regenerate the separate latest-value report using the
[README commands](../README.md#environmental-result-view), and generate the
[quality-alert report](data-quality-alerts.md) separately. Serve only view assets
and the two view reports on loopback; keep credentials and Terraform evidence
outside that directory.

The rehearsal generated a separate view and reports under ignored
`data/verification/november_closeout_20261201_b4f0_vwt/`.

1. Explain the scope: selected OpenAQ stations, Open-Meteo model context, Kafka,
   Spark and Iceberg. The displayed comparison is historical, not a live exposure
   estimate for entire cities.
2. Select **2026-11-04 12:00 UTC** in the six-hour window ending at 16:00 UTC.
   The station means are 13.45, 11.90 and 3.643 µg/m³ for Munich, Stuttgart and
   Hamburg. Each represents one ingested observation in that hour. The view rounds
   the Hamburg display to 3.64. Temperatures are 5.6, 7.8 and 8.9 °C.
3. Expand **Trace this hour**. Show the accepted weather Kafka identity and the
   two full Iceberg snapshot IDs. Explain the separate snapshots and link to
   report reproduction. An air aggregate can summarize several transport records.
4. Select precipitation. At 12:00, all three stations show zero with complete
   weather. At 15:00, missing values and the missing lineage message appear.
   Explain that precipitation covers the preceding hour of its source label.
   Missing data must not be interpreted as zero.
5. Point out the stale latest-value cards and the separate alert evidence. The
   latest values in this warehouse are from November 11, while the hourly view
   intentionally uses the selected November 4 window. Their timestamps and
   purposes remain distinct.
6. Use the [interview walkthrough](interview-walkthrough.md) and
   [Linux restart proof](linux-restart-verification.md) to explain late data,
   accepted revisions, quarantine diagnosis and checkpoint continuation.

## Verified Evidence And Limits

The regenerated historical JSON matched the archived report in every field
except generation time. All **190 warehouse file hashes stayed unchanged**.
The browser showed the expected station comparison, full snapshot IDs, accepted
Kafka lineage, zero precipitation and missing data as distinct states. The
temporary loopback server was stopped after verification.

`report-verification.json` and `browser-verification.json` retain the local check
summary alongside report logs and artifacts. The warehouse's sparse history
remains visible; the rehearsal does not demonstrate continuous dense collection.

This November check established the local baseline. The later
[AWS integration evidence](aws-integration-verification.md) supersedes its open
cloud checks. Invoice reconciliation remains separate from technical acceptance.
