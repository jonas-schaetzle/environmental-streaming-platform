"""Verify post-delivery retry and build an isolated demo from saved real events."""

import argparse
import hashlib
import json
import shutil
from datetime import datetime
from pathlib import Path
from tempfile import mkdtemp
from unittest.mock import patch

from confluent_kafka.admin import AdminClient, NewTopic
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, date_trunc, lit

from environmental_streaming.ingestion import openaq_producer
from environmental_streaming.ingestion.weather_locations import load_weather_locations
from environmental_streaming.ingestion.weather_replay import load_weather_events
from environmental_streaming.lakehouse.tables import (
    ICEBERG_CANONICAL_TABLE,
    ICEBERG_CATALOG,
    ICEBERG_HOURLY_AGGREGATE_TABLE,
    ensure_iceberg_tables,
    ensure_weather_canonical_table,
    ensure_weather_quarantine_table,
)
from environmental_streaming.messaging.kafka_publisher import (
    kafka_key_for_weather_event,
    produce_events,
)
from environmental_streaming.processing.measurement_model import (
    filter_invalid_measurements,
    filter_valid_measurements,
    normalize_measurement_units,
)
from environmental_streaming.processing.measurement_stream import (
    aggregate_measurements,
    merge_iceberg_hourly_aggregate_batch,
    merge_iceberg_measurement_batch,
    merge_iceberg_quarantine_batch,
    parse_kafka_measurements,
    read_kafka_stream,
    write_iceberg_stream,
)
from environmental_streaming.processing.weather_model import (
    filter_invalid_weather_observations,
    filter_valid_weather_observations,
)
from environmental_streaming.processing.weather_stream import (
    parse_kafka_weather,
    write_weather_canonical_stream,
    write_weather_quarantine_stream,
)
from environmental_streaming.products.air_quality_insights import (
    collect_air_quality_report,
)
from environmental_streaming.products.hourly_environmental_insights import (
    collect_hourly_environmental_report,
)
from environmental_streaming.runtime.spark import create_spark_session

ROOT = Path(__file__).resolve().parents[1]


def drain(spark: SparkSession, topic: str, broker: str, run: Path) -> dict:
    parsed = parse_kafka_measurements(read_kafka_stream(spark, topic, broker))
    valid = filter_valid_measurements(normalize_measurement_units(parsed))
    result = {}
    for name, frame, merge in (
        ("canonical", valid, merge_iceberg_measurement_batch),
        (
            "quarantine",
            filter_invalid_measurements(parsed),
            merge_iceberg_quarantine_batch,
        ),
        ("hourly", aggregate_measurements(valid), merge_iceberg_hourly_aggregate_batch),
    ):
        query = write_iceberg_stream(frame, merge, str(run / "checkpoints" / name))
        query.awaitTermination()
        result[name] = {
            "query_id": str(query.id),
            "run_id": str(query.runId),
            "input_rows": sum(p["numInputRows"] for p in query.recentProgress),
        }
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--measurements-file", type=Path, required=True)
    parser.add_argument("--weather-file", type=Path, required=True)
    parser.add_argument("--end-at", type=datetime.fromisoformat, required=True)
    parser.add_argument("--hours", type=int, default=24)
    parser.add_argument("--bootstrap-servers", default="127.0.0.1:9092")
    args = parser.parse_args()
    if not 1 <= args.hours <= 48 or args.end_at.utcoffset() is None:
        parser.error("Use 1–48 hours and an end time with an explicit UTC offset.")
    measurements = [
        json.loads(line) for line in args.measurements_file.read_text().splitlines()
    ]
    measurements.sort(key=lambda event: event["measured_at_utc"])
    if len(measurements) < 2 or len(measurements) > 1000:
        parser.error("Verification requires 2–1000 saved real observations.")
    weather = load_weather_events(args.weather_file)
    verification = ROOT / "data" / "verification"
    verification.mkdir(parents=True, exist_ok=True)
    run = Path(mkdtemp(prefix="measurement_retry_", dir=verification))
    print(f"Verification directory: {run}", flush=True)
    topic = f"environment.verification.{run.name.replace('_', '-')}"
    weather_topic = f"{topic}.weather"
    admin = AdminClient({"bootstrap.servers": args.bootstrap_servers})
    futures = admin.create_topics([NewTopic(t, 1, 1) for t in (topic, weather_topic)])
    for future in futures.values():
        future.result()
    spark = create_spark_session("measurement-retry-verification")
    spark.conf.set(
        f"spark.sql.catalog.{ICEBERG_CATALOG}.warehouse", str(run / "warehouse")
    )
    spark.conf.set(f"spark.sql.catalog.{ICEBERG_CATALOG}.cache-enabled", "false")
    spark.sparkContext.setLogLevel("WARN")
    try:
        ensure_iceberg_tables(spark)
        ensure_weather_canonical_table(spark)
        ensure_weather_quarantine_table(spark)
        seed = measurements[0]
        config = openaq_producer.OpenAQProducerConfig(
            locations=(
                openaq_producer.OpenAQLocation(seed["location_id"], "Captured station"),
            ),
            bootstrap_servers=args.bootstrap_servers,
            topic=topic,
            state_path=run / "producer-state.json",
        )
        # Only the source fetch and local persistence failure are injected.
        # Kafka publication, checkpoints and every Iceberg write are real.
        with patch.object(
            openaq_producer, "fetch_location_events", return_value=[seed]
        ):
            with patch.object(
                openaq_producer, "write_state", side_effect=OSError("injected")
            ):
                try:
                    openaq_producer.run_cycle(config, "")
                except OSError:
                    pass
                else:
                    raise AssertionError("Expected the injected state failure.")
            before_retry = drain(spark, topic, args.bootstrap_servers, run)
            assert spark.table(ICEBERG_HOURLY_AGGREGATE_TABLE).count() == 0
            openaq_producer.run_cycle(config, "")
        produce_events(
            measurements[1:], bootstrap_servers=args.bootstrap_servers, topic=topic
        )
        after_retry = drain(spark, topic, args.bootstrap_servers, run)
        canonical = spark.table(ICEBERG_CANONICAL_TABLE)
        assert canonical.count() == len(measurements) + 1
        seed_rows = (
            canonical.where(
                (col("sensor_id") == seed["sensor_id"])
                & (
                    col("measured_at_utc")
                    == lit(seed["measured_at_utc"]).cast("timestamp")
                )
            )
            .select("kafka_offset")
            .collect()
        )
        assert len(seed_rows) == 2 and seed_rows[0][0] != seed_rows[1][0]
        seed_condition = (col("location_id") == seed["location_id"]) & (
            col("window_start")
            == date_trunc("hour", lit(seed["measured_at_utc"]).cast("timestamp"))
        )
        seed_hour = spark.table(ICEBERG_HOURLY_AGGREGATE_TABLE).where(seed_condition)
        row = seed_hour.first()
        assert row is not None and row.measurement_count == 1
        assert row.average_value == seed["value"]
        # A conflicting replay must leave an already-finalized row untouched.
        merge_iceberg_hourly_aggregate_batch(
            seed_hour.withColumn("measurement_count", lit(999).cast("long")), 999
        )
        spark.catalog.refreshTable(ICEBERG_HOURLY_AGGREGATE_TABLE)
        assert (
            spark.table(ICEBERG_HOURLY_AGGREGATE_TABLE).where(seed_condition).first()
            == row
        )
        restart = drain(spark, topic, args.bootstrap_servers, run)
        for name, progress in restart.items():
            assert progress["query_id"] == after_retry[name]["query_id"]
            assert progress["run_id"] != after_retry[name]["run_id"]
            assert progress["input_rows"] == 0
        produce_events(
            weather,
            bootstrap_servers=args.bootstrap_servers,
            topic=weather_topic,
            key_for_event=kafka_key_for_weather_event,
        )
        parsed_weather = parse_kafka_weather(
            read_kafka_stream(spark, weather_topic, args.bootstrap_servers)
        )
        for name, frame, writer in (
            (
                "weather",
                filter_valid_weather_observations(parsed_weather),
                write_weather_canonical_stream,
            ),
            (
                "weather-quarantine",
                filter_invalid_weather_observations(parsed_weather),
                write_weather_quarantine_stream,
            ),
        ):
            writer(frame, str(run / "checkpoints" / name)).awaitTermination()
        locations = openaq_producer.load_locations(
            ROOT / "config" / "openaq_locations.json"
        )
        hourly = collect_hourly_environmental_report(
            spark,
            locations,
            load_weather_locations(ROOT / "config" / "weather_locations.json"),
            hours=args.hours,
            end_at=args.end_at,
        )
        latest = collect_air_quality_report(
            spark, locations, freshness_threshold_seconds=3600
        )
        view = run / "view"
        view.mkdir()
        for asset in ("index.html", "view.css", "view.js"):
            shutil.copyfile(ROOT / "web" / asset, view / asset)
        for name, report in (
            ("hourly_environmental_insights", hourly),
            ("air_quality_insights", latest),
        ):
            (view / f"{name}.json").write_text(json.dumps(report, indent=2) + "\n")
        evidence = {
            "measurement_input_sha256": hashlib.sha256(
                args.measurements_file.read_bytes()
            ).hexdigest(),
            "weather_input_sha256": hashlib.sha256(
                args.weather_file.read_bytes()
            ).hexdigest(),
            "source_observations": len(measurements),
            "canonical_deliveries": canonical.count(),
            "seed_kafka_offsets": sorted(row[0] for row in seed_rows),
            "seed_hour_distinct_count": row.measurement_count,
            "before_retry": before_retry,
            "after_retry": after_retry,
            "restart": restart,
            "coverage": [
                {"location_id": p["location_id"], **p["coverage"]}
                for p in hourly["locations"]
            ],
            "inputs": hourly["inputs"],
        }
        (run / "report.json").write_text(json.dumps(evidence, indent=2) + "\n")
        print(json.dumps(evidence, indent=2))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
