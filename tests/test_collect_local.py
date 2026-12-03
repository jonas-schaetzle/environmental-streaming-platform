from argparse import Namespace
from types import SimpleNamespace

from scripts import collect_local


def test_each_poll_is_drained_before_waiting_even_after_a_source_failure(
    monkeypatch,
    tmp_path,
) -> None:
    monkeypatch.setattr(collect_local, "ROOT", tmp_path)
    monkeypatch.setattr(collect_local, "COLLECTION_DIR", tmp_path)
    monkeypatch.setattr(
        collect_local,
        "AdminClient",
        lambda _: SimpleNamespace(
            list_topics=lambda **kwargs: SimpleNamespace(
                topics={
                    collect_local.KAFKA_TOPIC: None,
                    collect_local.WEATHER_KAFKA_TOPIC: None,
                }
            )
        ),
    )
    steps = []

    def run_step(directory, name, module, *args, lock_fd):
        steps.append(name)
        assert directory.parent == tmp_path
        return int(name == "openaq-001")

    monkeypatch.setattr(collect_local, "run_step", run_step)
    monkeypatch.setattr(
        collect_local.time, "sleep", lambda seconds: steps.append(seconds)
    )
    result = collect_local.collect(
        Namespace(cycles=2, interval_seconds=900, weather_past_hours=6),
        lock_fd=42,
    )
    assert result == 1
    assert steps == [
        "openaq-001",
        "weather-001",
        "measurements-001",
        "weather-canonical-001",
        "weather-quarantine-001",
        900,
        "openaq-002",
        "weather-002",
        "measurements-002",
        "weather-canonical-002",
        "weather-quarantine-002",
    ]
