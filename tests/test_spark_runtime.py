import os
import subprocess
import sys
import textwrap
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from environmental_streaming.runtime import spark as spark_runtime


@pytest.fixture(autouse=True)
def restore_java_environment() -> None:
    original_java_home = os.environ.get("JAVA_HOME")
    original_path = os.environ.get("PATH")

    yield

    if original_java_home is None:
        os.environ.pop("JAVA_HOME", None)
    else:
        os.environ["JAVA_HOME"] = original_java_home

    if original_path is None:
        os.environ.pop("PATH", None)
    else:
        os.environ["PATH"] = original_path


def test_configure_java_runtime_uses_existing_java_home(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    java_home = tmp_path / "jdk"
    java_bin = java_home / "bin"
    java_bin.mkdir(parents=True)
    (java_bin / "java").touch()
    monkeypatch.setenv("JAVA_HOME", str(java_home))
    monkeypatch.setattr(spark_runtime, "_java_on_path_works", lambda: False)

    result = spark_runtime.configure_java_runtime()

    assert result == str(java_home)


def test_configure_java_runtime_discovers_homebrew_jdk(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    java_home = tmp_path / "homebrew-jdk"
    java_bin = java_home / "bin"
    java_bin.mkdir(parents=True)
    (java_bin / "java").touch()
    monkeypatch.delenv("JAVA_HOME", raising=False)
    monkeypatch.setenv("PATH", "/usr/bin")
    monkeypatch.setattr(spark_runtime, "_java_on_path_works", lambda: False)
    monkeypatch.setattr(spark_runtime, "_macos_java_home", lambda _: None)
    monkeypatch.setattr(spark_runtime, "HOMEBREW_JDK_HOMES", (java_home,))

    result = spark_runtime.configure_java_runtime()

    assert result == str(java_home)
    assert spark_runtime.os.environ["JAVA_HOME"] == str(java_home)
    assert spark_runtime.os.environ["PATH"].startswith(str(java_bin))


def test_configure_java_runtime_raises_clear_error_when_java_is_missing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("JAVA_HOME", raising=False)
    monkeypatch.setattr(spark_runtime, "_java_on_path_works", lambda: False)
    monkeypatch.setattr(spark_runtime, "_macos_java_home", lambda _: None)
    monkeypatch.setattr(spark_runtime, "HOMEBREW_JDK_HOMES", ())

    with pytest.raises(RuntimeError, match="Spark 4.1 requires Java"):
        spark_runtime.configure_java_runtime()


def test_session_factory_selects_python_and_preserves_explicit_worker_override(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session_class = MagicMock()
    builder = session_class.builder
    for method in ("appName", "master", "config"):
        getattr(builder, method).return_value = builder
    monkeypatch.setattr(spark_runtime, "SparkSession", session_class)
    monkeypatch.setattr(spark_runtime, "configure_java_runtime", lambda: None)
    monkeypatch.delenv("PYSPARK_PYTHON", raising=False)

    assert spark_runtime.create_spark_session() is builder.getOrCreate.return_value
    assert os.environ["PYSPARK_PYTHON"] == sys.executable
    builder.config.assert_any_call("spark.jars.packages", spark_runtime.SPARK_PACKAGES)

    monkeypatch.setenv("PYSPARK_PYTHON", "/explicit/python")
    spark_runtime.create_spark_session()
    assert os.environ["PYSPARK_PYTHON"] == "/explicit/python"


def test_python_workers_use_the_running_interpreter_without_path_activation(
    tmp_path: Path,
) -> None:
    # A fresh process avoids reusing the session fixture's preselected worker.
    wrong_python = tmp_path / "python3"
    wrong_python.write_text("#!/bin/sh\nexit 97\n")
    wrong_python.chmod(0o755)
    environment = os.environ.copy()
    environment.pop("PYSPARK_PYTHON", None)
    environment.pop("PYSPARK_DRIVER_PYTHON", None)
    environment["PATH"] = f"{tmp_path}{os.pathsep}{environment.get('PATH', '')}"
    environment["SPARK_LOCAL_IP"] = "127.0.0.1"
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            textwrap.dedent("""
                import sys
                from pyspark.sql import SparkSession
                from environmental_streaming.runtime.spark import (
                    configure_java_runtime, configure_python_runtime,
                )

                # Exercise a real Python worker without fetching unrelated
                # Kafka/Iceberg artifacts from Maven in this regression test.
                configure_java_runtime()
                configure_python_runtime()
                spark = (
                    SparkSession.builder.appName("worker-interpreter-regression")
                    .master("local[1]")
                    .config("spark.ui.enabled", "false")
                    .getOrCreate()
                )
                try:
                    assert spark.sparkContext.pythonExec == sys.executable
                    result = spark.createDataFrame([(42,)], ["value"]).collect()
                    assert result[0].value == 42
                    print("worker-result=42")
                finally:
                    spark.stop()
            """),
        ],
        env=environment,
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert result.returncode == 0, result.stderr[-6000:]
    assert "worker-result=42" in result.stdout
