"""End-to-end against a real Kafka broker. Runs when KAFKA_BOOTSTRAP is set (CI)."""
import json
import os
import subprocess
import sys
import uuid

import pytest

pytestmark = pytest.mark.skipif("KAFKA_BOOTSTRAP" not in os.environ, reason="needs a Kafka broker")


def cli(*args):
    out = subprocess.run([sys.executable, "-m", "stream.cli", *args], check=True,
                         capture_output=True, text=True)
    return json.loads(out.stdout)


def test_produce_process_crash_resume_verify(tmp_path):
    topic = f"orders-{uuid.uuid4().hex[:8]}"
    db = str(tmp_path / "stream.duckdb")
    produced = cli("produce", "--topic", topic, "--events", "20000")
    crash = subprocess.run([sys.executable, "-m", "stream.cli", "process", "--topic", topic,
                            "--db", db, "--crash-after", "7500"], capture_output=True, text=True)
    assert crash.returncode == 3, crash.stderr
    # The restart resumes from the offsets stored in DuckDB with the last checkpoint.
    resumed = cli("process", "--topic", topic, "--db", db)
    # A third run finds nothing left to read.
    again = cli("process", "--topic", topic, "--db", db)
    result = cli("verify", "--db", db, "--events", "20000")
    assert sum(resumed["resumed_from"].values()) == 7000   # checkpoint every 1,000 messages
    assert 7000 + resumed["messages"] == produced["produced"]
    assert again["messages"] == 0
    assert result["every_event_exactly_once"] and result["poison_all_in_dead_letter"]
    os.makedirs("results", exist_ok=True)
    with open("results/kafka_integration.json", "w") as f:
        summary = {"produce": produced, "resumed_after_crash": resumed, "rerun": again, "verify": result}
        json.dump(summary, f, indent=2)
