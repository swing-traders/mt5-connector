import json
import stat
import subprocess
import sys
from pathlib import Path

import pytest

from functional.settings import Redactor, load, write


def test_secret_values_are_redacted_in_native_and_escaped_output():
    values = {
        "MT5_LOGIN": "12345",
        "MT5_PASSWORD": 'pass\\"word',
        "MT5_SERVER": "Example-Demo",
    }
    redact = Redactor(values)
    for value in values.values():
        assert redact(value) == "[redacted]"
        assert redact(json.dumps(value)) == '"[redacted]"'
    assert redact("trading allowed: terminal=true, expert=true") == (
        "trading allowed: terminal=true, expert=true"
    )


def test_environment_values_remain_literal_and_the_copy_is_private(tmp_path):
    source = tmp_path / ".env"
    source.write_text("MT5_LOGIN=1\nMT5_PASSWORD=p$word=literal\nMT5_SERVER=Example-Demo\n")
    values = load(source)
    assert values["MT5_PASSWORD"] == "p$word=literal"
    destination = tmp_path / "private.env"
    write(destination, values)
    assert stat.S_IMODE(destination.stat().st_mode) == 0o600
    assert load(destination) == values


def test_every_file_of_a_directory_is_redacted_in_place_whatever_its_encoding(tmp_path):
    values = {"MT5_LOGIN": "12345", "MT5_PASSWORD": "secret", "MT5_SERVER": "Example-Demo"}
    log = tmp_path / "run/pytest/spawner-terminal0/terminal-hub.log"
    log.parent.mkdir(parents=True)
    log.write_text("Network '12345': authorized on Example-Demo\n")
    journal = tmp_path / "run/journal.log"
    journal.write_bytes("login 12345 on Example-Demo".encode("utf-16-le"))
    capture = tmp_path / "run/capture.bin"
    capture.write_bytes(b"\xff\x00secret\xfe")
    Redactor(values).directory(tmp_path / "run")
    assert log.read_text() == "Network '[redacted]': authorized on [redacted]\n"
    assert journal.read_bytes().decode("utf-16-le") == "login [redacted] on [redacted]"
    assert capture.read_bytes() == b"\xff\x00[redacted]\xfe"


def test_python_m_functional_redact_redacts_a_run_directory_with_the_env_files_values(tmp_path):
    settings = tmp_path / "private.env"
    settings.write_text("MT5_LOGIN=12345\nMT5_PASSWORD=secret\nMT5_SERVER=Example-Demo\n")
    evidence = tmp_path / "run/probe.tsv"
    evidence.parent.mkdir()
    evidence.write_text("login\t12345\n")
    done = subprocess.run(
        [
            sys.executable,
            "-m",
            "functional",
            "redact",
            str(tmp_path / "run"),
            "--env-file",
            str(settings),
        ],
        cwd=Path(__file__).resolve().parents[2],
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert done.returncode == 0, done.stdout + done.stderr
    assert evidence.read_text() == "login\t[redacted]\n"


def test_a_missing_secret_is_reported_by_variable_name(tmp_path):
    path = tmp_path / ".env"
    path.write_text("MT5_LOGIN=1\n")
    with pytest.raises(ValueError, match="MT5_PASSWORD is missing"):
        load(path)
