"""Certification CLI validation before any container is created."""

import runpy
from pathlib import Path

import pytest


@pytest.fixture
def cert_cli(tmp_path, monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[2] / "tools"))
    cli = runpy.run_path(str(Path(__file__).resolve().parents[2] / "tools/cert_run.py"))
    monkeypatch.setattr(cli["shutil"], "which", lambda command: f"/tools/{command}")
    registry = tmp_path / "accounts.yaml"
    registry.write_text("{}")
    flags = [
        "--image",
        "local-image",
        "--registry",
        str(registry),
        "--account",
        "test",
        "--symbol",
        "TEST",
        "--evidence",
        str(tmp_path / "new-evidence"),
        "--expected-head",
        "a" * 40,
    ]
    return cli, flags


def test_certification_selects_one_typed_case(cert_cli):
    cli, flags = cert_cli
    args = cli["arguments"]([*flags, "--case", "fresh"])
    assert args.case is cli["Case"].FRESH
    assert args.keep is False


@pytest.mark.parametrize("case", ["resync", "first-tick", "held"])
def test_certification_refuses_missing_case_prerequisites(cert_cli, case):
    cli, flags = cert_cli
    with pytest.raises(SystemExit, match="2"):
        cli["arguments"]([*flags, "--case", case])


def test_certification_passes_native_first_tick_inputs_without_clock_math(cert_cli):
    cli, flags = cert_cli
    args = cli["arguments"](
        [
            *flags,
            "--case",
            "first-tick",
            "--first-tick-symbol",
            "TEST",
            "--first-tick-from-msc",
            "1700438400000",
        ]
    )
    assert args.first_tick_symbol == "TEST"
    assert args.first_tick_from_msc == 1700438400000


def test_certification_refuses_env_file_access(cert_cli, tmp_path):
    cli, _ = cert_cli
    with pytest.raises(PermissionError, match="forbids"):
        cli["forbid_env"]("open", (tmp_path / ".env",))


def test_certification_requires_the_registry_reader(cert_cli, monkeypatch):
    cli, flags = cert_cli
    monkeypatch.setattr(cli["shutil"], "which", lambda command: None)
    with pytest.raises(SystemExit, match="2"):
        cli["arguments"]([*flags, "--case", "fresh"])


def test_certification_controls_keep_the_owned_container_runtime(monkeypatch):
    from certification import Throwaway

    for name, value in {
        "MT5_CERT_CONTAINER": "owned-test",
        "MT5_CERT_NETWORK": "owned-network",
        "MT5_CERT_PROBE_FILE": "/probe/rows.tsv",
        "MT5_CERT_IDLE_SECONDS": "2",
        "MT5_CERT_RESYNC_SYMBOL": "TEST",
        "MT5_CERT_RUNTIME": "/owned/podman",
    }.items():
        monkeypatch.setenv(name, value)
    assert Throwaway().runtime == "/owned/podman"


def test_redacted_junit_remains_parseable(cert_cli, tmp_path):
    import xml.etree.ElementTree as ET

    cli, _ = cert_cli
    path = tmp_path / "case.xml"
    path.write_text(
        "<testsuite><testcase><system-out>"
        "history at /Bases/TEST_SECRET_TOKEN/ticks/TEST/202611.tkc"
        "</system-out></testcase></testsuite>"
    )
    cli["redact_artifacts"](tmp_path, ["TEST_SECRET_TOKEN"])
    assert ET.parse(path).find("testcase/system-out").text == (
        "history at /Bases/[redacted]/ticks/TEST/202611.tkc"
    )


async def test_isolated_latency_case_declares_its_verdict_stream(monkeypatch):
    import time
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    import test_ea_scheduling

    from mt5connector.wire import calls
    from mt5connector.wire.push_wire import Stream, Subscription

    monkeypatch.setattr(test_ea_scheduling, "SYMBOL", "TEST")
    subscribed = set()
    info = SimpleNamespace(name="TEST", point=0.00001, volume_min=0.01, digits=5)

    async def deferred(call, **arguments):
        if call is calls.Call.ACCOUNT_INFO:
            return SimpleNamespace(result=SimpleNamespace(trade_allowed=True))
        if call is calls.Call.SYMBOL_INFO:
            return SimpleNamespace(result=info)
        if call is calls.Call.SYMBOL_INFO_TICK:
            return SimpleNamespace(result=None)
        raise AssertionError(call)

    async def verdict(matches, seconds):
        assert (
            Subscription(Stream.TRADE_TRANSACTIONS) in subscribed
        ), "transaction stream is not subscribed"

    session = SimpleNamespace(
        deferring=AsyncMock(side_effect=deferred),
        subscribe=AsyncMock(side_effect=subscribed.add),
        unsubscribe=AsyncMock(side_effect=subscribed.remove),
        order_send=AsyncMock(return_value=SimpleNamespace(result=SimpleNamespace(request_id=1))),
        received=SimpleNamespace(
            first=AsyncMock(side_effect=verdict), when=lambda matches: time.monotonic()
        ),
    )
    await test_ea_scheduling.test_a_publishers_fifty_reads_do_not_defer_the_venue_verdict(
        (session, None), session, None, False, 0
    )
    assert session.order_send.await_count == 10
    assert subscribed == set()
