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


def test_readiness_fails_when_the_owned_container_has_exited(cert_cli, tmp_path, monkeypatch):
    from types import SimpleNamespace

    cli, _ = cert_cli
    probes = []
    moments = iter([0, 0, 901])

    def not_ready(*args, **kwargs):
        probes.append(True)
        raise ConnectionRefusedError("not listening")

    globals_ = cli["Server"].healthy.__globals__
    monkeypatch.setitem(
        globals_,
        "time",
        SimpleNamespace(monotonic=lambda: next(moments), sleep=lambda _: None),
    )
    monkeypatch.setitem(
        globals_, "urllib", SimpleNamespace(request=SimpleNamespace(urlopen=not_ready))
    )
    monkeypatch.setitem(
        globals_,
        "pod",
        lambda *args: SimpleNamespace(stdout='{"Running":false,"ExitCode":1}'),
    )
    server = object.__new__(cli["Server"])
    server.name = "owned"
    server.port = 12345
    server.root = tmp_path
    with pytest.raises(RuntimeError, match="container exited with code 1"):
        server.healthy()
    assert not probes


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


@pytest.mark.parametrize("case", ["restart", "fresh"])
def test_collection_uses_the_restart_snapshot_and_requires_live_probes(
    cert_cli, tmp_path, monkeypatch, case
):
    from types import SimpleNamespace

    cli, _ = cert_cli
    header = "microseconds\tevent"
    snapshot = f"{header}\n1\tSTART\n2\tCHART_ADDED\n"
    (tmp_path / "probe-before-restart.tsv").write_text(snapshot)
    (tmp_path / "case.xml").write_text('<testsuite><testcase name="restart" time="1"/></testsuite>')

    def pod(*args):
        if args[0] == "logs":
            return SimpleNamespace(stdout="case log", stderr="")
        raise FileNotFoundError("probe removed by terminal restart")

    monkeypatch.setitem(cli["collect_case"].__globals__, "pod", pod)
    server = SimpleNamespace(root=tmp_path, name="owned", secrets=[])
    spec = cli["CASES"][cli["Case"](case)]
    if case == "restart":
        assert cli["collect_case"](server, spec, 1, 2, 2) == []
        assert (tmp_path / "case-probe.tsv").read_text() == f"{header}\n2\tCHART_ADDED\n"
        assert (tmp_path / "metrics.json").is_file()
        (tmp_path / "probe-before-restart.tsv").unlink()
        with pytest.raises(FileNotFoundError, match="probe-before-restart"):
            cli["collect_case"](server, spec, 1, 2, 2)
    else:
        with pytest.raises(FileNotFoundError, match="probe removed"):
            cli["collect_case"](server, spec, 1, 2, 2)


async def test_restart_observer_snapshots_before_killing_the_terminal(
    cert_cli, tmp_path, monkeypatch
):
    import certification

    cli, _ = cert_cli
    monkeypatch.setenv("RERUN_EVIDENCE", str(tmp_path))
    events = []

    async def run(self, *args, **kwargs):
        events.append(args[0])
        if args[0] == "exec":
            return "header\nbefore restart\n"
        assert (tmp_path / "probe-before-restart.tsv").read_text() == "header\nbefore restart\n"
        return ""

    monkeypatch.setattr(certification.Throwaway, "run", run)
    for cls, name in [
        (certification.Throwaway, "history_snapshot"),
        (certification, "health"),
        (certification.Throwaway, "logs"),
        (certification.Throwaway, "observations"),
        (certification.Throwaway, "command"),
    ]:
        monkeypatch.setattr(cls, name, getattr(cls, name))
    observer = runpy.run_path(str(Path(cli["WT"]) / "tools/cert_observer.py"))
    for name in ("subscribe", "unsubscribe"):
        monkeypatch.setattr(observer["HubSession"], name, getattr(observer["HubSession"], name))
    observer["pytest_configure"](None)
    control = object.__new__(certification.Throwaway)
    control.container = "owned-test"
    control.probe_file = "/probe/rows.tsv"
    await control.run("kill", "--signal", "KILL", control.container)
    assert events == ["exec", "kill"]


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
        submit=AsyncMock(
            return_value=SimpleNamespace(result=(SimpleNamespace(result={"request_id": 1}),))
        ),
        received=SimpleNamespace(
            first=AsyncMock(side_effect=verdict), when=lambda matches: time.monotonic()
        ),
    )
    await test_ea_scheduling.test_a_publishers_fifty_reads_do_not_defer_the_venue_verdict(
        (session, None), session, None, False, 0
    )
    assert session.submit.await_count == 10
    assert subscribed == set()
