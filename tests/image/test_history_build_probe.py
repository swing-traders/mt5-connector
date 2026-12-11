"""Compile the live history work-clock probe against the built image's installed EA."""

import shutil
import subprocess
from pathlib import Path

from test_mt5_image import _IMAGE, _needs_image, _runtime


@_needs_image
def test_the_instrumented_history_build_probe_compiles_without_warnings(tmp_path, monkeypatch):
    live = Path(__file__).resolve().parents[1] / "live"
    monkeypatch.syspath_prepend(str(live))
    from test_history_build_busy import instrument

    runtime = _runtime()
    source = subprocess.run(
        [
            runtime,
            "run",
            "--rm",
            "--network",
            "none",
            "--entrypoint",
            "python",
            _IMAGE,
            "-c",
            "from pathlib import Path; import mt5connector.server as s; "
            "print((Path(s.__file__).parent / 'mql5/Expert/ticks.mq5').read_text(), end='')",
        ],
        check=True,
        capture_output=True,
        text=True,
        timeout=120,
    )
    tmp_path.chmod(0o755)
    (tmp_path / "ticks_under_test.mqh").write_text(instrument(source.stdout))
    for name in ("history_build_busy.mq5", "history_build_busy.sh"):
        shutil.copyfile(live / name, tmp_path / name)
    compiled = subprocess.run(
        [
            runtime,
            "run",
            "--rm",
            "--network",
            "none",
            "--entrypoint",
            "tini",
            "-v",
            f"{tmp_path}:/probe:ro,z",
            _IMAGE,
            "--",
            "xvfb-run",
            "-a",
            "bash",
            "/probe/history_build_busy.sh",
        ],
        capture_output=True,
        text=True,
        timeout=300,
    )
    assert compiled.returncode == 0, compiled.stdout + compiled.stderr
    assert "Result: 0 errors, 0 warnings" in compiled.stdout
    print(compiled.stdout, end="")
