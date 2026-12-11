"""Container log capture for the harness stages that own their evidence paths."""

from pathlib import Path


def save_logs(runtime, name, directory):
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    printed = runtime.redact(runtime.logs(name))
    with (directory / f"{name}.log").open("a") as output:
        output.write(printed)
