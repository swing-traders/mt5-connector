"""Run the shared terminal's flatten stage when no certification case is selected."""

import argparse
from pathlib import Path

from conftest import shared_spawner_terminal


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    arguments = parser.parse_args()
    arguments.output.mkdir(parents=True)
    with shared_spawner_terminal(arguments.output):
        print("Shared terminal ready; flattening and removing it.", flush=True)


if __name__ == "__main__":
    main()
