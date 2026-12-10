# Live certification probes

The supported certification entry point is `python -m functional`. It builds the image once and runs thirteen categories in order, each with its own preparation and cleanup stages. `python -m functional categories` lists the categories derived from the tests. `--category execution` selects one category; `just functional-category execution "$private_settings"` is the equivalent recipe. The pytest assertion output includes the checked terminal log lines.

Select tests using pytest arguments after `--`:

```sh
python -m functional --env-file "$private_settings" -- -k execution
python -m functional --env-file "$private_settings" --category execution -- -k execution
python -m functional --env-file "$private_settings" -- \
  tests/live/test_account_pacing.py::test_pacing_history_answers_b_while_a_withholds_its_receipt
```

The `-- -k execution` example runs every category's stages and narrows each category's pytest stages to matching tests, including logging and the historical suites. Adding `--category execution` runs that category's stages alone. Test ids narrow the stage containing their file. Every selected category runs its preparation, flatten and cleanup stages even when none of its tests matches. If no test matches across the run, the command exits nonzero, names the narrowing and never reports certification passed. The functional pytest gate treats a skipped test as a failure.

Each category flattens orders and positions carrying the connector's certification magic numbers before its cases and during final cleanup, reports its actions, and confirms the account is flat. Foreign holdings remain untouched and make the category refuse to run. An empty spawner category still boots its shared terminal for this stage.

The `functional` workflow runs one job per category, serialized on the demo login. Dispatch accepts a comma-separated `categories` input, empty for all categories. The `result` job posts the single `functional` status and opens tag publishing only when the full set passes; a subset cannot open that gate. "Re-run failed jobs" retains passed categories and repeats failed categories and their dependent jobs. Each category uploads redacted evidence retained for seven days.

Spawner cases share one owned demo terminal and its native chart probe. They open publisher charts on fully tradable symbols from the broker's listing. The concurrency history cases read only the fixed short-archive stock CFDs declared in `tests/live/certification.py`; chart load downloads no other symbol's archive. The restart case keeps the container and terminal data, and the paused case stops the terminal process until its read ends and its EA disconnects.

`cert_chart_map.mq5` identifies the spawner chart for `chart_probe.mq5`; `probe_gui.py` attaches these scripts to that chart. `cert_observer.py` records additional evidence when explicitly loaded as a pytest plugin. These probes are used by ordinary pytest cases.
