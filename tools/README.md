# Live certification probes

The supported certification entry point is `python -m functional`. Its live pytest step includes the spawner, execution, history, restart and consumer-pacing cases under `tests/live/`. The pytest assertion output includes the checked terminal log lines.

Select tests using pytest arguments after `--`:

```sh
python -m functional --env-file "$private_settings" -- -k execution
python -m functional --env-file "$private_settings" -- \
  tests/live/test_account_pacing.py::test_pacing_history_answers_b_while_a_withholds_its_receipt
```

Every run builds the image, prepares its terminals, and certifies terminal logging and the historical reference suites. Pytest arguments narrow only the live pytest step. The functional pytest gate treats a skipped test as a failure.

Spawner cases share one owned demo terminal and its native chart probe. They open publisher charts on fully tradable symbols from the broker's listing. The concurrency history cases read only the fixed short-archive stock CFDs declared in `tests/live/certification.py`; chart load downloads no other symbol's archive. The restart case keeps the container and terminal data, and the paused case stops the terminal process until its read ends and its EA disconnects.

`cert_chart_map.mq5` identifies the spawner chart for `chart_probe.mq5`; `probe_gui.py` attaches these scripts to that chart. `cert_observer.py` records additional evidence when explicitly loaded as a pytest plugin. These probes are used by ordinary pytest cases.
