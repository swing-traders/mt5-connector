# Live certification probes

The supported certification entry point is `python -m functional`. It builds the image once and runs eleven categories in order, each with its own preparation and cleanup stages. `python -m functional categories` lists the categories derived from the tests. `--category execution` selects one category; `just functional-category execution "$private_settings"` is the equivalent recipe. The pytest assertion output includes the checked terminal log lines.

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

The result job fails after posting a failed status. Setup and category work use the `certify` job's `timeout-minutes` from `.github/workflows/functional.yml`, less separate allowances for pytest teardown and post-pytest cleanup. The workflow records its first step's timestamp, so runner setup already consumes that allowance. Local categories start their allowance when the recipe starts. History primes and preparation subprocesses share the remaining work deadline and watch chart-service health.

Expiry sends pytest SIGINT and gives it 45 seconds to flatten, save logs and remove its containers: `functional.certify.SETTLE_SECONDS` (30 seconds) plus the EA's `BUSY_MARGIN_S` (15 seconds), read from `ticks.mq5`. No SIGTERM interrupts that allowance; a process still running after the whole allowance receives SIGKILL.

Post-pytest cleanup has a separate 39-second reserve: the longest measured post-pytest tail in run `48690624023`, 23.0497166 seconds, plus that 15-second margin, rounded up. Its source is `chart-lifecycle`, job `149742356993`, on December 11, 2026: job-log line 4816, the pytest summary `1 failed, 7 passed, 208 deselected in 1203.61s`, at `04:56:35.8893736Z`, through line 4926, the final Node.js deprecation warning after runner cleanup, at `04:56:58.9390902Z`. All other categories with a completed pytest summary had shorter tails; `hub-reads` was cancelled, and history preparation failures had no pytest summary. The current 60-minute job therefore allows 3,516 seconds of work from job start, leaving both cleanup allowances intact.

Container logs are saved before removal. Under `scripts/mt5-functional-<run>/`, their locations are:

- Recipe main/capped terminals and native preparation containers: `containers/<container-name>.log`.
- Shared spawner terminal: `<category>/live/pytest/spawner-terminal0/terminal-hub.log`, with `probe.tsv` beside it.
- Fresh-hub execution case: `execution/live/pytest/<the fresh-hub test's tmp_path>/<mt5-startup-name>.log`.
- Gap preparation's initial hub snapshot: `history-gap/gap/initial-hub.log`.
- Containers still present at workflow cancellation: `scripts/mt5-functional-timeout-<workflow-run-id>/containers/<container-name>.log`, beside the normal run directory.

The workflow runs `python -m functional logs <directory> --env-file <private-settings>` on every exit, then redacts all evidence before upload. A log-save failure leaves the container available for inspection. The separate execution-burst command saves its terminal log at `scripts/mt5-burst-<run>/container.log`.

The gap category records its verified native custom-symbol import as its local history source before starting the hub, then re-imports the same frozen data for acceptance. It does not ask the broker to reconstruct custom history. The gap fixture and its tick equality and refusal checks stay fixed.

Spawner cases share one owned demo terminal and its native chart probe. They open publisher charts on fully tradable symbols from the broker's listing. The concurrency history cases read only the fixed short-archive stock CFDs declared in `tests/live/certification.py`; chart load downloads no other symbol's archive. The restart case keeps the container and terminal data, and the paused case stops the terminal process until its read ends and its EA disconnects.

The execution burst sends 150 minimum-volume market entries from five nodes on ten symbols over three rounds. It requires every entry placed and answered without refusal, and a flat account after each round. The separate `python -m functional.execution_burst --nodes 5 --symbols 10 --rounds 3 --env-file "$private_settings"` driver uses the same outcome judge. Neither case collects per-order timings or makes a latency verdict.

Both paths select the first ten eligible pairs by name. A pair is margined in its base currency and priced in a different profit currency; metals and energies quoted the same way also qualify. The symbol definition must allow full trading, have a positive minimum volume and support FOK or IOC filling. Its quote must be positive on both sides and less than 60 seconds old. Other instruments receive no quote lookup, so discovery opens no publisher chart for them.

The live queued-read cases assert outcomes:

- The account-queue case completes twenty account reads across ten sessions, sees a first answer part on every session, keeps issuing publisher quote reads while the account work runs, and checks for no overdue pong.
- The venue-verdict case queues zero or fifty quote reads on the traded symbol, checks one synchronous order-result row and its REQUEST verdict for positive MT5 retcodes, and completes every queued quote read. Its cold-sibling variants also subscribe to a second symbol and complete that symbol's quote read. They assert no completion order between these operations.
- The cold-count execution case observes a publisher busy with a cold count and requires one synchronous order-result row with a positive MT5 retcode. Its publisher quote probe is cancelled during cleanup.
- The added-timeframe case concurrently subscribes one node to M15 bars and submits another node's market entry, requires the entry placed and DONE, checks its verdict reached that node, and flattens the account.

The held-publisher ordering is proven by `tests/server/test_hub_orders.py`: `test_an_order_passes_its_symbols_publisher_blocked_in_a_cold_count` and `test_a_nodes_order_is_not_delayed_by_another_node_adding_a_timeframe_on_its_symbol`. Repeated REQUEST verdicts are reported without failing the burst. Execution isolation remains a design and review requirement.

Broker disruption disconnects a separate egress network. The harness's published hub port stays on a control network without a default route, so health reads and refused commands remain observable during the outage. Execution cases use the execution EA opened at terminal startup; held-position setup checks synchronous submission before waiting for a venue verdict.

The polling case creates a custom symbol without importing ticks or bars and checks that its native store first dates are zero. That holds the history EA in its store poll until the test observes the pacing busy, bounded by its 16-second EA allowance plus the hub's request margin, then cancels the read. The ordinary cold-symbol first-tick comparison remains separate.

Account pacing asks for every deal from epoch zero through after the live edge. Run `48690624023`, job `149723575095`, returned the whole 1,751-record history in a single final part under the protocol's 1,000,000-byte part allowance; no request can lower that allowance or ask for older history than epoch zero. Its held-credit clause is therefore proven offline by `tests/server/test_hub_requests.py::test_with_a_deals_answer_paused_on_the_account_ea_another_account_read_is_served`. The live case keeps its account, fill-deal and order checks and reports its observed record count and part allowance. The strict multipart helper still refuses a one-part answer.

`cert_chart_map.mq5` identifies the spawner chart for `chart_probe.mq5`; `probe_gui.py` attaches these scripts to that chart. These probes are used by ordinary pytest cases.
