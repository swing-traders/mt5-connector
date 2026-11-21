# Live certification runner

Run one case from the declared development environment, with Podman, Bun 1.4 or later, and a local image built from a clean checkout. The external YAML account registry maps entry names to `key`, `secret`, and `server`; demo entries also supply `environment: demo`. No environment file is loaded.

`--case` selects one scenario and its prerequisites. Each invocation owns one fresh container, Bases volume, and network. Account mode is checked before the test: ordinary cases require investor mode; order and held-position cases require a demo registry entry and a trading login. Demo cases wait until the configured repository's five latest `functional` runs are completed and no run is in progress. Certification positions and orders are closed and confirmed empty before removal.

`--evidence` must name a new directory. Its case directory contains inputs, pytest log and XML, bounded container log, probe rows, metrics, verdict, and cleanup proof. A skipped case is not a pass. `--keep` retains the container, volume and network for inspection; demo holdings are still cleared.

Owned containers use Podman's file log driver. Pending-close observers follow that file directly so journal delivery cannot hide the interval; collected evidence still uses the runtime's log command.

Run inside a nice-10 user service and retain its exit status:

```sh
systemd-run --user --unit=mt5-cert-fresh --nice=10 --wait --collect --pipe \
  python tools/cert_run.py --case fresh --expected-head "$(git rev-parse HEAD)" \
  --image "$image" --registry "$registry" --account "$entry" \
  --symbol "$symbol" --evidence "$new_evidence_directory"
```

Add `--functional-repo OWNER/REPOSITORY` for demo cases. Resync needs `--resync-symbol`. The first-tick criterion case needs `--first-tick-symbol` and `--first-tick-from-msc`, the native broker millisecond to inspect. It records the native first tick, M1 frame date, store date and error, and requires the history measurement to accept a frame reaching the first tick's minute. An asset shown to have ticks before its M1 frame may be excluded explicitly with `--exclude-symbol` on subsequent cases.

Case choices are available through `python tools/cert_run.py --help`. Run cases separately to keep cold history and chart ownership independent. The completed run is the union of their evidence directories.
