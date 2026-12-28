# AGENTS.md

Instructions for AI coding assistants working in this repo. Read this first; it captures the load-bearing context that isn't obvious from the code alone.

If something here conflicts with the code, the code wins — flag the drift and update this file in the same PR.

This file holds GUIDELINES and rules of engagement. How a subsystem works belongs in legible code and succinct comments stating its deliberate decisions (see §7) — never here, and never as history.

---

## What this repo is

An owned hard fork of [aulekator/mt5-connector](https://github.com/aulekator/mt5-connector): a [NautilusTrader](https://nautilustrader.io/) (NT) adapter for MetaTrader 5. It does not track upstream.

It ships two distributions and the image that runs the server, never a deployment. The distributions share one `mt5connector` namespace package (no `__init__.py` at `mt5connector/`), each its own hatchling project:

- **`mt5-connector-client`** (`packages/client/`) — `mt5connector.client`: NT data and execution clients, the instrument provider, the factories and the history client.
- **Wire vocabulary** (`packages/client/mt5connector/wire/`: `mirror.py`, `broker_clock.py`, `history_wire.py`, `push_wire.py`, `binary.py`, `calls.py`) — the inventory of the pinned `MetaTrader5` package, commands excepted, the broker-clock conversion, the history protocol's names, and the hub protocol's names, binary frames and call registry. It lives once, in the client's tree, and ships in both wheels.
- **`mt5-connector-server`** (`packages/server/`) — `mt5connector.server`: the hub (`mt5-connector-hub`), the EA and its startup script with their vendored MQL5 libraries as package data (`mql5/`), and its README — the hub protocol and the contract the image that runs it builds to.

**This repository is public.** Nothing in it names a private repository, a deployment, an account, a login number, a server name that identifies an account, or a credential — not in code, tests, docs, commit messages, PR text or review files. A commit here stands on its own: it is written for a reader who has never seen the consumer that pins this fork. Credentials reach the image as environment variables, never baked into it or committed in an `.env`, and a settings error never echoes a credential.

Delivery:

- PRs merge to `main`; CI runs `just lint` and `just test`, and builds the image and runs the image tier against it, on every PR and push to `main`.
- `VERSION` is the one version both projects read. A release is a `vX.Y.Z+st` tag; its functional categories, each a GitHub job, gate publishing from that same commit. Jobs serialize on the one demo login; only the full category set can post the one `functional` success status. CI builds both `py3-none-any` wheels, each with a sha256 sidecar, and the image, pushes the image once the image tier passes on it, then publishes the wheels as one GitHub release and rebuilds the PEP 503 index on this repository's GitHub Pages, a page per project.
- The connector `Dockerfile` pins the published terminal image by tag and digest in its `terminal` stage. The separate terminal image is built by its manual Action and tagged by terminal build; an already tagged build is never pushed again. A terminal upgrade changes that one image reference.
- Consumers pin a release exactly, suffix included, from that index: `+st` is a constant local segment marking the fork's own index, never a build counter, and PyPI accepts no local version, so no release elsewhere can satisfy the pin.

---

## Working agreements

### 1. Lint is part of the cycle, not optional

After **any** code change, before claiming done:

```bash
just lint        # ruff check + black --check
just test        # pytest
```

Tests passing ≠ lint passing. Common offenders this repo flags:

- `B905` — `zip()` without `strict=`. Pick `strict=True` if lists must be equal length; `strict=False` for intentional truncation like `zip(xs, xs[1:])`.
- `F841` — unused locals. Delete or use them.
- `B017` — `pytest.raises(Exception)`. Replace with the specific exception type.

`just lint-fix` auto-fixes most of the above; review the diff after.

### 2. Verify before you propose

When you say "the current X does Y", run a tool call to confirm in the current turn. Recall from earlier in the conversation, after summarisation, or from training data is not verification. Re-read the file; re-grep the symbol; re-run the test. Acting on a stale mental model is the most expensive mistake available here.

### 3. Crash-loud, never silent

New code fails loud:

- Config invariants are checked up-front when the config is built, not at the point of use.
- A CLI validates every flag before the job starts — its value, the flags it is combined with, and whatever it names (a symbol, a path, a server) — never at the point of use.
- Parsers and providers crash on bad input from the terminal or the server, not silently emit a default or a NaN.
- Lifecycle methods crash if the state transition is wrong — a connect on an already-connected client, a disconnect on one never connected.
- At the client boundary, connection failures fail at once and are never waited out. A command is served now or refused now; no retry or admission wait is added ahead of it.
- API-contract deferrals are honoured where the call's contract says to wait, never treated as failures: history and provider reads, and the event path's fill-completion reads. A command or reconciliation report does not inherit those waits.
- NT-owned startup and reconciliation, session-owned subscription reconciliation, chart setup and keyed venue-verdict or outcome retrieval keep their named lifetimes. None becomes a barrier that holds a consumer's command.
- Any startup failure exits before the hub starts, naming what failed, so the container restarts. Container restart is the only retry layer; startup holds no retry of its own.

Don't add `if x is None: return` to bury a real problem. Find the real cause; either fix it or crash with a useful message.

### 4. After a revert, sweep for downstream consequences

Reverting a change locally leaks stale state into help text, error messages, comments, conditional branches whose premise was tied to the bad assumption. Grep the codebase for the now-incorrect form.

### 5. Legibility over terseness — never trade clarity to save lines

Code is read far more often than written. Don't collapse a branch-dispatch into a callable-assignment to save a few lines — spell the branches out:

```python
# NO — clever, but the reader has to hold the indirection in their head
action = mt5.ORDER_TYPE_BUY if order.side == OrderSide.BUY else mt5.ORDER_TYPE_SELL
self._send(order, action=action)

# YES — the control flow is right there on the page
if order.side == OrderSide.BUY:
    self._send(order, action=mt5.ORDER_TYPE_BUY)
else:
    self._send(order, action=mt5.ORDER_TYPE_SELL)
```

The same applies to dict-dispatch over a one-shot branch, nested ternaries, and comprehensions doing real work with side effects. A couple of repeated lines that read top-to-bottom beat a compressed form that has to be decoded. Optimize for the next person debugging at 3am, not the line count.

**Settle what always happens first, then branch once.** An act every path performs — releasing a lock, recording a deal as seen — happens once at the top, unconditionally, never repeated inside each branch where one forgotten call is a silent bug. Then the cases are classified and handled in ONE `if`/`elif`/`else`, never a chain of guards each re-testing a fact the previous one already established. A function reads: what always holds, what is always done, then the cases.

```python
# NO — the bookkeeping is a per-branch chore, and the deal is classified twice
if deal.type == mt5.DEAL_TYPE_BUY:
    side = OrderSide.BUY
elif deal.type == mt5.DEAL_TYPE_SELL:
    side = OrderSide.SELL
if side is None:
    self._seen.add(deal.ticket)
    return
self._seen.add(deal.ticket)
self._emit_fill(deal, side)

# YES — done once, then each case classified and handled in one place
self._seen.add(deal.ticket)
if deal.type == mt5.DEAL_TYPE_BUY:
    self._emit_fill(deal, OrderSide.BUY)
elif deal.type == mt5.DEAL_TYPE_SELL:
    self._emit_fill(deal, OrderSide.SELL)
```

**A value computed for one act guards that act.** When something is computed only so that the block after it can use it, that block is written under a condition on the value, never behind an early `return` standing between the two. Guard and consumer then read as one unit, and moving either cannot silently break the other. An early `return` is for a function's own preconditions at its top — not connected, nothing to do — where nothing computed is consumed after it. Nesting is the ordinary shape here: one or two levels read fine, and only a third is the signal to lift a block into its own function, never to flatten it with a return.

```python
# NO — the return hides that `order` exists for the fill below it; reorder the two and it breaks
order = self._cache.order(client_order_id)
if order is None:
    return
self._emit_fill(order, deal)

# YES — the value guards the act it was computed for
order = self._cache.order(client_order_id)
if order is not None:
    self._emit_fill(order, deal)
```

**A wrapper that only returns another attribute is indirection with no value.** Read the field directly. A property or method earns its place only by doing something the field does not — a fallback, a derivation over several fields, a conversion at a boundary. The same goes for a local that only aliases an attribute — `config = self.config` — however many reads follow it: write `self.config.field` at each site. A local holds a computed value or a lookup's result, never a second name for something already in reach.

```python
# NO — two names for one fact; the reader opens the wrapper to learn it adds nothing
@property
def _magic(self) -> int:
    return self.config.magic_number

# YES — the fact, read where it lives
self.config.magic_number
```

### 6. Enums over literals

Any value drawn from a closed set — a reason name, a status, a mode, a selector, a kind — is an enum member, never a string or number literal: declare the `StrEnum` once at the concept's definition site and use its members in every signature, comparison, config field, and log line. A literal is converted to the member at the input boundary (CLI, YAML, environment, the terminal's or server's reply) and never travels further as a raw value; config validation refuses a non-member even under programmatic construction. Literals compared across modules (`return "foo"` here, `x == "foo"` there) are a review finding and a refactor of every site when touched.

When NT exposes an enum for a value, import and use that enum directly — `AccountType.MARGIN`, `OmsType.HEDGING` from `nautilus_trader.model.enums` — never `"MARGIN"` / `"HEDGING"` or an in-repo mirror.

### 7. Comments, docstrings, and error messages — only what the code can't say for itself

This is a hard standard. **A comment earns its place only by saying something the code does NOT already say.** If a reader can see it from the code, omit the comment — `subscribe_quote_ticks(...)  # subscribed unconditionally` is pure noise. Comment the genuinely non-obvious: an NT or MT5 quirk, an ordering constraint, a why-this-not-that. Five failure modes:

- **Restating the mechanism** the code already shows. Say the WHY, never the WHAT.
- **Documenting the callers, not the function** — "ends every poll", "runs before the submit" describe when OTHER code calls this one: that is the call graph, written where it rots the moment a caller changes and teaches nothing at the definition. A docstring states what the function does WHEN called and its own contract; when, whence, and how often it is called belongs to the CALLERS' documentation, at the call sites that decide it.
- **Writing the argument, not the ruling** — a deliberate decision reads as its one-sentence conclusion, never the reasoning that won it. "Deals already in the history at connect are marked seen, never emitted: NT has no order to apply them to" is a ruling; three paragraphs deriving why every alternative is worse is a design review living in a docstring. Truth is not the defense — an essay of accurate, current-state sentences still fails, on size.
- **Over-specifying** — false precision is worse than silence and rots into a lie. Don't write "polls every 100 ms" when the interval is config-driven; the comment is wrong the moment someone sets another value. Say "the config's poll interval".
- **Describing the change, not the present state** — a comment states what the code IS FOR now, never how it got here or how it differs from before: not "now on the config (not a CLI flag)", "no longer polled", "moved from X". The reader sees current code; the diff is in git.

Be terse and human — a glance, not an essay. A block of 5 comment lines over 1 line of code is wrong, **and docstrings and error messages are bound by the same standard**: a function docstring is a FEW lines — the what, plus at most a couple of one-sentence whys — and multiple paragraphs on one function is wrong before its content is even read. **The production codebase IS the validated artifact** — if code is here it's assumed correct; no prose it carries re-argues, re-justifies, or cites the evidence for that, least of all a message shown to someone already stuck.

**Never put the following in a comment — and don't relocate it into this file either; it belongs in project memory or nowhere** (durable *design principles* DO belong here — see below):

- **Plan phases / iteration history** — "Phase 2", "now that we removed X", "first we tried…". The reader sees the current code, not the path to it.
- **Pointers to anything not checked in** — the working spec, plan docs, `scripts/` (throwaway), project-memory files, task IDs. These are ephemeral working state and dangle the moment the repo is read on its own. If a point from them is needed to understand the code, state it INLINE; otherwise omit the pointer. This subsumes studies/results: no "the study showed", no "§3b" / "see the spec". And never reference THIS file from code — AGENTS.md says how to write code; comments are self-contained and carry their why inline. (References to `tests/`, other modules, and the READMEs are fine.)
- **Validation evidence / metrics** — "tested against 5 brokers", "n=880", "zero rejects in a week of demo". It's assumed validated by being here; the numbers live in a writeup or project memory, never the code. (These are forbidden as *validation claims* — the same words as ordinary domain terms are fine: a "robust parser", a "validation error".)
- **Self-justification** — "the cleanest way", "broker-AGNOSTIC", "zero overhead". Give the mechanism, not the argument you won with yourself.
- **Notes to yourself** — an agent's working memory goes in project memory, not a `#`. A `TODO`/`FIXME` must name a concrete code condition or tracked issue, not a scratch note.

**Scope each prose surface to its level:**

- **Class docstring** = the **purpose** of the class (what it is / what it's for), one or two lines. NOT a tour of its methods or fields.
- **Method / function docstring** = **what it does** (and a non-obvious why or two, ONE sentence each), nothing more — and never a restatement of the module's state contract, which has exactly one home (below).
- **Module docstring** = what the module provides, in a line or two — not its origin story. A module that keeps state additionally documents its state contract there.
- **Error / exception message** = what is wrong, and nothing else. Not the rationale for the check, not how the system is wired, not how to use the product. Guidance is the CALLER's job — catch the error and print the explanation there, where the context to give it lives. A message never explains itself.
- **argparse `help=`** — one terse line, SAME SHAPE everywhere: state what setting the flag *changes* (the behaviour difference it causes — explain only the non-obvious, never how the framework works), then end with the default as `Default: X.`. No implementation detail, no provenance, no essay. (Required flags have no default to state.) Don't restate what `choices=`, the type, or the flag name already conveys.

```python
# NO — notebook: history, evidence, self-justification
"""Deal seeding — the ROBUST fix for replayed fills (zero spurious fills over a week of demo).
Phase 2 dropped the per-deal guard; see scripts/replay_audit.py."""

# YES — what the next reader needs
"""Marks the deals already in the terminal's history as seen, so a restart emits none as a fill."""

# NO — explains the design, then the product, to someone already stuck
raise ValueError(
    "no server URL is configured, and the remote backend requires one — the adapter talks to the "
    "containerised terminal over HTTP and WebSocket, so without a URL it has nothing to connect "
    "to. Start the server under packages/server/ and set the URL in your .env."
)

# YES — the fact, and nothing else
raise ValueError("remote backend: no server URL is configured")
```

A durable **design principle** (a real why-it's-built-this-way) belongs in the code it governs, a README, or — if it is a repo-wide rule of engagement — this file. Delete pure history outright; park agent reasoning in project memory.

### 8. Dependencies go through `environment.yml` + mamba, never ad-hoc pip

The env (`mt5-connector`) is declared by `environment.yml` — the client's runtime deps in its `pip:` subsection (conda-forge for `python`/`pip` only) and `packages/client` installed editable — and `environment.dev.yml`, which layers the dev tooling and `packages/server` editable. A distribution's dependencies are declared in its `pyproject.toml`; the client's are also pinned in `environment.yml`. The client pins `nautilus_trader` to one exact fork build (`==1.231.0+st.N`), the build its consumer pins: releasing a new fork build updates both pins in one release, and a client that lags its consumer's pin is a release defect. To add or bump a dependency:

```bash
# 1. edit the distribution's pyproject.toml, and for the client the pin in environment.yml (pip: subsection)
# 2. sync the declared env via mamba — this drives the pip subsection too
mamba env update -n mt5-connector -f environment.yml
mamba env update -n mt5-connector -f environment.dev.yml
```

Never `pip install <pkg>` straight into the env: it leaves the package **undeclared**, so the env can't be reproduced from the file and the next `env create` silently lacks it. Dev-only tooling goes in `environment.dev.yml` the same way. If you find a package installed but missing from the yml, that's drift — declare it and re-sync.

### 9. Ad-hoc tooling belongs in `scripts/`

One-off migrations, audits, studies, and repair utilities belong under the gitignored `scripts/` directory at the repository root, never in a package or a supported CLI. Production code, tests, and READMEs must not import or depend on them. Promote a script into the main codebase only when it becomes a recurring, supported workflow with a maintained contract.

### 10. Tests never shape production code

Production packages carry NO code whose only consumers are tests. A helper, field, constant, parameter, or seam that nothing in production reaches moves into the consuming test file (a shared test utility when several need it) or dies. White-box testing of production code is fine: anything with a real production caller stays, however many tests also exercise it.

The same rule upstream: production code is shaped by PRODUCTION needs alone — never add a hook, widen a signature, split a function, or expose state so a test can observe it. Tests work with the shape production wants, observing behavior through their own records and doubles.

**A test proves a behaviour the code has; it never proves an absence.** That a deleted name is gone, that a string appears nowhere in the tree — the review of the change establishes that, once. A test that reads source files to assert one is a lint wearing a test's clothes: it observes no behaviour, its population is the filesystem, and it breaks for reasons that have nothing to do with the code. Pin what the code does instead.

### 11. Prose line breaks

**Code (comments, docstrings):** fill to the configured width (100) before wrapping, and reflow the whole block after editing so adjacent lines stay balanced. Raw code is read un-rendered in a 100-column file, so keeping every line within the width matters; never break mid-sentence when more words fit.

**Markdown:** don't hard-wrap to a column. The renderer reflows each paragraph, so source line breaks are invisible in the output and a fixed width only forces mid-sentence breaks with no upside. Write one line per paragraph and let the renderer wrap; add an intra-paragraph break only where it is strictly needed (not as a blanket rule), and never mid-sentence. Lists, tables, and code blocks keep their own line structure.

### 12. Break dense prose into segments

When a paragraph packs several parallel facts or rules — "X does Y, A does B, C does D, but E does F when Z" — it reads as a wall. Break it up: a bullet per rule, a short table where there's a repeating shape (field → meaning), or a few short sentences. Keep flowing prose only for a single coherent thread — a narrative or an argument — where segmenting would hurt it. The test: if a sentence is really a list wearing prose, make it a list.

### 13. A getter never mutates

Reading never changes state. A function a caller reaches for to LEARN something — a property, a `get_`/`read_`/`resolve_` function, anything whose return value is the point — must not write files, generate secrets, mutate globals, or create what it failed to find. A side-effecting getter hides the write at its call site: the reader sees a question, the program performs an act.

```python
# NO — a "read" that silently selects the symbol in the terminal's Market Watch
info = get_symbol_info(symbol)

# YES — the caller sees the gap and closes it deliberately
if not is_symbol_selected(symbol):
    select_symbol(symbol)
info = get_symbol_info(symbol)
```

Split such a function into the read and the act, and let the caller sequence them. A constructor, an `ensure_*`, or a `create_*` may of course write — its name says so before it is called.

### 14. Numeric types by kind — `float` only at the MT5 boundary

Every number is typed by what it is, from where it is produced to where it is sent:

| Kind | Type |
|---|---|
| a price, a quantity, a money amount, a fee — anything the venue sees or the account books | NT `Price`, `Quantity`, `Money` |
| a ratio, a percent, leverage, derived money; config fields carrying one | `Decimal` (a `Decimal` NT hands over is passed on unconverted) |
| a raw value as the MT5 terminal or server returns it, before it is parsed, and reporting statistics | `float` |

A value crosses from `float` into accounting exactly once, explicitly, at the call site that decides the level — `instrument.make_price(...)` / `instrument.make_qty(...)` — never by a layer converting internally, and never back. In accounting code, `float(...)` of a `Price`, `Quantity`, `Money`, or `Decimal`, and a signature that accepts `float` for one, are review findings; code that predates this rule is brought to it when touched.

### 15. Maintaining THIS file

This file is rules of engagement: guidelines, hard requirements, and non-obvious framework facts. It is NOT a decision log, NOT a subsystem manual (the code, its §7 comments, and the in-repo READMEs hold that), and NOT a changelog (git holds that). Decision HISTORY lives nowhere in this repo — rationale survives only as current-state §7 comments and README principles, and everything referenced from here must be readable from the repo alone. Rules for editing it:

- **Writing here is a whole-file operation, never an append.** Read the whole file first and place the rule: fold it into the rule it refines, replace what it supersedes, delete what it contradicts. Add a new entry only for a genuinely new rule.
- **Every addition pays for itself.** Check what it makes redundant — rules absorbed elsewhere, behavior the code now enforces mechanically — and remove that in the same edit. A rule earns its place by changing what an agent does, not by recording that something happened.
- **Describe the present, never the transition.** "No longer", "now", "superseded by" are drift — this file is always current state, exactly like a §7 comment.
- **How a subsystem works goes to the code it governs** — legible code, §7 comments for the deliberate decisions, and a README for usage plus high-level principles. How to USE or RUN a subsystem, tool, or test — its commands, env vars, flags, invocations — is usage and lives in its README or module docstring, never here; the repo-wide workflow commands this file itself mandates (the lint/test gate, the env sync) are rules of engagement, not usage. If a subsystem needs presence here, it gets one pointer plus its rules of engagement.
- **Size is a hard budget: the whole file must fit ONE bare Read (~70KB).** An addition that would cross it is not done until the file shrinks elsewhere first.

---

## Architecture (layered, top-down)

```
NT TradingNode ──> mt5connector.client (data + exec clients, provider, factories, history client)
                      │
                      └── hub (the hub session: streams and calls, on NT's WebSocketClient)
                                 │
                                 ▼
                     mt5connector.server.ws_server (the hub, a Linux Python)
                                 ▲
                                 │
                     the EAs inside the terminal ──> the broker
```

The adapter reaches the terminal through the hub alone, every call on a hub session of the connection or client it belongs to — the connection's (`MT5Connection.session`) or a client's own; no module holds a session or a last error. A config is refused when built without the hub's URL. Neither distribution imports anything of the other; `tests/test_distributions.py` pins both import chains.

The server image (`Dockerfile`, its files in `image/`) is a release artifact like the wheels, built from the tagged checkout alone: the Linux Python from `image/environment.yml`, Python and pip alone, and the hub and the EA from `packages/server`'s wheel; nothing of the client or NautilusTrader enters it. The image's Windows Python runs the dialogs' driver, `image/terminal_gui.py`, on its standard library alone; nothing is installed into it. Every apt package the `Dockerfile` pins takes its version from an `ARG VERSION_<PACKAGE>` used at every pin, never a literal, and every file it downloads is versioned by its row in `image/artifacts.txt` alone — the URL carries the version, the SHA-256 pins the bytes.

---

## The server — rules of engagement

The design documents itself in-repo: `packages/server/mt5connector/server/` module docstrings carry the contracts, and its `README.md` the hub protocol, the history rules, the EA and what the image provides. What an agent must not get wrong when touching anything nearby:

- **The wire vocabulary lives once.** `packages/server/mt5connector/server/wire` is a symlink to `packages/client/mt5connector/wire`, and the server's wheel build follows it into real copies; the server imports `mt5connector.server.wire` and nothing of `mt5connector.wire` or `mt5connector.client`, and a wire module imports its siblings relatively. A server module that needs more of the client is a design question, never a second copy.
- **The inventory is the single source.** `mirror.py` declares every mirrored function, its parameters, its structs with their members' MQL5 types, epoch fields and units, the dtypes and the constants; the hub's call registry and the EA's generated half are generated from it, but for the order intents, which are the connector's own rows in `calls.py`. Adding or changing a function is one inventory row — never a hand-written struct writer.
- **UTC on the wire, broker time only inside the terminal.** The hub converts every epoch the EAs publish and answer to true UTC, and every epoch a request asks to the broker's clock, through `BrokerClock` at the era of the timestamp itself, and stamps every bar's close; a consumer never does clock math.
  - A repeated wall-clock hour reads as its first occurrence, and a skipped one at the offset before the change, since the broker's clock moves minutes after the zone's; each warns once per hour. A server-time sample, a live reading of the terminal's clock, reads a repeated hour as the occurrence nearer the hub's clock.
  - Of two bars of a series that convert to one true-UTC period, the hub pushes and answers the first and drops the other, with a warning once per hour; nothing is merged.
  - A history read covers the broker stamps that may represent its UTC window. Returned records are selected by their converted timestamps against the original exact bounds. A zero epoch stays zero.
- **No authentication.** The hub trusts its network. The image declares no host port, loopback included, and declaring one is a design change; a runtime may publish the hub's port on its own host.
- **The image contract lives in the server's README.** A change to a setting, an entry point, the EA's inputs, what the terminal needs or how the image builds and boots updates its "What the image provides" section in the same change.

---

## The history rules — rules of engagement

History uses the account's one running terminal and never restarts it or deletes MT5 files. The server README owns the full contract.

- **A completed window is the unit of success.** Every eligible chunk must return a nonnegative count with error 0 before any part is published. Native loading defers as `syncing`; it never proves an empty window. A successful empty answer carries its served boundary.
- **Only closed history is served.** One `TimeCurrent()` sample bounds the request. Request and completion bounds are exact inclusive nanoseconds; a tick is dated by its own timestamp and a bar by its close. The reported boundary is the caller's end or the closed-history cap, whichever is earlier.
- **M1 bars admit real minutes.** Every bid is inside low/high, first and last equal open/close, and BID-flag count equals tick volume. Otherwise the entire minute uses the existing generator. Barless minutes have no ticks. Admission reads whole minutes before selection and slicing.
- **Generated-minute flags belong to answers.** Preserve them through parts, UTC conversion and slicing, retaining only minutes whose generated ticks the answer returns. Nothing new is stored in a catalog.
- **Discovery is explicit.** Window reads do not measure whole symbols. Discovery starts each timeframe at `SERIES_SERVER_FIRSTDATE`. Only when `TERMINAL_MAXBARS` is smaller than the possible bar count through the sampled present does a loading dated read alternate with position `TERMINAL_MAXBARS - 1`, count 1. Count generously: round partial periods up and add one, using calendar weeks for W1. A positive error-0 positional read proves capacity; the floor then comes from an error-0 dated read starting at the built frame's `SERIES_FIRSTDATE`, including bars retained beyond that position. Neither initial read may starve the other. Loading, unavailable metadata and an empty dated refinement defer as `syncing`. All reads use the existing busy bounds and deferral. No first-date comparison selects a floor. Bar floors are first closes, including sparse first bars; tick floors include generated coverage. Production terminals set their bar limit to the maximum possible; history reads must honor that limit.
- **Preserve the generator and runtime contracts.** Its fitted path, stamps, spread, doji lookback and zero-volume behavior stand. So do broker-clock conversion, repeated hours, row order/grid checks, cap-safe splitting, role separation, chart leases, busy notices, cancellation, credit pacing and real/generated log counts.
- **Live streaming is unfiltered.** Publication starts at subscription; the strategy shell owns warmup sequencing.
- **No calendar.** Weekdays, sessions and holidays never invent rows or decide emptiness.
- **Only named deferrals wait.** The session retries a deferring answer after its delay until the caller cancels; connection failures and command refusals are not deferrals.

---

## The EA and the hub — rules of engagement

The EA (`ticks.mq5`) and its startup script (`ticks_setup.mq5`) are the only code inside the terminal. The server README documents the hub protocol and what the EA does, and `ws_server.py` the hub. The rules:

- **The hub serves many consumers at once, each operation keyed by what it acts on.** Dozens of strategies, warmups and ingest jobs can share one account's hub. An operation keyed by a symbol, a chart, a consumer or a request runs independently of every other key's, and a batch fans out into the same one-key path a single request takes.
  - No hub-wide slot, lock or queue exists unless MT5 imposes it; where MT5 does, the code states that limit and its evidence where it lives. A chart's EA is single-threaded, so the hub queues each chart's requests on that chart alone, never hub-wide.
  - Each keyed operation's tests prove two keys progress independently, one key's slow or failed work delaying no other's, observing behaviour alone.
- **One EA per role and symbol, each on its own chart; nothing is elected.** A chart's template sets its EA's `Role`: the spawner controls charts, the account EA serves account-wide reads, the execution EA every symbol's commands and order events, a publisher its symbol's streams and reads, a history EA its symbol's history. A chart is its role and symbol, never its symbol alone: the spawner's symbol has separate account and publisher charts too.
  - Every EA receives the account's whole transaction stream; the execution EA alone publishes it and keeps each symbol's outcome ring, so no strategy's data work on a publisher delays another's order or fill report. The hub passes each transaction on as it arrives; only the client's duplicate checks absorb a frame MT5 repeats.
  - A role and symbol's first EA serves it, the spawner, account and execution roles alone; a later one is answered `duplicate`.
  - The spawner alone opens and closes charts, on the hub's request; its chart and the account and execution charts never close idle. The terminal starts from a chart profile the image empties before every launch, since it would restore the last one's charts with their EAs: the startup script opens the spawner's chart, and a chart already running the EA is a boot defect it reports, never repairs.
- **A command is one request, one intent, one answer, sent blind but for a bracket's expectation.**
  - The client refuses only a shape the hub API cannot express, and never sends anything under another meaning.
  - Every intent names its target by the exact id — an order ticket, a position identifier, an exit id — never a position ticket. The client refuses a stale exit id. A `bracket` states the stop and target the position is expected to hold, read from NT's cache, and the exit it is for; the execution EA keeps the bracket requests it has sent — each with its exit's id — compares the expectation with the position overlaid by those not yet read back, answers a mismatch unsent with the venue's requote code and no levels, sends everything else blind, and returns the request's record with the venue's verdict. An entry leaves the comparison when the position shows its pair and the list when the server refuses it, or after five seconds; the record leaves with its verdict, or after five seconds; none survives the EA. Nothing else is compared.
  - The EA only translates ticket, quote, filling and a position's two levels from the terminal's memory, states the venue's own retcode when a translation finds nothing, and returns every other verdict as MT5 gave it. No waiting call or busy is on an order path.
  - The client keeps no order state of its own beyond its connection: every level, generation, occupant and ticket it states or derives is read from NT's cache when the command or transaction is handled; a verdict names its order through the EA's record or MT5's echo, and one that names nothing is left to the reports. It keeps only what overrides no truth and no restart needs — the duplicate checks for frames MT5 repeats, and the stops and targets whose request it has sent while NT's cache still shows them initialized, since NT applies a submission from its event queue after the request has gone. Nothing it would lose at a restart is needed to finish a command.
  - A synthetic exit is reported through every channel in every state: its verdict is pushed with its id; a report of it while its request stands at the EA says nothing yet, and once settled speaks from the position — accepted at the level the venue holds, rejected when the slot is empty, canceled when displaced. A level the position holds that no exit of NT's explains is reported as an order NT does not know, under the slot's generation-zero id, for the position layer to deal with.
  - The command goes to the execution EA or is refused `not_served` at once. The EA writes the symbol into every request, which keys its outcome.
- **Binary end to end.** Every frame is `binary.py`'s, in both directions: `MqlTick` and `MqlRates` as `StructToCharArray` packs them, every other struct as its field sequence by its members' MQL5 types in `mirror.py`. No peer sends or parses text; production Python encodes no frame an EA sends, and the tests speak the EA's half (`tests/server/ea_wire.py`).
- **The EA's half of the protocol is generated from the inventory, never hand-written.** `mql5gen.py` writes it at image build and nothing generated is committed; the hand-written EA packs no inventory struct's member itself, so a struct changes in `mirror.py` alone.
- **Every request ends.** The hub answers each request once — its EA's result or an error kind — and never waits on an EA inside one: it is a pending entry with its call's deadline while its EA produces it (`hub_requests.py`), answered `timeout` past that deadline and `ea_gone` when its EA leaves before its last part; a last part already sent still reaches its consumer. A read its consumer cancels, or leaves, ends with no answer to the consumer; its EA is told, and the hub holds the read until the EA's `cancelled` answer or its last part, and sends the node nothing for it. The EA answers each request it receives once too — its result's last part, one error, or `cancelled` for a withdrawn read. The client ignores an answer for an id it issued and no longer holds; one for an id it never issued is a protocol error.
- **An answer travels one part at a time, paced by its consumer.** The EA sends a part only on the hub's credit for the one before, which follows both the part's write to the consumer and the consumer's receipt; while a part awaits them no deadline runs for the request and no busy is sent for it. No size, part count or transfer time refuses or truncates an answer, and no order command or event waits on a credit.
- **Whatever blocks an EA announces itself first, for the whole EA.** A blocked EA answers no ping and reads no request queued behind its call, so before every MT5 call that waits, in every role, it sends a busy for the whole EA carrying that call's own bound (`ticks.mq5`'s `BUSY_*` constants), never a busy ahead of work not yet started. The hub then holds every request pending on that EA or sent to it, and its keepalive, until the bound and the margin pass; the EA's next frame or pong ends the hold and a later busy replaces it, and each request still pending then waits its own call's deadline. A call that does not wait sends none; between calls the ping and pong prove the EA alive.
- **A history EA serves one request at a time, and its reads wait; a publisher's never do.** It runs its requests from its timer, oldest first, one at a time; an answer awaiting its credit steps aside, so the next request runs beside it, and the account and execution EAs serve their queues the same way. Row construction between calls is announced like a blocking call and renewed while the rows are built. Every blocking loop stops on the chart closing, the program stopping and the connection lost, and reads the hub after every call.
- **A command's answer means sent, never done.** The venue's verdict is the `REQUEST` transaction carrying its `request_id`; `outcomes` re-asks one a session missed.
- **The gate is in the hub.** The hub verifies the broker clock from any serving EA's samples (`hub_gate.py`) — a sample fresh for its max-age, from a terminal connected without a break for that long, within the tolerance — and answers reads `not_ready` and commands `not_served` until it does; `/health` reads that state and never asks an EA. The hub never exits on its clock: a missed bootstrap window or a contradicting sample is logged as critical and leaves the gate shut.
- **The EA reads its socket and its tick cursor on its timer and on every tick**, so the vendored library answers each of the hub's keepalive pings with a pong carrying the ping's own bytes and acknowledges a close, and a tick whose event the terminal never queued is still published. The fork's changes to the vendored library — that pong, no message or handshake printed as text, and a non-blocking read that returns at once when nothing has arrived — are marked in each file's header. It reconnects on `TimeLocal()`, because the last-quote time stands still while the market is closed.
- **No history-control state is persisted; nothing is replayed.** A consumer's queue is bounded and overflow closes it; execution gaps heal through NT's reconciliation. The data client publishes reconnects and resumes live streams without replaying missed bars.
- **The protocol's closed sets are `push_wire.py`, `binary.py` and `calls.py` members on both sides.** A frame the hub cannot handle is answered with an error frame and closes its connection with a warning; a frame of an unknown kind is logged and skipped.
- **An MQL5 enum whose values the reference does not publish travels by its `EnumToString` name**, a member of a `push_wire.py` enum holding exactly the members the reference lists, so a commission schedule naming any other is refused whole; or, where the protocol carries integers, as the value the image's compiler assigns, pinned in `push_wire.py`; a duplicate `case` label compiled against the terminal's build proves a value.
- The EA and its script ship as source; whoever builds the image compiles them, and the compile holds only under these requirements: `MetaEditor64.exe` by that exact name (the Wine prefix's volume is case-sensitive), one source per invocation (MetaEditor honours only the last `/compile` argument), from a path without spaces (it truncates one that has them). The chart template that attaches the EA must be UTF-16LE with a BOM and CRLF.
- The offline suite compiles and executes the EA's history and spawner functions against deterministic terminal and socket doubles. Those tests prove the exercised logic; the image build proves MQL5 compilation (`0 errors, 0 warnings`), and the live hub tier proves terminal integration, including a hub whose `/health` stays 200 on fresh server time relayed by the EA.

---

## MT5 pitfalls (the long list)

Measured on IC Markets and Bybit MT5 terminals, and none of it in the vendor's documentation, except where a bullet names the MQL5 reference. Internalize them.

### The broker clock

- **Every epoch the package returns is broker wall-clock time**, on every surface — ticks, bars, deals, orders, positions — not UTC as the documentation claims. The rule is `America/New_York + 7 h`, so the offset is +10,800 s in summer and +7,200 s in winter and changes on US DST weekends.
- **Query windows are compared in the broker base**: `copy_rates_range`, `copy_ticks_range` and `history_*` bounds pass through unconverted, so the conversion runs in both directions.
- **`TimeTradeServer()` is computed in the terminal** from the host clock and a learned offset; it moves while the market is closed, where `TimeCurrent()` (the last quote) stands still. That is why it is the verification source and why a weekend start reaches healthy.
- **A pending order's `expiration` is a broker-time field too.**
- **A bar on the broker day's grid spanning a US clock change is not its period long in UTC**: W1 169 h in November and 167 h in March on every symbol, and on a symbol that trades weekends D1 25/23 h, H12 13/11 h, H4 5/3 h.
- **The broker's clock changes minutes after New York's.** In March the terminal holds bars stamped in the skipped broker hour (M1 09:00–09:10 on 2026-03-08, real 07:00–07:10 UTC), so on a symbol that trades weekends the H1 bars stamped 09:00 (eleven minutes) and 10:00 (forty-nine) both open at 07:00 UTC; in November it keeps one bar per broker minute, so the second pass of the repeated hour is lost at the source.

### History answers

- **Empty is ambiguous.** `[]` with `last_error` success means any of: the series never existed, the symbol is unselected, the span is at or over the cap, or the region is not yet synced locally. It is never a discriminator on its own.
- **The span cap is the span, not the row count**: `MaxBars − 11` periods is accepted, `MaxBars − 10` answers `[]`, at both 100,000 and 1,000,000. `terminal_info.maxbars` carries the configured value; the unlimited setting reads 100,000,000, whose span reaches past any plausible date, so no read is sized by the span alone.
- **A read by time goes backward, a read by position toward the past from its start**: `CopyRates(symbol, tf, start_time, count)` reads only bars opened at or before `start_time`, and `CopyRates(symbol, tf, start_pos, count)` copies from position `start_pos` toward the past, position 0 the forming bar, both answered oldest first. A bar's position grows by one as each new bar forms, so a walk re-anchors by time with `iBarShift(symbol, tf, open, true)` before each read; it answers −1 with 4401 while the region is not loaded.
- **The store's facts are set at symbol selection, before any read**: `SERIES_SERVER_FIRSTDATE`, the server's first date whatever the timeframe; `SERIES_TERMINAL_FIRSTDATE`, how far the symbol's history store reaches; and each frame's `SERIES_FIRSTDATE`, the open of its oldest loaded bar. A `false`, or a `true` answering 0, is a not-yet state, and `Bars()` is 0 while a frame is not built.
- **Nothing loads until a read asks.** With no read made a symbol's store holds a few days; one blocking `CopyRates` of a window before any history answers −1 with 4401 after about 16 s and starts the store's backfill from the present backward, which goes on by itself until the store reaches the server's first date — minutes, over fifteen for some FX majors.
- **A blocking bar read answers whole or not at all**: −1 with 4401 while its window is not loaded, about 16 s a call, then the complete window with error 0, or 0 rows for a settled window holding none. A timeout is a loading answer, never a successful partial window.
- **A request into an unsynced region triggers an async backfill**; a retry seconds to a minute later returns data. Coarse-before-fine does nothing for the finer series. A tick call in an EA waits up to 45 s and answers what it has under 4403 while the sync goes on, so a first wide tick read through the package can block for ~90 s and come back `None` with `last_error (-1, "Terminal: Call failed")`; the retry returns the rows.
- **A narrow tick window into an unsynced region never syncs it**: a one-day `copy_ticks_range` answers `[]` with success and no retry of the same window loads it. The terminal syncs ticks contiguously from the live edge back to the point a read asks from, so a `CopyTicks` from the first millisecond syncs the whole tick history before it answers; a bar read syncs no ticks.
- **There is no sync signal.** `SeriesInfoInteger(SERIES_SYNCHRONIZED)` stays 1 through a backfill; reading it on an unselected symbol adds the symbol to Market Watch.
- **A capped frame slides until its store completes.** On a terminal whose `MaxBars` caps a frame, `Bars` reads exactly `TERMINAL_MAXBARS` while the store downloads, the oldest loaded bar advancing a period at a time; a range read starting before it is silently clamped, and one wholly before it answers −1 with 4401 at once. Once the store is complete `Bars` grows past the cap and `SERIES_FIRSTDATE` freezes, and a position read starting at or past `TERMINAL_MAXBARS` is refused. History depth is per broker and per series — hourly only from some date on H1, with daily-spaced rows before it — and synced depth survives a terminal restart.
- **Trade ticks do not exist** on this venue class: `copy_ticks_range(flags=COPY_TICKS_TRADE)` returns 0 rows; quote ticks carry real sub-second `time_msc`. The flag values are `INFO=1`, `TRADE=2`, `ALL=-1`.
- **Bars are built from one price per symbol**, declared by `symbol_info.chart_mode` (0 is BID); `MqlRates.spread` is one scalar per bar; no ask-side bar series exists.

### Symbols, currencies and sessions

- **The venue is the judge of what exists.** `symbol_info` says what a symbol is; no in-repo list of symbols, suffixes or currencies decides a request. Suffixed pairs (`EURUSD.a`) can be the tradeable universe while the base names are close-only.
- **`currency_profit` alone names settlement.** `currency_base` is meaningless for a CFD (a `DE40` listed with base USD settles EUR) and `currency_margin` is not always the base. Account currencies can be non-ISO (`UST`).
- **An unselected or closed symbol quotes zeros**: `symbol_info_tick` returns an all-zero struct with `time=0`; a real tick has `time != 0`.
- **`symbol_info` carries 103 fields and no commission**; deals carry `commission` and `fee`. A commission schedule exists only in MQL5 (`SymbolInfoCommissions`), one rule with one tier per symbol, charged on both legs by one broker and on entry alone by another.
- **A week's bar opens broker Sunday 00:00 on every symbol**, though FX and metals have no weekend bars; a symbol that trades weekends has Saturday and Sunday D1 bars. H2 and coarser bars open on broker-midnight multiples.

### Orders, positions and the transaction stream

- **Hedging is per ticket.** A position's identifier is its opening order's ticket, stable across a partial close, with the average price retained; every deal (`OUT`, `OUT_BY`, stop-loss) carries `position_id`. Comments are venue-mutated and refused outright at 30 characters or more, never truncated.
- **One exit bracket per position.** A pending order carrying `position=ticket` is accepted and the binding silently ignored; its fill opens a new, opposite position. A second `TRADE_ACTION_SLTP` overwrites the first; SLTP on a position confirms as a POSITION transaction alone, and the position's `time_update_msc` does not move on it.
- **`MqlTradeRequest.magic` is `ulong`, `ORDER_MAGIC` reads back `long`**; 63 bits are safely positive in both views.
- **The filling mode is per symbol**, a bitmask on `symbol_info().filling_mode`; a wrong mode is retcode 10030.
- **`order_send` can report "no connection" (10031) for a trade the server executed.** The order exists; the reply does not say so.
- **`account_info.trade_allowed == false` under `terminal_info.trade_allowed == true` marks an investor (read-only) session** — a configuration error to fail at startup, not a refusal to discover on the first order.
- **`OnTradeTransaction` is account-scoped and complete through one EA**: two EAs receive byte-identical streams. `DEAL_ADD` alone carries the fill; `order_state` on it is a meaningless default; fill ordering against `ORDER_DELETE`/`HISTORY_ADD` is not guaranteed; `TRADE_TRANSACTION_REQUEST` trails the lifecycle events with the full request and result, and the MQL5 reference fills only its type — its symbol is the request's, which a delete or modify of a pending order may leave empty.

### Charts

- **Chart property reads wait on the target chart's queue without a bound** (MQL5 reference, `ChartGetString`/`ChartGetInteger`). The spawner identifies charts from the EAs' temporary terminal-global markers and reads no chart property. A chart it closed stays out of identification until the terminal no longer lists it.
- **At most `CHARTS_MAX` (100) charts are open at once** (MQL5 reference), the spawner's included; `ChartOpen` past it returns 0. A symbol in use holds two charts, the publisher's and, while its history is read, the history chart; the symbols in use at once stay below half of it.
- **A chart open that fails is reported at once.** The spawner serves one open and one close per pass and answers `chart_opened` or `chart_failed` with the failing call's error. A read needing the failed chart is refused `ea_error` carrying that MQL error, and a command is refused `not_served`; a refusal never starts a consumer's deferral loop.
- **An EA answered `duplicate` closes its own chart; the spawner first outlasts a stale connection**: it says hello again every `ReconnectIntervalSec` and closes its chart only when still refused `HubPingTimeoutSec`, the longest the hub takes to drop a dead connection while its writes to it drain, after its first refusal.
- **A symbol leaves Market Watch only with no chart of it open and no open position** (MQL5 reference, `SymbolSelect`). The spawner's cursor reads the terminal's own charts and selected symbols against its allocations. Hidden conversion symbols stay selected; closes and deselections have independent per-pass budgets.
- **`ChartClose` returns before the chart is gone.** The terminal drops the chart's EA's socket before its `OnDeinit` runs, and the EA can reconnect and say hello in between; a deselect is refused while the close completes, so the sweep takes the symbol out on a later pass, and leaves it while positions or orders hold it.
- **A symbol with open positions or pending orders never has its publisher's chart closed idle**: the spawner answers `close_chart` with `chart_kept` and the hub re-arms its idle period; its history chart closes all the same.
- **`ChartApplyTemplate` only queues the template** (MQL5 reference): the template's EA loads after the call returns, so the spawner remembers the charts it opened to keep an open idempotent.

### The terminal under Wine

- **The WebRequest/socket allowlist lives in memory** and is wiped by any terminal restart; the `setup.ini` `WebRequestUrl` key is MT4-only and MT5 ignores it. The image re-adds `127.0.0.1` after each start, and clicking OK re-initialises attached EAs.
- **The terminal never updates itself**; its update dialog is harmless and nothing prevents it.

---

## Test tiers

- **Every test but the image, functional and live hub tiers runs without a terminal.** Client tests (`tests/client/`) hand a client a double of its connection or of its hub session (`session_double.py`), or serve its sessions a hub double on a loopback port (`hub_double.py`); hub tests (`tests/server/`) serve a real hub on a loopback port and speak to it as EAs (`ea_wire.py`) and consumers (`hub_doubles.py`) do.
- **Each side gets its own wire copy.** In one process `mt5connector.wire` and `mt5connector.server.wire` are distinct modules, so an enum identity check or an exception class from one does not match the other: a test hands the server objects from `mt5connector.server.wire`, and the client objects from `mt5connector.wire`.
- **The image tier** (`tests/image/`) starts a built image on a made-up account and runs only when asked for, its GUI-driver and log-tail tests aside; the server README says how to run it.
- **The live hub tier** (`tests/live/`) needs two running images' hubs on one account, one terminal's `MaxBars` capped; it runs only when asked for, and the server README's playbook says how to start both and run it.
- **Functional certification** (`functional/`, `tests/functional/`) uses an authenticated demo connection; the server README gives its workflow and local command. Native tester and history exports are independent references, never derived from the candidate.
- **An `xfail` is `strict=True` and names the defect it pins.** An xfail that starts passing is a fix to record, never a marker to leave.

---

## Things never to do

- **Don't commit a credential, an `.env`, an account number, or a server name that identifies an account** — and don't log one. A settings error names the variable, never a credential's value.
- **Don't patch NT to fit MT5.** The connector works the way NT expects an adapter to work, NT's Bybit client the reference: a job both clients do — accepting, cancelling, expiring or rejecting an order from a venue update — is done the way Bybit's does it, and the MT5 client departs from it only where MT5 itself differs, as with synthetic bracket exits or frames MT5 repeats, saying why where it does; where the venue's shape differs (per-ticket hedging, venue-minted ids, bid-built bars), the adapter translates, and anything the adapter cannot translate is raised with the consumer, not papered over in NT.
- **Don't hand-write what the inventory generates** — a struct writer.
- **Don't do clock math outside the hub.** The hub answers in true UTC, so a consumer that converts broker time converts it twice.
- **Don't infer completion from row count.** Native success and the served boundary decide whether a window is complete.
- **Don't `pip install` into any of the Pythons.** The env files and the two projects' `pyproject.toml` are the declarations, and the image's Windows Python carries nothing installed.
