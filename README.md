# mt5-connector

This is the swing-traders organisation's hard fork of [aulekator/mt5-connector](https://github.com/aulekator/mt5-connector). It is maintained independently and does not track upstream.

**Unofficial community MetaTrader 5 adapter for NautilusTrader** — live trading and backtesting on any MT5 broker (Exness, IC Markets, Pepperstone, and more).

> ⚠️ **Disclaimer:** This is an independent community project. It is **not** affiliated with, endorsed by, or supported by [Nautech Systems Pty Ltd](https://nautilustrader.io) or the official [NautilusTrader](https://nautilustrader.io) project.

[![Python 3.13](https://img.shields.io/badge/python-3.13-blue.svg)](https://www.python.org/downloads/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![Platform: Linux](https://img.shields.io/badge/platform-Linux-lightgrey.svg)](#requirements)
[![Unofficial](https://img.shields.io/badge/NautilusTrader-unofficial%20community%20adapter-orange.svg)](https://nautilustrader.io)

---

## What this is

`mt5-connector` is a **data and execution adapter** that connects [NautilusTrader](https://nautilustrader.io) to any MetaTrader 5 broker. Write your strategy once in Python, then run it as a backtest against historical MT5 data or live against your broker account.

```
MT5 server ←→ mt5-connector-client ←→ NautilusTrader
                              ↑
                 pushed ticks, bars and transactions,
                 order routing, account state, reconciliation
```

**What you get:**

- Live quote ticks, a mark price at the mid of each, and the venue's own closed bars, pushed from the terminal over WebSocket; the ticks aggregate into any bid, ask or mid bar type NautilusTrader supports
- Order lifecycle: market, limit, stop and stop-limit entries, their fills booked to the venue's hedging positions, and each position's exits — its stop, its target and its closes — as the venue's own stop loss, take profit and closing deals; every fill, cancel and expiry pushed from the terminal as it happens
- Account state and position reconciliation on startup and continuously
- Historical bar data download into a NautilusTrader Parquet catalog for backtesting
- Automatic reconnection with exponential backoff
- Works with any MT5 broker — Exness, IC Markets, Pepperstone, OANDA, and more

> **Platform note:** The adapter talks only to the MT5 server — `mt5-connector-server`, running beside the MT5 terminal (see [The MT5 server](#the-mt5-server)) — over WebSocket, so it needs no `MetaTrader5` package. It runs on CPython 3.13 on Linux x86_64, where the NautilusTrader build it pins installs.

---

## Distributions

The repository ships two distributions, versioned together: one release builds both wheels onto one index.

| Distribution | Import packages | Installs into | Carries |
|---|---|---|---|
| `mt5-connector-client` | `mt5connector.client`, `mt5connector.wire` | the Python that runs NautilusTrader | the data and execution clients, the instrument provider, the factories, the history client, and the wire vocabulary |
| `mt5-connector-server` | `mt5connector.server` | the Linux Python that runs the hub beside the terminal | the hub, the EA's source, and a copy of the wire vocabulary made when its wheel is built |

`mt5connector` is a namespace package, so the two install side by side in one environment. The wire vocabulary — the inventory of the `MetaTrader5` package, the broker clock and the history protocol's names — lives once, in the client's tree.

---

## Table of contents

- [mt5-connector](#mt5-connector)
  - [What this is](#what-this-is)
  - [Distributions](#distributions)
  - [Table of contents](#table-of-contents)
  - [Requirements](#requirements)
  - [Installation](#installation)
  - [Quick start](#quick-start)
  - [Configuration](#configuration)
    - [Symbol naming](#symbol-naming)
  - [Running in a node](#running-in-a-node)
    - [Bar types](#bar-types)
  - [The MT5 server](#the-mt5-server)
  - [Releases](#releases)
  - [Running the full test suite](#running-the-full-test-suite)
  - [Project structure](#project-structure)
  - [Broker compatibility](#broker-compatibility)
  - [Troubleshooting](#troubleshooting)
  - [Safety notes](#safety-notes)
  - [Contributing](#contributing)
  - [License](#license)

---

## Requirements

- CPython 3.13 on Linux x86_64 where the client runs: the NautilusTrader build it pins exists for Linux x86_64 alone
- An MT5 server (`mt5-connector-server`, see [The MT5 server](#the-mt5-server)) running beside a MetaTrader 5 terminal logged in to your broker account
- An MT5 broker account (demo accounts work perfectly for development)

---

## Installation

Releases are published as wheels on the fork's package index; `<version>` below is a release's version, the `VERSION` file's value at its tag, the latest listed on the [releases page](https://github.com/swing-traders/mt5-connector/releases). The client pins one exact build of the NautilusTrader fork, the `nautilus_trader` pin in `packages/client/pyproject.toml`, which only that fork's index serves. Install the adapter where NautilusTrader runs, from both indexes:

```bash
pip install \
  --extra-index-url https://swing-traders.github.io/mt5-connector/simple/ \
  --extra-index-url https://swing-traders.github.io/nautilus_trader/simple/ \
  "mt5-connector-client==<version>"
```

and the server, at the same release, into the Linux Python that runs its hub beside the terminal, or run the image each release publishes with it installed ([The MT5 server](#the-mt5-server)):

```bash
python -m pip install --extra-index-url https://swing-traders.github.io/mt5-connector/simple/ "mt5-connector-server==<version>"
```

For development, create the environment with mamba and layer the dev tooling on top; `environment.yml` installs the client editable from `packages/client`, and `environment.dev.yml` the server from `packages/server`:

```bash
git clone https://github.com/swing-traders/mt5-connector
cd mt5-connector
mamba env create -f environment.yml
mamba env update -f environment.dev.yml
just lint
just test
```

The unit suite needs a C++17 compiler on a host with 64-bit `long`. It compiles and executes the EA's history and spawner functions with deterministic terminal and socket doubles; the image build checks MQL5 syntax.

---

## Quick start

**1. Run an MT5 server.** The adapter talks to the MT5 terminal through `mt5-connector-server`, which the image each release publishes runs beside the terminal — [its README](packages/server/mt5connector/server/README.md) states what the terminal and the server need, and how to run the image. The server must be up before you run any script.

**2. Test the connection:**

```python
import asyncio

from mt5connector.client.config import MT5Config
from mt5connector.client.connection import MT5Connection


async def main() -> None:
    config = MT5Config(account=12345678, server="YourBroker-Demo", ws_url="ws://127.0.0.1:9000")
    async with MT5Connection(config) as conn:
        print(await conn.account_info())


asyncio.run(main())
```

---

## Configuration

The adapter's own configuration goes through `MT5Config`; its required fields are your account's login and broker server, which identify it, and the URL of the MT5 server's WebSocket hub (`ws_url`), supplied by the application that embeds the client. No configuration names the symbols a deployment is for: the server serves every symbol the account has, and each client loads the instruments NT's `instrument_provider` config names on it (see [Running in a node](#running-in-a-node)). A config is refused when it is built:

- without a `ws_url`, or with one that is not a `ws` or `wss` URL naming a host;
- with that URL malformed, or naming a port outside 1–65535;
- with a `venue` that is not a NautilusTrader `Venue`, or whose name is neither `MT5` nor `MT5_` followed by 1 to 8 capital letters or digits — NautilusTrader reads an account id's issuer as the text before its first hyphen, so a venue cannot carry one.

Its repr and string name neither the login nor the broker server's name.

The broker behind an account is the venue: a consumer running several brokers in one process gives each its own venue, and every instrument id, client id and account id carries it. Every connection owns its hub session; nothing is shared across connections but the process. `venue` defaults to `Venue("MT5")`; an account at another broker beside it takes, say, `Venue("MT5_ALPHA")`, its instruments `XAUUSD.MT5_ALPHA` and its clients registered under `MT5_ALPHA`.

```python
from mt5connector.client.config import MT5Config

config = MT5Config(
    account    = 12345678,            # MT5 account number
    server     = "Exness-MT5Trial9",  # broker server name
    ws_url     = "ws://127.0.0.1:9000",  # the MT5 server's WebSocket hub
)
```

**Full configuration reference:**

```python
config = MT5Config(
    # Required
    account  = 12345678,
    server   = "Exness-MT5Trial9",
    ws_url   = "ws://127.0.0.1:9000",

    # The NautilusTrader venue the account's instruments, clients and account id carry
    venue = Venue("MT5"),          # default: MT5

    # How often the execution client checks for an account report owed or due
    exec_poll_interval_ms = 250,   # default: 250ms

    # Execution
    deviation_points        = 20,  # the price deviation a market order accepts, in points
    account_refresh_seconds = 10,  # the longest the account goes unreported between events
    history_lookback_mins   = 60,  # the venue history read when NT names no window, and at connect

    # How often the data client reloads its instruments, re-deriving their fees; None turns it off
    update_instruments_interval_mins = 60,  # minutes, positive

    # The hub sessions' reconnect backoff, which never gives up
    reconnect_initial_delay_s = 1.0,   # at least 0.001, and at most reconnect_max_delay_s
    reconnect_max_delay_s     = 60.0,  # at least 0.001

    # How long connect() waits for the hub to answer the account, its deferrals included
    timeout_s = 60.0,
)
```

**Loading from the environment:**

```python
import os
from mt5connector.client.config import MT5Config

config = MT5Config(
    account = int(os.environ["MT5_ACCOUNT"]),
    server  = os.environ["MT5_SERVER"],
    ws_url  = os.environ["MT5_WS_URL"],
)
```

### Symbol naming

Different brokers use different symbol names. Always use the **exact name shown in your MT5 Market Watch window**.

| Broker | EURUSD | Gold | Bitcoin |
|--------|--------|------|---------|
| Exness standard | `EURUSDm` | `XAUUSDm` | `BTCUSDm` |
| Exness zero/raw | `EURUSD` | `XAUUSD` | `BTCUSD` |
| IC Markets | `EURUSD` | `XAUUSD` | `BTCUSD` |
| Pepperstone | `EURUSD` | `XAUUSD` | `BTCUSD` |

The instrument provider loads a symbol by this exact name — one a client's `instrument_provider` config names, or one requested later — and builds it from the venue's own definition, read over its connection's hub session; nothing is inferred from a symbol's name:

- **Type** by its calc mode: every symbol the adapter trades is a `Cfd`, its asset class the one its mode states — FX for a FOREX mode, INDEX for CFD index, ALTERNATIVE for CFD and CFD leverage; any other mode (futures, exchange stocks, bonds, …) is refused at load, naming the symbol.
- **Grid and limits**: price precision is `digits`, the price increment `trade_tick_size`, the size increment and limits the volume step, minimum and maximum, and the multiplier the contract size.
- **Currencies**:
  - The base is `currency_base` and the quote — the settlement currency — `currency_profit`.
  - Each takes NT's precision, else the account's currency digits for the account currency, else its ISO 4217 minor units.
  - A settlement code none of those covers is refused at load; a base code is built as NT builds a code it does not know.
  - An instrument's settlement currency is registered with NT before every instrument NT receives.
  - The account currency, with every loaded settlement currency, is registered before the first account state.
  - Base-only codes are never registered.
- **Fees** from the commission schedule the symbol's EA relays, as one fraction of each fill's notional that is both the maker and the taker fee, since the venue charges by deal, never by liquidity side. Loading waits for the symbol's EA to relay its schedule — the hub has its chart opened when none publishes it — and a refused relay or a chart that fails to open fails the load naming the symbol.
  - A schedule with no rule, or a tier whose mode is `DISABLED`, gives zero.
  - Otherwise the schedule holds one rule with one tier, and the tier's mode and volume type give the fraction at the symbol's mid `P`, contract size `CS` and point:

    | Tier mode × volume type | Fraction per fill |
    |---|---|
    | money in a named currency (`MONEY_DEPOSIT`, `MONEY_SPECIFIED`, `MONEY_SYMBOL_PROFIT`, `MONEY_SYMBOL_MARGIN`) × `VOLUME` | `value × rate / (CS × P)` |
    | `MONEY_SYMBOL_BASE` × `VOLUME` | `value / CS` |
    | `PERCENT` × `TURNOVER` | `value / 100` |
    | `PIPS` × `VOLUME` | `value × point / P` |

    `rate` converts the tier's currency into the quote currency at the venue's own quotes, along the shortest walk over its FOREX pairs that `quoted_pairs()` resolves, each pair at its mid and inverted where the walk crosses it from its profit currency to its base.
  - Every entry mode (`IN`, `OUT`, `INOUT`) keeps the full fraction. `fee_rule.entry` states which part of a trade the broker charges.
  - Every other schedule fails the load naming the symbol and the field: more than one rule or tier, a `mode_charge` other than `INSTANT`, a `mode_direction` other than `BOTH`, a `mode_profit` other than `ALL`, a non-zero `min_value` or `max_value`, the `PERCENT_PROFIT` mode, and any other mode and volume type, `TRADE` among them.
  - The data client reloads what its instrument provider's config names every `update_instruments_interval_mins`, re-deriving each fraction at the then-current mid, and hands NT the result; a failed reload is logged as an error and the previous definitions stand.
- **`info`** carries the venue facts a consumer reads: chart, filling, calc and trade modes, stops and freeze levels, the volume limit, the margin currency, where the bar day and the bar week open (`bar_tz`, `bar_day_open`, `bar_week_open`), `bar_volume` (`tick_count`), and the symbol's sessions:
  - `quote_sessions` — the broker's quote sessions, as `SymbolInfoSessionQuote` states them: seven days, Sunday first, each a list of `[from, to]` in seconds from the broker day's 00:00, unconverted;
  - `trade_sessions` — the broker's trade sessions, as `SymbolInfoSessionTrade` states them, in the same shape.

  Loading waits for the symbol's EA to relay its sessions as it waits for its commission schedule, and a refused relay, or an answer out of that shape, fails the load naming the symbol.

  Margin and stop-out:

  - `margin` — the symbol's fixed amounts or contract-value basis, margin currency, tick facts, hedging method and eight order kinds' initial and maintenance rates. The spawner reads the rates through `symbol_margin_rate`; the stamp sets pending kinds' initial rates to zero, `untriggered_reserve` to `NONE`, `trigger_check` to `FREE_MARGIN` and `fee_terms` to `NONE`.
  - `margin.leverage` — the reciprocal of the buy initial rate for Forex No Leverage, CFD and CFD Index; the account's leverage for Forex and CFD Leverage. A non-terminating reciprocal is written at 28 Decimal digits.
  - `account` — the login's leverage, margin mode, stop-out mode (`PERCENT` or `MONEY`), margin-call level, stop-out level and currency, with numbers as Decimal strings.
  - `liquidation` — `{"rule": "STOP_OUT_LEVEL"}`.

  Price unit and carry:

  - `point` — `SYMBOL_POINT` as a Decimal string, distinct from the tick size held in `price_increment`;
  - `carry` — one generic financing rule, with `kind` `SWAP`, `settlement` `AT_CLOSE`, and:
    - `basis` from the symbol's swap mode: `DISABLED`, `POINTS`, `BASE_CURRENCY`, `MARGIN_CURRENCY`, `DEPOSIT_CURRENCY`, `PROFIT_CURRENCY`, `INTEREST_CURRENT`, `INTEREST_OPEN`, `REOPEN_CURRENT` or `REOPEN_BID`; an unknown mode fails the load;
    - `rates.long` and `rates.short` as Decimal strings, positive for credits;
    - `currency` from the base, margin or ingest account currency for those currency bases, and the profit currency for every other basis, including `DISABLED`;
    - `schedule.tz` equal to `bar_tz`, `schedule.times` containing `bar_day_open`, and `schedule.weekday_ratios` with the seven `MONDAY` through `SUNDAY` keys, each the corresponding `SYMBOL_SWAP_<DAY>` as a Decimal string.

  Commission metadata:

  - `fee_rule` — the commission rule the fees derive from, as relayed: `entry`, `mode`, `volume_type`, `value` and `currency`, each a string; `null` where the symbol has no rule;
  - `fee_basis` — what the fees were valued at: `mid`, `rate` (quote units per unit of the rule's currency, `"1"` where the mode converts none), `contract_size` and `point`, each a string; `null` where the symbol has no rule.

The provider also answers what a consumer discovers its settlement currencies by:

- `quoted_pairs() -> dict[tuple[str, str], str]` — the venue symbol quoting each `(base, profit)` currency pair the last load's conversions need:
  - The pairs needed are those on the shortest walk over the venue's FOREX pairs, either way round, from each loaded instrument's settlement currency to the account currency, and, for a commission rule stated in money, the pairs on the shortest walk from the rule's currency to the instrument's settlement currency.
  - A pair's symbol is one the run loads, else one fully tradable, else the first whose quote is not the all-zero struct, each rung in alphabetical order.
  - The chosen symbol is loaded as an instrument itself.
  - A pair no symbol quotes is left out, and no pair beyond the needed ones is priced.
- `async account_currency() -> str` — the account's currency code, as the account reports it at the call.

Its loads — NautilusTrader's `load_all_async` and `load_ids_async`, and `load_symbol(symbol)`, which answers the symbol's instrument — are coroutines on the loop the connection was connected on: that loop runs on while the hub defers a read, and cancelling a load ends its reads and adds nothing. `load_all_async` lists the terminal's symbols once, for its symbols and its conversion pairs alike.

---

## Running in a node

The data and execution clients run in NautilusTrader's `TradingNode`, and the node's instrument set is NT's own: each client loads what its `instrument_provider` config names, as NT's adapters do.

Warmup and ingest use the same closed-history admission. Each successful answer states its served boundary; loading defers without publishing an incomplete window. Live ticks remain unfiltered.

- `build_mt5_node_config` makes both clients the node's default route and gives each its `InstrumentProviderConfig(load_ids=...)`: the data client the instruments the node reads, those it trades and those it follows; the execution client those it trades.
- A client loads what its config names when it connects — its `load_ids`, or with `load_all=True` every symbol the terminal serves — with the symbols quoting the currency pairs their conversions need (`quoted_pairs()`); reading each opens its chart, of which the terminal holds at most `CHARTS_MAX` (100) at once. A config that names neither is refused at connect with `MT5ConfigError`.
- The execution client gives NT's account, at each account report, the leverage of each instrument it trades: the ids its `load_ids` name, never the quoting symbols loaded beside them, or under `load_all` every symbol loaded. Each is the `info["margin"]["leverage"]` of the definition NT's cache holds, else of the one its provider loaded; one stated below 1 fails the report with NT's `ValueError`.
- A symbol no config names is loaded when it is requested (`request_instrument`): the server serves any symbol the account has, so another deployment's instruments need no change to it.
- The factories, registered before `node.build()` under the config's venue, build the clients on one connection per account, server and loop, and one instrument provider per connection, venue and `instrument_provider` config.
- The factories connect the account's connection on the node's loop at `node.build()`, before the loop runs. A `create` on a loop whose registry already holds the account's connection drives nothing, so one made inside a running loop then succeeds; one for an account not yet connected on that loop raises asyncio's `RuntimeError`.

```python
import os
from nautilus_trader.live.node import TradingNode
from nautilus_trader.model.identifiers import InstrumentId
from mt5connector.client.config import MT5Config
from mt5connector.client.factories import (
    build_mt5_node_config,
    MT5LiveDataClientFactory,
    MT5LiveExecClientFactory,
)

mt5_config = MT5Config(
    account = int(os.environ["MT5_ACCOUNT"]),
    server  = os.environ["MT5_SERVER"],
    ws_url  = os.environ["MT5_WS_URL"],
)

traded   = frozenset({InstrumentId.from_str("EURUSDm.MT5")})
followed = frozenset({InstrumentId.from_str("XAUUSDm.MT5")})

node = TradingNode(
    config=build_mt5_node_config(
        mt5_config,
        data_instruments=traded | followed,
        exec_instruments=traded,
    )
)
node.add_data_client_factory("MT5", MT5LiveDataClientFactory)
node.add_exec_client_factory("MT5", MT5LiveExecClientFactory)
node.build()  # builds the clients, connecting to the MT5 server
node.run()    # connects the clients: each loads what its config names, and the hub sessions start
```

### Bar types

A bar type aggregated `EXTERNAL` is the venue's own bar: the terminal's bar of that timeframe — 1, 2, 3, 4, 5, 6, 10, 12, 15, 20 or 30 minutes, 1, 2, 3, 4, 6, 8 or 12 hours, a day or a week — pushed when it closes and stamped at its close, its prices and tick volume the venue's. Its price type is the one price the terminal builds the symbol's bars from, as its chart mode names it: `BID` or `LAST`. A step the terminal has no timeframe for is refused at subscription and at a history request. `"EURUSDm.MT5-5-MINUTE-BID-EXTERNAL"` is the venue's 5-minute bar of a symbol charted by bid.

Any other bar type is `INTERNAL`: NautilusTrader aggregates it from the symbol's quote ticks itself, priced `BID`, `ASK` or `MID`, and it never carries the venue's bar type. `LAST` internal bars are not available on this venue: NautilusTrader aggregates them from trade ticks, which MT5 does not provide. The bar type string format is:

```
{symbol}.{venue}-{step}-{aggregation}-{price_type}-{aggregation_source}
```

---

## The MT5 server

The adapter runs against `mt5-connector-server`: a WebSocket hub that carries what the EAs inside the terminal publish — one per symbol on its own chart, which opens when a consumer first asks for the symbol and closes once it is out of use: its ticks, closed bars and trade transactions — and answers the calls they serve, every epoch in true UTC, and that EA's source. Its hub, its history rules and the image that runs it are in [its README](packages/server/mt5connector/server/README.md). Each release publishes that image, built from this repository's `Dockerfile`, as `ghcr.io/swing-traders/mt5-connector-server:<tag>`, the release tag with `+` as `-`.

```
┌─ your bot (Linux) ─────────────────┐      ┌─ beside the MT5 terminal ──────┐
│  mt5-connector-client              │      │  WS hub :9000                  │
│   └─ HubSession                    │──────│  MT5 terminal and its EAs      │
│      (streams and calls)           │      │                                │
└────────────────────────────────────┘      └────────────────────────────────┘
```

- `MT5Config` requires the hub's `ws_url`, a `ws` or `wss` URL naming a host; a port it names must lie in 1–65535 — see `packages/client/mt5connector/client/config.py`.
- Each `MT5Connection` owns a hub session of its own, on the event loop it was connected on; its lifecycle and its reads are coroutines on that loop.
  - `connect()` connects the session and confirms the terminal's login by reading `account_info`, asked again after each deferring answer's delay. The terminal logs in at the container's boot and the hub answers `not_ready` until it has verified the broker clock, so `timeout_s` bounds that wait: past it, `connect()` raises `MT5ConnectionError` naming the last deferral, such as `not_ready`. A hub it cannot reach raises `MT5ConnectionError` naming the hub's URL, and an account read answered with any other error raises that error. A failed connect leaves the connection disconnected and its session closed.
  - `account` is the account as the login reported it at connect; `account_info()` reads it now. `account_info()` and `terminal_info()` read through the session and raise the hub's error for a read it fails. `disconnect()` disconnects the session: a read in flight raises `ResponseLost`, and one waiting out a deferral's delay raises `RuntimeError` when it next asks.
  - `session` is the session a caller's own reads ride on that loop, the history reads below among them; it raises `RuntimeError` on a connection not connected.
  - A connect on a connection not disconnected — connected, connecting or disconnecting — and a disconnect on one not connected raise `RuntimeError` naming its state; used as an async context manager, a connection connects on entry and disconnects on exit. A lost hub leaves the connection connected: NautilusTrader's client reconnects its session, as it does a client's.
- Each client holds a hub session, `mt5connector.client.hub.HubSession`, on NautilusTrader's own `WebSocketClient`, which reconnects with backoff; on each reconnect the session says hello and subscribes everything it wants again, and a subscription it changes before that hello waits to ride it. Each frame is sent once on its intended connection; an outage never queues it for a later connection.
- A session's `on_frame` callback receives `binary.Ticks.ticks` as a NumPy structured array of `mirror.TICKS` records. Read fields as `frame.ticks[index]["bid"]`; tick rows have no dict methods. Producers construct the same array representation; the wire bytes are unchanged.
- A session also asks the hub's calls: `request(call, **arguments)`, or the method named after each call with its arguments, answers `Answered(result, last_error)` once every part of the answer arrived — a struct as its record type, rows as numpy arrays, transactions as `TradeTransaction` frames.
  - A request is sent immediately or raises `NotSent`, a `ServerUnreachable`: its connection is reconnecting, its hello has not gone out, or its write was refused. The hub never saw that request. Requests do not wait for subscription replay; replay is the session's own desired-state reconciliation, with hello first and subscriptions in first-wanted order.
  - It raises the `HubAnswerError` of the answer's error kind. `Syncing`, `NotReady` and `NoPublisher` carry `retry_after_s`, and `deferring(call, **arguments)` asks again after each such delay until it is answered otherwise or its caller cancels.
  - An order intent — `submit`, `close`, `bracket`, `modify` or `cancel` — the hub cannot execute now is refused with `NotServed`, without a retry delay, and rejected unsent: the clock is unverified, or no execution EA serves or it is busy. A refused command is never held or retried, even though the hub still requests the missing chart. An intent's answer is a `CommandResult` per venue action: the request the execution EA sent, MT5's result and its runtime error.
  - A request unanswered past the hub's deadline and a margin, or in flight when the connection drops, raises `ResponseLost`. The session checks the socket each heartbeat interval, so a lost request fails while the hub stays down rather than waiting for reconnection.
  - A frame of the hub's the session cannot decode is logged as an error: an answer fails the request it answers with `ProtocolError`, a frame whose header breaks fails every request in flight with it, and a stream frame fails nothing.
  - Each row of an order intent answered sent stays outstanding, across a disconnect too, until its `REQUEST` transaction reaches the session. A reconnect, and a connect after a disconnect, ask the execution EA for each symbol's outstanding `REQUEST` transactions, hand each to the owner as the `TradeTransaction` a live one arrives as, and drop with one warning those the execution EA no longer holds.
  - The data client subscribes a symbol's ticks while NautilusTrader subscribes its quotes or its mark prices: each tick is a `QuoteTick`, both sizes the instrument's largest order since the venue publishes no depth, and a `MarkPriceUpdate` at its mid. It subscribes an `EXTERNAL` bar type's series and hands NautilusTrader each closed venue bar. Its history requests answer quote ticks sized the same way, and the venue's bars as the bar type requested. Each reconnect publishes one NautilusTrader `SocketStateChanged` with state `CONNECTED` and the hub's WebSocket endpoint before restoring subscriptions and delivering live data; the initial connect publishes none. The data client resumes with the next live bar and never reads back missed bars as live data.
  - The execution client subscribes the account's trade transactions: a `DEAL_ADD` is a fill, read from the venue's history by its ticket; an `ORDER_DELETE` or `HISTORY_ADD` ends the order the venue cancelled, expired or rejected; a `TRADE_TRANSACTION_REQUEST` is the venue's verdict on the command whose request id it carries, and links the ticket of an order whose submit got no answer through its comment's digest, accepting it. A transaction naming a ticket the client cannot resolve is left to NautilusTrader's reconciliation, never booked as an external order.
  - The execution EA publishes the account's transactions of every symbol, whatever the state of a symbol's publisher; its chart never closes idle. Every request goes to the EA its call's role names in the registry, `wire/calls.py`. The client names the symbol in every order intent, cancels and modifies included, which keys the request's outcome in the execution EA's outcome ring.
- The execution client polls nothing for events: what the hub session misses — a disconnection, a ticket it could not resolve, a symbol whose chart is closed — NautilusTrader's own reconciliation heals, through its in-flight check and, once a node sets `open_check_interval_secs` and `position_check_interval_secs`, its open-order and position checks. Its one loop reports the account, and a NautilusTrader account query is answered with the account as the venue reports it then.
- The account state carries the login's margin as one account-level margin balance in the account currency: the margin the venue states as used as initial, and the maintenance floor as maintenance.
- There is no authentication: the server trusts its network. Its image declares no host port, loopback included; a runtime may publish the hub's port on its own host.

`mt5connector.client.instrument_type_for_symbol(entry)` takes one entry from the account EA's `SYMBOLS_GET` registry and returns the NautilusTrader instrument class its definition would build. It needs only `trade_calc_mode` and opens no chart. A mode the connector cannot type, or an entry missing that field, returns `None`, so a caller can omit that entry and continue listing the rest. Resolving an exact symbol through the definition builder retains its existing refusals.

`mt5connector.client.history` reads history as coroutines on the hub session each is handed as its first argument. Request bounds and completion boundaries are true-UTC nanoseconds:

- `bars(session, symbol, series, start_ns, end_ns)` and `ticks(session, symbol, start_ns, end_ns, flags=TickFlags.INFO)` take exact inclusive UTC nanosecond bounds and return `Answered`: typed arrays in `result`, the inclusive `served_through` boundary in nanoseconds, and `generated_minutes` as UTC minute opens in seconds. Bars are selected by their close; ticks by their own timestamp. Empty answers also state the boundary.
- Bars are closed at the terminal's sampled time; ticks come from finished minutes. Real ticks must fit their M1 bar's bid range, endpoints and BID count, otherwise the entire minute uses the existing generator. Selection and caller bounds are applied afterward. The generated-minute list names only minutes whose generated ticks the answer actually returns.
- `ranges(session, symbol)` returns the terminal's `maxbars`, each available `SeriesRange` floor and the first real tick's `first_tick`. Discovery starts each timeframe at `SERIES_SERVER_FIRSTDATE`. When `maxbars` is smaller than the possible bar count through the sampled present, discovery also tries position `maxbars - 1`, count 1. The count rounds partial periods up and adds one period; W1 counts calendar weeks. A positive error-0 positional read proves capacity; discovery then reads from the built frame's `SERIES_FIRSTDATE` by date to include any older bars retained beyond the positional limit. The first row of an error-0 dated read establishes the floor. Loading, unavailable frame metadata, or an empty dated refinement answers `syncing` under the bounded busy and deferral contract. A bar series' floor is its first bar's close, in true-UTC seconds; tick floors name the first available minute. Window reads do not require discovery first.
- `syncing`, `not_ready` and `no_publisher` are retried after their delays until the caller cancels. Other errors are explicit. A catalog claim must lie within the boundary of a complete successful read. Generated-minute flags are answer metadata and are not catalog records.
- A caller awaits one on its connection's session, on the loop the connection was connected on: `await history.bars(conn.session, "EURUSDm", Series.H1, start_ns, end_ns)`.

---

## Releases

### 0.31.3+st

- Fill reports look up the orders of 32 deals at a time, so a client starting on an account with several hundred recent deals no longer fails reconciliation with a `HubTimeout`.

### 0.31.2+st

- The client requires `nautilus_trader==1.231.0+st.50`.

### 0.31.1+st

- A bracket request states the stop or target this client has already sent while NautilusTrader has yet to apply its submission, so a target sent right after its stop expects that stop instead of being requoted for omitting it.
- The client requires `nautilus_trader==1.231.0+st.49`.

### 0.31.0+st

- Bracket exits use their persisted position links after restart, preserving cancellation, sibling levels and generations.
- Each bracket request states the stop and target the position is expected to hold, read from NautilusTrader's cache; the execution EA sends it only while the position, overlaid by its own requests not yet shown, holds that pair, answers any other with the venue's requote unsent, and returns its record of the request with the verdict, so the client keeps no order state and reports every exit, pending or settled, from the EA's snapshot of the position. The hub protocol is wire version 5.

### 0.30.0+st

- Carried from 0.20.3+st: malformed account figures and unknown account modes raise `MalformedAnswer`, a subclass of `MT5ConnectionError`.
- The client requires `nautilus_trader==1.231.0+st.48`.
- Carried from 0.20.10+st: an instrument's `info` states `trading.tradeable`, true only while the symbol's trade mode allows full trading. A trade mode the client does not know loads with the terminal's raw value and is not tradeable.
- A request that cannot be written immediately raises `NotSent`. A command the hub cannot serve immediately raises `NotServed`; it is rejected unsent without waiting or retrying. An unknown command outcome stays with NT's reconciliation.
- A bracket command no longer waits for a sibling's verdict.
- Reads on command paths and in reports are asked once.
- Every order is one intent, `submit`, `close`, `bracket`, `modify` or `cancel`, naming its target by exact id and answered with a `CommandResult` per venue action. The `order_send` call is removed from the hub protocol. One execution EA per login, opened at startup, sends every intent, publishes the account's trade transactions and holds each symbol's outcome record; publishers no longer carry commands or transactions.
- The server runs a dedicated account EA. Symbol-named position, order and margin-rate reads use that symbol's publisher; account-wide reads use the account EA. Health requires the spawner, account and execution EAs and a fresh verified clock, which any serving EA can relay.
- The hub protocol is wire version 4 and refuses every other version, so a peer of an earlier release is refused at its hello. It adds `receipt` and `cancel` frames, and a busy under correlation 0 covers the whole EA.
- `MT5Config.timeout_s` defaults to 60 s, and deferred work is asked again after 1 s.
- The EA-to-hub binary protocol adds `chart_status` (kind 22), carrying the spawner's listed-chart count and terminal capacity as two uint32 values. Health exposes `chart_count` and `chart_limit`; the count is cleared when the spawner disconnects and remains unknown until its replacement reports.
- Symbol-named account reads defer until the symbol's publisher opens.
- Chart opens progress ahead of unrelated closes. Each spawner pass permits one chart close and one Market Watch deselection, preserving hidden conversion symbols.
- Instrument loads, cancel batches and report reads fan out by key. Historical quote and bar construction yields between batches; pushed tick frames carry a structured NumPy array in `Ticks.ticks`.
- The history API no longer accepts `on_syncing`, and `OnSyncing` is removed. Remove that argument and its import; history reads continue waiting out the hub's deferrals.
- `history.bars` and `history.ticks` take exact inclusive request windows in UTC nanoseconds, on NT's timestamp: a bar is selected by its close and a tick by its own time. They return `Answered`, whose `served_through` states the inclusive served boundary on every answer, empty ones included.
- Only closed history is served: bars closed at the terminal's sampled time and ticks from finished minutes. A window still loading answers `syncing`, never a partial or empty success.
- Real ticks are admitted per minute, as the Strategy Tester does, only when they fit that minute's M1 bar; otherwise the whole minute comes from the generator, and the answer names the generated minutes whose ticks it returns. A tick selection outside MT5's three is refused.
- A bar series' floor in `ranges` is its first bar's close. Discovery starts at the server's first date. When the bar limit can cut the history, a successful read at its last permitted position proves capacity, then a dated read from the built frame's first date establishes the floor, including older bars retained beyond that position. Unsettled refinement answers `syncing`.
- The history source selector is removed: no `source` argument and no `Source`. `ranges` no longer carries the re-sync fields `claimable_through` and `resync_failure`; no history-control state is persisted.
- Answers travel one part at a time, each sent on the consumer's receipt of the one before, and a consumer can cancel a read.
- `MT5DataDownloader` is removed. Read `history.bars`, `history.ticks` or `history.ranges` on the connection's session instead.

### Publishing

- `VERSION` holds the one version both distributions carry.
- Functional certification has eleven categories, each its own GitHub job, serialized on the demo login. Their list comes from the tests' category declarations. A full successful run posts the one `functional` status and gates tag publishing; a dispatch selecting fewer categories cannot open that gate. Use GitHub's "Re-run failed jobs" to repeat a failed category while retaining the passed categories' results.
- History setup watches chart-service health and shares the category deadline derived from the workflow's job timeout, less a 45-second pytest teardown allowance (the flatten's 30-second settle bound plus the 15-second busy margin) and a 39-second cleanup reserve. That reserve is run `48690624023`'s longest observed post-pytest cleanup, 23.0497166 seconds in job `149742356993`, plus the 15-second busy margin rounded up; `tools/README.md` records the timestamps and log locations. Expiry interrupts pytest and waits out the teardown allowance before any kill, so its fixtures flatten and save their logs. Every terminal's container log is saved before removal; an always-run workflow step also saves containers left at cancellation. Evidence is redacted before upload, and a failed `functional` status fails the result job.
- `python -m functional categories` lists the categories. `just functional-category chart-load path/to/private.env` runs one locally; `python -m functional --env-file path/to/private.env --category chart-load -- -k loaded` narrows its tests while keeping its preparation and cleanup stages. `just functional path/to/private.env` runs every category in order. Each category closes only positions and orders carrying the connector's certification magics before its cases and during cleanup; foreign holdings are left untouched and refuse the run. Redacted evidence is retained for seven days.
- The connector `Dockerfile` pins the published terminal image by tag and digest in its `terminal` stage. The manual `terminal-image.yml` Action builds the terminal-only image and skips publishing a build already tagged. A terminal upgrade changes that one image reference in a PR, checked by the image tier.
- A `vX.Y.Z+st` tag builds both wheels, each `py3-none-any` with a sha256 sidecar, and the server image. The image is pushed to `ghcr.io/swing-traders/mt5-connector-server:vX.Y.Z-st` once the image tier passes on it; only then are all four wheel files attached to one GitHub release and the PEP 503 index rebuilt on this repository's GitHub Pages, one page per project: `/simple/mt5-connector-client/` and `/simple/mt5-connector-server/`.
- A manual `build-wheel` run with `dry-run` enabled rehearses the release jobs: both wheels and their checksums, the image build and image tier, release artifact download, and index generation. It skips the image push, release creation, and index deployment.
- The image package is public. A new package's visibility is private by GitHub's default and no API sets it, so the first release's push is followed, once, by making the package public in its settings (Change visibility); later pushes keep it.
- Consumers pin a release exactly, suffix included, from that index: `+st` is a constant local segment marking the fork's own index, never a build counter, and PyPI accepts no local version, so no release elsewhere can satisfy the pin.

---

## Running the full test suite

```bash
just test
```

All tests but the image tier's and the live hub tier's mock the MT5 terminal — no live connection required to run them.

```
tests/client/              — the adapter: connection, data and execution clients, instruments, factories and the history client
tests/server/              — the WS hub: its streams, requests, clock gate, epoch conversion and settings, the EA's half of the protocol, and the MQL5 generator
tests/image/               — the server image, started on a made-up account; its GUI driver and log tail
tests/live/                — the hub and its EAs in two running images, through the client's hub session
tests/test_distributions.py — the two distributions' shared version and the import boundary between them
```

The image tier runs against a built image when `MT5_IMAGE_TEST` names it, as the server README's [image tests](packages/server/mt5connector/server/README.md#the-image-tests) state; CI builds the image and runs it on every pull request.

The live hub tier, `tests/live/`, runs against two running images' hubs on one account when `MT5_LIVE_HUB_SYMBOL` names a symbol that account trades, weekends included; the server README's [live hub tier](packages/server/mt5connector/server/README.md#the-live-hub-tier) playbook starts both and runs it. Every case leaves the account flat:

- the execution burst: 150 minimum-volume entries from five nodes on the first ten eligible currency pairs by name over three rounds, every entry placed and answered without refusal, and the account flat after each round;
- orders answered with queued publisher reads, a cold count or another node adding a timeframe; live cases check outcomes, and offline hub cases hold publisher work to prove ordering;
- every read the spawner and a publisher serve, and a deal read by its ticket;
- the symbol's ticks and M1 bars;
- a pending order whose expiration has passed, which the venue refuses, and a command for a symbol no publisher serves;
- its history: the first closes `ranges` reports against available bar windows, the first available tick minute, a window starting after the terminal's time, a cold M1 window, a day of ticks from the tick floor and a month back, and a week of ticks, timing a publisher read every second while it downloads;
- the generator: a bar-bearing minute with no real ticks is generated from its M1 bar with that bar's spread, including gaps inside the tick era; fitting real minutes stay unchanged;
- on the terminal whose `MaxBars` is capped, a wide M1 read whose first bar closes at the M1 floor `ranges` reports or one period after it, and a window from that first close through the present, read whole and as thirds.

The burst's command-line driver and live cases share symbol selection. A pair is margined in its base currency and priced in a different profit currency. Metals and energies quoted the same way also qualify. It must be fully tradeable, have a positive minimum volume, support FOK or IOC filling, and have a positive two-sided quote less than 60 seconds old. Other instruments are excluded before any quote lookup opens a publisher chart.

---

## Project structure

```
mt5-connector/
├── VERSION                       # the one version both distributions carry
├── Dockerfile                    # the server image
├── image/                        # the image's boot scripts, GUI driver, log tail, startup ini, template, Linux Python and pins
├── packages/
│   ├── client/                   # mt5-connector-client
│   │   ├── pyproject.toml
│   │   └── mt5connector/
│   │       ├── client/
│   │       │   ├── commissions.py   # the relayed commission rule and the fee per fill it implies
│   │       │   ├── config.py        # MT5Config — all user-facing configuration
│   │       │   ├── connection.py    # MT5Connection — its lifecycle and hub session
│   │       │   ├── constants.py     # venue, account-loop and reconnect defaults
│   │       │   ├── currencies.py    # the precision ladder a venue currency code is built by
│   │       │   ├── data.py          # MT5DataClient — pushed ticks, marks and venue bars, and history requests
│   │       │   ├── errors.py        # custom exceptions
│   │       │   ├── execution.py     # MT5LiveExecutionClient — orders, their events, and reconciliation reports
│   │       │   ├── factories.py     # LiveDataClientFactory + LiveExecClientFactory wiring
│   │       │   ├── history.py       # the hub's history reads on a session
│   │       │   ├── parsing.py       # symbol_info → NautilusTrader Instrument conversion
│   │       │   ├── providers.py     # MT5InstrumentProvider
│   │       │   ├── sessions.py      # the relayed trading sessions an instrument's info carries
│   │       │   └── hub.py           # the hub session on NT's WebSocketClient: streams and calls
│   │       └── wire/
│   │           ├── mirror.py        # the inventory of the pinned MetaTrader5 package
│   │           ├── broker_clock.py  # broker wall-clock time ↔ true UTC
│   │           ├── history_wire.py  # the history protocol's series, bar rows and tick selections
│   │           ├── push_wire.py     # the hub protocol's roles, streams and MQL5 names
│   │           ├── binary.py        # the hub protocol's binary frames
│   │           └── calls.py         # the hub's call registry and its arguments' and results' codecs
│   └── server/                   # mt5-connector-server
│       ├── pyproject.toml
│       └── mt5connector/
│           └── server/
│               ├── README.md        # the hub protocol and what its image provides
│               ├── ws_server.py     # the hub (mt5-connector-hub)
│               ├── settings.py      # the hub's settings, read from the environment
│               ├── hub_requests.py  # the hub's pending requests and their deadlines
│               ├── hub_gate.py      # the hub's clock gate
│               ├── hub_health.py    # the hub's /health
│               ├── hub_utc.py       # the hub's conversion of every epoch to and from true UTC
│               ├── eras.py          # arrays of broker epochs in true UTC, the clock asked once per broker hour
│               ├── windows.py       # a true-UTC window's broker bounds and the seconds that read into it
│               ├── repeated_hours.py # the once-per-hour warnings of repeated and skipped hours and dropped bars
│               ├── encoding.py      # a bar's close in true UTC
│               ├── floors.py        # the floors the history EAs measured, per series
│               ├── commissions.py   # the commission schedules the EAs relay, per symbol
│               ├── sessions.py      # the trading sessions the EAs relay, per symbol
│               ├── mql5gen.py       # writes the EA's half of the hub protocol from the inventory
│               ├── wire -> ../../../client/mt5connector/wire
│               └── mql5/            # the EA, its startup script and their includes
└── tests/                        # full test suite (no live MT5 required; the image tier runs the image)
```

---

## Broker compatibility

The adapter works with any MT5 broker. The key difference between brokers is the symbol naming convention and the server name format.

| Broker | Server format | Symbol format |
|--------|--------------|---------------|
| Exness standard | `Exness-MT5Trial9` (demo) / `Exness-MT5Real8` (live) | `EURUSDm`, `XAUUSDm` |
| Exness zero/raw | `Exness-MT5Real8` | `EURUSD`, `XAUUSD` |
| IC Markets | `ICMarketsSC-Demo` | `EURUSD`, `XAUUSD` |
| Pepperstone | `Pepperstone-Demo` | `EURUSD`, `XAUUSD` |
| OANDA | `OANDA-OANDATrade-1` | `EUR_USD` |

Find your exact server name in MT5 → File → Open Account → search your broker name.

---

## Troubleshooting

**`hub at ws://…: not ready within 10.0s, the last answer not_ready: account_info: the broker clock is not verified`**

The hub has not verified the broker clock: the terminal is still booting, or it never logged in — a wrong account number, password or server name in the container's environment. Check the container's log and the hub's `/health` (see [its README](packages/server/mt5connector/server/README.md#boot)), then connect again; a longer `timeout_s` waits out a boot still in progress.

---

## Safety notes

- Always use a **demo account** until you have verified your strategy behaves correctly.
- Every order the adapter sends carries a magic derived from the node's trader id (the first 8 bytes of its SHA-256, masked to 63 bits). The execution client tracks only the orders, positions and deals carrying its own magic, the stop-loss and take-profit deals of the positions it holds exits for, and the stop-outs of the positions it opened, so manual trading on the same account, or a node with another trader id, is left alone.
- The adapter runs on hedging accounts only: it declares NT's `HEDGING` position model and refuses to connect to an account whose margin mode is netting or exchange, or to a read-only (investor) session.
- The execution account id is `MT5-<hash>-<magic>`: the first 8 hex digits of the SHA-256 of the login's decimal string, the login read from the account at connect, and the node's magic. Two trader ids on one login book under two ids that share the hash, and the login appears in neither. The login and the broker server's name appear in no log, repr, string or exception message the client composes.
- An order's comment at the venue is the first 29 hex digits of its client order id's SHA-256. Venue tickets map to NT orders through NT's own order records, and through that digest for an order whose submit got no answer; a deal or order neither explains is logged and left to NT's reconciliation.
- Order lists, post-only and trailing orders, and times in force other than GTC and GTD are rejected before anything is sent.
- A reduce-only order is an exit of the position its submit names (NT's position id, the venue's position identifier), translated into what the venue holds for one, which is one stop loss and one take profit per position:
  - A stop-market order becomes the position's stop loss and a limit order its take profit. The order's venue order id is synthetic, `<identifier>-SL-<n>` or `<identifier>-TP-<n>`; a later order of the same kind moves the bracket and cancels the order it took the place of.
  - A cancel clears the bracket, and a modify moves it. The bracket has no volume and covers whatever the position holds, so the quantity a modify states changes nothing at the venue and is the order's own figure.
  - Each bracket command sets both slots, carrying NT's current level for the other exit without waiting for its verdict. A later refusal never resends or rolls back that command; the caller owns reasserting its desired levels.
  - The venue answers a request setting a bracket to what it already holds with "no changes" (10025), which confirms the setting: a stop or target sent again to the level the venue holds is accepted like any other.
  - A market order closes the position by its current ticket at the order's quantity, whatever brackets stand: the venue alone judges that volume, and the position's stop loss and take profit stay on whatever remains.
  - A stop loss or take profit that fires is a fill of the order holding that bracket. The order first takes the ticket of the order the venue executed the bracket with as its venue order id, and each fill reports under the ticket of its execution.
  - A stop-out fills no exit. Its deal and the venue order that executed it are this trader's by the position they close, whatever magic the venue stamps on them; no order of the trader explains them, so both are left to NT's reconciliation. A stop-out that closes the position takes its stop loss and take profit with it, so its exits report canceled and a cancel of one cancels it; one that leaves part of the position leaves the surviving brackets standing, as the client reads them from the venue's position.
  - A bracket can execute in parts, each part an execution of its own: the order keeps every execution ticket it took, across a restart too, and a later deal of one of them fills that order even after another order took the bracket.
  - An exit order reports once, under the ticket it took last, however many executions the venue records for it, and always as the exit: its own type, quantity and level. Once its bracket no longer holds it, the report carries the volume its executions filled at their average price, and reads filled when they filled the order, canceled when they did not.
  - A pending order bound to a position, a reduce-only stop-limit order, and an exit that expires are rejected before anything is sent: the venue ignores a pending order's position, and its fill would open a new one.
- A submit, modify or cancel follows what the client knows:
  - A known unsent command — `NotSent`, `NotServed` or another hub refusal — is rejected at once with `not sent: …`, without waiting or retrying. Submit emits `OrderRejected`, modify `OrderModifyRejected` and cancel `OrderCancelRejected`.
  - A command the venue may have acted on — a verdict of 10031, `ResponseLost`, a broken answer, an EA gone or a timeout — emits no event and logs one warning. Its venue transactions or NT's in-flight reconciliation settle the order.
  - Reads on command paths and in reports ask once. A deferral rejects the command unsent or raises to NT from the report; reads completing a pushed venue event and the client's startup load honour the API's deferrals until answered or cancelled.
- Fills come from the venue's deals alone, pushed as they happen, once per deal; deals already in the history when the client connects are never emitted, except a stop loss's or take profit's deal no exit order in NT's cache has booked while an exit holds its execution or occupies that bracket. Connect emits those before it returns, and fails naming the deal when it cannot build one, so the next start tries again.
- Past backtest performance does not guarantee live performance. Spreads, slippage, and execution latency differ between backtest and live environments.

---

## Contributing

Pull requests are welcome. Run the test suite before submitting:

```bash
just test
```

New features should include tests. The test suite mocks the MT5 terminal so no live account is needed to contribute.

---

## License

MIT — see [LICENSE](LICENSE) for details.

---

*This project is not affiliated with, endorsed by, or supported by Nautech Systems Pty Ltd or the NautilusTrader project.*
