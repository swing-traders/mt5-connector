# mt5-connector-server

The terminal side of mt5-connector: the hub that carries the terminal's ticks, closed bars and trade transactions and answers the calls the EAs serve, every epoch in true UTC, and the source of the EA and the startup script that run inside the terminal. `mt5-connector-client`, the NautilusTrader adapter, talks to it.

Releases are wheels on the fork's package index, versioned together with the client's; `<version>` is a release's version, the `VERSION` file's value at its tag, the latest listed on the [releases page](https://github.com/swing-traders/mt5-connector/releases):

```bash
python -m pip install --extra-index-url https://swing-traders.github.io/mt5-connector/simple/ "mt5-connector-server==<version>"
```

| Part | What it is |
|---|---|
| `mt5connector.server.ws_server` | the hub, started as `mt5-connector-hub` |
| `mt5connector/server/mql5/` | the EA (`Expert/ticks.mq5`), its startup script (`Scripts/ticks_setup.mq5`) and the MQL5 libraries they include (`Include/`) |
| `mt5connector.server.wire` | the wire vocabulary, copied from the client's `mt5connector.wire` when the wheel is built |

---

## The hub

The hub (`mt5connector.server.ws_server`, port `MT5_HUB_PORT`) is the one endpoint the EAs inside the terminal and the consumers — the client's `HubSession`, one per data and execution client — connect to. Every EA serves one role, set by its chart's template; a consumer subscribes to streams and asks calls. Every frame is binary, encoded and decoded by `mt5connector.server.wire.binary` with the calls of `mt5connector.server.wire.calls`.

| Role | What its EA serves |
|---|---|
| `spawner` | the charts the hub requests |
| `account` | account-wide reads: account and terminal facts, the symbol list, open positions and orders without a named symbol, deal and order history |
| `publisher` | one symbol: its ticks, closed bars and reads, and its commission schedule and trading sessions |
| `history` | one symbol's history: its floors, bars and ticks |
| `execution` | every symbol's trade commands, the account's trade transactions and the outcomes of its requests |

- The hub addresses an EA by its role and symbol, the spawner, account and execution EAs by their roles alone. The first EA to say hello for a role and symbol serves it; the hub answers a later one `duplicate`, closes it, and logs a warning. A refused duplicate's frames are dropped silently.
- The hub keeps no event store and replays nothing: a consumer that reconnects subscribes again and receives what is published from then on.
- A frame the hub cannot handle — text, another version, out of its kind's layout, of a kind its sender's role does not send — is answered with an `error` frame and the connection closed with code 1002, logged as a warning; a frame of an unknown kind is logged and skipped.

### Frames

Every frame is a little-endian header, then a payload of `length` bytes:

| Offset | Field | Type | What it is |
|---|---|---|---|
| 0 | version | u8 | `3`, the paced protocol; any other value is refused, so a peer of an earlier release is refused at its hello |
| 1 | kind | u8 | the frame's kind, below |
| 2 | flags | u16 | an answer's: `1` its result rather than an error, `2` its last part; 0 on every other kind |
| 4 | correlation | u64 | a request's id on a request, its answer, a busy, a receipt and a cancel, 0 on a busy for the whole EA; an op's id on a subscribe, unsubscribe and ack; 0 otherwise |
| 12 | count | u32 | the records a tick frame, a request's arguments or an answer part carries; 0 otherwise |
| 16 | length | u32 | the payload's bytes |

Inside a payload a `str` is a u16 byte count, then that many bytes of UTF-8; a StrEnum member travels as its value's `str`. `MqlTick` and `MqlRates` travel as `StructToCharArray` packs them, 60 bytes each with no padding: `MqlTick` as `<qdddQqId` (`time`, `bid`, `ask`, `last`, `volume`, `time_msc`, `flags`, `volume_real`), `MqlRates` as `<qddddQiQ` (`time`, `open`, `high`, `low`, `close`, `tick_volume`, `spread`, `real_volume`). Every other struct travels as its field sequence:

- each member in the package's field order, as the MQL5 function that reads it returns it: an `*InfoInteger`/`*GetInteger` property — a `bool` as 0 or 1, an enum, a `datetime` in epoch seconds, a `long` `*_msc` in epoch milliseconds, a `ulong` ticket — as an int64, a `*InfoDouble` as a float64, a `*InfoString` as a `str`; `MqlTradeRequest`, `MqlTradeResult` and `MqlTradeTransaction` members travel by the same rule;
- `mirror.py` declares each member's MQL5 type beside it, from the MQL5 reference page its struct names;
- a `SymbolInfo` record travels its `name` first, as a `str` key ahead of its 102 typed members;
- a `SymbolListing` record, `symbols_get`'s, travels a symbol's `name` key and its definition members alone, in `SymbolInfo`'s order: the members `mirror.py` marks `selected` — the symbol's market state, which the terminal refuses for a symbol outside Market Watch — are left out;
- `TerminalInfo` travels without `tradeapi_disabled`, which no MQL5 property backs, and without `community_balance`, which the terminal refuses without an MQL5 community login; a command's `MqlTradeResult` travels alone, without the request the package appends to it.

| Kind | Code | From → to | Payload |
|---|---|---|---|
| `hello` | 1 | EA, consumer → hub | `role` (`ea` or `adapter`); an EA's also its `chart_role` and `symbol` |
| `subscribe`, `unsubscribe` | 2, 3 | consumer → hub | `stream`; for `ticks` a `symbol`, for `bars` a `symbol` and a `timeframe` from `M1` to `W1`; nothing for `trade_transactions` |
| `ack` | 4 | hub → consumer | nothing: the op it acknowledges is the correlation, queued ahead of every frame the op routes |
| `error` | 5 | hub → EA, consumer | `message`, what the hub could not handle; the connection closes after it |
| `wanted` | 6 | hub → a publisher | `symbol`; `ticks` (u8), whether a consumer subscribes to its ticks; then `count` int32 `ENUM_TIMEFRAMES` values whose bars a consumer subscribes to. Sent on the publisher's hello and on every change |
| `open_chart`, `close_chart` | 7, 8 | hub → spawner | `chart_role` and `symbol` of the chart to open, or of the chart out of use to close |
| `chart_opened` | 9 | spawner → hub | `chart_role`, `symbol`: a chart of it is open |
| `chart_failed` | 10 | spawner → hub | `chart_role`, `symbol`, `error` (int32): the open call's MQL5 error |
| `chart_kept` | 11 | spawner → hub | `chart_role`, `symbol`, `positions` and `orders` (int32): the chart stays open for the account's holdings on the symbol |
| `duplicate` | 12 | hub → an EA | `chart_role`, `symbol`: another EA serves them; the connection closes after it |
| `tick` | 13 | publisher → hub → consumers of the symbol's ticks | `symbol`, then `count` `MqlTick` records |
| `bar` | 14 | publisher → hub | `symbol`, `timeframe` (int32 `ENUM_TIMEFRAMES`), one `MqlRates` record, once the bar has closed |
| `bar` | 14 | hub → consumers of the series | `symbol`, `series` (`M1` to `W1`), one `MqlRates` record followed by its close, `time_close` (int64): 68 bytes |
| `trade_transaction` | 15 | execution EA → hub → consumers of `trade_transactions` | the `MqlTradeTransaction`, `MqlTradeRequest` and `MqlTradeResult` records one `OnTradeTransaction` call receives |
| `server_time` | 16 | every EA → hub | `symbol`, the EA's own; `trade_server`, `current`, `gmt` (int64); `connected` (u8) |
| `commissions` | 17 | publisher → hub | `symbol`; `ret` and `last_error` (int32) of its `SymbolInfoCommissions` call; a u16 rule count, each rule its `currency`, its five enum fields by their `EnumToString` names and a u16 tier count, each tier its `mode` and `volume_type` by name, `value`, `min_value`, `max_value`, `range_from`, `range_to` (float64) and `currency` |
| `sessions` | 18 | publisher → hub | `symbol`; then `quote` and `trade`, seven days each, Sunday first, each a u16 session count and each session its `from` and `to` (int32 seconds from the broker day's 00:00); then `last_error` (int32) |
| `request` | 19 | consumer → hub → EA | `call` (u16), then `count` arguments, each its index in the call's arguments (u8, ascending) and its value; hub-only arguments follow the EA's and are never forwarded |
| `answer` | 20 | EA → hub → consumer | `part` (u32), `last_error` (int32); a result's `count` records; or an error's `kind` (u8), `message`, and for a deferring kind `retry_after_ms` (u32) |
| `busy` | 21 | EA → hub → consumer | `bound_s` (u32): the EA is about to wait on the request at most that long; under correlation 0, the whole EA is about to block at most that long — in an MT5 call, a pacing sleep or row construction |
| `chart_status` | 22 | spawner → hub | `count`, `capacity`, `refused_at` (u32): listed charts plus unlisted pending teardowns, `CHARTS_MAX`, and the count at the terminal's last 4105 refusal (0 when cleared) |
| `receipt` | 23 | consumer → hub → EA | `part` (u32): the consumer took that answer part; the hub relays it under its own request id as the EA's credit for the next part |
| `cancel` | 24 | consumer → hub → EA | nothing: the consumer withdraws the read; the hub relays it under its own request id |

### Calls

Each call is a row of the registry in `wire/calls.py`, served by the EA of its role, or by the hub:

| Call | Code | Served by | Arguments | Answer | Deadline |
|---|---|---|---|---|---|
| `account_info` | 1 | account | — | `AccountInfo` | read |
| `terminal_info` | 2 | account | — | `TerminalInfo` | read |
| `symbols_get` | 3 | account | `group` | `SymbolListing` rows | read |
| `symbol_info` | 6 | publisher | `symbol` | `SymbolInfo` | read |
| `symbol_info_tick` | 7 | publisher | `symbol` | one `MqlTick` | read |
| `positions_get` | 8 | publisher when `symbol` is named, account otherwise | `symbol`, `group`, `ticket` | `TradePosition` rows | read |
| `orders_get` | 9 | publisher when `symbol` is named, account otherwise | `symbol`, `group`, `ticket` | `TradeOrder` rows | read |
| `history_orders_get` | 10 | account | `date_from`, `date_to`, `group`, `ticket`, `position` | `TradeOrder` rows | read |
| `history_deals_get` | 11 | account | `date_from`, `date_to`, `group`, `ticket`, `position` | `TradeDeal` rows | read |
| `submit` | 23 | execution | `symbol`, `magic`, `comment`, `side`, `kind`, `volume`, `price`, `trigger`, `expiry`, `deviation` | `CommandResult` rows | command |
| `close` | 24 | execution | `symbol`, `magic`, `comment`, `position`, `side`, `volume`, `deviation` | `CommandResult` rows | command |
| `bracket` | 25 | execution | `symbol`, `magic`, `position`, `slot`, `generation`, `sl`, `tp` | `CommandResult` rows | command |
| `modify` | 26 | execution | `symbol`, `magic`, `ticket`, `kind`, `price`, `trigger`, `expiry` | `CommandResult` rows | command |
| `cancel` | 27 | execution | `symbol`, `magic`, `tickets` | `CommandResult` rows | command |
| `copy_rates_range` | 13 | history | `symbol`, `timeframe`, `date_from`, `date_to`; hub-only `source` | bars | history |
| `copy_ticks_range` | 15 | history | `symbol`, `date_from`, `date_to`, `flags`; hub-only `source` | `MqlTick` rows; `ea_error` for a tick-era minute holding a positive-volume bar and no tick | history |
| `ranges` | 17 | history | `symbol`; hub-only `source` | `maxbars`, `first_tick`, `claimable_through` (int64), `resync_failure` (str), then each floor held: `series`, `floor`, `measured_at`, `generation` (int64) | history |
| `outcomes` | 18 | execution | `symbol`, `request_ids` | per request id the symbol's outcome ring holds, the `MqlTradeTransaction`, `MqlTradeRequest` and `MqlTradeResult` of its `REQUEST` transaction, back to back | read |
| `commission_schedule` | 19 | the hub | `symbol` | the schedule, laid out as a `commissions` frame's after its symbol | read |
| `trading_sessions` | 20 | the hub | `symbol` | the sessions, laid out as a `sessions` frame's after its symbol | read |
| `symbol_margin_rate` | 21 | publisher | `symbol` | sixteen doubles: initial and maintenance rate for `BUY`, `SELL`, `BUY_LIMIT`, `SELL_LIMIT`, `BUY_STOP`, `SELL_STOP`, `BUY_STOP_LIMIT`, `SELL_STOP_LIMIT`, in that order | read |

- Arguments travel by their wire types: integers as int64, strings as `str`, a time as int64 epoch seconds, a double as float64, `request_ids` as a u32 count and each id as a u32, `tickets` as a u32 count and each ticket as a u64. An intent's `side`, `kind` and `slot` are the int64 values of `push_wire.py`'s `CommandSide`, `CommandKind` and `CommandSlot`; a value no member has is a frame the hub cannot handle. A required argument missing, an argument out of the call's order or of the wrong type, or a history query in none of its call forms is a frame the hub cannot handle; a session refuses it before sending. A bar read of a timeframe no series serves is refused too.
- `last_error` is the MQL5 `GetLastError()` the EA read after the call, folded into every answer; the hub's own answers carry 0, but for a chart the spawner failed to open, which carry the error its `chart_failed` named.
- `symbol_margin_rate` reads each order kind with `SymbolInfoMarginRate`; a failed read fails the call with its terminal error.
- A result of rows travels in parts, numbered from 0, the last flagged; an EA's part carries at most 1,000,000 result bytes, which keeps its frame within the hub's 1 MiB message limit. One part of a request is in flight at a time, whatever the answer's size: the EA sends the next part only on the hub's credit, which the hub sends once its write of the part to the consumer has completed and the consumer's `receipt` of it has arrived, in either order. An EA's part sent before the one ahead of it is confirmed, and a consumer's receipt of a part not yet passed on, are frames the hub cannot handle; a repeated receipt, or one for a request no longer pending, is dropped. A request whose part awaits confirmation has no deadline, is held by no busy and delays no other request: a consumer may hold a part as long as it stays connected. The hub settles a request once its last part is confirmed, and still delivers a last part its EA sent before leaving. A history EA answers `ranges` in one part: the terminal's `maxbars` (int64), the first real tick's time `first_tick` (int64, broker seconds, zero where none exists), then, for each series it holds a floor of, the series' timeframe (int32; 0, `TICK_TIMEFRAME`, for the ticks) and its floor (int64, broker seconds). An answer naming a timeframe no series serves, or one twice, is a frame the hub cannot handle.
- The order intents are the connector's own command contract, never the package's request: each names what it acts on by the id that identifies it exactly — a pending order by its order ticket, a position by its identifier, a stop or target by the exit id `{position}-{SL|TP}-{generation}` — and never carries a position ticket. `expiry` is true-UTC epoch seconds, 0 good till cancelled; `sl` or `tp` 0 clears that level. Each answers `CommandResult` rows, one per venue action, a `cancel` one per ticket in the order named: the `MqlTradeRequest` the execution EA sent or built, MT5's `MqlTradeResult`, and the int32 `GetLastError()` the send left, 0 when sent. A row with retcode 10008 and its `request_id` means sent; the venue's verdict arrives as the `REQUEST` transaction carrying the same `request_id`. Every other row is MT5's refusal, its retcode or runtime error. The execution EA keeps the last 1,000 `REQUEST` transactions of each symbol, and `outcomes` answers those of the request ids it is asked of the symbol; an id it no longer holds is absent from the answer.
- `ranges` answers, in true UTC, beside the terminal's `maxbars`, every floor the hub holds for the symbol: each floor of the history EA's latest `ranges` answer, kept with the time the hub learned it and a generation that steps whenever its value changes or it returns after an answer that omitted it. A series with no rows is in none. `commission_schedule` and `trading_sessions` answer the latest relay of the symbol's publisher.

### Every request ends

Every request is answered once, by a result or an error, and nothing comes after it:

| Error | Answered by | `retry_after_ms` | When |
|---|---|---|---|
| `syncing` | EA, hub | yes | a history request its EA has not settled; a server-synced history request whose symbol's re-sync is due and not done; any history request while its symbol's months are deleted for re-sync; or a commission schedule or trading sessions not yet relayed |
| `not_ready` | hub | yes | a read while the broker clock is not verified |
| `no_publisher` | hub | yes | a read no EA serves by role and symbol, `outcomes` with no execution EA included: its chart is requested from the spawner and the request answered at once |
| `not_served` | hub | no | a command the hub cannot execute now: the broker clock is not verified, or no execution EA serves — none connected, its chart failed, its keepalive expired and the hub dropped it, or it is under an EA-wide busy; the execution chart is still requested |
| `invalid_window` | hub, EA | no | a history window starting after it ends or after the terminal's time: the hub judges the true-UTC window asked, the EA the broker bounds it is sent |
| `overflow` | hub | no | the consumer has `MT5_HUB_PENDING_BOUND` requests pending, or the EA's outbound queue is full |
| `ea_gone` | hub | no | the EA left — a close, or its pong overdue — with the request pending |
| `timeout` | hub | no | the EA answered nothing by the call's deadline; logged as an error, and a later answer dropped with a warning |
| `cancelled` | EA | no | the EA's answer to the hub's cancel of a read it still holds, at once for a queued or parked read and at the running history request's next wait; the hub keeps it, ending the read, and passes it to no consumer; for a read not cancelled it is a frame the hub cannot handle |
| `ea_error` | EA, hub | no | the EA could not perform the call, its MQL5 error the answer's `last_error`; or the spawner failed to open the chart the call needs, or the last relay a hub-answered call reads was refused |

- The deferring kinds carry `MT5_HISTORY_RETRY_SECONDS` as `retry_after_ms` when the hub answers them, 1000 ms by default; the EA's deferrals also carry 1000 ms. A session's `deferring` asks again after that delay until it is answered otherwise or its caller cancels.
- A command is served now or refused now, never deferred, held or handed to a busy EA: one for an execution EA under an EA-wide busy is refused `not_served`. Every order intent goes to the login's execution EA whatever the state of its symbol's publisher, whose chart is no prerequisite. `not_served` guards a state normal trading does not reach: the spawner opens the execution chart at its hello, and `/health` waits for it. A command refused is refused unsent at once; the execution EA connecting later never replays it. No order is refused for an earlier order's verdict outstanding, on any symbol.
- A call's deadline is its row's `Deadline`, a protocol constant of `calls.py` that binds the hub and the session alike, counted from the moment the request is sent:

  | Deadline | Constant | Calls |
  |---|---|---|
  | `read`, 5 s | `READ_DEADLINE_S` | every read |
  | `command`, 1 s | `COMMAND_DEADLINE_S` | a command's sent answer |
  | `history`, 900 s | `HISTORY_BUSY_S` | every history request — `ranges` and both reads — so that one queued at a history EA outlasts the requests run before it |

- A `busy` moves the request's deadline to its bound plus 10 s (`BUSY_MARGIN_S`) from its arrival, holds off the EA's keepalive as long, and is passed on to the consumer.
- A `busy` under correlation 0 holds the whole EA until its bound plus 10 s from its arrival, logged as `the <role> EA for <symbol> is busy for up to <bound> s`: every request pending on the EA and every request sent or credited to it meanwhile takes the hold's end as its deadline, its consumer is sent a `busy` under its own id, and the EA's keepalive waits for the hold's end; a request whose part awaits confirmation waits on its consumer and is neither held nor told. The EA's next frame of any kind, an answer part included, or its pong ends the hold, and a later busy replaces it; each request still pending when it ends waits its call's deadline from then, whatever `busy` it was given before.
- A request has at most one `busy` queued unsent toward its consumer: a later one moves its end, and it carries what is left of that end when it is sent.
- A consumer cancels a read with `cancel`: the hub settles it with no answer, drops its part and busy still unsent, lets a write already started finish, and tells the EA once while the EA still produces it; a credit for it not yet written to the EA becomes that cancel. The hub holds the read until the EA answers the cancel `cancelled` or sends its last part, which then ends any first download the read belonged to. A part crossing the cancel reaches no consumer, but the hub still takes what it tells the hub itself: a `ranges` answer's floors and the end of the symbol's first download. A consumer that leaves cancels its reads the same way. A command is never cancelled. A hold that ends with nothing from the EA answers its requests `timeout` and fails the EA's overdue pong as below.
- The session waits each request 5 s past the hub's deadline, so the hub's `timeout` reaches it first, counted again from each part it confirms. It confirms each part as it takes it and hands its caller the joined result; a read its caller cancels is cancelled at the hub, not awaited. The session numbers its own requests and keeps no record of a cancelled one: an answer or part to a request it asked and no longer holds, ended or cancelled, is dropped, and one to a request it never asked fails every request in flight as a protocol error.
- The hub never waits on an EA inside a consumer's request: a request sent is a pending entry with its deadline, its answer passed on when it arrives, in any order the EA answers.
- A consumer that leaves cancels its reads as above; its commands stay pending on the execution EA, their answers dropped.

### History

The terminal answers a history request with whatever it has synced, substitutes the nearest data it has, and answers a range it cannot serve with the same emptiness as one that has no data. So the history EA brings the terminal to its symbol's full picture before it answers anything: an empty stretch it then answers is a hole in the venue's history, and a request the terminal has not settled within the history bound is `syncing`, asked again by the consumer.

Every history request states its source requirement through the optional int64 `source`: `0`, `SERVER_SYNCED`, is the default when absent; `1`, `TERMINAL`, accepts anything the terminal holds, including its live recording. It occupies argument index 4 on both window reads and index 1 on `ranges`, and is removed before the request reaches the EA. Unknown values refuse the frame.

A server-synced read receives `syncing` while its symbol's re-sync is due and unfinished. A terminal read starts no re-sync and is routed except from the re-sync's chart-close decision until the pass's month reads confirm the months present again; it can read while the pass awaits running reads or verifies restored data. While the re-sync owns the close, both sources receive `syncing`, without sending a read to the closing EA or requesting a chart reopen. Both sources answer the same rows and ranges fields. Catalog writers use the default and claim only certified whole days; the data client's history requests explicitly use `TERMINAL`.

- **The full picture first.** The first history request a history EA serves — `ranges`, a bar read or a tick read — brings the terminal to its symbol's full picture before anything is answered: the bar store downloaded to the server's first date, every bar series' floor measured, the whole tick history synced, and the first real tick and the spread floor read. On a fresh volume that request waits for the bar store and the whole tick history, minutes for a CFD and possibly hours for a symbol with a long tick history, answered `syncing` at each bound and asked again while the measurement goes on.
- **One measurement per series.** A bar series is measured once its frame reaches the store's first date or the terminal's `MaxBars`, so a frame cache cut short never floors it; a frame the terminal will not build that far fails the request. Its floor is the first of its first two rows one period apart, whatever rows lie before them; a daily or weekly series' floor is its first row. A series holding no such pair is empty history: answered with no rows, without a read, and in no `ranges`. A floor stands for the history EA's life, but a capped series' — one holding more bars than the terminal's `MaxBars`, whose oldest bars the terminal trims as new ones form — is measured at every request, and may answer from one period after its floor when a minute turns between the two.
- **A stalled store**, one whose first date stands still across three deep reads short of the server's first date, is measured from where it stopped; the history chart's next life measures it again.
- **The quote floor**, the tick series' floor `ranges` reports, is the earlier of the first real tick and the spread floor: the first M1 bar from the M1 floor on that records a spread.
- **The era spread rule.** Each minute of a tick read from the spread floor on, before the first real tick's minute, whose M1 bar the terminal holds is answered with the ticks MT5's "Every tick" mode generates from that bar, by the fitted rules ([The EA](#the-ea)), with the bar's own spread, zero included. Where the server holds no real ticks, the generator extends to the window's end. At or after the first real tick's minute, a positive-volume M1 bar with no tick of any kind fails the read with `ea_error` naming the minute. A minute holding any real tick is answered with the venue's ticks, unchanged.
- **Every history read is served on the history chart** by blocking reads, one request at a time, busy to the hub between calls and during row construction under one bound. A bar read settles when two identical calls agree, a tick read when a call answers without a loading error; a read not settled within the bound answers `syncing` and is asked again.
- A bar read names its timeframe from `M1` to `W1`: a month has no fixed period, so `MN1` is refused.
- A window that starts after it ends, or after the terminal's time — the latest server-time sample, advanced by its age — is answered `invalid_window` by the hub, judged in true UTC before the window is widened to its broker bounds.
- A window about a clock change is read in the broker window holding every stamp that reads into it — a skipped hour's stamps read at the offset before the change, a repeated hour's at either pass — and answered with those stamps alone.
- Every bar an answer carries and the hub pushes carries its close, `time_close`, in true UTC: a frame on the broker day's grid, H2 to W1, closes at the next grid open on the broker's clock, an hour more or less than its period across a clock change; a finer one a period of real time after its open. Of two bars of a series that open at one true-UTC second — about a spring change, one stamped in the hour the broker's clock skips and the one after it — the first is answered and pushed, and the other dropped with one warning per such hour.
- The terminal answers a range spanning more than `maxbars − 11` periods with nothing, so a longer bar window is read in spans within that, `maxbars` read from the terminal.
- Every bar must lie on its timeframe's grid, or the read fails naming the row; ticks must not go back in time.

The hub re-syncs only symbols whose history has been read: those tracked from their first routed history request or held in the re-sync record, including a terminal read of a listed store answered with data. A tick store alone never starts a re-sync, opens a history chart or has its files deleted, including when present at hub startup. Eligible symbols' tick stores are re-synced at start once the broker clock is verified and the spawner is connected, daily at `MT5_RESYNC_HOUR`, and when a new store appears. Every symbol progresses independently through the same dispatch path. A broker month is due without a verified download, after another broker day of that month ends, or when its recorded file is missing. A due symbol's running reads finish, then the hub closes its history chart at once and deletes the due month files. It reopens after `MT5_RESYNC_REOPEN_SECONDS` from that chart's actual close; a chart closed that long before dispatch reopens immediately after deletion. The fresh EA's measurement downloads missing months. Publisher charts and the terminal keep running.

The close anchor is the serving history EA's disconnect under a close the hub requested. An EA lost with no close pending leaves its chart open and is re-requested while in use, including during a re-sync. An unexpected history EA departure fails its running re-sync attempt, between reads included; a history chart-open failure does so in any stage. A due machine whose chart is in use, or has been used since it was last closed, while no EA serves it uses the chart, sending its open again, until its hello or the spawner's failure, however long the spawner is away; it then closes the served chart and counts the wait from its resulting disconnect. The re-sync's reads are uses of its history chart: while the spawner's last answer for that chart is a failure, a read is not sent and its open is sent again, and the attempt fails only on a failure the spawner answers. While a re-sync runs, its history chart opens only through these uses.

Each deletion, including an attempt's wait for a previous deletion worker, has the history request bound `HISTORY_BUSY_S`. A timeout fails that attempt.

The terminal can write a deleted month back from memory during the wait. Once the wait ends, the hub deletes any written-back due month again before reopening, so a month is recorded only if absent immediately before the reopen and present after the check. After measurement the hub reads every due broker month with `copy_ticks_range` and `COPY_TICKS_ALL`, from its first second through the last completed broker day, capped at the month's end. A month with no completed broker days needs no data read; its file-restoration check still applies. Each read uses the ordinary history busy bounds, request deadline and part credits; the hub discards its rows after consumption. It requires each due month file to be present before proceeding, and a missing file fails the attempt. After all due months are present, the hub makes one check of the newest due month's ended broker days' M1 bars and the last positive-volume bar's minute of INFO ticks; an empty set of such bars passes without a tick read. A measurement answering `syncing` is asked again after its delay, without spending an attempt. A failed check closes the chart at once and repeats deletion, wait and measurement, at most three attempts. The latest failure names the month in `ranges.resync_failure`; a later successful pass clears it. A failed symbol retries on the next scheduled day or after a restart.

The verified downloads and latest outcome live in `Bases/.mt5-connector/resync.json`, written to a temporary file and renamed. Each symbol holds `months`, `outcome`, `month` and `reason`, and a new store's `synced_through`. A verified month is stamped at the fresh EA's hello, when the download began, rather than its later verification. A crash before recording leaves that month unverified; a later pass's full sync can restore it and record it. Floors are learned again after a restart. Store listing, deletion and persistence run off the serving event loop.

The hub tracks a previously storeless symbol's first download from its first routed history request until its first result. It does not examine the symbol while that download is pending, even when its month files have appeared. An EA's `syncing` holds it for twice `MT5_HISTORY_RETRY_SECONDS` after the last pending request, so a re-ask joins the same download. Its history chart stays in use throughout the download and that hold. Other failures and an expired hold record nothing and release any store already listed for a full re-sync; a consumer disconnect leaves its request pending and does not lose the result. A store already present before the first history read has no first-download evidence. A server-synced read starts its full re-sync on that read. A terminal read records the symbol once its history EA answers with data, with no certified month and no `synced_through`, starting and awaiting no re-sync; the next scheduled pass re-syncs it in full once, and daily from then on. A refused, deferred, failed or unanswered terminal read records nothing.

The first completed tick download records `synced_through`. Every month that ended before it is kept as server data, including a file listed later; only months touched since are re-synced. A first `ranges` with no real tick records nothing and keeps its zero edge. A later read of a still-storeless symbol is tracked as a first download again. A server-synced `ranges` with a real first tick whose store is not listed yet answers `syncing` naming its creation.

A tick store appears with its first `.tkc` file; an empty symbol directory is not a store. An eligible symbol's changed month listing is examined again even within the same scheduled day.

A running re-sync owns its months until it ends; months becoming due meanwhile start a new re-sync immediately afterwards.

`ranges.first_tick` is the first real tick's true-UTC second, zero where none exists. `claimable_through` is an exclusive UTC-day edge: ended days wholly before that tick era are claimable, and a day in the era is claimable only when every broker month containing it was verified after the broker day containing its last instant ended. Claims form a prefix, so an unverified month holds back its days and every later day. A UTC day crossing a broker month boundary needs both months verified. A symbol with no tick store answers zero. Ordinary history reads use the terminal's available rows and delete nothing; consumers claiming finalized days use this edge and refuse a nonempty `resync_failure`.

### Clock and true UTC

- Every epoch reaches a consumer in true UTC, and an EA on the broker's clock that `MT5_BROKER_TZ` and `MT5_BROKER_OFFSET_HOURS` set — New York plus seven hours by default — the hub converting by the era of each instant: every epoch field of a published frame and of an answer's records, every time argument of a request and a trade request's `expiration`. A zero epoch stays zero. An epoch in the broker's repeated hour reads as its first occurrence and one in its skipped hour at the offset before the change, with one warning per such hour. Every bar reaches a consumer with its close; of two bars of a series that open in one true-UTC period, a stream and an answer alike pass the first and drop the other, with a warning.
- The hub verifies the broker clock against `server_time` samples from every serving EA, at any hour, market open or closed: a sample fresh for `MT5_CLOCK_SAMPLE_MAX_AGE_SECONDS`, from a terminal connected without a break for that long, its trade server within 120 s of the hub's clock, measured again every `MT5_CLOCK_CHECK_SECONDS`.
- The terminal extrapolates the trade server's time from the clock it shares with the hub, so the comparison checks the offset the terminal learned from the trade server against the broker clock's schedule, whatever the host's clock reads.
- Until a sample verifies it the hub answers reads `not_ready` and commands `not_served`. No verification by `MT5_CLOCK_BOOTSTRAP_SECONDS` after start, and a sample the clock contradicts, are logged as critical and leave the gate shut; the hub keeps serving, and a later verifying sample opens it.
- `GET /health` on the hub's port answers HTTP 200 while the spawner, account and execution EAs are connected, the latest sample is fresh and the clock verified. Otherwise it answers HTTP 503 naming why; a missing account or execution EA is named as "no account EA is connected" or "no execution EA is connected". Another method answers 405.
- Its body carries `spawner`, `account` and `execution`, whether each is connected; `clock`, the verification's `symbol`, `trade_server`, `current`, `gmt`, `skew_s` and `offset_s`, or null; `sample_age_s`; `bootstrap_missed`; `in_flight`, the requests pending; and `pending`, each EA's `role`, `symbol` and `requests` pending.
- `chart_count` is the spawner's last reported count of listed charts plus pending teardowns not still listed, null before its first report and after its departure. `chart_limit_refused_at` holds the count at a native 4105 refusal, 0 when cleared and null without a spawner report. `chart_limit` is true when the count reaches capacity or that refusal stands; it clears below its count or once `ChartOpen` makes a chart, and gates no open. Reports arrive at each relay and after every open result. Reaching capacity leaves a healthy hub at 200; it does not change the clock or connection checks.
- The spawner's hello requests the account and execution charts on its own symbol. Both charts stay open past the idle period and are requested again if their EAs leave. Account reads defer until the account EA says hello. An order with no execution EA is refused `not_served` at once with no retry delay, and its chart is requested.

### Streams, charts and relays

- A publisher's ticks and bars of its own symbol, and the execution EA's transactions of every symbol and of none, reach the consumers subscribed to them; a publisher's frame of another symbol is dropped with a warning. A transaction from any EA but the serving execution EA is a frame the hub cannot handle.
- A consumer's frames wait in a queue of at most `MT5_HUB_CONSUMER_QUEUE_BOUND`; the frame that finds it full closes that consumer with code 4008, and the rest are served on. An EA's frames wait in one of at most `MT5_HUB_EA_QUEUE_BOUND`: a request that finds it full is answered `overflow`, any other frame closes the EA with code 4008.
- The hub pings every connection every 10 s, one ping outstanding at a time. A pong 30 s overdue, or overdue past a later `busy` bound or the end of the EA's current hold, fails the connection, the ping's 30 s counting again from a frame that ends a hold: its requests are answered `ea_gone` at once and the hub drops it within its 10 s close timeout. A peer that stops reading while the hub has frames queued to it holds back the ping and the close frame.
- **Charts.** A subscription to the ticks or bars of a symbol no publisher serves, a request for a role and symbol no EA serves, and an EA going away while its chart is in use each use that chart. Every use of a chart no EA serves sends the spawner `open_chart`, and the idle sweep sends it again for each such chart still in use; nothing is sent while no spawner is connected, and the spawner's hello requests only the account and execution charts, which are in use while a spawner is connected, so the idle sweep sends their opens again until their EAs say hello. The spawner answers `chart_opened` or `chart_failed`, and the chart's EA saying hello serves it. Reads meanwhile get the existing `no_publisher` deferral, and commands get the existing answer for a chart not yet open. A `chart_failed` is kept, with a warning, as the chart's last failure until the spawner's next answer for it or its EA's hello: while it stands, a read needing that chart is refused `ea_error` carrying the MQL5 failure and a command is refused `not_served`, each use still sending `open_chart`. These refusals end a consumer's deferral loop.
- **Idle charts.** A chart is in use while a consumer subscribes to its publisher's ticks or bars, a request waits on its EA, a running re-sync holds its history chart, and for `MT5_CHART_IDLE_SECONDS` after its last use: a request or a subscription naming it, its EA's hello, the spawner's `chart_kept`. The hub tells the spawner to close a chart out of use for that long, as `close_chart`, and holds the close pending until `chart_kept`, which counts the chart in use for another period, or until the spawner's connection ends; the spawner's own chart never closes.
  - The same holds for a chart the hub asked for whose EA never said hello: out of use for that long, it is closed, withdrawing any open the spawner holds, and a later use asks for it again.
  - An EA leaving a chart out of use has the chart closed at once; one leaving a chart in use has it requested again. Under a pending close, the running re-sync alone does not request it again; another use must hold it.
  - A hello while the close is pending is no use, since the terminal drops a closing chart's EA's socket before it unloads the EA, which says hello again in between; the EA's disconnect leaves the close pending.
  - The hub logs each close dispatch and acknowledgement by role and symbol. A chart's EA departure or `chart_kept` acknowledges its close; these hub timestamps define the pending interval independently of the buffered terminal journal.
  - A close pending 30 s is sent again, with a warning, while an EA serves the chart out of use, and ends once no EA serves it or the chart is in use again.
  - The re-sync's own close is sent and renewed by its due machine, never by the idle sweep. A closing EA that returns puts the machine back in `DUE`. The pending close survives a spawner reconnect and ends when the machine reopens or ends.
- **Relays.** The hub takes every `server_time` sample of a serving EA naming its own symbol into its clock gate, and drops one naming another symbol with a warning. It keeps each publisher's latest commission schedule and trading sessions under its own symbol, or why they were refused, until a later one is accepted:
  - a schedule or sessions frame naming another symbol than its publisher's is refused, and so are sessions holding a session with a negative second or one that does not end after it starts, a `to` of 0 ending at midnight;
  - a schedule naming a member its field's enum lacks never decodes: it is a frame the hub cannot handle.

### The EA

The EA, `ticks.mq5`, is one program in five roles, the `Role` its chart's template sets, and every frame it sends and reads is binary. A history EA reads its symbol's history itself, in its own thread.

- Its half of the protocol is `Include/hub_wire.mqh`, which the image's build writes from the installed wheel's wire inventory with `python -m mt5connector.server.mql5gen <path>`: the header's constants, the frame, error and call codes, the chart roles, the calls each role serves with their arguments, the history's busy bound, the correlation of a busy for the whole EA, the retry delay, the span margin, the bar series with the table of their timeframes and the timeframe the ticks' floor travels under, and a writer of every struct an EA sends — and a reader of the trade request — each member read by the MQL5 property `mirror.py` names for it, in the inventory's order.
- A writer reads each property by the overload that answers whether the read succeeded; `AccountInfo*` and `TerminalInfo*` have none, so the error a read of theirs leaves decides. A read that fails writes nothing and the writer reads on, collecting every property that failed, the first `HUB_PROPERTY_FAILURES_MAX` (128) by name, and then fails.
- `Include/hub_codec.mqh` packs and reads the fields: little-endian numbers, a `str` as its u16 byte count and UTF-8 bytes, `MqlTick` and `MqlRates` by `StructToCharArray`, whose 60-byte packing the EA checks at start, failing its init otherwise.

What it does inside the terminal:

- **Every EA** discards queued and answering history, account and outcomes requests at each new hello, since their ids belong to the connection that left. It says hello with its role and symbol. At initialization it creates a temporary terminal global named `mt5c|<chart id>|<symbol>` holding its role code; a name longer than 63 characters or a failed creation or set fails initialization. It deletes the marker at deinitialization; temporary markers die with the terminal. It also writes its role in the chart's comment for the GUI, `ticks publisher` for a publisher. It reads the hub on its timer, every `PollMilliseconds`, and on every tick, so the vendored library answers the hub's pings and acknowledges a close. While disconnected it reconnects every `ReconnectIntervalSec` on `TimeLocal()`, and a publisher publishes no ticks or bars until the reconnected hub wants them again.
- A newly wanted tick stream records its cursor without a cache read. Its first count runs in the push step after the drain has served every queued read and command; a cold count can synchronize for 45 s, under an EA-wide busy.
- **Requests** are answered once each, under their correlation id: a result's records in parts as [Calls](#calls) lays them out, each part carrying the `GetLastError()` the call left; or `ea_error` with the error the call met. A publisher drains and serves every request at once before its pushes. The execution EA's drain reads every request in order and sends each order intent at once, waiting on no other verdict; it queues `outcomes` reads, as the account EA queues every request, and each prepares the oldest request not yet prepared per timer pass, after the drain, beside any answer awaiting its credit. Each part after an answer's first goes out on the hub's credit, at most one part per timer pass, taking turns among the answers whose credit stands; a request served at once sends its first part at once. A cancel frees a queued request at once. A history request is answered once the symbol is measured and its reads settle, as below.
  - A call its role does not serve, and a `group` filter, are answered `ea_error` with `ERR_FUNCTION_NOT_ALLOWED` (4014); arguments out of the call's layout with `ERR_INVALID_PARAMETER` (4003).
  - A property of a record that cannot be read fails the call: `ea_error` naming the record — the symbol, or the position, order or deal by its ticket — and every property of it that failed, each with its MQL5 error, the first one's error the answer's `last_error`. `symbols_get` fails whole on one symbol whose definition it cannot read.
  - The account EA serves `account_info`, `terminal_info`, `symbols_get` and deal and order history. A publisher serves `positions_get`, `orders_get` and `symbol_margin_rate` when their arguments name its symbol; position and order reads without a symbol use the account EA. A `ticket` names the order or the deal itself; one the history does not hold answers no record, the selection's error its `last_error`.
  - A publisher serves `symbol_info` and `symbol_info_tick` of its own symbol; the execution EA the order intents and `outcomes` of every symbol; a history EA `ranges`, `copy_rates_range` and `copy_ticks_range` of its own, and nothing else. A `symbol_info` of a symbol `SymbolExist` denies is answered `ea_error` with `ERR_MARKET_UNKNOWN_SYMBOL` (4301).
- **History.** A history EA serves its symbol's history in its own thread, and its reads wait; no read of a publisher's waits on a download:
  - The requests run from the EA's timer, oldest first, one at a time; an answer awaiting its credit does not hold the next run. A cancel frees a request not running at once, and the running one at its next wait, and answers it `cancelled`; one already answered in full is no longer held, and its cancel goes unanswered. While it builds rows between calls, the EA sends a 35-second busy for the whole EA — two 10-second renewals and the margin — before the first row after any other frame and again every 10 seconds, from inside the building loops; each one ends the hold before it.
  - Every busy an EA sends is for the whole EA. Immediately before every blocking MT5 call, in every role, the EA sends one with that call's bound, so requests it has not yet read and its keepalive are held as well: 180 seconds for `CopyTicks`, `CopyTicksRange`, `CopyRates`, `iTime`, `iBarShift` and the history selections; 30 seconds for `ChartOpen`, `ChartSymbol`, `ChartClose` and `SymbolSelect`; 16 seconds for each history pacing sleep. `Bars`, `SeriesInfoInteger`, `ChartApplyTemplate`, `GlobalVariable*` and the terminal's local reads send none; between calls the hub's ping and the EA's pong prove it alive.
  - Busy bounds protect one blocking call and its queue; they do not change the overall history attempt. A request makes no call once 900 seconds have passed since its run began, and answers `syncing` then, whatever a call that returned past that attempt's bound read.
  - A read is one call to the terminal, made again at most once a second while it answers loading — −1 with no error, or error 4401 or 4403; 0 rows with no error is a settled empty window, a hole. A tick call can wait 45 s. A bar read's answer stands once the identical call, made at once, answers the same rows; an answer with another error is `ea_error` for bars and `syncing` for ticks. After every call the EA reads the hub, so its pings are answered and new requests are queued; the EA is single-threaded, so while a call waits nothing else of it runs. A read stops on the chart closing, the program stopping or the hub connection lost.
  - **The measurement.** One blocking read of 1970-01-02 on the broker's clock, never judged, starts the bar store's backfill, and the EA waits a second at a time until `SERIES_TERMINAL_FIRSTDATE` reaches `SERIES_SERVER_FIRSTDATE`; a first date standing still 30 turns is read deep again, and three deep reads without a movement settle the store where it stopped.
  - Each bar series is then built to the store: a frame is built once it holds `maxbars` bars or its first date reaches `SERIES_TERMINAL_FIRSTDATE`, read again until it answers. A frame short of both — absent, or a frame cache cut shorter than the store — is asked by a read before any history and polled; its first date standing still 30 turns is read again, and three such reads without a movement fail the request, naming the frame's first date, the store's and the reads. Each built series is walked forward from its first available row, a day of bars by position per read, each read anchored by time with `iBarShift`, to its first two rows one period apart. A capped series starts at position `maxbars − 1`. The walk over M1 from its floor finds the first bar recording a spread, the forming bar untested.
  - After every bar series is measured, the first tick is found by calendar-month `CopyTicksRange` windows from the server's first date. A nonempty settled window supplies it; an empty successful window advances to the next month. Error 4403 repeats the same window after the call spacing; two consecutive 4401 answers to the same first-tick window establish an empty month. An empty current month leaves the first tick at zero. Empty months are summarized in the walk's log; loading and nonempty reads retain their individual timing lines. Other tick reads keep their ordinary settlement rules.
  - `copy_rates_range` and `copy_ticks_range` follow the rules of [History](#history) over the broker bounds the hub sends: a window that starts after it ends, or after `TimeTradeServer()`, is `invalid_window`; a window wholly before its series' floor, or of an empty series, is answered with no rows without a read; any other is read from the floor on, a bar window in spans within the cap.
  - A tick window's whole minutes are read first. Each minute from the spread floor on and before the first real tick's minute whose M1 bar the terminal holds is answered from that bar, read with `CopyRates` in spans within the cap, as the ticks MT5's "Every tick" mode generates from it, merged in time order with the real ones. Where no real tick exists, generation extends to the window's end. Inside the tick era, a positive-volume bar with no tick of any kind — judged by a read of every kind where the request selects fewer — fails the read naming its minute. The generator follows rules fitted to the strategy tester's output, a pure function of the bar, so the same bar always yields the same ticks:
    - its inputs are the bar's open, high, low and close in points, its tick volume `V`, its spread, and its direction: rising for a close above the open, falling below it, and a doji the opposite of the last bar at or before it whose close differs from its open — read back from the window's start, a week of M1 bars at a time, where the window holds none, and rising when none lies at or above the M1 floor;
    - the bid path visits the low first on a rising bar and the high first on a falling one: Open, a reference scaffold of opening shadow, range waves and closing shadow, and between its points linear runs or one-point saws, a step that would leave the bar taken the other way; it holds `V` ticks, the open included, or `V − 1` where the fitted saw yields one fewer, and a flat bar holds `V` ticks at its one price;
    - each tick is stamped from the bar's open: a volume-1 bar's tick at 30 s, a volume-2 bar's at 0 and 30 s, a volume-3 bar's at 0, 30 and 59 s, and from volume 4 on every tick but the last on a step of `60/(V+1)` seconds added to the open in binary64, the last at 59 s or just after it;
    - the ask the bid plus the bar's own `spread` in points, a point 10^-`SYMBOL_DIGITS`, zero included;
    - `flags` bid and ask, and no volume;
    - a bar recording no tick volume yields no tick.
  - A bar opened after the symbol's last quote as the window's reads begin may be forming, its ticks not yet read, and yields no tick; a read of trade ticks alone, `COPY_TICKS_TRADE`, is answered no synthesised tick.
  - `ranges` answers the terminal's `maxbars`, the first real tick's broker time and every floor the EA holds of a series with rows. The hub adds the claimable UTC-day edge and latest re-sync failure.
  - The rows go out in parts, each on the hub's credit for the one before, at most one part per timer pass, taking turns among the answers whose credit stands.
- **Commands.** The execution EA translates each order intent into the venue's requests from the terminal's own memory, then sends each through `OrderSendAsync` blind, and answers its rows at once; it checks nothing first — no connection, order or symbol read — and every verdict is MT5's:
  - a position's ticket is the one `PositionSelectByTicket` of its identifier confirms by `POSITION_IDENTIFIER`, else the one a walk of the open positions finds; none is stated `TRADE_RETCODE_POSITION_CLOSED` (10036) and nothing is sent, since a deal naming no position would open one;
  - a market deal's price is `SymbolInfoTick`'s ask for a buy and bid for a sell; a failed read or `time` 0 is stated `TRADE_RETCODE_PRICE_OFF` (10021) and nothing is sent;
  - a deal fills IOC, else FOK, else RETURN by `SYMBOL_FILLING_MODE`, a failed read leaving the enum's zero for MT5 to rule; a pending order fills RETURN;
  - `submit` is a deal or a pending order, `close` a deal against the position, `bracket` an SLTP of both levels, `modify` a modify of the ticket laid out by its `kind`, and `cancel` one remove per ticket; the symbol and magic go into every request.
  - The venue's verdict is the `REQUEST` transaction carrying that `request_id`, which the execution EA publishes and keeps in its symbol's outcome ring of the last 1,000, connected or not. It makes no blocking call: no history selection, deal read or chart read runs on its thread.
- **Transactions.** The execution EA publishes one `trade_transaction` frame per `OnTradeTransaction` call, in the order the calls arrive, whatever the symbol or magic, those naming no symbol included. Every EA receives the account's whole transaction stream; the execution EA alone publishes it, so each transaction reaches the hub once.
- **Ticks and bars.** While the hub wants a publisher's ticks it publishes them from its tick database — `COPY_TICKS_INFO`, the ticks that change the bid or the ask — from the moment they are wanted, read at every tick and again on its timer, since the terminal queues no tick event while one is queued or handled; each read's new ticks travel in one `tick` frame. It publishes the bar that closed for each wanted timeframe, found on its timer and its ticks when the forming bar's open moves.
- **Relays.** Every `RelaySeconds` each EA sends `server_time`, and a publisher also sends its symbol's commission schedule and trading sessions.
- **Duplicates.** On `duplicate` an EA closes its own chart, which unloads it. The spawner instead keeps its chart and says hello again on each reconnect, since the EA served may be its own terminal's earlier connection, which the hub drops at most 50 s after its last pong while its writes to it drain; still refused `HubPingTimeoutSec` after its first refusal, it closes its chart like any other duplicate.
- **Charts.** Each timer pass serves at most one eligible open before one queued close. The first eligible open keeps its place unless it is history and an eligible publisher is queued; the first eligible publisher then opens instead. A cursor template retry uses the same open budget before closes; a history retry yields to an eligible queued publisher. Account and execution opens keep their place, and opens of one role keep arrival order. A symbol waits for its own prior close or teardown; other symbols open independently. Open and close decisions use the spawner's index. Chart counting and disappearance checks list IDs only.
  - An allocated chart still listed answers `chart_opened` without adopting another chart; a missing one is forgotten. Otherwise the spawner adopts the first unallocated chart of that symbol in the cursor's record, applying the requested role's template and recording ownership. Adoption logs the chart ID, role and symbol and answers `chart_opened`; a template failure answers `chart_failed` as for a new chart. Without an identified unallocated chart, it calls `ChartOpen`.
  - One open is queued per role and symbol: an open for a role and symbol already queued joins that entry, preserving its wait across a reconnect, and a close for that role and symbol removes it.
  - On `ChartOpen` error 4102, the spawner logs and keeps the open queued, sends no `chart_failed`, and serves other eligible opens. It adopts as soon as the cursor identifies an unallocated chart of the symbol. It retries `ChartOpen` once a full chart cursor round that starts after the error ends, whatever charts that round left unread. The retry logs its role and symbol.
  - Every other open error answers `chart_failed`: an unknown symbol, a refused `SymbolSelect`, a failed template, and any other `ChartOpen` error, the terminal's 4105 included. The spawner keeps the count at the terminal's last 4105 for chart status only; it gates no open. Adoption needs no free chart slot. Each completed open answers `chart_opened` or `chart_failed`; completed and held opens report chart status.
- **Slow passes.** A timer or tick pass taking at least 100 ms logs its role, duration, longest step and that step's duration. Tick publication sends at most one frame per pass; closed-bar publication is unchanged.
- The spawner, on `close_chart`, first counts the account's open positions and pending orders on the symbol: while it holds any, a publisher's chart stays and the spawner answers `chart_kept`; a history chart closes whatever the symbol holds. Otherwise it closes the chart of the role and symbol — the one it opened, or one its terminal-global marker identifies; a close the terminal refuses still releases the chart to the sweep.
- A repeated close re-issues `ChartClose` on the oldest still-listed closing chart of that role and symbol, without checking holdings again. Operation near the chart limit is untested, and a freed slot may take minutes there.
- **Cleanup.** Every timer pass advances a cursor over the terminal’s charts and selected symbols. It calls at most one `ChartClose` and at most one `SymbolSelect(false)`. Queued closes take priority over cursor chart closes; deselection has its own budget.
  - A chart is allocated when it is the spawner's own or its role and symbol are recorded in the index. At each chart round's start the spawner reads the terminal-global markers into a table; identification looks up the chart's role and symbol there. A marker whose chart was not listed in the round is deleted at its end. The spawner reads no chart property: these reads wait on the target chart's queue without a bound. The cursor's only chart read is an unknown chart's `ChartSymbol`, followed by identification on the next pass. Three failed or empty symbol reads leave a chart unread for the rest of the cursor round and report it once that round; the next round reads it again. A failed template is recorded as a stray immediately; that chart is not adoptable, and its cleanup does not wait for queued opens. A cursor-identified stray closes on its second unallocated sighting, held while any role has an open queued for its symbol. After adoption, other bare charts of the symbol remain unallocated and close once no open for it is queued. A duplicate EA is refused by the hub and closes its own chart.
  - An indexed chart whose marker is absent once a full cursor round has begun and ended after its last template apply receives the recorded role's template again, using that pass's open budget. Spawner-role charts are never re-templated. It records each owned chart's last template-apply round; charts identified as ours after a reload start at round zero. It logs the role, chart ID, symbol and absent EA. A template failure follows the same failure reporting and cleanup as a new chart's template failure.
  - A chart the spawner closed stays out of the cursor until it is no longer listed. After 10 seconds a still-listed close releases only the symbol's open gate and logs that it remains listed; it never returns to identification during teardown.
  - A visible symbol leaves Market Watch when no chart, closing chart, queued open, position or pending order uses it. A chart’s disappearance puts its symbol first for deselection on the next pass. Held and refused symbols are reported once per spell; a refused deselect is tried again on the next round. Hidden conversion symbols stay selected.
  - An unidentified chart never gates a fresh open. Cursor-identified strays can be adopted; the cursor cleans the others.

---

## What the image provides

The repository's `Dockerfile` builds one image that runs the terminal and the hub: a MetaTrader 5 terminal under Wine with the EA compiled in, and the hub under a Linux Python, headless under Xvfb. Its hub and EA are the checkout's, and everything else is downloaded at build time; it carries no credential, login, server name or server list. A release publishes it as `ghcr.io/swing-traders/mt5-connector-server:<tag>`, `<tag>` the release tag `v<version>` with its `+` replaced by `-`.

| Component | Where it is pinned |
|---|---|
| the base, `mambaorg/micromamba` on Debian 13 | by tag in the final stage's `FROM` |
| WineHQ devel, amd64 and i386 | `ARG VERSION_WINE` |
| wine-mono | `image/artifacts.txt` |
| the Windows Python, python.org's x64 installer, at `C:\Python`, which runs the dialogs' driver | `image/artifacts.txt` |
| the Linux Python, the base environment at `/opt/conda` | `image/environment.yml` |
| `mt5-connector-server`, one wheel built from the checkout into the Linux Python | `VERSION` |
| the terminal's web installer, `mt5setup.exe` | `image/artifacts.txt` |

### Running it

A run gives the container:

| What | How |
|---|---|
| the account and the spawner's symbol | `MT5_LOGIN`, `MT5_PASSWORD`, `MT5_SERVER` and `MT5_SPAWNER_SYMBOL`, as environment variables |
| the hub's settings, where their defaults do not suit | the optional variables under [Settings](#settings) |
| the terminal's history store | a volume on `/home/mt5/.wine/drive_c/Program Files/MetaTrader 5/Bases`, one per account |
| time to stop | a stop timeout of 190 s |

```bash
podman run -d --name mt5-alpha \
  -e MT5_LOGIN -e MT5_PASSWORD -e MT5_SERVER -e MT5_SPAWNER_SYMBOL=XAUUSD \
  -v mt5-alpha-bases:"/home/mt5/.wine/drive_c/Program Files/MetaTrader 5/Bases" \
  --stop-timeout 190 \
  ghcr.io/swing-traders/mt5-connector-server:<tag>
```

- The hub listens on port 9000 inside the container ([Network](#network)). The image fixes `MT5_HUB_PORT`, since the EA's templates are written against it.
- `MT5_SPAWNER_SYMBOL` names a liquid symbol the account has, by the broker's own name, exactly as the terminal lists it: some brokers suffix every symbol (`XAUUSD.r`).
- The history volume holds `Bases` and nothing else. The image ships the store empty, so a fresh volume starts with nothing from it, and a new image started on the same volume starts with the history the last one synced.
- The runtime user is `mt5` (UID/GID 65532), with `WINEPREFIX=/home/mt5/.wine`, `WINEARCH=win64` and `WINEDEBUG=-all`. The image sets `MT5_TERMINAL_PATH` to the portable install's `terminal64.exe` and `MT5_PYTHON_DIR` to the Windows Python's directory.
- The entrypoint refuses to start without `MT5_LOGIN`, `MT5_PASSWORD`, `MT5_SERVER` and `MT5_SPAWNER_SYMBOL`, naming the first missing, or with an `MT5_MAX_BARS` that is no positive integer, and writes them with `MaxBars` into the terminal's startup ini ([setup.ini](#setupini)).

### Settings

The entrypoint reads `MT5_MAX_BARS` and the hub the rest from the environment once at start, each stopping on the first that is malformed or out of range, naming it:

| Variable | Setting | Default |
|---|---|---|
| `MT5_MAX_BARS` | the terminal's `MaxBars` ([setup.ini](#setupini)) | `100000000` |
| `MT5_HUB_PORT` | the hub's port, bound on all interfaces | `9000` |
| `MT5_BROKER_TZ` | the zone the broker's clock follows, as an IANA name | `America/New_York` |
| `MT5_BROKER_OFFSET_HOURS` | hours the broker's clock runs ahead of that zone | `7` |
| `MT5_CHART_IDLE_SECONDS` | how long a chart out of use stays open | `900` |
| `MT5_RESYNC_HOUR` | broker hour of the daily history re-sync, 0–23 | `1` |
| `MT5_RESYNC_REOPEN_SECONDS` | time from a due symbol's history chart's actual close before reopening | `600` |
| `MT5_HISTORY_STORE` | existing directory containing the terminal's broker history stores and the hub's re-sync record | `/home/mt5/.wine/drive_c/Program Files/MetaTrader 5/Bases` |
| `MT5_CLOCK_SAMPLE_MAX_AGE_SECONDS` | how long a server-time sample stays fresh, and how long the terminal must stay connected before one verifies the clock | `30` |
| `MT5_CLOCK_BOOTSTRAP_SECONDS` | how long after start a verification is due before the hub logs its absence | `120` |
| `MT5_CLOCK_CHECK_SECONDS` | interval between re-verifications of the broker's clock | `300` |
| `MT5_HISTORY_RETRY_SECONDS` | the delay a hub deferring answer gives | `1` |
| `MT5_HUB_CONSUMER_QUEUE_BOUND` | the most frames queued for a consumer; one more closes it | `10000` |
| `MT5_HUB_EA_QUEUE_BOUND` | the most frames queued for an EA; a request past it is answered `overflow`, any other frame closes it | `10000` |
| `MT5_HUB_PENDING_BOUND` | the most requests of one consumer pending at once; one more is answered `overflow` | `1000` |
| `MT5_HUB_ORDER_TIMING` | `1` logs which EA connection sent each trade transaction; `0` keeps none | `0` |

The credentials reach the processes as environment variables at start; the image never carries them.

### The processes

| Process | Runs under | Started by |
|---|---|---|
| the hub | the image's Linux Python | `mt5-connector-hub`, or `python -m mt5connector.server.ws_server` |

- The Linux Python installs the one wheel of `mt5-connector-server` the build makes from the checkout. Nothing of this repository's runs under the Windows Python but the dialogs' driver, `image/terminal_gui.py`, on its standard library alone.
- The hub's `/health` answers HTTP 200 while its spawner, account and execution EAs are connected and its verification of the clock stands with a fresh sample, and 503 otherwise; the hub never exits on its clock.
- The image's `HEALTHCHECK` runs `/opt/mt5/healthcheck.py` under the Linux Python every 30 s under a 5 s timeout: it asks `/health`, then the terminal's `terminal_info` through the hub as a consumer, passes when `/health` answers HTTP 200 and the terminal reports itself connected to its trade server, printing its last ping as `ping_ms=<value>`, and otherwise prints what failed. The container is marked unhealthy after 3 failures in a row; failures within its first 360 s, which cover a cold boot of the terminal and the clock's first verification, do not count.

### Boot

The entrypoint, `/opt/mt5/entrypoint.sh` under `tini`, prints its own steps, prefixed `mt5:`, and the terminal's logs; never the terminal's window titles, which name the login and the server.

1. Starts Xvfb at 1920x1080, and x11vnc in a debug image.
2. **Restores the baked state,** before any Wine process of the run starts, since Wine reads its registry as it does. `rsync` copies `/opt/mt5-baked` back, comparing files by content: `terminal/` over the terminal directory and `metaquotes/` over the AppData tree, each deleting whatever the baked copy does not hold, `Bases` excluded, and the three registry files over the Wine prefix's. It is bounded at 40 s. Everything an earlier run of the container wrote — `Config\` with its server list and saved accounts, `Profiles\`, the chart profiles, the logs, the AppData tree, the registry — is undone, `Bases` is never written, and the log says so in one line.
3. **Fetches and verifies the server list.**
   - Launches the terminal on the account without the startup script and searches `MT5_SERVER` on the first page of File → Open an Account.
   - Reads the available servers and current selection from File → Login to Trade Account, explicitly selects the exact requested server if present, and cancels without submitting a login.
   - Searches once. An absent server or a selection failure exits non-zero before the hub starts, with one line naming the requested server and the servers the terminal holds.
   - Closes the terminal, which keeps the acquired server definitions.
4. Launches `terminal64.exe /config:<the ini copy> /portable`. `ticks_setup` opens the spawner's chart on the spawner symbol once and publishes its startup result. The first failed chart open exits startup non-zero before the hub starts, with one line naming the symbol and MT5's error code. **Starts the log tail,** `/opt/mt5/tail_logs.py` under the Linux Python, which streams the terminal's journal (`logs\<YYYYMMDD>.log`) and its experts log (`MQL5\logs\<YYYYMMDD>.log`) into the container log from the start of this boot:
   - each line converted from the terminal's UTF-16LE to UTF-8, its byte-order mark and carriage return stripped, and prefixed `terminal:` or `experts:`, its text otherwise written as the terminal wrote it;
   - each log followed onto the next UTC day's file when it appears.
5. **Adds `127.0.0.1` to the WebRequest allowlist,** which no ini key sets: on the Experts tab of Tools → Options it ticks "Allow WebRequest for listed URL" where unticked, adds `127.0.0.1` to the list, and applies the dialog. The list must then hold that one URL.
6. Requires the spawner chart's successful startup result, then starts the hub (`mt5-connector-hub`, the Linux Python). Any startup failure exits before the hub starts, naming what failed. Startup has no retry layer; the runtime's container restart policy controls another start.
7. Supervises Xvfb, the terminal and the hub: the first of them to exit ends the container with its status, and whatever started the container decides whether to start it again. A lost broker session is the terminal's own to recover and ends nothing, and so does a log tail that exits: the log names its status and the tail is restarted, skipping what the logs hold at its first read — so the lines written between the stopped tail's last read and the restart are lost.

**The dialogs are driven by control identity**, by `/opt/mt5/terminal_gui.py` under the Windows Python, through Win32 messages and never a screen position:

- the terminal's main window is found by its window class;
- a dialog is opened by the command id its menu path holds in `terminal64.exe`'s own menu resources;
- a control is found by its id and class, the Options page by its tab's name.

The WebRequest list's text cannot be read, so its row count confirms the URL. A list already holding exactly one URL is applied without adding another. The allowlist step launches its terminal, waits up to 120 s for its window, and runs its GUI action bounded at 40 s. Its first failure exits non-zero before the hub starts, with one line naming the failed step and its bound or the driver's diagnostic. A chart-open failure stops the start even while the allowlist is being configured. The server's name reaches the driver through `MT5_SERVER` alone.

Before each GUI step, `dismiss-dialogs` lists owned dialogs, closes a recognised terminal update offer and cancels only that step's own dialog: Options or Open an Account. Unknown dialogs are named and left open. A main window that stays disabled also reports its owned dialogs.

A terminal window, dialog or control that never appears fails its step, naming it. A search that does not supply the requested server fails immediately. A spawner chart that does not open or accept its template fails startup. A refused login that produces no spawner result reaches the startup bound and exits before the hub starts.

### Stop

A stop closes the terminal as a user would — `taskkill` without `/F`, which posts `WM_CLOSE` — and waits up to 60 s for it, then stops the log tail within 10 s once it has streamed the terminal's last lines, the hub within 10 s, and Xvfb last within another 10 s. It kills whatever is still running and ends the container with the terminal's own exit status, or 0 when no terminal was running.

Those bounds together, with a call in flight when the stop arrives, stay at least 30 s under the 190 s stop timeout a run gives the container, so a stop ends the terminal by its close, never a kill.

### The terminal

The terminal is started as `terminal64.exe /config:<setup.ini> /portable`, so it keeps its data — the `MQL5` tree, its profiles and templates — under its own install directory. The paths below are relative to that directory.

#### setup.ini

The image bakes the sections without a credential at `/opt/mt5/setup.ini`. At every start the entrypoint writes a copy into `/tmp/mt5`, readable by the runtime user alone, adding `[Common]` `Login`, `Password` and `Server` from the environment, `[Charts]` `MaxBars` from `MT5_MAX_BARS` and `[StartUp]` `Symbol` from `MT5_SPAWNER_SYMBOL`.

| Section | Key | Value |
|---|---|---|
| `[Common]` | `Login`, `Password`, `Server` | `MT5_LOGIN`, `MT5_PASSWORD` (quoted) and `MT5_SERVER` |
| | `AutoConfiguration` | `true` |
| | `ProxyEnable` | `false` |
| `[Charts]` | `Profile` | `default`, emptied of its charts before every launch, so the terminal starts with none |
| | `MaxBars` | `MT5_MAX_BARS`, by default `100000000`, the terminal's ceiling: a larger value is clamped to it. It also bounds the span one history read covers |
| `[Experts]` | `AllowDllImport` | `1` |
| | `Enabled` | `1`: algorithmic trading on, without which the terminal refuses every order the adapter sends |
| | `WebRequest` | `1` |
| `[StartUp]` | `Script` | `ticks_setup` |
| | `Symbol`, `Period` | the chart the script runs on and `M1`: the script opens the spawner's chart on its symbol, then closes its own. The symbol is `MT5_SPAWNER_SYMBOL` |

The terminal must know the trade server `MT5_SERVER` names before the login can succeed. At every boot the image searches for that name once (File → Open an Account) and verifies it through the Login server dropdown. A missing result exits before the hub starts; container restart is the retry layer.

#### The EA and the startup script

Each initialization of `ticks`, in any role, logs `trading allowed: terminal=<true|false>, expert=<true|false>` from the terminal's and that EA instance's trading permissions.

The wheel carries their source; `python -c "import mt5connector.server, pathlib; print(pathlib.Path(mt5connector.server.__file__).parent / 'mql5')"` prints where it is installed. Each file goes into the terminal's `MQL5\` tree:

| In the wheel's `mql5/` | In `MQL5\` |
|---|---|
| `Expert/ticks.mq5` | `Experts\ticks.mq5` |
| `Scripts/ticks_setup.mq5` | `Scripts\ticks_setup.mq5` |
| `Include/hub_codec.mqh` | `Include\hub_codec.mqh` |
| `Include/MQL5Book/` | `Include\MQL5Book\` |
| — | `Include\hub_wire.mqh`, which `python -m mt5connector.server.mql5gen <path>` writes from the wire inventory |

The two sources are compiled by `MetaEditor64.exe`, beside `terminal64.exe`, into `Experts\ticks.ex5` and `Scripts\ticks_setup.ex5`. Under Wine, MetaEditor has these quirks:

- Its name is `MetaEditor64.exe`, capital M and E, on a volume that is case-sensitive.
- It honours only the last `/compile:` argument of an invocation: each source is compiled by its own.
- It truncates a `/compile:` path that contains a space: each source is compiled from a directory whose path has none — `C:\mt5build\ticks.mq5` — and the `.ex5` copied into place. An `#include <...>` resolves in the terminal's `MQL5\Include\`, so the includes are placed there first.
- A clean compile writes `0 errors, 0 warnings` to its `/log:` file; a missing `.ex5` is a failed compile.

The image's build places and compiles them with `image/install-ea.sh`, from the wheel the Linux Python installed, under Xvfb, after generating `hub_wire.mqh` with it; its log names the generated file. It fails unless each `.ex5` appears and each `/log:` file's `Result:` line reads `0 errors, 0 warnings`, and its log prints each line.

On each terminal start `ticks_setup` opens an M1 chart of the symbol it runs on and applies `ticks_spawner.tpl`, then closes its own chart. A chart already running the EA at startup is a boot defect the script reports. At the spawner's hello, the hub requests the account and execution charts on that symbol, using `ticks_account.tpl` and `ticks_execution.tpl`; health waits for both. Publishers and history EAs open on demand with `ticks.tpl` and `ticks_history.tpl`.

- The terminal keeps at most `CHARTS_MAX` (100) charts open, the spawner's included. Pending teardowns reserve capacity without counting a listed chart twice. At capacity an open waits for pending teardowns; with none pending it is refused without calling `ChartOpen`. Below capacity a chart the spawner has recorded answers the open without `ChartOpen`, and an identified bare chart of the symbol is adopted; otherwise the open calls `ChartOpen`, and the terminal's own 4105 answers it at the terminal's limit. A bare chart a 4102 open leaves is kept while that open is held, and adopted once identified. Slow-open telemetry names `SymbolSelect`, `ChartOpen` or `ChartApplyTemplate` separately.
- A chart the spawner opens on demand that does not open — a symbol the venue does not list, or one beyond `CHARTS_MAX` — is reported by the spawner, and a request that needs it is answered `ea_error` naming the reason until the spawner's next answer for that chart or its EA's hello; each such request, and each idle sweep while the chart is in use, asks the spawner again.
- The spawner refused as a duplicate keeps its chart and says hello again every `ReconnectIntervalSec`; still refused `HubPingTimeoutSec` after its first refusal, it closes its chart like any other duplicate.
- A chart closes once its symbol has been out of use for `MT5_CHART_IDLE_SECONDS`: the spawner closes it, and its sweep takes the symbol out of Market Watch, where the terminal would keep processing its ticks.
- A symbol with open positions or pending orders never has its publisher's chart closed idle: the spawner keeps it and the hub counts it in use for another `MT5_CHART_IDLE_SECONDS`. Its history chart closes all the same.
- The spawner’s cleanup cursor runs every timer pass, including while chart frames arrive. Visible symbols reselected by the terminal leave on the next round unless in use; hidden symbols stay selected.

#### The chart template

Five templates attach the EA: `ticks_spawner.tpl` with `Role=0`, `ticks.tpl` with `Role=1` for a publisher, `ticks_history.tpl` with `Role=2`, `ticks_account.tpl` with `Role=3`, and `ticks_execution.tpl` with `Role=4`. An enum input takes its value, which the build reads from `ENUM_CHART_ROLE` in the generated `hub_wire.mqh`. Each goes in `MQL5\Profiles\Templates\` and `Profiles\Templates\`, and must be in the form the terminal saves templates in:

- UTF-16LE with a byte-order mark (`FF FE`), and CRLF line ends;
- a root `<chart>` section — its symbol and period are ignored, the chart keeps its own;
- the EA in its own `<expert>` block, one key per line:

```
<expert>
name=ticks
path=Experts\ticks.ex5
expertmode=5
<inputs>
Role=1
Server=ws://127.0.0.1:9000
ReconnectIntervalSec=3
RelaySeconds=5
PollMilliseconds=16
ChartTemplate=ticks.tpl
HistoryTemplate=ticks_history.tpl
HubPingTimeoutSec=50
</inputs>
</expert>
```

| EA input | Meaning |
|---|---|
| `Role` | the EA's role: `0` the spawner, `1` a publisher, `2` a history EA, `3` the account EA, `4` the execution EA |
| `Server` | the hub's URL, `ws://127.0.0.1:<MT5_HUB_PORT>` |
| `ReconnectIntervalSec` | the fewest seconds between two attempts to reach the hub while the EA is not connected |
| `RelaySeconds` | the interval between each EA’s server-time frames and a publisher’s commission schedules and trading sessions. It must stay below `MT5_CLOCK_SAMPLE_MAX_AGE_SECONDS`, or the clock never verifies |
| `PollMilliseconds` | the EA's timer: the interval between reads of the hub, of the symbol's ticks and closed bars, and of the connection, and so the longest a request waits for its read; the terminal fires it no faster than every 10–16 ms, which `16` matches |
| `ChartTemplate` | the template the spawner applies to a chart it opens for a publisher, `ticks.tpl` |
| `HistoryTemplate` | the template the spawner applies to a chart it opens for a history EA, `ticks_history.tpl` |
| `AccountTemplate` | the template the spawner applies to the account chart, `ticks_account.tpl` |
| `HubPingTimeoutSec` | how long after its first refusal the spawner, answered `duplicate`, says hello again before it closes its chart: the longest the hub takes to drop a dead connection while its writes to it drain, `50` s — its 10 s ping interval, its 30 s ping timeout and the 10 s close timeout of its WebSocket server |

<details>
<summary>A complete template, before its UTF-16LE encoding</summary>

```
<chart>
id=20611538696288
symbol=USDJPY
description=US Dollar vs Japanese Yen
period_type=1
period_size=1
digits=3
tick_size=0.000000
position_time=0
scale_fix=0
scale_fixed_min=158.430000
scale_fixed_max=159.610000
scale_fix11=0
scale_bar=0
scale_bar_val=1.000000
scale=16
mode=1
fore=0
grid=1
volume=1
scroll=1
shift=0
shift_size=19.379845
fixed_pos=0.000000
ticker=1
ohlc=0
one_click=0
one_click_btn=1
bidline=1
askline=0
lastline=0
days=0
descriptions=0
tradelines=1
tradehistory=1
window_left=0
window_top=0
window_right=0
window_bottom=0
window_type=1
floating=0
floating_left=0
floating_top=0
floating_right=0
floating_bottom=0
floating_type=1
floating_toolbar=1
floating_tbstate=
background_color=0
foreground_color=16777215
barup_color=65280
bardown_color=65280
bullcandle_color=0
bearcandle_color=16777215
chartline_color=65280
volumes_color=3329330
grid_color=10061943
bidline_color=10061943
askline_color=255
lastline_color=49152
stops_color=255
windows_total=1

<expert>
name=ticks
path=Experts\ticks.ex5
expertmode=5
<inputs>
Role=1
Server=ws://127.0.0.1:9000
ReconnectIntervalSec=3
RelaySeconds=5
PollMilliseconds=16
ChartTemplate=ticks.tpl
HistoryTemplate=ticks_history.tpl
HubPingTimeoutSec=50
</inputs>
</expert>

<window>
height=100.000000
objects=0

<indicator>
name=Main
path=
apply=1
show_data=1
scale_inherit=0
scale_line=0
scale_line_percent=50
scale_line_value=0.000000
scale_fix_min=0
scale_fix_min_val=0.000000
scale_fix_max=0
scale_fix_max_val=0.000000
expertmode=0
fixed_height=-1
</indicator>
</window>
</chart>
```

</details>

The image's build writes the five templates from `image/ticks.tpl.in`, filling in the hub's port and `Role`.

#### The allowlist

Each EA's socket reaches only a host on the terminal's allowlist — Tools → Options → Expert Advisors → "Allow WebRequest for listed URL", checked, with `127.0.0.1` on its list:

- The list lives in memory, and every terminal start empties it: the host is added again after each start, until then no EA can reach the hub.
- `setup.ini` cannot set it: MT5 ignores the `WebRequestUrl` key, which is MT4's.
- Confirming the dialog re-initialises every attached EA, which then connects again.

### Network

- The image serves one port, the hub's `MT5_HUB_PORT`; the adapter's config names it as `ws_url`.
- There is no authentication: the hub trusts its network. The image declares no host port, loopback included, and declaring one is a design change; a runtime may publish the hub's port on its own host.

### Building

```bash
podman build --format=docker -t mt5-connector-server .
podman build --format=docker --build-arg DEBUG=1 -t mt5-connector-server-debug .
```

- The build context is the repository root, and `.dockerignore` admits `VERSION`, `packages/` and `image/` alone. Podman builds with `--format=docker`: its default OCI format drops the base image's `SHELL`, through which the build's `RUN` steps run in the activated environment. Docker needs no flag.
- The download stage takes `image/artifacts.txt` and `image/copied-terminal-start.sh` on their own, and the checkout comes in once the terminal is in place, so a change to a package or a boot script rebuilds neither Wine nor the terminal.
- The Linux Python is `image/environment.yml` — Python and pip alone — installed as the base environment, then made root-owned and read-only.
- One wheel of `packages/server`, built with that Python from the checkout's copy at `/opt/mt5-connector` with the client's wire vocabulary its `wire` link names, installs there with its dependencies; nothing else of the client enters the image. Nothing of this repository's own comes from an index, and `pip check` fails the build when the installed dependencies no longer satisfy the server's pins.
- `--build-arg DEBUG=1` adds x11vnc, which the entrypoint starts on the display listening on the container's loopback (`127.0.0.1:5900`) and nowhere else; the default build carries no VNC at all, and any other `DEBUG` value fails the build.
- The image is about 5.8 GB.

The build also:

- **Compiles the EA** and **writes its five templates**, as [The EA and the startup script](#the-ea-and-the-startup-script) and [The chart template](#the-chart-template) state.
- **Empties the history store** (`Bases`) after the terminal's first start, so a fresh volume mounted on it starts with nothing from the image.
- **Bakes the terminal's start state** into `/opt/mt5-baked`, owned by root, which every boot restores:
  - `terminal/`, the terminal directory once the EA is installed, with the chart profile `default` emptied in whichever of `Profiles\Charts\` and `MQL5\Profiles\Charts\` exists — the build log names each it empties — its `logs\` and `MQL5\logs\` empty, and without `Bases`;
  - `metaquotes/`, the Wine user's `AppData\Roaming\MetaQuotes`;
  - `registry/`, Wine's `system.reg`, `user.reg` and `userdef.reg`, as the build's last Wine session saved them.

### Pins

- Every apt package the `Dockerfile` pins takes its version from an `ARG` named `VERSION_<PACKAGE>` — `VERSION_WINE` — used at every pin.
- `image/artifacts.txt` lists the pinned downloads, one row as `<name> <url> <sha256>`: its URL carries the version, its hash pins the bytes, and a changed upstream file fails the build. Only the terminal image fetches the installer; the connector's download stage skips that row.
- A downloaded artifact is bumped by editing its row's URL and `sha256sum` and nothing else. The WineHQ packages are bumped by `VERSION_WINE` alone.

### The terminal build

The terminal image's installation runs `image/first-start.sh`: it starts the terminal with `/portable` and waits up to 180 s for both its start and its finished first-start MQL5 recompile. Those compiled programs travel with the terminal tree, so a running container pays no recompile.

The connector copies the terminal image's `/terminal-build` to `/home/mt5/.terminal-build` and runs `image/copied-terminal-start.sh` in its fresh Wine prefix. The script waits up to 120 s for this launch's start line and fails naming both builds if its number differs from that copied file. It stops Wine before the build continues. The image's `io.github.swing-traders.mt5-connector.terminal-build` label records the pinned build; the image tier checks that it equals the copied build file. Both are readable without starting the terminal:

```bash
podman image inspect mt5-connector-server \
    --format '{{index .Config.Labels "io.github.swing-traders.mt5-connector.terminal-build"}}'
podman run --rm --entrypoint cat mt5-connector-server /home/mt5/.terminal-build
```

`Dockerfile.terminal` installs and starts the terminal, then exports only its terminal directory, MetaQuotes AppData and `/terminal-build` in a scratch image. Its installer is pinned in `image/artifacts.txt`; the web installer fetches the current terminal build only for this separate image. The manual `terminal-image.yml` Action publishes `ghcr.io/swing-traders/mt5-terminal:<build>` only when that build has no tag yet, and reports its digest. It logs in with the job's `GITHUB_TOKEN` and package-write permission. The Dockerfile and Action depend only on the existing artifact manifest and first-start script, so they can be merged and run before the connector changes.

The connector `Dockerfile` pins the published terminal image by tag and digest in its `terminal` stage, currently build 6316. It starts that terminal in its own Wine prefix and verifies its logged build against the image's own build file. It never runs the web installer. The terminal never applies an update by itself; the startup driver dismisses recognised update offers.

The connector's own EA and startup script compile with the copied terminal's `MetaEditor64.exe`. Each must produce its `.ex5` and a `Result:` line with `0 errors, 0 warnings`, or the build fails.

An upgrade edits the published image reference and its build label in the connector `Dockerfile`, in a PR whose image tier checks the new terminal. Published terminal tags pinned by any connector release are retained.

The files the build downloads itself are pinned by hash. The base images are pinned by tag, the Debian packages Wine depends on follow trixie's current updates, and the Linux Python's packages, with the build backend the server builds with, resolve at build time as `image/environment.yml` and the server's `pyproject.toml` declare them.

### The image tests

`tests/image/test_history_build_probe.py` compiles the live build-busy probe against the built image's installed EA source in a network-disabled container. It uses the live fixture's instrumentation and requires `0 errors, 0 warnings`; the probe never enters the release image.

`tests/image/test_mt5_image.py` starts a built image on a made-up account and the baked `MetaQuotes-Demo` server when `MT5_IMAGE_TEST` names it, on docker where it is installed and podman otherwise:

```bash
MT5_IMAGE_TEST=localhost/mt5-connector-server pytest tests/image
```

It pins that:

- a start on that unknown account fails before the hub when no spawner starts, printing the account's password nowhere;
- a failed native chart result exits startup with its symbol and MT5 error code, before the hub starts;
- a server absent from the terminal's catalog fails startup with the gate's diagnostic before the hub starts;
- the logged terminal build matches its copied build file, and the boot pays no full recompile;
- the copied-terminal build check rejects another build naming both numbers and bounds a missing start at 120 s;
- the startup ini carries `MaxBars` as `MT5_MAX_BARS` sets it, the terminal's ceiling when it is unset, and an `MT5_MAX_BARS` that is no positive integer fails the start naming it;
- the first supervised process to exit — the hub, Xvfb, the terminal during the boot — ends the container with its status, naming it;
- a display that never comes up, a restore that never returns and a driver action that never returns each fail the start naming the step and its bound;
- a stop closes the terminal, stops the log tail after it and ends the container within the stop timeout, killing nothing;
- the main-window action reports the window;
- a boot leaves WebRequest allowed for one URL;
- a restart restores the baked state — a file added under `Config\` or the AppData tree removed, a same-length rewrite of a baked file with its timestamp undone, a value written into the terminal's registry key gone — and leaves `Bases` alone;
- the driver fails naming a control a dialog lacks;
- the standalone hub, launched directly rather than through terminal startup, answers `/health` 503 with no spawner or verified clock, and the image's healthcheck reaches it and fails on that 503;
- the image declares its healthcheck as the health probe, every 30 s under a 5 s timeout and unhealthy after 3 failures.

GUI and baked-state cases run the image's terminal bootstrap without a hub or startup script. Supervisor and GUI-failure cases pair a native startup-result double with a stubbed hub; authenticated spawner startup is certified by the functional tier.

Its tests of the driver's menu and tab lookups, of the log tail — following the journal onto the next day's file, each line written verbatim as UTF-8 under its prefix, a restarted tail skipping what the logs hold at its first read, a half-written character at a restart or a stop — and of the health probe naming a 503 or a hub not listening, run without an image. The health probe's tests against a real hub and doubles of its spawner, account and execution EAs (`tests/server/test_health_probe.py`) pin it passing with `ping_ms=` for a connected terminal, and failing, naming why, for a terminal not connected, an answer carrying an error and one never given within the healthcheck timeout.

### Functional certification

Every certification hub runs with the `unless-stopped` container restart policy. The health gate waits through container restarts within its existing startup bound and reports each observed restart. A hub that never becomes healthy fails the gate with its container name and last startup line; the harness never restarts a container itself.

From the repository root, `just functional` builds the checkout once and runs all eleven functional categories in order on the demo connection in the private `.env`. An alternate file is `just functional /path/to/private.env`; `just functional-category execution /path/to/private.env` runs one category. `python -m functional categories` lists the categories derived from the tests. The settings file holds unquoted `NAME=value` lines for `MT5_LOGIN`, `MT5_PASSWORD`, and `MT5_SERVER`; `MT5_SPAWNER_SYMBOL` and `MT5_LIVE_HUB_SYMBOL` are `BTCUSD.a`. No other process may use the demo login during certification.

The command requires Podman and the declared development environment. Each category prepares its own terminals and inputs. The `login` category verifies the requested server, hub health, authenticated demo identity and native trading permissions, buys the symbol's minimum market volume, closes that position, retries a failed close once, and certifies terminal logging. `hub-reads` runs the live hub suite with full and capped terminals. The historical categories run their native capture and reference stages; the remaining categories share a spawner terminal within each category.

Before any case and during final cleanup, each category cancels orders and closes positions carrying the connector's certification magic numbers, reports those actions, and confirms the account is flat. Foreign holdings remain untouched and make the category refuse to run. A spawner category boots its shared terminal and performs these stages even when narrowing selects none of its cases.

Pytest arguments after `--` narrow the tests within every selected category while all of its preparation, flatten and cleanup stages run. `python -m functional --env-file /path/to/private.env -- -k execution` runs all categories' stages and only their matching tests; adding `--category execution` before `--` selects that category alone. Test ids narrow the stage containing their file. If the narrowing selects no test across the run, the command exits nonzero, names the narrowing and never reports certification passed.

Native tester references and independent floor witnesses are bundled in `tests/fixtures/tickgen-btc`. Their checksums are verified before the image starts. Every certification skip, including a collection skip or expected failure, becomes a named failure. Connection settings are copied to a private temporary environment file, passed through `--env-file`, and removed. Process output is redacted. Containers and capture volumes are removed; only the main history cache persists between runs.

The real-tick acceptance windows come from independent native `CopyTicks` and `CopyRates` reads, with their bounds, counts, compiler result, source hash, and capture checksums recorded under the run's `hub-reads/live/provenance.json`. Every minute's hub ticks must match its independent native capture field for field and in order, including duplicates. Only the two native timestamps are converted through the recorded broker clock. M1 tick volume is not the tick oracle: a bar's volume can differ from its native tick count without creating a failure or a hole. The five-day window starts after the first real tick's minute; the one-minute window is a positive-volume native bar at broker 14:24 within it. Both must end before the native live edge's stability margin. The capped history clone rebuilds M1 at `MT5_MAX_BARS=5000`; native reads must confirm that cap and an M1 first date at least two days after the first real tick. This leaves a full interior day for the unchanged floor-gap assertion.

The `functional` Action derives a matrix from the tests' category declarations and runs one GitHub-hosted Ubuntu 24.04 job per category. Each job builds its own image; jobs serialize on the demo login through the queued `functional-demo-login` concurrency group. Connection settings come from repository secrets `MT5_LOGIN`, `MT5_PASSWORD`, and `MT5_SERVER`. A dispatch tests its selected commit and accepts a comma-separated `categories` input, empty for every category. A pull-request comment whose first line is exactly `/functional`, from an owner, member, or collaborator, resolves the head at that comment's position in the PR timeline. It refuses subsequent head changes, checks out that exact SHA, and checks the approval again before exposing connection secrets. Comment commands use the workflow controls on the default branch.

The `head` job posts the one pending `functional` status. The `result` job combines the category results and posts success only when the full category set passes; a subset run cannot open the publish gate. A failed status also fails the result job, after the status is posted. GitHub's "Re-run failed jobs" repeats the failed categories and their dependent jobs while retaining the passed categories' results. Each category uploads its redacted evidence with seven-day retention.

History primes watch chart-service health and share the work deadline derived from the workflow's job timeout less two cleanup allowances. Pytest gets the flatten's `SETTLE_SECONDS` (30 seconds) plus the EA's `BUSY_MARGIN_S` (15 seconds), both read from their constants. Expiry sends SIGINT, permits that whole 45-second teardown allowance, then sends SIGKILL only if the process remains alive.

Post-pytest cleanup reserves another 39 seconds: the longest post-pytest tail in run `48690624023`, 23.0497166 seconds, plus the 15-second margin, rounded up. The source is `chart-lifecycle`, job `149742356993`: pytest summary at `04:56:35.8893736Z` (job-log line 4816) through the final warning after runner cleanup at `04:56:58.9390902Z` (line 4926), on December 11, 2026. The current 60-minute job leaves 3,516 seconds for work. `tools/README.md` records the measurement and every log location.

Every terminal container's log is saved before removal, and an always-run workflow step captures any containers left at cancellation before redaction and upload. A failed log save keeps the container for inspection.

Broker-disruption cases keep a separate control network without a default route, preserving the harness's health and command route while the broker network is disconnected. The gap category uses its verified native import as the custom symbol's history source, then reloads its frozen input; it requires no broker restoration of custom data.

A `v*` tag push certifies that tag's commit and calls the wheel and image publishing workflow only after `result` passes. Image publication requires the image tier, and the release requires both wheels and that image.

A manual `build-wheel` run with `dry-run` enabled rehearses the same jobs, skipping the image push, release creation, and index deployment.

### The live hub tier

`tests/live/test_hub_live.py` reads and commands through two running images' hubs on one account, and runs only when `MT5_LIVE_HUB_SYMBOL` names a symbol that account trades, weekends included:

| Variable | What it names | Default |
|---|---|---|
| `MT5_LIVE_HUB_SYMBOL` | the symbol every case reads and trades | — |
| `MT5_LIVE_HUB_URL` | the hub of container 1, its `MaxBars` the ceiling, which every case but the capped ones reads | `ws://127.0.0.1:9000` |
| `MT5_LIVE_CAPPED_HUB_URL` | the hub of container 2, its `MaxBars` capped, which the span-cap case and the capped floor's case read; a case that finds no hub there fails naming it | `ws://127.0.0.1:9001` |
| `MT5_LIVE_PREPARED_DIR` | the native live preparation holding `provenance.json` and its checked captures | — |

`just functional` starts and synchronizes both containers and runs this tier. By hand, from the repository root:

1. Write a `.env` there, which is never committed: one unquoted `NAME=value` per line, holding nothing the shell interprets, since the container runtime reads each value verbatim and step 4 sources the file. It carries the entrypoint's `MT5_LOGIN`, `MT5_PASSWORD`, `MT5_SERVER` and `MT5_SPAWNER_SYMBOL`, and the tier's `MT5_LIVE_HUB_SYMBOL`.
2. Start both containers from the image under test, each with its own history volume. The two terminals log into the same account at once. Container 2's `MaxBars` of 5,000 caps one read's span at about three days of M1 periods:

   ```bash
   image=localhost/mt5-connector-server
   bases="/home/mt5/.wine/drive_c/Program Files/MetaTrader 5/Bases"
   podman run -d --name mt5-live-1 --env-file .env -p 127.0.0.1:9000:9000 \
     -v mt5-live-1-bases:"$bases" --stop-timeout 190 "$image"
   podman run -d --name mt5-live-2 --env-file .env -e MT5_MAX_BARS=5000 \
     -p 127.0.0.1:9001:9000 -v mt5-live-2-bases:"$bases" --stop-timeout 190 "$image"
   ```

3. Wait until each hub's `/health` answers 200, its terminal logged in and its broker clock verified:

   ```bash
   for port in 9000 9001; do
     until curl -fsS "http://127.0.0.1:$port/health" >/dev/null; do sleep 10; done
   done
   ```

   A symbol's first history request on a fresh volume waits for its bar store and its whole tick history, possibly hours, while each case waits at most two history bounds per read: the tier runs on volumes that have synced `MT5_LIVE_HUB_SYMBOL` before, which a `ranges` of it on each hub, asked again until it answers, does.

4. The volume cases require independent native preparation. Replace container 2 with the prepared capped clone, wait for its health, and run the tier:

   ```bash
   podman stop mt5-live-2
   podman rm mt5-live-2
   python tests/live/prepare_live.py --image "$image" --seed-container mt5-live-1 \
     --name mt5-live-input --output "$PWD/scripts/mt5-live-input"
   podman run -d --name mt5-live-2 --env-file .env -e MT5_MAX_BARS=5000 \
     -p 127.0.0.1:9001:9000 -v mt5-live-input-capped-bases:"$bases" \
     --stop-timeout 190 "$image"
   until curl -fsS http://127.0.0.1:9001/health >/dev/null; do sleep 10; done
   export MT5_LIVE_PREPARED_DIR="$PWD/scripts/mt5-live-input"
   set -a; . ./.env; set +a
   pytest tests/live -q -rA
   ```

5. Stop and remove both containers:

   ```bash
   podman stop mt5-live-1 mt5-live-2
   podman rm mt5-live-1 mt5-live-2
   python tests/live/prepare_tickgen.py --cleanup --name mt5-live-input
   ```

`docker` takes the same commands.

#### Concurrency certification

`tests/live/test_hub_certification.py` adds the account-load and pending-role checks, command refusal, restart and chart cleanup cases. It is live-only: ordinary unit runs leave `MT5_LIVE_HUB_SYMBOL` unset. The publisher-role and closed-publisher command checks can use the ordinary demo hub. The load case and terminal-control cases require an explicitly named throwaway container; they do not operate on the ordinary functional-workflow server.

The throwaway uses the built image, its own history volume and a dedicated container network. Keep the image's normal hub port and EA templates: every EA connects directly to the hub on loopback 9000. Publish that hub as the test's `MT5_LIVE_HUB_URL`. Set a short `MT5_CHART_IDLE_SECONDS`; the tests drop subscriptions together and observe the hub's idle-close requests and the terminal's own close/open log entries.

The load case runs only on that throwaway. It holds the known publisher with a tick subscription and chooses a fresh symbol from the terminal probe's unused symbols. Its five-second measurement starts at the fresh subscription and ends at the owned hub's logged chart-open acknowledgement or publisher hello for that symbol. It does not time a deferred read.

Each close-backlog case takes its boundary after the fresh subscription is acknowledged. Close/open ordering uses the EA journal's event time, interpreted on the image's UTC clock, rather than container delivery order. Earlier closes delivered late do not enter the measured window. The fifteen-close case permits at most one queued publisher close. A drained backlog fails the fixture precondition. The stray's chart-specific close must precede the remaining queued publisher closes and its new open.

Fresh-symbol selection excludes the terminal's selected/listed symbols and publisher keys inside the hub's retained close window. A journal marker emitted by the test probe establishes that delivery has caught up before the ordering and Market Watch log checks. The probe's independent chart-disappearance and Market Watch timestamps still carry the unchanged 100 ms removal bound.

Compile `tests/live/chart_probe.mq5` with the image's `MetaEditor64.exe`, from a path without spaces, requiring `0 errors, 0 warnings`, and copy the `.ex5` into the terminal's `MQL5/Scripts`. Run it from Navigator on the existing spawner chart with its default output and commands filenames, leaving the EA attached. It opens no chart of its own. It records chart disappearance, Market Watch selection/visibility and holdings on its monotonic microsecond clock. The named throwaway's local commands can open a stray, close a symbol's charts, visibly re-select a symbol or identify its current publisher by the EA's role marker. Its TSV remains a private certification artifact; it is not checked in.

| Variable | Required throwaway control |
|---|---|
| `MT5_CERT_CONTAINER` | the disposable container to restart and isolate from the broker |
| `MT5_CERT_NETWORK` | its dedicated egress network, disconnected for a Docker broker outage |
| `MT5_CERT_PROBE_FILE` | the probe TSV's absolute Linux path inside the container, in the Wine prefix's terminal Common Files directory |
| `MT5_CERT_RESYNC_SYMBOL` | an actively quoted symbol with no tick store or re-sync record on this throwaway |

Podman broker outages add an unreachable default route in the container's network namespace through `podman unshare nsenter`, using the runner's `ip` and `nsenter`. The interfaces, connected control subnet and published port stay available throughout the outage and recovery. The shared terminal's control network is internal; only its separate egress network supplies a default route.

The re-sync case completes the watched symbol's first history download, observes its re-sync and history-close request, then subscribes another symbol and waits for its publisher's chart-open acknowledgement and EA hello under the shared safety timeout. It records the actual `*/ticks/<symbol>/*.tkc` files and the full `resync.json` record. The hub tests prove the other symbol's open is sent while the re-sync's history close is unanswered; the fifteen-close live case proves a fresh open waits behind at most one queued close.

The held-symbol case uses the demo half's one market entry. The native probe reads the terminal's current trade sessions to select an open market. A tick subscription holds its publisher while the metadata and quote are prepared. After the entry fills, the case drops the subscription and uses the probe to close the symbol's charts so the spawner can report that its position keeps it in Market Watch.

A recently used publisher can be replaced after a forced close. After finding a publisher, the held-symbol helper fences the container log with a fresh terminal-journal boundary before deciding whether to close it. An existing held-symbol report ends the helper even while a replacement publisher remains listed. Otherwise it closes the publisher and waits for that chart ID's native disappearance. The case requires one held-symbol report, no Market Watch removal and continued selection.

Its cleanup closes that position. The case is skipped on the read-only account.

Publisher preparation honours the hub's advertised deferrals without an overall chart-open timeout: a chart request remains held until its EA says hello or the spawner reports failure. The throwaway's short chart-latency checks observe the hub's existing hello or chart-open acknowledgement directly, independently of a deferred read's retry sleep.

If restart preparation fails, the case prints the complete existing container log and terminal-probe observations, preserving earlier chart work. Those logs contain opens, failures and hellos; they do not record every outgoing open frame, spawner receipt or `PrepareOpen` decision.

`tests/live/test_ea_scheduling.py` checks successful publisher reads, order answers and venue verdicts with zero or fifty quote reads queued, with and without a second cold publisher. The cold-sibling quote read also completes. `tests/live/test_execution_live.py` checks order outcomes alongside a cold count or another node adding a timeframe. These live cases assert outcomes only. The held cold-count and timeframe ordering is proven in `tests/server/test_hub_orders.py`. The tick-burst case uses a disabled-trading custom symbol on the owned terminal; it places no order.

The execution burst places 150 minimum-volume market entries from five nodes on ten symbols over three rounds. It requires every entry placed and answered without refusal, and the account flat after each round. The command-line burst driver uses the same outcome judge. Neither collects per-order timing records. The separation of execution from publisher work is enforced by design and review.

`tests/live/test_history_busy.py` reads history only on `ACX.MAD` and `ARM.NAS.a`, each case separately on a fresh throwaway history volume. It refuses any other symbol at setup, as well as one that is not fully tradable, is charted, or has existing tick or bar files, and records the real hub-relayed busy frames at the consumer. The paused-call case reads `ARM.NAS.a` and stops only the owned container's `terminal64.exe` after a per-call busy and keeps it stopped until the paused read expires and the hub closes the history EA for its overdue pong, then resumes it, and requires the next read to answer. These cases place no order. The queue, series-call and polling-wait bounds of a cold `ranges` are checked by `tests/live/test_spawner_history.py` on the shared spawner terminal's one cold `ACX.MAD` read, which also carries its first tick, slow-pass report and re-sync teardown.

Run certification only after the ordinary live-tier prerequisites hold. Save the container log, the terminal probe's timestamped chart/Market Watch observations and pytest output beside the certification evidence. The restart case runs last in its module and kills then starts only the named throwaway; its probe must be started again before a subsequent chart-certification run.

### The tick generator's historical lane

`tests/live/test_tickgen_history.py` measures the generator of a candidate image against two weeks the strategy tester exported in its "Every tick" mode. A native capture checks real ticks field for field and a later tickless minute's rejection inside the tick era. The file runs on its own, never with the order-placement cases of the live tier, and reads only: it places no order and runs no tester. Its synthesis expectations come from `tests/live/tickgen_oracle.py`, the fitted rules written from their formulas alone, whose worked examples `tests/live/test_tickgen_oracle.py` pins in every test run.

The tick-era-hole case uses the independently captured input in `tests/fixtures/tickgen-gap`. Its native installer creates `BTCUSD.a.GAPTEST` with continuous M1 bars from broker midnight and removes one minute's ticks. Setup waits for the hub's normal history and re-sync completion, reloads the original ticks with the same native installer, removes that minute again, restores the captured M1 bars, and verifies every retained and preceding tick against MT5's frozen post-import reference. The completed re-sync record is retained while the native terminal reloads the input. Another re-sync before the gap answer fails acceptance. Functional certification prepares this input automatically and runs the shortened-cache lane first.

1. Build the candidate image as [Building](#building) states, tagged `localhost/mt5-tickgen-candidate`.
2. Prepare it from a running container of the image family whose volume has synced `BTCUSD.a`, logged into the demo connection. The driver copies that container's history into an isolated volume, starts the candidate and waits until it is healthy with its ranges settled, then writes `provenance.json`. The seed is read only, and no connection identity is written:

   ```bash
   python -B tests/live/prepare_tickgen.py --image localhost/mt5-tickgen-candidate \
     --seed-container <container> --name mt5-tickgen-acceptance --port 21588 \
     --output scripts/tickgen-acceptance
   ```

3. Prepare the controlled gap on a separate hub, using the same private connection file:

   ```bash
   python tests/live/prepare_gap.py --image localhost/mt5-tickgen-candidate \
     --name mt5-tickgen-gap --port 21590 --output scripts/tickgen-gap \
     --env-file /path/to/private.env
   ```

4. Run the lane against both prepared hubs:

   ```bash
   MT5_LIVE_HUB_SYMBOL=BTCUSD.a MT5_LIVE_HUB_URL=ws://127.0.0.1:21588 \
   MT5_TICK_EXPORT_DIR="$PWD/scripts/tickgen-exports" \
   MT5_TICK_RAW_DIR="$PWD/scripts/tickgen-acceptance" MT5_TICK_ACCEPTANCE_REQUIRED=1 \
   MT5_GAP_PREPARED_DIR="$PWD/scripts/tickgen-gap" \
   python -B -m pytest tests/live/test_tickgen_history.py -q -rA
   ```

   `MT5_TICK_EXPORT_DIR` names a materialized copy of the bundled native tester exports, holding `ticks-202301/out/` and `ticks-202310/out/`, each with `bars.csv`, `ticks.csv`, and `metadata.csv`. `just functional` materializes these automatically. For a manual lane, run `python -c 'from pathlib import Path; from functional.history import materialize; materialize(Path("scripts/tickgen-exports"))'` first. The lane verifies their registered hashes. Without `MT5_TICK_ACCEPTANCE_REQUIRED=1` a case whose inputs or hub are missing is skipped; with it, it fails.

5. Remove each driver's containers and volumes with `python tests/live/prepare_tickgen.py --cleanup --name <name>`, for both `mt5-tickgen-acceptance` and `mt5-tickgen-gap`.

`tests/live/test_tickgen_shortened_cache.py` checks that a frame cache cut shorter than the store never floors a series. Its preparation adds `--shorten-cache`: it runs and closes a native terminal on the clone so its `M1.hc` is written to disk, preserves that full `M1.hc` under another name, leaves its `.hcc` store intact, and opens a native M1 chart at `MaxBars=100000` to rebuild the frame and record its first date before the uncapped candidate starts. The case fails unless that date is after the January window. `--cleanup` refuses the flag. The expected M1 floor, quote floor, and January row count come from the independent native tester exports, never a candidate hub:

```bash
python -B tests/live/prepare_tickgen.py --image localhost/mt5-tickgen-candidate \
  --seed-container <container> --name mt5-tickgen-shortened --port 21589 \
  --output scripts/tickgen-shortened --shorten-cache
MT5_LIVE_HUB_SYMBOL=BTCUSD.a MT5_LIVE_HUB_URL=ws://127.0.0.1:21589 \
MT5_TICK_RAW_DIR="$PWD/scripts/tickgen-shortened" MT5_TICK_ACCEPTANCE_REQUIRED=1 \
python -B -m pytest tests/live/test_tickgen_shortened_cache.py -q -rA
python tests/live/prepare_tickgen.py --cleanup --name mt5-tickgen-shortened
```
