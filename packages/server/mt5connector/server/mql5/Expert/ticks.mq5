// The chart's template assigns this EA its role: chart control, account-wide reads, a symbol's live
// streams, its measured history, or every symbol's orders and order events. Every frame it sends and
// reads is binary.
#property script_show_inputs

#include <MQL5Book/ws/wsclient.mqh>
#include <hub_wire.mqh>

input ENUM_CHART_ROLE Role = ROLE_PUBLISHER;
input string Server = "ws://127.0.0.1:9000/";
input int ReconnectIntervalSec = 3;
input int RelaySeconds = 5;
input int PollMilliseconds = 16;
// The templates the spawner applies to the charts it opens.
input string ChartTemplate = "ticks.tpl";
input string HistoryTemplate = "ticks_history.tpl";
input string AccountTemplate = "ticks_account.tpl";
input string ExecutionTemplate = "ticks_execution.tpl";
// The whole time from a dead connection's last pong to the hub dropping it, while the hub's writes
// to it drain: the hub's ping interval, ping timeout and close timeout together.
input int HubPingTimeoutSec = 50;
// The burst test's records of each order sent, printed after the drain that sent it; only the burst
// test's image turns them on.
input bool TimeOrders = false;

// The most new ticks one read takes; the next read resumes where it stopped.
#define TICK_BATCH 1000
// How long a chart the spawner closed may stay listed before the frames of its symbol are served
// again.
#define CHART_CLOSE_GONE_SECONDS 10
// The REQUEST transactions the execution EA keeps of each symbol for the outcomes call, the latest
// first.
#define OUTCOME_RING 1000
#define DAY_SECONDS 86400
#define SLOW_TICK_MS 100
// Spacing for loading retries, whose MT5 wait is documented at the pages below.
#define HISTORY_CALL_SPACING_MS 1000
// Scheduling margin on https://www.mql5.com/en/docs/series/timeseries_access.
#define BUSY_MARGIN_S 15
// EA startup may wait five seconds: https://www.mql5.com/en/docs/runtime/running.
#define CHART_EA_STARTUP_S (5 + BUSY_MARGIN_S)
// One-second poll plus scheduling margin: https://www.mql5.com/en/docs/common/sleep.
#define BUSY_PAUSE_S (1 + BUSY_MARGIN_S)
// Service bound beyond the documented wait: https://www.mql5.com/en/docs/series/copyticks.
#define BUSY_COPY_TICKS_S 180
// Service bound beyond the documented wait of a timeseries read (CopyRates, iTime, iBarShift):
// https://www.mql5.com/en/docs/series/timeseries_access.
#define BUSY_COPY_RATES_S 180
// ChartOpen, ChartSymbol, ChartClose and SymbolSelect: service bound for terminal chart calls.
#define BUSY_TERMINAL_CALL_S 30
// Service bound; no wait is specified: https://www.mql5.com/en/docs/trading/historyselect.
#define BUSY_HISTORY_SELECT_S 180
// Row construction between calls, which no MT5 page bounds: a work-clock bound renewed while the
// rows are built, covering two renewals and the margin.
#define BUSY_BUILD_RENEWAL_S 10
#define BUSY_BUILD_S (2 * BUSY_BUILD_RENEWAL_S + BUSY_MARGIN_S)

enum ENUM_PASS_STEP
{
    PASS_DRAIN, PASS_OPEN, PASS_SYMBOL_SELECT, PASS_CHART_OPEN, PASS_TEMPLATE_APPLY,
    PASS_CLOSE, PASS_CURSOR, PASS_RELAY,
    PASS_TICKS, PASS_BARS, PASS_QUEUE, PASS_HISTORY, PASS_RECONNECT
};
enum ENUM_CHART_OPEN_CALL
{
    OPEN_CALL_NONE, OPEN_CALL_SYMBOL_EXIST, OPEN_CALL_SYMBOL_SELECT,
    OPEN_CALL_CHART_OPEN, OPEN_CALL_TEMPLATE, OPEN_CALL_LIMIT
};
ENUM_PASS_STEP g_longestStep = PASS_DRAIN;
ulong g_longestStepMs = 0;

void ObserveStep(const ENUM_PASS_STEP step, const ulong started)
{
    const ulong elapsed = GetTickCount64() - started;
    if (elapsed > g_longestStepMs)
    {
        g_longestStepMs = elapsed;
        g_longestStep = step;
    }
}

void FinishPass(const ulong started)
{
    const ulong elapsed = GetTickCount64() - started;
    if (elapsed >= SLOW_TICK_MS)
        PrintFormat("ticks: slow tick: %I64u ms (%s, %I64u ms), role=%s", elapsed,
                    EnumToString(g_longestStep), g_longestStepMs, ChartRoleName(Role));
}

// The two session schedules a symbol states per weekday.
enum ENUM_SESSION_KIND
{
    SESSION_QUOTE,
    SESSION_TRADE
};

// Whether the tick cursor knows how many ticks of its millisecond came before it.
enum ENUM_TICK_CURSOR_STATE
{
    CURSOR_COUNT_PENDING,
    CURSOR_READY
};

// A REQUEST transaction the execution EA published: its request id, and its three structs as the
// trade_transaction frame and an outcome carry them.
struct Outcome
{
    uint requestId;
    uchar record[];
};

// A symbol's outcome ring: `next` is the slot the next transaction takes.
class OutcomeRing
{
public:
    string symbol;
    Outcome outcomes[OUTCOME_RING];
    int held;
    int next;

    OutcomeRing(const string named) : symbol(named), held(0), next(0) {}
};

// The burst test's EA records of one venue action, in GetMicrosecondCount's microseconds: when the
// drain took its request, when its translation started, and when OrderSendAsync returned.
struct OrderTiming
{
    ulong hubId;
    int position;
    ulong readAt;
    ulong callAt;
    ulong returnAt;
    bool sent;
    uint retcode;
    uint requestId;
    ulong magic;
    string symbol;
    string comment;
};

// The drain under way, counted from the EA's start, when it took the message being served, and the
// orders it sent, printed once it ends.
ulong g_pass = 0;
ulong g_readAt = 0;
OrderTiming g_orderTimings[];

WebSocketClient<Hybi> *wss = NULL;
bool g_helloSent = false;
datetime g_lastReconnect = 0;
ulong g_lastRelay = 0;
// Set once the EA has asked for its chart to close: it reads, publishes and reconnects no more.
bool g_closing = false;
// When the hub first refused the spawner's hello as a duplicate, by GetTickCount64; zero once a
// connection that said hello ends unrefused. A refused connection sets g_refused.
ulong g_firstRefusal = 0;
bool g_refused = false;

// Whether the hub wants the symbol's ticks, with the time_msc of the last tick consumed, how many
// consumed ticks share that millisecond, and whether that count is complete: until it is, the EA
// publishes no tick.
bool g_wantTicks = false;
long g_tickCursorMsc = 0;
int g_tickCursorCount = 0;
ENUM_TICK_CURSOR_STATE g_tickCursorState = CURSOR_COUNT_PENDING;

// The timeframes whose closed bars the hub wants, each with the open of the bar forming when last
// read; zero until one is read.
ENUM_TIMEFRAMES g_barTimeframes[];
datetime g_barOpens[];

// The charts the spawner opened, each with its role, symbol and last template apply's cursor
// round; a cursor-identified chart starts at zero.
long g_openedCharts[];
ENUM_CHART_ROLE g_openedRoles[];
string g_openedSymbols[];
ulong g_openedTemplateRounds[];
ulong g_openedTemplateAt[];
// The chart count at the terminal's last 4105 refusal, 0 once cleared; reported, it gates no open.
uint g_limitRefusedAt = 0;

// Chart teardown and template loading finish after the call returns.
ENUM_HUB_FRAME g_chartFrameKinds[];
ENUM_CHART_ROLE g_chartFrameRoles[];
string g_chartFrameSymbols[];
// Zero is fresh, positive counts chart rounds to wait, and -1 permits a held open's retry.
int g_chartFrameRounds[];

// The charts the spawner closed that the terminal may still list, each with its role (-1 for an
// unallocated chart), symbol and close time by GetTickCount64. A closing chart stays out of the
// cursor until it is unlisted; only the symbol's open gate expires.
long g_closingCharts[];
int g_closingRoles[];
string g_closingSymbols[];
ulong g_closingSince[];
bool g_closingGateReleased[];

// Charts unallocated on the preceding cleanup round; a second sighting permits their close.
long g_unallocatedSeen[];
// The charts the sweep closed that the terminal still lists; a chart is closed by the sweep once.
long g_sweptCharts[];
// The Market Watch symbols the last sweep left in place and reported: held by positions or orders,
// or whose deselect the terminal refused; a symbol is reported once per spell.
string g_heldReported[];
string g_refusedReported[];
string g_heldThisRound[];
string g_refusedThisRound[];
string g_goneSymbols[];
long g_templateFailedCharts[];
string g_templateFailedSymbols[];
bool g_chartCloseUsed = false;
bool g_deselectUsed = false;
enum ENUM_CLEANUP_PHASE
{
    CLEANUP_CHARTS,
    CLEANUP_SYMBOLS
};
ENUM_CLEANUP_PHASE g_cleanupPhase = CLEANUP_CHARTS;
bool g_cleanupStarted = false;
ulong g_cleanupRound = 0;
bool g_cleanupReportRound = false;
int g_cleanupListed = 0;
long g_cleanupChart = -1;
int g_cleanupSymbol = -1;
long g_listedThisRound[];
long g_unallocatedThisRound[];
// Last observed chart symbols, updated by opens and completed teardowns between cursor rounds.
long g_knownCharts[];
string g_knownSymbols[];
struct ChartMarker { long chart; ENUM_CHART_ROLE role; string symbol; string name; };
ChartMarker g_chartMarkers[];
string g_chartMarker;
long g_strayCharts[];
long g_unreadCharts[];
int g_identifyFailures = 0;

// The execution EA's outcome rings, one per symbol a REQUEST transaction named.
OutcomeRing *g_outcomeRings[];

// ── Frames to the hub ────────────────────────────────────────────────────────────────────────────

// When the last build busy went out, on the EA's tick clock; 0 once any other frame has, since that
// frame ended the build busy's hold at the hub.
ulong g_buildBusyAt = 0;

// Sends a frame while connected; a frame holding a string too long for its length prefix is not
// sent.
void Send(BinaryWriter &frame)
{
    g_buildBusyAt = 0;
    if (frame.failed)
    {
        Print("ticks: a frame holding a string too long for the protocol is not sent");
    }
    else if (wss != NULL && wss.isConnected())
    {
        // The library waits on every send to a lost connection; the first lost send tells
        // isConnected.
        uchar bytes[];
        frame.Take(bytes);
        wss.send(bytes);
    }
}

void SendHello()
{
    // Request ids belong to the hub connection that issued them.
    DropAllHistory();
    DropAllQueued();
    BinaryWriter frame;
    frame.Begin(HUB_FRAME_HELLO, 0, 0);
    frame.String(HUB_ROLE_EA);
    frame.String(ChartRoleName(Role));
    frame.String(_Symbol);
    frame.Seal(0);
    Send(frame);
    g_helloSent = true;
    PrintFormat("ticks: hello sent as the %s of '%s'", ChartRoleName(Role), _Symbol);
}

void SendServerTime()
{
    BinaryWriter frame;
    frame.Begin(HUB_FRAME_SERVER_TIME, 0, 0);
    frame.String(_Symbol);
    frame.I64((long)TimeTradeServer());
    frame.I64((long)TimeCurrent());
    frame.I64((long)TimeGMT());
    frame.U8((uchar)TerminalInfoInteger(TERMINAL_CONNECTED));
    frame.Seal(0);
    Send(frame);
}

uint ChartCount()
{
    uint count = 0;
    for (long chart = ChartFirst(); chart != -1; chart = ChartNext(chart))
        count++;
    for (int i = 0; i < ArraySize(g_closingCharts); i++)
        if (!Listed(g_closingCharts[i]))
            count++;
    return count;
}

void SendChartStatus()
{
    const uint count = ChartCount();
    if (count < g_limitRefusedAt)
        g_limitRefusedAt = 0;
    BinaryWriter frame;
    frame.Begin(HUB_FRAME_CHART_STATUS, 0, 0);
    frame.U32(count);
    frame.U32(CHARTS_MAX);
    frame.U32(g_limitRefusedAt);
    frame.Seal(0);
    Send(frame);
}

// The symbol's commission rules, their enums by name
void SendCommissions()
{
    MqlCommission rules[];
    ResetLastError();
    const int ret = SymbolInfoCommissions(_Symbol, rules);
    const int error = GetLastError();
    BinaryWriter frame;
    frame.Begin(HUB_FRAME_COMMISSIONS, 0, 0);
    frame.String(_Symbol);
    frame.I32(ret);
    frame.I32(error);
    frame.U16((ushort)ArraySize(rules));
    for (int i = 0; i < ArraySize(rules); i++)
    {
        frame.String(rules[i].currency);
        frame.String(EnumToString(rules[i].mode_range));
        frame.String(EnumToString(rules[i].mode_charge));
        frame.String(EnumToString(rules[i].mode_entry));
        frame.String(EnumToString(rules[i].mode_direction));
        frame.String(EnumToString(rules[i].mode_profit));
        frame.U16((ushort)ArraySize(rules[i].tiers));
        for (int j = 0; j < ArraySize(rules[i].tiers); j++)
        {
            frame.String(EnumToString(rules[i].tiers[j].mode));
            frame.String(EnumToString(rules[i].tiers[j].volume_type));
            frame.F64(rules[i].tiers[j].value);
            frame.F64(rules[i].tiers[j].min_value);
            frame.F64(rules[i].tiers[j].max_value);
            frame.F64(rules[i].tiers[j].range_from);
            frame.F64(rules[i].tiers[j].range_to);
            frame.String(rules[i].tiers[j].currency);
        }
    }
    frame.Seal(0);
    Send(frame);
}

// ── The symbol's quote and trade sessions ────────────────────────────────────────────────────────

bool ReadSession(const ENUM_SESSION_KIND kind, const ENUM_DAY_OF_WEEK day, const uint index,
                 datetime &opens, datetime &closes)
{
    bool found = false;
    switch (kind)
    {
    case SESSION_QUOTE:
        found = SymbolInfoSessionQuote(_Symbol, day, index, opens, closes);
        break;
    case SESSION_TRADE:
        found = SymbolInfoSessionTrade(_Symbol, day, index, opens, closes);
        break;
    }
    return found;
}

// The schedule's sessions, Sunday first: each weekday's count, and every session's [from, to] as
// the terminal gives them, seconds from 00:00, all the week's in order.
void ReadWeek(const ENUM_SESSION_KIND kind, int &counts[], datetime &froms[], datetime &tos[])
{
    ArrayResize(counts, 7);
    for (int day = SUNDAY; day <= SATURDAY; day++)
    {
        datetime opens = 0;
        datetime closes = 0;
        uint index = 0;
        while (ReadSession(kind, (ENUM_DAY_OF_WEEK)day, index, opens, closes))
        {
            const int n = ArraySize(froms);
            ArrayResize(froms, n + 1);
            ArrayResize(tos, n + 1);
            froms[n] = opens;
            tos[n] = closes;
            index++;
        }
        counts[day - SUNDAY] = (int)index;
    }
}

void WriteWeek(BinaryWriter &frame, const int &counts[], const datetime &froms[],
               const datetime &tos[])
{
    int next = 0;
    for (int day = 0; day < ArraySize(counts); day++)
    {
        frame.U16((ushort)counts[day]);
        for (int k = 0; k < counts[day]; k++)
        {
            frame.I32((int)froms[next]);
            frame.I32((int)tos[next]);
            next++;
        }
    }
}

// Relays the symbol's quote and trade sessions per weekday, and the error their reads left.
void SendSessions()
{
    int quoteCounts[];
    datetime quoteFroms[];
    datetime quoteTos[];
    int tradeCounts[];
    datetime tradeFroms[];
    datetime tradeTos[];
    ResetLastError();
    ReadWeek(SESSION_QUOTE, quoteCounts, quoteFroms, quoteTos);
    ReadWeek(SESSION_TRADE, tradeCounts, tradeFroms, tradeTos);
    const int error = GetLastError();
    BinaryWriter frame;
    frame.Begin(HUB_FRAME_SESSIONS, 0, 0);
    frame.String(_Symbol);
    WriteWeek(frame, quoteCounts, quoteFroms, quoteTos);
    WriteWeek(frame, tradeCounts, tradeFroms, tradeTos);
    frame.I32(error);
    frame.Seal(0);
    Send(frame);
}

void Relay()
{
    g_lastRelay = GetTickCount64();
    SendServerTime();
    if (Role == ROLE_SPAWNER)
        SendChartStatus();
    if (Role == ROLE_PUBLISHER)
    {
        SendCommissions();
        SendSessions();
    }
}

void SendBar(const ENUM_TIMEFRAMES timeframe, const MqlRates &rates)
{
    BinaryWriter frame;
    frame.Begin(HUB_FRAME_BAR, 0, 0);
    frame.String(_Symbol);
    frame.I32((int)timeframe);
    frame.Rates(rates);
    frame.Seal(0);
    Send(frame);
}

// ── The spawner's answers to the hub's chart frames ──────────────────────────────────────────────

void SendChartOpened(const ENUM_CHART_ROLE role, const string symbol)
{
    BinaryWriter frame;
    frame.Begin(HUB_FRAME_CHART_OPENED, 0, 0);
    frame.String(ChartRoleName(role));
    frame.String(symbol);
    frame.Seal(0);
    Send(frame);
}

void SendChartFailed(const ENUM_CHART_ROLE role, const string symbol, const int error)
{
    BinaryWriter frame;
    frame.Begin(HUB_FRAME_CHART_FAILED, 0, 0);
    frame.String(ChartRoleName(role));
    frame.String(symbol);
    frame.I32(error);
    frame.Seal(0);
    Send(frame);
}

void SendChartKept(const ENUM_CHART_ROLE role, const string symbol, const int positions,
                   const int orders)
{
    BinaryWriter frame;
    frame.Begin(HUB_FRAME_CHART_KEPT, 0, 0);
    frame.String(ChartRoleName(role));
    frame.String(symbol);
    frame.I32(positions);
    frame.I32(orders);
    frame.Seal(0);
    Send(frame);
}

// Tells the hub this EA is about to block for at most `boundSeconds`, which holds every request
// waiting on it, read or not, until the EA's next frame.
void SendBusy(const uint boundSeconds)
{
    BinaryWriter frame;
    frame.Begin(HUB_FRAME_BUSY, 0, HUB_EA_BUSY_ID);
    frame.U32(boundSeconds);
    frame.Seal(0);
    Send(frame);
}

// ── Requests: each answered once, by its result in parts or an error ─────────────────────────────

// A request's arguments by their index in its call, as the hub sent them.
class RequestArguments
{
private:
    bool m_has[HUB_ARGUMENTS_MAX];
    long m_integers[HUB_ARGUMENTS_MAX];
    double m_doubles[HUB_ARGUMENTS_MAX];
    string m_strings[HUB_ARGUMENTS_MAX];

    // A u32 count, then each request id as a u32; a count past the bytes left does not fit.
    bool ReadIds(BinaryReader &reader)
    {
        const uint count = reader.U32();
        const bool fits = !reader.failed && count <= (uint)reader.Remaining() / 4;
        if (fits)
        {
            ArrayResize(ids, (int)count);
            for (uint i = 0; i < count; i++)
                ids[i] = reader.U32();
        }
        return fits;
    }

    // A u32 count, then each order ticket as a u64; a count past the bytes left does not fit.
    bool ReadTickets(BinaryReader &reader)
    {
        const uint count = reader.U32();
        const bool fits = !reader.failed && count <= (uint)reader.Remaining() / 8;
        if (fits)
        {
            ArrayResize(tickets, (int)count);
            for (uint i = 0; i < count; i++)
                tickets[i] = reader.U64();
        }
        return fits;
    }

    bool ReadValue(const ENUM_HUB_ARGUMENT type, const int index, BinaryReader &reader)
    {
        bool fits = true;
        switch (type)
        {
        case HUB_ARGUMENT_INTEGER:
        case HUB_ARGUMENT_EPOCH:
            m_integers[index] = reader.I64();
            break;
        case HUB_ARGUMENT_STRING:
            m_strings[index] = reader.String();
            break;
        case HUB_ARGUMENT_DOUBLE:
            m_doubles[index] = reader.F64();
            break;
        case HUB_ARGUMENT_REQUEST_IDS:
            fits = ReadIds(reader);
            break;
        case HUB_ARGUMENT_TICKETS:
            fits = ReadTickets(reader);
            break;
        default:
            // A type the EA reads no argument of.
            fits = false;
            break;
        }
        return fits && !reader.failed;
    }

public:
    uint ids[];
    ulong tickets[];

    RequestArguments()
    {
        for (int i = 0; i < HUB_ARGUMENTS_MAX; i++)
        {
            m_has[i] = false;
            m_integers[i] = 0;
            m_doubles[i] = 0.0;
            m_strings[i] = "";
        }
    }

    // Reads `count` arguments of the call, each its index, ascending, and its value; false for
    // arguments out of the call's layout.
    bool Read(const ENUM_HUB_CALL call, const uint count, BinaryReader &reader)
    {
        bool fits = true;
        int last = -1;
        for (uint k = 0; k < count && fits; k++)
        {
            const int index = reader.U8();
            ENUM_HUB_ARGUMENT type = HUB_ARGUMENT_INTEGER;
            if (reader.failed || index <= last || !HubArgumentType(call, index, type))
            {
                fits = false;
            }
            else
            {
                last = index;
                m_has[index] = true;
                fits = ReadValue(type, index, reader);
            }
        }
        return fits && reader.Done();
    }

    bool Has(const int index) const { return m_has[index]; }
    long Integer(const int index) const { return m_integers[index]; }
    double Double(const int index) const { return m_doubles[index]; }
    string String(const int index) const { return m_strings[index]; }
};

// A request's answer, built by its call's handler: its result's records back to back in rows, each
// ending at its offset in ends; or, once failed, why and the MQL5 error the call met.
class Answer
{
public:
    BinaryWriter rows;
    int ends[];
    bool failed;
    string message;
    int error;

    Answer() : failed(false), message(""), error(0) {}

    // Marks the end of the record just written to rows.
    void Record()
    {
        const int n = ArraySize(ends);
        ArrayResize(ends, n + 1, 64);
        ends[n] = rows.Size();
    }

    void Fail(const string why, const int mql5Error)
    {
        failed = true;
        message = why;
        error = mql5Error;
    }

    // Fails the answer naming every property of `record` a generated writer could not read, each
    // with its error; the first one's error is the answer's.
    void FailRead(const string record, const HubPropertyFailures &failures)
    {
        int listed = failures.count;
        if (listed > HUB_PROPERTY_FAILURES_MAX)
            listed = HUB_PROPERTY_FAILURES_MAX;
        string named = "";
        for (int i = 0; i < listed; i++)
        {
            if (i > 0)
                named += ", ";
            named += StringFormat("%s (%d)", failures.properties[i], failures.errors[i]);
        }
        if (failures.count > listed)
            named += StringFormat(" and %d more", failures.count - listed);
        Fail(StringFormat("%s: %s could not be read", record, named), failures.errors[0]);
    }
};

void SendPart(const ulong requestId, const uint part, const bool last, const int lastError,
              BinaryWriter &rows, const int start, const int end, const int records)
{
    ushort flags = HUB_FLAG_OK;
    if (last)
        flags = HUB_FLAG_OK | HUB_FLAG_LAST;
    uchar bytes[];
    rows.Slice(start, end - start, bytes);
    BinaryWriter frame;
    frame.Begin(HUB_FRAME_ANSWER, flags, requestId);
    frame.U32(part);
    frame.I32(lastError);
    frame.Bytes(bytes, 0, ArraySize(bytes));
    frame.Seal((uint)records);
    Send(frame);
}

// Answers a request with an error, the MQL5 error its last_error; a deferring kind carries the
// delay before the request is asked again.
void SendError(const ulong requestId, const ENUM_HUB_ERROR kind, const string message,
               const int error)
{
    BinaryWriter frame;
    frame.Begin(HUB_FRAME_ANSWER, HUB_FLAG_LAST, requestId);
    frame.U32(0);
    frame.I32(error);
    frame.U8((uchar)kind);
    frame.String(message);
    if (HubDefers(kind))
        frame.U32(HUB_RETRY_AFTER_MS);
    frame.Seal(0);
    Send(frame);
}

// Answers the hub's cancel of a read, which ends the read at the hub.
void SendCancelled(const ulong requestId)
{
    SendError(requestId, HUB_ERROR_CANCELLED, "the read is cancelled", 0);
}

// ── The spawner's calls: the account ─────────────────────────────────────────────────────────────

void AnswerSymbols(RequestArguments &arguments, Answer &answer)
{
    if (arguments.String(HUB_ARG_SYMBOLS_GET_GROUP) != "")
    {
        answer.Fail("a group filter is not served", ERR_FUNCTION_NOT_ALLOWED);
    }
    else
    {
        // Every symbol the terminal knows, in Market Watch or not, by its definition; one property
        // that cannot be read fails the listing.
        const int total = SymbolsTotal(false);
        HubPropertyFailures failures;
        for (int i = 0; i < total && !answer.failed; i++)
        {
            const string name = SymbolName(i, false);
            if (WriteSymbolListing(answer.rows, name, failures))
                answer.Record();
            else
                answer.FailRead(name, failures);
        }
    }
}

void AnswerPositions(RequestArguments &arguments, Answer &answer)
{
    if (arguments.String(HUB_ARG_POSITIONS_GET_GROUP) != "")
    {
        answer.Fail("a group filter is not served", ERR_FUNCTION_NOT_ALLOWED);
    }
    else
    {
        const bool bySymbol = arguments.Has(HUB_ARG_POSITIONS_GET_SYMBOL);
        const bool byTicket = arguments.Has(HUB_ARG_POSITIONS_GET_TICKET);
        const string symbol = arguments.String(HUB_ARG_POSITIONS_GET_SYMBOL);
        const ulong ticket = (ulong)arguments.Integer(HUB_ARG_POSITIONS_GET_TICKET);
        const int total = PositionsTotal();
        HubPropertyFailures failures;
        for (int i = 0; i < total && !answer.failed; i++)
        {
            // Each selects the position for the writer.
            const string held = PositionGetSymbol(i);
            const ulong heldTicket = PositionGetTicket(i);
            if (heldTicket > 0 && (!bySymbol || held == symbol)
                && (!byTicket || heldTicket == ticket))
            {
                if (WritePosition(answer.rows, failures))
                    answer.Record();
                else
                    answer.FailRead(StringFormat("position %I64u", heldTicket), failures);
            }
        }
    }
}

void AnswerOrders(RequestArguments &arguments, Answer &answer)
{
    if (arguments.String(HUB_ARG_ORDERS_GET_GROUP) != "")
    {
        answer.Fail("a group filter is not served", ERR_FUNCTION_NOT_ALLOWED);
    }
    else
    {
        const bool bySymbol = arguments.Has(HUB_ARG_ORDERS_GET_SYMBOL);
        const bool byTicket = arguments.Has(HUB_ARG_ORDERS_GET_TICKET);
        const string symbol = arguments.String(HUB_ARG_ORDERS_GET_SYMBOL);
        const ulong ticket = (ulong)arguments.Integer(HUB_ARG_ORDERS_GET_TICKET);
        const int total = OrdersTotal();
        HubPropertyFailures failures;
        for (int i = 0; i < total && !answer.failed; i++)
        {
            // Selects the order for the writer.
            const ulong held = OrderGetTicket(i);
            if (held > 0 && (!bySymbol || OrderGetString(ORDER_SYMBOL) == symbol)
                && (!byTicket || held == ticket))
            {
                if (WriteOrder(answer.rows, failures))
                    answer.Record();
                else
                    answer.FailRead(StringFormat("order %I64u", held), failures);
            }
        }
    }
}

// The orders of the history a query names: one by its ticket, every one of a position, or those of
// a window on the broker's clock.
void AnswerHistoryOrders(RequestArguments &arguments, Answer &answer)
{
    if (arguments.String(HUB_ARG_HISTORY_ORDERS_GET_GROUP) != "")
    {
        answer.Fail("a group filter is not served", ERR_FUNCTION_NOT_ALLOWED);
    }
    else if (arguments.Has(HUB_ARG_HISTORY_ORDERS_GET_TICKET))
    {
        // A ticket the history does not hold answers no record, its error the answer's.
        const ulong ticket = (ulong)arguments.Integer(HUB_ARG_HISTORY_ORDERS_GET_TICKET);
        SendBusy(BUSY_HISTORY_SELECT_S);
        ResetLastError();
        if (HistoryOrderSelect(ticket))
            AnswerHistoryOrder(answer, ticket);
    }
    else if (arguments.Has(HUB_ARG_HISTORY_ORDERS_GET_POSITION))
    {
        SendBusy(BUSY_HISTORY_SELECT_S);
        ResetLastError();
        if (HistorySelectByPosition(arguments.Integer(HUB_ARG_HISTORY_ORDERS_GET_POSITION)))
            AnswerSelectedOrders(answer);
        else
            answer.Fail("HistorySelectByPosition failed", GetLastError());
    }
    else
    {
        SendBusy(BUSY_HISTORY_SELECT_S);
        ResetLastError();
        if (HistorySelect((datetime)arguments.Integer(HUB_ARG_HISTORY_ORDERS_GET_DATE_FROM),
                          (datetime)arguments.Integer(HUB_ARG_HISTORY_ORDERS_GET_DATE_TO)))
            AnswerSelectedOrders(answer);
        else
            answer.Fail("HistorySelect failed", GetLastError());
    }
}

void AnswerHistoryOrder(Answer &answer, const ulong ticket)
{
    HubPropertyFailures failures;
    if (WriteHistoryOrder(answer.rows, ticket, failures))
        answer.Record();
    else
        answer.FailRead(StringFormat("order %I64u", ticket), failures);
}

void AnswerSelectedOrders(Answer &answer)
{
    const int total = HistoryOrdersTotal();
    for (int i = 0; i < total && !answer.failed; i++)
    {
        const ulong ticket = HistoryOrderGetTicket(i);
        if (ticket > 0)
            AnswerHistoryOrder(answer, ticket);
    }
}

// The deals of the history a query names: the one its ticket names, every one of a position, or
// those of a window on the broker's clock.
void AnswerHistoryDeals(RequestArguments &arguments, Answer &answer)
{
    if (arguments.String(HUB_ARG_HISTORY_DEALS_GET_GROUP) != "")
    {
        answer.Fail("a group filter is not served", ERR_FUNCTION_NOT_ALLOWED);
    }
    else if (arguments.Has(HUB_ARG_HISTORY_DEALS_GET_TICKET))
    {
        // A ticket the history does not hold answers no record, its error the answer's.
        const ulong ticket = (ulong)arguments.Integer(HUB_ARG_HISTORY_DEALS_GET_TICKET);
        SendBusy(BUSY_HISTORY_SELECT_S);
        ResetLastError();
        if (HistoryDealSelect(ticket))
            AnswerDeal(answer, ticket);
    }
    else if (arguments.Has(HUB_ARG_HISTORY_DEALS_GET_POSITION))
    {
        SendBusy(BUSY_HISTORY_SELECT_S);
        ResetLastError();
        if (HistorySelectByPosition(arguments.Integer(HUB_ARG_HISTORY_DEALS_GET_POSITION)))
            AnswerSelectedDeals(answer);
        else
            answer.Fail("HistorySelectByPosition failed", GetLastError());
    }
    else
    {
        SendBusy(BUSY_HISTORY_SELECT_S);
        ResetLastError();
        if (HistorySelect((datetime)arguments.Integer(HUB_ARG_HISTORY_DEALS_GET_DATE_FROM),
                          (datetime)arguments.Integer(HUB_ARG_HISTORY_DEALS_GET_DATE_TO)))
            AnswerSelectedDeals(answer);
        else
            answer.Fail("HistorySelect failed", GetLastError());
    }
}

void AnswerDeal(Answer &answer, const ulong ticket)
{
    HubPropertyFailures failures;
    if (WriteDeal(answer.rows, ticket, failures))
        answer.Record();
    else
        answer.FailRead(StringFormat("deal %I64u", ticket), failures);
}

void AnswerSelectedDeals(Answer &answer)
{
    const int total = HistoryDealsTotal();
    for (int i = 0; i < total && !answer.failed; i++)
    {
        const ulong ticket = HistoryDealGetTicket(i);
        if (ticket > 0)
            AnswerDeal(answer, ticket);
    }
}

void ServeAccount(const ENUM_HUB_CALL call, RequestArguments &arguments, Answer &answer)
{
    HubPropertyFailures failures;
    switch (call)
    {
    case HUB_CALL_ACCOUNT_INFO:
        if (WriteAccountInfo(answer.rows, failures))
            answer.Record();
        else
            answer.FailRead("the account", failures);
        break;
    case HUB_CALL_TERMINAL_INFO:
        if (WriteTerminalInfo(answer.rows, failures))
            answer.Record();
        else
            answer.FailRead("the terminal", failures);
        break;
    case HUB_CALL_SYMBOLS_GET:
        AnswerSymbols(arguments, answer);
        break;
    case HUB_CALL_SYMBOL_MARGIN_RATE:
        if (WriteSymbolMarginRate(
                answer.rows, arguments.String(HUB_ARG_SYMBOL_MARGIN_RATE_SYMBOL)))
            answer.Record();
        else
            answer.Fail("SymbolInfoMarginRate failed", GetLastError());
        break;
    case HUB_CALL_POSITIONS_GET:
        AnswerPositions(arguments, answer);
        break;
    case HUB_CALL_ORDERS_GET:
        AnswerOrders(arguments, answer);
        break;
    case HUB_CALL_HISTORY_ORDERS_GET:
        AnswerHistoryOrders(arguments, answer);
        break;
    case HUB_CALL_HISTORY_DEALS_GET:
        AnswerHistoryDeals(arguments, answer);
        break;
    default:
        answer.Fail("the call is not served by this EA's role", ERR_FUNCTION_NOT_ALLOWED);
        break;
    }
}

// A request answered from the timer, prepared after the drain — an account read, or an outcomes
// read on the execution EA — or one served at once whose answer runs past its first part; each part
// after the first goes out once the hub has credited the one before it.
class QueuedRequest
{
public:
    ulong id;
    ENUM_HUB_CALL call;
    RequestArguments arguments;
    Answer answer;
    bool prepared;
    int lastError;
    uint part;
    // The first record of the next part, and its first byte.
    int first;
    int start;
    // Whether the part sent last awaits the hub's credit.
    bool awaiting;

    QueuedRequest(const ulong requestId, const ENUM_HUB_CALL requested)
        : id(requestId), call(requested), prepared(false), lastError(0), part(0),
          first(0), start(0), awaiting(false) {}
};
QueuedRequest *g_queued[];
// Where the next pass starts looking for a queued request whose credit stands.
int g_queuedTurn = 0;

// Takes the answer a handler built, with the MQL5 error it left, as ready to send.
void Prepared(QueuedRequest *r, const int lastError)
{
    r.lastError = lastError;
    r.prepared = true;
    if (r.answer.rows.failed)
        r.answer.Fail("a record holds a string too long for the protocol", 0);
}

// Sends the request's next answer part: its records in parts of at most HUB_PART_BYTES result
// bytes, numbered from 0 and the last flagged, each carrying the MQL5 error the call left; or the
// error it met. True once the last is sent.
bool SendAnswer(QueuedRequest *r)
{
    bool last = r.answer.failed;
    if (r.answer.failed)
    {
        SendError(r.id, HUB_ERROR_EA_ERROR, r.answer.message, r.answer.error);
    }
    else
    {
        const int records = ArraySize(r.answer.ends);
        int next = r.first;
        while (next < records && (next == r.first
               || r.answer.ends[next] - r.start <= HUB_PART_BYTES))
            next++;
        const int end = next == 0 ? 0 : r.answer.ends[next - 1];
        last = next == records;
        SendPart(r.id, r.part, last, r.lastError, r.answer.rows, r.start, end, next - r.first);
        r.part++;
        r.start = end;
        r.first = next;
    }
    return last;
}

int QueuedIndex(const ulong requestId)
{
    for (int i = 0; i < ArraySize(g_queued); i++)
        if (g_queued[i].id == requestId)
            return i;
    return -1;
}

void DropQueued(const int index)
{
    QueuedRequest *r = g_queued[index];
    ArrayRemove(g_queued, index, 1);
    delete r;
}

void DropAllQueued()
{
    for (int i = 0; i < ArraySize(g_queued); i++)
        delete g_queued[i];
    ArrayFree(g_queued);
}

void StartQueued(const ulong requestId, const ENUM_HUB_CALL call, const uint count,
                 BinaryReader &reader)
{
    QueuedRequest *r = new QueuedRequest(requestId, call);
    if (!r.arguments.Read(call, count, reader))
    {
        SendError(requestId, HUB_ERROR_EA_ERROR, "arguments out of the call's layout",
                  ERR_INVALID_PARAMETER);
        delete r;
    }
    else
    {
        const int n = ArraySize(g_queued);
        ArrayResize(g_queued, n + 1);
        g_queued[n] = r;
    }
}

// Sends one part of the next prepared request in turn whose credit stands, then prepares the oldest
// request not yet prepared, beside any answer awaiting its credit.
void ServeQueue()
{
    const int queued = ArraySize(g_queued);
    for (int k = 0; k < queued; k++)
    {
        const int i = (g_queuedTurn + k) % queued;
        QueuedRequest *r = g_queued[i];
        if (r.prepared && !r.awaiting)
        {
            if (SendAnswer(r))
            {
                DropQueued(i);
                g_queuedTurn = i;
            }
            else
            {
                r.awaiting = true;
                g_queuedTurn = i + 1;
            }
            break;
        }
    }
    for (int i = 0; i < ArraySize(g_queued); i++)
    {
        QueuedRequest *r = g_queued[i];
        if (!r.prepared)
        {
            ResetLastError();
            if (Role == ROLE_EXECUTION)
                AnswerOutcomes(r.arguments, r.answer);
            else
                ServeAccount(r.call, r.arguments, r.answer);
            Prepared(r, GetLastError());
            break;
        }
    }
}

// ── The publisher's calls: its symbol ────────────────────────────────────────────────────────────

void AnswerSymbolInfo(RequestArguments &arguments, Answer &answer)
{
    const string symbol = arguments.String(HUB_ARG_SYMBOL_INFO_SYMBOL);
    bool custom = false;
    HubPropertyFailures failures;
    if (!SymbolExist(symbol, custom))
        answer.Fail("SymbolExist found no such symbol", ERR_MARKET_UNKNOWN_SYMBOL);
    else if (WriteSymbolInfo(answer.rows, symbol, failures))
        answer.Record();
    else
        answer.FailRead(symbol, failures);
}

void AnswerSymbolInfoTick(RequestArguments &arguments, Answer &answer)
{
    MqlTick tick;
    if (SymbolInfoTick(arguments.String(HUB_ARG_SYMBOL_INFO_TICK_SYMBOL), tick))
    {
        answer.rows.Tick(tick);
        answer.Record();
    }
    else
    {
        answer.Fail("SymbolInfoTick failed", GetLastError());
    }
}

void ServeSymbol(const ENUM_HUB_CALL call, RequestArguments &arguments, Answer &answer)
{
    switch (call)
    {
    case HUB_CALL_SYMBOL_INFO:
        AnswerSymbolInfo(arguments, answer);
        break;
    case HUB_CALL_SYMBOL_INFO_TICK:
        AnswerSymbolInfoTick(arguments, answer);
        break;
    case HUB_CALL_POSITIONS_GET:
    case HUB_CALL_ORDERS_GET:
    case HUB_CALL_SYMBOL_MARGIN_RATE:
        ServeAccount(call, arguments, answer);
        break;
    default:
        answer.Fail("the call is not served by this EA's role", ERR_FUNCTION_NOT_ALLOWED);
        break;
    }
}

// ── The execution EA's calls: every symbol's order intents and outcomes ──────────────────────────

void RecordOrderTiming(const ulong requestId, const MqlTradeRequest &request, const bool sent,
                       const MqlTradeResult &result, const ulong callAt, const ulong returnAt)
{
    const int position = ArraySize(g_orderTimings);
    ArrayResize(g_orderTimings, position + 1);
    g_orderTimings[position].hubId = requestId;
    g_orderTimings[position].position = position;
    g_orderTimings[position].readAt = g_readAt;
    g_orderTimings[position].callAt = callAt;
    g_orderTimings[position].returnAt = returnAt;
    g_orderTimings[position].sent = sent;
    g_orderTimings[position].retcode = result.retcode;
    g_orderTimings[position].requestId = result.request_id;
    g_orderTimings[position].magic = request.magic;
    g_orderTimings[position].symbol = request.symbol;
    g_orderTimings[position].comment = request.comment;
}

// The burst test's clock, read only while it times orders.
ulong OrderClock()
{
    ulong now = 0;
    if (TimeOrders)
        now = GetMicrosecondCount();
    return now;
}

// Answers one venue action's row: the request sent or built, MT5's result, and the error a send
// the terminal refused left.
void AnswerRow(Answer &answer, const MqlTradeRequest &request, const MqlTradeResult &result,
               const int error)
{
    WriteTradeRequest(answer.rows, request);
    WriteTradeResult(answer.rows, result);
    answer.rows.I32(error);
    answer.Record();
}

// Sends a request blind; the row it answers means sent, and the REQUEST transaction carrying its
// request_id is the venue's verdict. A request the terminal refuses itself is answered with the
// result and the error that say why.
void SendRow(const ulong requestId, Answer &answer, MqlTradeRequest &request, const ulong callAt)
{
    MqlTradeResult result;
    ZeroMemory(result);
    ResetLastError();
    const bool sent = OrderSendAsync(request, result);
    const ulong returnAt = OrderClock();
    int error = 0;
    if (!sent)
    {
        error = GetLastError();
        PrintFormat("ticks: '%s' the terminal refused a trade request: retcode %u, error %d",
                    request.symbol, result.retcode, error);
    }
    if (TimeOrders)
        RecordOrderTiming(requestId, request, sent, result, callAt, returnAt);
    AnswerRow(answer, request, result, error);
}

// Answers a request the EA does not send because a translation found nothing, with the venue's own
// retcode and words for that condition.
void StateRow(const ulong requestId, Answer &answer, const MqlTradeRequest &request,
              const uint retcode, const string comment, const ulong callAt)
{
    MqlTradeResult result;
    ZeroMemory(result);
    result.retcode = retcode;
    result.comment = comment;
    if (TimeOrders)
        RecordOrderTiming(requestId, request, false, result, callAt, OrderClock());
    AnswerRow(answer, request, result, 0);
}

// The ticket the terminal holds a position under, from the identifier that outlives it: a service
// operation can re-open a position under a new ticket. 0 when the terminal holds no such position.
ulong PositionTicket(const ulong identifier)
{
    ulong ticket = 0;
    if (PositionSelectByTicket(identifier)
        && (ulong)PositionGetInteger(POSITION_IDENTIFIER) == identifier)
        ticket = identifier;
    for (int i = 0; i < PositionsTotal() && ticket == 0; i++)
    {
        // Selects the position for the identifier's read.
        const ulong held = PositionGetTicket(i);
        if (held > 0 && (ulong)PositionGetInteger(POSITION_IDENTIFIER) == identifier)
            ticket = held;
    }
    return ticket;
}

// The price a market deal of the side trades at: the ask for a buy, the bid for a sell. False while
// the symbol has no quote: an unselected or closed symbol quotes zeros.
bool MarketPrice(const string symbol, const ENUM_COMMAND_SIDE side, double &price)
{
    MqlTick tick;
    const bool quoted = SymbolInfoTick(symbol, tick) && tick.time != 0;
    if (quoted && side == COMMAND_SIDE_BUY)
        price = tick.ask;
    else if (quoted)
        price = tick.bid;
    return quoted;
}

// A deal's filling: IOC where the symbol allows it, else FOK, else RETURN. A read that fails leaves
// the enum's zero, for MT5 to rule on.
ENUM_ORDER_TYPE_FILLING DealFilling(const string symbol)
{
    ENUM_ORDER_TYPE_FILLING filling = (ENUM_ORDER_TYPE_FILLING)0;
    long allowed = 0;
    if (SymbolInfoInteger(symbol, SYMBOL_FILLING_MODE, allowed))
    {
        if ((allowed & SYMBOL_FILLING_IOC) != 0)
            filling = ORDER_FILLING_IOC;
        else if ((allowed & SYMBOL_FILLING_FOK) != 0)
            filling = ORDER_FILLING_FOK;
        else
            filling = ORDER_FILLING_RETURN;
    }
    return filling;
}

// Sends a market deal of the side at its price with the symbol's filling, or states that the symbol
// has no quote. Instant and request execution need the price; market execution ignores it.
void SendDeal(const ulong requestId, Answer &answer, MqlTradeRequest &request,
              const ENUM_COMMAND_SIDE side, const ulong callAt)
{
    request.action = TRADE_ACTION_DEAL;
    if (side == COMMAND_SIDE_BUY)
        request.type = ORDER_TYPE_BUY;
    else
        request.type = ORDER_TYPE_SELL;
    double price = 0.0;
    if (MarketPrice(request.symbol, side, price))
    {
        request.price = price;
        request.type_filling = DealFilling(request.symbol);
        SendRow(requestId, answer, request, callAt);
    }
    else
    {
        StateRow(requestId, answer, request, TRADE_RETCODE_PRICE_OFF,
                 "There are no quotes to process the request", callAt);
    }
}

// A pending order's prices as its kind places them: a limit at its price, a stop at its trigger,
// and a stop-limit at its trigger with its price as the limit.
void LayOutPrices(MqlTradeRequest &request, const ENUM_COMMAND_KIND kind, const double price,
                  const double trigger)
{
    if (kind == COMMAND_KIND_STOP)
    {
        request.price = trigger;
    }
    else if (kind == COMMAND_KIND_STOP_LIMIT)
    {
        request.price = trigger;
        request.stoplimit = price;
    }
    else
    {
        request.price = price;
    }
}

// A pending order's lifetime: good till cancelled at 0, else until the broker second.
void LayOutExpiry(MqlTradeRequest &request, const long expiry)
{
    if (expiry == 0)
    {
        request.type_time = ORDER_TIME_GTC;
    }
    else
    {
        request.type_time = ORDER_TIME_SPECIFIED;
        request.expiration = (datetime)expiry;
    }
}

ENUM_ORDER_TYPE PendingType(const ENUM_COMMAND_KIND kind, const ENUM_COMMAND_SIDE side)
{
    ENUM_ORDER_TYPE type = ORDER_TYPE_BUY_LIMIT;
    if (kind == COMMAND_KIND_LIMIT && side == COMMAND_SIDE_SELL)
        type = ORDER_TYPE_SELL_LIMIT;
    else if (kind == COMMAND_KIND_STOP && side == COMMAND_SIDE_BUY)
        type = ORDER_TYPE_BUY_STOP;
    else if (kind == COMMAND_KIND_STOP)
        type = ORDER_TYPE_SELL_STOP;
    else if (kind == COMMAND_KIND_STOP_LIMIT && side == COMMAND_SIDE_BUY)
        type = ORDER_TYPE_BUY_STOP_LIMIT;
    else if (kind == COMMAND_KIND_STOP_LIMIT)
        type = ORDER_TYPE_SELL_STOP_LIMIT;
    return type;
}

void ServeSubmit(const ulong requestId, RequestArguments &arguments, Answer &answer,
                 const ulong callAt)
{
    MqlTradeRequest request;
    ZeroMemory(request);
    request.symbol = arguments.String(HUB_ARG_SUBMIT_SYMBOL);
    request.magic = (ulong)arguments.Integer(HUB_ARG_SUBMIT_MAGIC);
    request.comment = arguments.String(HUB_ARG_SUBMIT_COMMENT);
    request.volume = arguments.Double(HUB_ARG_SUBMIT_VOLUME);
    const ENUM_COMMAND_SIDE side = (ENUM_COMMAND_SIDE)arguments.Integer(HUB_ARG_SUBMIT_SIDE);
    const ENUM_COMMAND_KIND kind = (ENUM_COMMAND_KIND)arguments.Integer(HUB_ARG_SUBMIT_KIND);
    if (kind == COMMAND_KIND_MARKET)
    {
        request.deviation = (ulong)arguments.Integer(HUB_ARG_SUBMIT_DEVIATION);
        SendDeal(requestId, answer, request, side, callAt);
    }
    else
    {
        request.action = TRADE_ACTION_PENDING;
        request.type = PendingType(kind, side);
        // Every symbol fills a pending order RETURN.
        request.type_filling = ORDER_FILLING_RETURN;
        LayOutPrices(request, kind, arguments.Double(HUB_ARG_SUBMIT_PRICE),
                     arguments.Double(HUB_ARG_SUBMIT_TRIGGER));
        LayOutExpiry(request, arguments.Integer(HUB_ARG_SUBMIT_EXPIRY));
        SendRow(requestId, answer, request, callAt);
    }
}

// A close: a deal of the side against the position's ticket. A position the terminal no longer
// holds is stated closed: a deal naming no position would open a new one.
void ServeClose(const ulong requestId, RequestArguments &arguments, Answer &answer,
                const ulong callAt)
{
    MqlTradeRequest request;
    ZeroMemory(request);
    request.action = TRADE_ACTION_DEAL;
    request.symbol = arguments.String(HUB_ARG_CLOSE_SYMBOL);
    request.magic = (ulong)arguments.Integer(HUB_ARG_CLOSE_MAGIC);
    request.comment = arguments.String(HUB_ARG_CLOSE_COMMENT);
    request.volume = arguments.Double(HUB_ARG_CLOSE_VOLUME);
    request.deviation = (ulong)arguments.Integer(HUB_ARG_CLOSE_DEVIATION);
    request.position = PositionTicket((ulong)arguments.Integer(HUB_ARG_CLOSE_POSITION));
    const ENUM_COMMAND_SIDE side = (ENUM_COMMAND_SIDE)arguments.Integer(HUB_ARG_CLOSE_SIDE);
    if (request.position == 0)
        StateRow(requestId, answer, request, TRADE_RETCODE_POSITION_CLOSED,
                 "Position with the specified POSITION_IDENTIFIER has already been closed", callAt);
    else
        SendDeal(requestId, answer, request, side, callAt);
}

// A bracket: both levels of the position's stop loss and take profit, 0 clearing one. The exit's
// slot and generation name it to the client alone: the venue holds one level per slot.
void ServeBracket(const ulong requestId, RequestArguments &arguments, Answer &answer,
                  const ulong callAt)
{
    MqlTradeRequest request;
    ZeroMemory(request);
    request.action = TRADE_ACTION_SLTP;
    request.symbol = arguments.String(HUB_ARG_BRACKET_SYMBOL);
    request.magic = (ulong)arguments.Integer(HUB_ARG_BRACKET_MAGIC);
    request.sl = arguments.Double(HUB_ARG_BRACKET_SL);
    request.tp = arguments.Double(HUB_ARG_BRACKET_TP);
    request.position = PositionTicket((ulong)arguments.Integer(HUB_ARG_BRACKET_POSITION));
    if (request.position == 0)
        StateRow(requestId, answer, request, TRADE_RETCODE_POSITION_CLOSED,
                 "Position with the specified POSITION_IDENTIFIER has already been closed", callAt);
    else
        SendRow(requestId, answer, request, callAt);
}

void ServeModify(const ulong requestId, RequestArguments &arguments, Answer &answer,
                 const ulong callAt)
{
    MqlTradeRequest request;
    ZeroMemory(request);
    request.action = TRADE_ACTION_MODIFY;
    request.symbol = arguments.String(HUB_ARG_MODIFY_SYMBOL);
    request.magic = (ulong)arguments.Integer(HUB_ARG_MODIFY_MAGIC);
    request.order = (ulong)arguments.Integer(HUB_ARG_MODIFY_TICKET);
    LayOutPrices(request, (ENUM_COMMAND_KIND)arguments.Integer(HUB_ARG_MODIFY_KIND),
                 arguments.Double(HUB_ARG_MODIFY_PRICE), arguments.Double(HUB_ARG_MODIFY_TRIGGER));
    LayOutExpiry(request, arguments.Integer(HUB_ARG_MODIFY_EXPIRY));
    SendRow(requestId, answer, request, callAt);
}

// A cancel: one remove per ticket, in the order named, each its own row.
void ServeCancel(const ulong requestId, RequestArguments &arguments, Answer &answer,
                 const ulong callAt)
{
    for (int i = 0; i < ArraySize(arguments.tickets); i++)
    {
        MqlTradeRequest request;
        ZeroMemory(request);
        request.action = TRADE_ACTION_REMOVE;
        request.symbol = arguments.String(HUB_ARG_CANCEL_SYMBOL);
        request.magic = (ulong)arguments.Integer(HUB_ARG_CANCEL_MAGIC);
        request.order = arguments.tickets[i];
        ulong startedAt = callAt;
        if (i > 0)
            startedAt = OrderClock();
        SendRow(requestId, answer, request, startedAt);
    }
}

// Translates an order intent into the venue's requests from the terminal's own memory and sends
// each blind; no call here waits, so none announces a busy. The symbol and magic go into every
// request, which keys its outcome.
void ServeExecution(const ulong requestId, const ENUM_HUB_CALL call, RequestArguments &arguments,
                    Answer &answer)
{
    const ulong callAt = OrderClock();
    switch (call)
    {
    case HUB_CALL_SUBMIT:
        ServeSubmit(requestId, arguments, answer, callAt);
        break;
    case HUB_CALL_CLOSE:
        ServeClose(requestId, arguments, answer, callAt);
        break;
    case HUB_CALL_BRACKET:
        ServeBracket(requestId, arguments, answer, callAt);
        break;
    case HUB_CALL_MODIFY:
        ServeModify(requestId, arguments, answer, callAt);
        break;
    case HUB_CALL_CANCEL:
        ServeCancel(requestId, arguments, answer, callAt);
        break;
    default:
        answer.Fail("the call is not served by this EA's role", ERR_FUNCTION_NOT_ALLOWED);
        break;
    }
}

// Prints the order records of the drain that started at `started` and forgets them.
void PrintOrderTimings(const ulong started)
{
    const int orders = ArraySize(g_orderTimings);
    if (orders > 0)
    {
        PrintFormat("ticks: drain timing: pass=%I64u orders=%d E_START=%I64u E_END=%I64u", g_pass,
                    orders, started, GetMicrosecondCount());
        for (int i = 0; i < orders; i++)
            PrintFormat("ticks: order timing: hub_id=%I64u pass=%I64u position=%d E_READ=%I64u "
                        "E_CALL=%I64u E_RETURN=%I64u sent=%s retcode=%u request_id=%u "
                        "symbol=%s magic=%I64u comment=%s",
                        g_orderTimings[i].hubId, g_pass, g_orderTimings[i].position,
                        g_orderTimings[i].readAt, g_orderTimings[i].callAt,
                        g_orderTimings[i].returnAt, g_orderTimings[i].sent ? "true" : "false",
                        g_orderTimings[i].retcode, g_orderTimings[i].requestId,
                        g_orderTimings[i].symbol, g_orderTimings[i].magic,
                        g_orderTimings[i].comment);
        ArrayResize(g_orderTimings, 0);
    }
}

// The outcome ring of the symbol, or NULL while no REQUEST transaction has named it.
OutcomeRing *RingOf(const string symbol)
{
    for (int i = 0; i < ArraySize(g_outcomeRings); i++)
        if (g_outcomeRings[i].symbol == symbol)
            return g_outcomeRings[i];
    return NULL;
}

// The ring's slot holding the request id's transaction, or -1.
int OutcomeSlot(const OutcomeRing *ring, const uint requestId)
{
    for (int age = 0; age < ring.held; age++)
    {
        const int slot = (ring.next - 1 - age + OUTCOME_RING) % OUTCOME_RING;
        if (ring.outcomes[slot].requestId == requestId)
            return slot;
    }
    return -1;
}

// Each request id's transaction the symbol's outcome ring holds, in the order asked; an id it no
// longer holds answers nothing.
void AnswerOutcomes(RequestArguments &arguments, Answer &answer)
{
    OutcomeRing *ring = RingOf(arguments.String(HUB_ARG_OUTCOMES_SYMBOL));
    if (ring != NULL)
    {
        for (int i = 0; i < ArraySize(arguments.ids); i++)
        {
            const int slot = OutcomeSlot(ring, arguments.ids[i]);
            if (slot >= 0)
            {
                answer.rows.Bytes(ring.outcomes[slot].record, 0,
                                  ArraySize(ring.outcomes[slot].record));
                answer.Record();
            }
        }
    }
}

void DropAllOutcomes()
{
    for (int i = 0; i < ArraySize(g_outcomeRings); i++)
        delete g_outcomeRings[i];
    ArrayFree(g_outcomeRings);
}

// ── The history EA's calls that answer at once: its symbol's deals ───────────────────────────────

// Every deal of a position on this chart's symbol.
void AnswerPositionDeals(const ulong requestId, RequestArguments &arguments, Answer &answer)
{
    const string symbol = arguments.String(HUB_ARG_HISTORY_DEALS_RECOVER_SYMBOL);
    if (symbol != _Symbol)
        answer.Fail(StringFormat("the deals of '%s' are not this chart's", symbol),
                    ERR_INVALID_PARAMETER);
    else
    {
        SendBusy(BUSY_HISTORY_SELECT_S);
        if (HistorySelectByPosition(arguments.Integer(HUB_ARG_HISTORY_DEALS_RECOVER_POSITION)))
            AnswerSelectedDeals(answer);
        else
            answer.Fail("HistorySelectByPosition failed", GetLastError());
    }
}

void ServeDeals(const ulong requestId, const ENUM_HUB_CALL call, RequestArguments &arguments,
                Answer &answer)
{
    switch (call)
    {
    case HUB_CALL_HISTORY_DEALS_RECOVER:
        AnswerPositionDeals(requestId, arguments, answer);
        break;
    default:
        answer.Fail("the call is not served by this EA's role", ERR_FUNCTION_NOT_ALLOWED);
        break;
    }
}

// Serves a call that answers at once, by its role: its first part now, and any after it queued for
// their credits.
void Serve(const ulong requestId, const ENUM_HUB_CALL call, RequestArguments &arguments)
{
    QueuedRequest *r = new QueuedRequest(requestId, call);
    ResetLastError();
    switch (Role)
    {
    case ROLE_ACCOUNT:
        ServeAccount(call, arguments, r.answer);
        break;
    case ROLE_PUBLISHER:
        ServeSymbol(call, arguments, r.answer);
        break;
    case ROLE_HISTORY:
        ServeDeals(requestId, call, arguments, r.answer);
        break;
    case ROLE_EXECUTION:
        ServeExecution(requestId, call, arguments, r.answer);
        break;
    }
    Prepared(r, GetLastError());
    if (SendAnswer(r))
    {
        delete r;
    }
    else
    {
        r.awaiting = true;
        const int n = ArraySize(g_queued);
        ArrayResize(g_queued, n + 1);
        g_queued[n] = r;
    }
}

// Serve one request and answer it once: a history request once the symbol is measured and its reads
// settle, any other call at once
void OnRequest(const ulong requestId, const uint count, BinaryReader &reader)
{
    const ENUM_HUB_CALL call = (ENUM_HUB_CALL)reader.U16();
    RequestArguments arguments;
    if (reader.failed)
        SendError(requestId, HUB_ERROR_EA_ERROR, "a request out of its layout",
                  ERR_INVALID_PARAMETER);
    else if (!HubServes(Role, call))
        SendError(requestId, HUB_ERROR_EA_ERROR, "the call is not served by this EA's role",
                  ERR_FUNCTION_NOT_ALLOWED);
    else if (Role == ROLE_ACCOUNT || call == HUB_CALL_OUTCOMES)
        StartQueued(requestId, call, count, reader);
    else if (!arguments.Read(call, count, reader))
        SendError(requestId, HUB_ERROR_EA_ERROR, "arguments out of the call's layout",
                  ERR_INVALID_PARAMETER);
    else if (call == HUB_CALL_COPY_RATES_RANGE || call == HUB_CALL_COPY_TICKS_RANGE
             || call == HUB_CALL_RANGES)
        StartHistory(requestId, call, arguments);
    else
        Serve(requestId, call, arguments);
}

// ── History: the symbol measured, then each read settled, answers in parts ───────────────────────

// 1970-01-02 on the broker's clock, before any plausible history: where the deep read and a frame's
// build read look.
#define BEFORE_HISTORY_SECONDS 86400
#define MINUTE_SECONDS 60
#define MINUTE_MS (MINUTE_SECONDS * 1000)
// The rows one read of a walk covers: a day of M1 bars.
#define WALK_ROWS 1440
// The turns the store's first date may stand still before it is read deep again, the deep reads
// without a movement after which the store is taken as stalled, and the polls a frame a stalled
// store leaves unbuilt gets before it is empty history.
#define STORE_STILL_TURNS 30
#define STORE_DEEP_READS 3
#define STALLED_FRAME_POLLS 90
// The reads a walk makes again for an anchor a new bar moved.
#define WALK_RESHIFTS 3

// Where a series' rows begin, in broker seconds. An empty series has no rows to serve; a capped
// frame's oldest bars are trimmed as new ones form, so its floor is measured at every request.
struct Floor
{
    bool held;
    long value;
    bool empty;
    bool capped;
};

// What a history EA's call reads: the ticks of a range the request selects, the ticks of every kind
// in a range, or the first tick of the symbol's history; the bars of a range, or a count of them
// from a position toward the past.
enum ENUM_HISTORY_READ
{
    READ_TICKS_RANGE,
    READ_EVERY_TICK_RANGE,
    READ_FIRST_TICK,
    READ_BARS_RANGE,
    READ_BARS_POS
};

// What a walk forward seeks: the first of two rows one period apart, or a row recording a spread.
enum ENUM_WALK_TEST
{
    WALK_PERIOD_PAIR,
    WALK_SPREAD
};

// How a walk forward ended: at a row that passes its test, at the current bar with none, at an
// anchor the terminal finds no bar at, or with the run stopped.
enum ENUM_WALK_END
{
    WALK_PASSED,
    WALK_EXHAUSTED,
    WALK_UNANCHORED,
    WALK_STOPPED
};

// How a run of a request ended, or that it goes on: not settled within its bound, which answers
// syncing, or failed.
enum ENUM_RUN_STATE
{
    RUN_GOING,
    RUN_UNPROVEN,
    RUN_FAILED
};

// A history request, from its arrival to its answer's last part.
class HistoryRequest
{
public:
    ulong id;
    ENUM_HUB_CALL call;
    string symbol;
    // A bar read's timeframe and its series' period.
    int timeframe;
    int period;
    // A read's window in broker seconds, and a tick read's selection.
    long from;
    long to;
    uint flags;
    // The symbol's last quote and the terminal's time as a tick read's reads begin: whether
    // SymbolInfoTick answered, its time, zero for the zero tick.
    bool quoteRead;
    long quoteTime;
    long present;
    bool answering;
    ulong startedAt;
    MqlRates rates[];
    MqlTick ticks[];
    // A ranges answer: the terminal's MaxBars, and each floor's timeframe and value.
    long maxbars;
    int rangeTimeframes[];
    long rangeFloors[];
    int sent;
    uint part;
    int lastError;
    // Whether the part sent last awaits the hub's credit, and whether the hub cancelled the read.
    bool awaiting;
    bool cancelled;

    HistoryRequest(const ulong requestId, const ENUM_HUB_CALL requested)
        : id(requestId), call(requested), symbol(""), timeframe(0), period(0), from(0), to(0),
          flags(0), quoteRead(false), quoteTime(0), present(0), answering(false),
          startedAt(0), maxbars(0), sent(0), part(0), lastError(0), awaiting(false),
          cancelled(false)
    {
    }
};

HistoryRequest *g_history[];
// The request being run, which a cancel read from inside its reads frees once the run unwinds.
HistoryRequest *g_running = NULL;
// Where the next pass starts looking for an answering request whose credit stands.
int g_historyTurn = 0;

// Tells the hub this EA is building rows, before the first row and again once the last build busy
// falls due.
void RenewEveryBusy(const ulong now)
{
    if (now - g_buildBusyAt >= (ulong)BUSY_BUILD_RENEWAL_S * 1000)
    {
        SendBusy(BUSY_BUILD_S);
        g_buildBusyAt = now;
    }
}
// The floors of this EA's series by timeframe, the ticks' under HUB_TICK_TIMEFRAME.
int g_floorSeries[];
Floor g_floors[];
// Whether the symbol is measured, whether its store is settled for this EA's life and whether by a
// stall, and its spread floor: the first M1 bar from the M1 floor on recording a spread.
bool g_measured = false;
bool g_storeSettled = false;
bool g_storeStalled = false;
bool g_spreadHeld = false;
long g_spreadFloor = 0;
long g_firstTick = 0;
bool g_ticksSettled = false;

// One run of a request: the symbol's measurement where it is not done, then the request's reads.
class HistoryRun
{
public:
    ENUM_RUN_STATE state;
    string why;
    int error;
    // The error the latest read left.
    int lastError;
    // What a syncing answer names beyond the request, empty for all but a frame build's timeout.
    string told;

    HistoryRun() : state(RUN_GOING), why(""), error(0), lastError(0), told("") {}

    bool Going() const { return state == RUN_GOING; }

    void Stop(const ENUM_RUN_STATE stopped, const string reason, const int mql5Error)
    {
        if (state == RUN_GOING)
        {
            state = stopped;
            why = reason;
            error = mql5Error;
        }
    }
};

// A walk forward through a frame: the open of the bar it reads from, its latest read and the row of
// it that passed, how many reads it made, and the error a failed shift left.
class Walk
{
public:
    long anchor;
    MqlRates rows[];
    int k;
    int reads;
    int error;

    Walk() : anchor(0), k(-1), reads(0), error(0) {}
};

bool IsBars(const HistoryRequest *r)
{
    return r.call == HUB_CALL_COPY_RATES_RANGE;
}

int RowCount(const HistoryRequest *r)
{
    int rows = 0;
    switch (r.call)
    {
    case HUB_CALL_COPY_RATES_RANGE:
        rows = ArraySize(r.rates);
        break;
    case HUB_CALL_COPY_TICKS_RANGE:
        rows = ArraySize(r.ticks);
        break;
    case HUB_CALL_RANGES:
        rows = ArraySize(r.rangeFloors);
        break;
    }
    return rows;
}

string SeriesName(const HistoryRequest *r)
{
    string name = "";
    int period = 0;
    switch (r.call)
    {
    case HUB_CALL_COPY_RATES_RANGE:
        HubSeries(r.timeframe, name, period);
        break;
    case HUB_CALL_COPY_TICKS_RANGE:
        name = HUB_TICK_SERIES;
        break;
    case HUB_CALL_RANGES:
        name = "ranges";
        break;
    }
    return name;
}

string Described(const HistoryRequest *r)
{
    if (r.call == HUB_CALL_RANGES)
        return StringFormat("%s ranges", r.symbol);
    else
        return StringFormat("%s %s broker %I64d..%I64d", r.symbol, SeriesName(r), r.from, r.to);
}

// ── Floors ───────────────────────────────────────────────────────────────────────────────────────

int FloorIndex(const int timeframe)
{
    for (int i = 0; i < ArraySize(g_floorSeries); i++)
        if (g_floorSeries[i] == timeframe)
            return i;
    return -1;
}

bool FloorHeld(const int timeframe)
{
    const int index = FloorIndex(timeframe);
    return index >= 0 && g_floors[index].held;
}

bool FloorCapped(const int timeframe)
{
    const int index = FloorIndex(timeframe);
    return index >= 0 && g_floors[index].capped;
}

// Keeps a series' floor as measured; true when it is new or moved.
bool KeepFloor(const int timeframe, const long value, const bool empty, const bool capped)
{
    int index = FloorIndex(timeframe);
    if (index < 0)
    {
        index = ArraySize(g_floorSeries);
        ArrayResize(g_floorSeries, index + 1);
        ArrayResize(g_floors, index + 1);
        g_floorSeries[index] = timeframe;
        ZeroMemory(g_floors[index]);
    }
    const bool moved = !g_floors[index].held || g_floors[index].value != value
                       || g_floors[index].empty != empty;
    g_floors[index].held = true;
    g_floors[index].value = value;
    g_floors[index].empty = empty;
    g_floors[index].capped = capped;
    return moved;
}

// ── The reads' bounds ────────────────────────────────────────────────────────────────────────────

void KeepRatesWithin(MqlRates &rows[], const long from, const long to)
{
    int kept = 0;
    for (int i = 0; i < ArraySize(rows); i++)
    {
        RenewEveryBusy(GetTickCount64());
        if ((long)rows[i].time >= from && (long)rows[i].time <= to)
        {
            rows[kept] = rows[i];
            kept++;
        }
    }
    ArrayResize(rows, kept);
}

void KeepTicksWithin(MqlTick &rows[], const long fromMsc, const long toMsc)
{
    int kept = 0;
    for (int i = 0; i < ArraySize(rows); i++)
    {
        RenewEveryBusy(GetTickCount64());
        if (rows[i].time_msc >= fromMsc && rows[i].time_msc <= toMsc)
        {
            rows[kept] = rows[i];
            kept++;
        }
    }
    ArrayResize(rows, kept);
}

bool SelectSymbol(const HistoryRequest *r, HistoryRun &run)
{
    SendBusy(BUSY_TERMINAL_CALL_S);
    if (!SymbolSelect(r.symbol, true))
        run.Stop(RUN_FAILED, StringFormat("SymbolSelect '%s' failed", r.symbol), GetLastError());
    return run.Going();
}

bool ReadMaxbars(const HistoryRequest *r, HistoryRun &run, long &maxbars)
{
    ResetLastError();
    maxbars = TerminalInfoInteger(TERMINAL_MAXBARS);
    const int error = GetLastError();
    if (error != 0)
        run.Stop(RUN_FAILED, StringFormat("%s: TERMINAL_MAXBARS could not be read", r.symbol),
                 error);
    return run.Going();
}

// The widest window one read of a series of the period spans: the terminal answers a wider one with
// nothing.
bool SpanSeconds(const HistoryRequest *r, HistoryRun &run, const int period, long &span)
{
    long maxbars = 0;
    if (ReadMaxbars(r, run, maxbars))
    {
        if (maxbars <= HUB_SPAN_MARGIN)
            run.Stop(RUN_FAILED,
                     StringFormat("the terminal's maxbars %I64d spans nothing", maxbars), 0);
        else
            span = (maxbars - HUB_SPAN_MARGIN) * period;
    }
    return run.Going();
}

// The symbol's last quote and the terminal's time, which bound the minutes a tick read synthesises.
void Snapshot(HistoryRequest *r)
{
    MqlTick tick;
    ZeroMemory(tick);
    r.quoteRead = SymbolInfoTick(r.symbol, tick);
    r.quoteTime = (long)tick.time;
    r.present = (long)TimeTradeServer();
}

// The time no bar opens after: the symbol's last quote, or the terminal's time when it has none.
long Present(const HistoryRequest *r)
{
    if (r.quoteRead && r.quoteTime != 0)
        return r.quoteTime;
    else
        return r.present;
}

long Earliest(const long a, const long b)
{
    if (a < b)
        return a;
    else
        return b;
}

long Latest(const long a, const long b)
{
    if (a > b)
        return a;
    else
        return b;
}

// [lo, hi] split oldest-first into the fewest equal ranges spanning at most `span` each, so no
// range is a sliver.
void Chunks(const long lo, const long hi, const long span, long &los[], long &his[])
{
    const long count = Latest(1, (hi - lo + span - 1) / span);
    ArrayResize(los, (int)count);
    ArrayResize(his, (int)count);
    for (long i = 0; i < count; i++)
    {
        RenewEveryBusy(GetTickCount64());
        los[(int)i] = lo + (hi - lo) * i / count;
        his[(int)i] = lo + (hi - lo) * (i + 1) / count - 1;
    }
    his[(int)count - 1] = hi;
}

// The first row off the grid the first row sets, or not after the row before it; -1 for none.
int FirstOffGrid(const MqlRates &rows[], const int period)
{
    for (int i = 0; i < ArraySize(rows); i++)
    {
        RenewEveryBusy(GetTickCount64());
        if (((long)rows[i].time - (long)rows[0].time) % period != 0
            || (i > 0 && rows[i].time <= rows[i - 1].time))
            return i;
    }
    return -1;
}

int FirstDecrease(const MqlTick &rows[])
{
    for (int i = 1; i < ArraySize(rows); i++)
    {
        RenewEveryBusy(GetTickCount64());
        if (rows[i].time_msc < rows[i - 1].time_msc)
            return i;
    }
    return -1;
}

// The whole units, counted from `origin`, that [from, to] lies in.
void Containing(const long from, const long to, const long unit, const long origin, long &lo,
                long &hi)
{
    lo = from - FloorMod(from - origin, unit);
    hi = to - FloorMod(to - origin, unit) + unit - 1;
}

long FloorMod(const long value, const long unit)
{
    const long remainder = value % unit;
    if (remainder < 0)
        return remainder + unit;
    else
        return remainder;
}

// ── The reads ────────────────────────────────────────────────────────────────────────────────────

bool IsBarRead(const ENUM_HISTORY_READ read)
{
    return read == READ_BARS_RANGE || read == READ_BARS_POS;
}

// Makes one call of the read, into `ticks` or `rates` by its kind, answering what it copied: a tick
// read's bounds in broker milliseconds, a bar read's of the timeframe in broker seconds or as a
// start position and a count.
int CallRead(const HistoryRequest *r, const ENUM_HISTORY_READ read, const int timeframe,
             const long from, const long toOrCount, MqlTick &ticks[], MqlRates &rates[])
{
    int copied = -1;
    if (IsBarRead(read))
        SendBusy(BUSY_COPY_RATES_S);
    else
        SendBusy(BUSY_COPY_TICKS_S);
    ResetLastError();
    switch (read)
    {
    case READ_TICKS_RANGE:
        copied = CopyTicksRange(r.symbol, ticks, r.flags, (ulong)from, (ulong)toOrCount);
        break;
    case READ_EVERY_TICK_RANGE:
    case READ_FIRST_TICK:
        copied = CopyTicksRange(r.symbol, ticks, (uint)COPY_TICKS_ALL, (ulong)from,
                                (ulong)toOrCount);
        break;
    case READ_BARS_RANGE:
        copied = CopyRates(r.symbol, (ENUM_TIMEFRAMES)timeframe, (datetime)from,
                           (datetime)toOrCount, rates);
        break;
    case READ_BARS_POS:
        copied = CopyRates(r.symbol, (ENUM_TIMEFRAMES)timeframe, (int)from, (int)toOrCount,
                           rates);
        break;
    }
    return copied;
}

// Makes the read until the terminal settles its answer, into `ticks` or `rates` by its kind; a bar
// read's answer stands once an identical call answers it again. False, the run stopped, past its
// bound, on the chart closing, the program stopping, the connection lost, the read cancelled or an
// answer's error.
bool Settle(const HistoryRequest *r, HistoryRun &run, const ENUM_HISTORY_READ read,
            const int timeframe, const long from, const long toOrCount, MqlTick &ticks[],
            MqlRates &rates[])
{
    const ulong bound = (ulong)HUB_HISTORY_DEADLINE_S * 1000;
    string unsettled = StringFormat("%s %s: not settled within %d s", r.symbol, EnumToString(read),
                                    HUB_HISTORY_DEADLINE_S);
    if (read == READ_FIRST_TICK)
        unsettled = StringFormat("%s: the tick history is still syncing after %d s", r.symbol,
                                 HUB_HISTORY_DEADLINE_S);
    const bool bars = IsBarRead(read);
    bool settled = false;
    // A bar read's answer awaiting the identical call that confirms it: its count and its first and
    // last opens.
    bool held = false;
    int heldCopied = 0;
    long heldFirst = 0;
    long heldLast = 0;
    int copied = -1;
    int attempt = 0;
    while (run.Going() && !settled)
    {
        const ulong now = GetTickCount64();
        if (now - r.startedAt >= bound)
        {
            run.Stop(RUN_UNPROVEN, unsettled, ERR_HISTORY_TIMEOUT);
        }
        else if (g_closing)
        {
            run.Stop(RUN_UNPROVEN, "the chart is closing", 0);
        }
        else if (IsStopped())
        {
            run.Stop(RUN_UNPROVEN, "the program is stopping", 0);
        }
        else if (!wss.isConnected())
        {
            run.Stop(RUN_UNPROVEN, "the hub connection is lost", 0);
        }
        else if (r.cancelled)
        {
            run.Stop(RUN_UNPROVEN, "the read is cancelled", 0);
        }
        else
        {
            attempt++;
            const ulong started = GetMicrosecondCount();
            copied = CallRead(r, read, timeframe, from, toOrCount, ticks, rates);
            run.lastError = GetLastError();
            long first = 0;
            long last = 0;
            if (copied > 0 && bars)
            {
                first = (long)rates[0].time;
                last = (long)rates[copied - 1].time;
            }
            else if (copied > 0)
            {
                first = ticks[0].time_msc;
                last = ticks[copied - 1].time_msc;
            }
            // A position read is one of a walk's thousands, never logged on its own.
            const bool emptyFirstTick = read == READ_FIRST_TICK
                                        && ((copied == 0 && run.lastError == 0)
                                            || run.lastError == ERR_HISTORY_NOT_FOUND);
            if ((!held || read == READ_FIRST_TICK) && read != READ_BARS_POS && !emptyFirstTick)
                PrintFormat("ticks: request %I64u reads %s %I64d,%I64d, call %d: %d rows, error %d,"
                            " first %I64d, in %.3f s", r.id, EnumToString(read), from, toOrCount,
                            attempt, copied, run.lastError, first,
                            (double)(GetMicrosecondCount() - started) / 1000000.0);
            const bool loading = run.lastError == ERR_HISTORY_NOT_FOUND
                                 || run.lastError == ERR_HISTORY_TIMEOUT
                                 || (copied < 0 && run.lastError == 0);
            const bool agreed = held && copied == heldCopied && first == heldFirst
                                && last == heldLast;
            // A call that returns past the bound answers nothing, whatever it read.
            if (GetTickCount64() - r.startedAt >= bound)
            {
                run.Stop(RUN_UNPROVEN, unsettled, ERR_HISTORY_TIMEOUT);
            }
            else if (read == READ_FIRST_TICK && run.lastError == ERR_HISTORY_NOT_FOUND)
            {
                if (held)
                {
                    copied = 0;
                    run.lastError = 0;
                    ArrayResize(ticks, 0);
                    settled = true;
                }
                else
                {
                    held = true;
                    const long left = HISTORY_CALL_SPACING_MS
                                      - (long)((GetMicrosecondCount() - started) / 1000);
                    if (left > 0)
                    {
                        SendBusy(BUSY_PAUSE_S);
                        Sleep((int)left);
                    }
                }
            }
            else if (loading)
            {
                held = false;
                const long left = HISTORY_CALL_SPACING_MS
                                  - (long)((GetMicrosecondCount() - started) / 1000);
                if (left > 0)
                {
                    SendBusy(BUSY_PAUSE_S);
                    Sleep((int)left);
                }
            }
            else if (bars && run.lastError == 0 && copied >= 0 && !agreed)
            {
                held = true;
                heldCopied = copied;
                heldFirst = first;
                heldLast = last;
            }
            else
            {
                settled = true;
            }
            ReadHub();
        }
    }
    const bool succeeded = settled && copied >= 0 && run.lastError == 0;
    if (settled && !succeeded)
    {
        const string failed = StringFormat("%s %s %I64d,%I64d: %d rows, last_error %d", r.symbol,
                                           EnumToString(read), from, toOrCount, copied,
                                           run.lastError);
        if (bars)
            run.Stop(RUN_FAILED, failed, run.lastError);
        else
            run.Stop(RUN_UNPROVEN, failed, run.lastError);
    }
    return succeeded;
}

bool SettleTicks(const HistoryRequest *r, HistoryRun &run, const ENUM_HISTORY_READ read,
                 const long fromMsc, const long toOrCount, MqlTick &rows[])
{
    MqlRates none[];
    return Settle(r, run, read, (int)PERIOD_M1, fromMsc, toOrCount, rows, none);
}

bool SettleBars(const HistoryRequest *r, HistoryRun &run, const ENUM_HISTORY_READ read,
                const int timeframe, const long from, const long toOrCount, MqlRates &rows[])
{
    MqlTick none[];
    return Settle(r, run, read, timeframe, from, toOrCount, none, rows);
}

// Whether the run may keep waiting; `late` names an exhausted history-attempt lifetime.
bool KeepWaiting(const HistoryRequest *r, HistoryRun &run, const string late)
{
    const ulong now = GetTickCount64();
    if (g_closing)
        run.Stop(RUN_UNPROVEN, "the chart is closing", 0);
    else if (IsStopped())
        run.Stop(RUN_UNPROVEN, "the program is stopping", 0);
    else if (!wss.isConnected())
        run.Stop(RUN_UNPROVEN, "the hub connection is lost", 0);
    else if (r.cancelled)
        run.Stop(RUN_UNPROVEN, "the read is cancelled", 0);
    else if (now - r.startedAt >= (ulong)HUB_HISTORY_DEADLINE_S * 1000)
        run.Stop(RUN_UNPROVEN, late, ERR_HISTORY_TIMEOUT);
    return run.Going();
}

// A second's sleep, then the hub's frames read.
void Pause()
{
    SendBusy(BUSY_PAUSE_S);
    Sleep(1000);
    ReadHub();
}

// ── The measurement ──────────────────────────────────────────────────────────────────────────────

// The two facts of the symbol's history store, its server's first date and how far the store
// reaches back; false for a not-yet answer, a false or a zero.
bool StoreFacts(const string symbol, long &serverFirst, long &terminalFirst)
{
    ResetLastError();
    const bool server = SeriesInfoInteger(symbol, PERIOD_M1, SERIES_SERVER_FIRSTDATE, serverFirst);
    ResetLastError();
    const bool terminal = SeriesInfoInteger(symbol, PERIOD_M1, SERIES_TERMINAL_FIRSTDATE,
                                            terminalFirst);
    return server && terminal && serverFirst > 0 && terminalFirst > 0;
}

// The blocking read of a window before any history, which starts the store's backfill; what it
// answers proves nothing, so it is logged and never judged.
void DeepRead(const HistoryRequest *r)
{
    MqlRates rows[];
    const ulong started = GetMicrosecondCount();
    SendBusy(BUSY_COPY_RATES_S);
    ResetLastError();
    const int copied = CopyRates(r.symbol, PERIOD_M1, (datetime)BEFORE_HISTORY_SECONDS,
                                 (datetime)(BEFORE_HISTORY_SECONDS + MINUTE_SECONDS), rows);
    const int error = GetLastError();
    PrintFormat("ticks: %s: the deep read answered %d rows, error %d, in %.3f s", r.symbol, copied,
                error, (double)(GetMicrosecondCount() - started) / 1000000.0);
    ReadHub();
}

// Brings the symbol's bar store to its server's first date, or measures it from where it stopped
// once three deep reads leave it standing; either way it stays settled for this EA's life.
void AwaitStore(const HistoryRequest *r, HistoryRun &run)
{
    long serverFirst = 0;
    long terminalFirst = 0;
    bool known = StoreFacts(r.symbol, serverFirst, terminalFirst);
    if (known && terminalFirst <= serverFirst)
    {
        g_storeSettled = true;
    }
    else
    {
        DeepRead(r);
        // The store's first date as last read, consecutive turns it stood still since the last deep
        // read or movement, and the deep reads since the last movement.
        bool watching = known;
        long watched = terminalFirst;
        int still = 0;
        int idleReads = 1;
        while (!g_storeSettled
               && KeepWaiting(r, run,
                              StringFormat("%s: the history store is still loading after %d s: "
                                           "terminal first broker %I64d, "
                                           "server first broker %I64d",
                                           r.symbol, HUB_HISTORY_DEADLINE_S, terminalFirst,
                                           serverFirst)))
        {
            known = StoreFacts(r.symbol, serverFirst, terminalFirst);
            if (known && terminalFirst <= serverFirst)
            {
                g_storeSettled = true;
            }
            else
            {
                // A turn whose facts are not yet known counts nothing.
                if (known && watching && terminalFirst != watched)
                {
                    still = 0;
                    idleReads = 0;
                }
                else if (known && watching)
                {
                    still++;
                }
                if (known)
                {
                    watching = true;
                    watched = terminalFirst;
                }
                WatchStill(r, still, idleReads, terminalFirst, serverFirst);
                if (!g_storeSettled)
                    Pause();
            }
        }
    }
}

// The progress watch's verdict once the store's first date has stood still STORE_STILL_TURNS turns:
// settled by a stall after STORE_DEEP_READS deep reads without a movement, else read deep again.
void WatchStill(const HistoryRequest *r, int &still, int &idleReads, const long terminalFirst,
                const long serverFirst)
{
    if (still == STORE_STILL_TURNS && idleReads == STORE_DEEP_READS)
    {
        PrintFormat("ticks: warning: %s: the history store stopped at terminal first broker %I64d,"
                    " server first broker %I64d after three deep reads; measuring from there",
                    r.symbol, terminalFirst, serverFirst);
        g_storeStalled = true;
        g_storeSettled = true;
    }
    else if (still == STORE_STILL_TURNS)
    {
        DeepRead(r);
        idleReads++;
        still = 0;
    }
}

bool FirstDate(const string symbol, const int timeframe, long &first)
{
    ResetLastError();
    return SeriesInfoInteger(symbol, (ENUM_TIMEFRAMES)timeframe, SERIES_FIRSTDATE, first)
           && first > 0;
}

// How far the symbol's bar store reaches back; false for a not-yet answer or a zero.
bool StoreFirst(const string symbol, long &storeFirst)
{
    ResetLastError();
    return SeriesInfoInteger(symbol, PERIOD_M1, SERIES_TERMINAL_FIRSTDATE, storeFirst)
           && storeFirst > 0;
}

// Whether the frame is built: capped, or holding the period of the store's first row. A frame's
// cache can stop short of the store it was built from, and is then built again.
bool FrameBuilt(const int bars, const long maxbars, const bool known, const long frameFirst,
                const long storeFirst)
{
    return bars >= maxbars || (bars > 0 && known && frameFirst <= storeFirst);
}

// The blocking read of the frame's window before any history, which builds the frame from the
// store; what it answers proves nothing, so it is logged and never judged.
void BuildRead(const HistoryRequest *r, const int timeframe, const int period, const string name)
{
    MqlRates rows[];
    SendBusy(BUSY_COPY_RATES_S);
    ResetLastError();
    const int copied = CopyRates(r.symbol, (ENUM_TIMEFRAMES)timeframe,
                                 (datetime)BEFORE_HISTORY_SECONDS,
                                 (datetime)(BEFORE_HISTORY_SECONDS + period), rows);
    const int error = GetLastError();
    PrintFormat("ticks: %s %s: the build read answered %d rows, error %d", r.symbol, name, copied,
                error);
    ReadHub();
}

// The bound's reason for a frame not yet built, naming its first date, the store's and the build
// reads.
string FrameLate(const HistoryRequest *r, const string name, const long frameFirst,
                 const long storeFirst, const int reads)
{
    return StringFormat("%s %s: the frame is not built within %d s: the frame stops at broker "
                        "%I64d, the store reaches broker %I64d, after %d build reads", r.symbol,
                        name, HUB_HISTORY_DEADLINE_S, frameFirst, storeFirst, reads);
}

// Whether the request goes on while a frame is built; its bound passing here stops it with the
// frame's facts, which its syncing answer names.
bool KeepBuilding(const HistoryRequest *r, HistoryRun &run, const string name,
                  const long frameFirst, const long storeFirst, const int reads)
{
    const bool was = run.Going();
    const bool going = KeepWaiting(r, run, FrameLate(r, name, frameFirst, storeFirst, reads));
    if (was && !going && run.error == ERR_HISTORY_TIMEOUT)
        run.told = run.why;
    return going;
}

// The frame's bar count once it is built, a frame short of the store built by a read before any
// history and polled; its first date standing still 30 turns is read again, and three build reads
// without a movement fail the run. Every build read and the return wait on the request's bound.
// 0, the run going, for a frame a stalled store leaves unbuilt after its polls.
int BuiltBars(const HistoryRequest *r, HistoryRun &run, const int timeframe, const int period,
              const string name, const long maxbars)
{
    long storeFirst = 0;
    const string unknown = StringFormat("%s: the history store's first date is not known within "
                                        "%d s", r.symbol, HUB_HISTORY_DEADLINE_S);
    while (!StoreFirst(r.symbol, storeFirst) && KeepWaiting(r, run, unknown))
        Pause();
    int bars = Bars(r.symbol, (ENUM_TIMEFRAMES)timeframe);
    long frameFirst = 0;
    bool known = FirstDate(r.symbol, timeframe, frameFirst);
    int reads = 0;
    if (run.Going() && !FrameBuilt(bars, maxbars, known, frameFirst, storeFirst)
        && KeepBuilding(r, run, name, frameFirst, storeFirst, reads))
    {
        BuildRead(r, timeframe, period, name);
        // The frame's first date as last read, consecutive turns it stood still since the last
        // build read or movement, the build reads since the last movement, and all of them.
        bool watching = known;
        long watched = frameFirst;
        int still = 0;
        int idleReads = 1;
        reads = 1;
        int polls = 0;
        bool built = false;
        while (!built && !(bars == 0 && g_storeStalled && polls >= STALLED_FRAME_POLLS)
               && KeepBuilding(r, run, name, frameFirst, storeFirst, reads))
        {
            Pause();
            polls++;
            bars = Bars(r.symbol, (ENUM_TIMEFRAMES)timeframe);
            known = FirstDate(r.symbol, timeframe, frameFirst);
            built = FrameBuilt(bars, maxbars, known, frameFirst, storeFirst);
            // A pause can cross the bound, which answers syncing before any verdict or read.
            if (!built && KeepBuilding(r, run, name, frameFirst, storeFirst, reads))
            {
                // A turn whose first date is not yet known counts nothing.
                if (known && watching && frameFirst != watched)
                {
                    still = 0;
                    idleReads = 0;
                }
                else if (known && watching)
                {
                    still++;
                }
                if (known)
                {
                    watching = true;
                    watched = frameFirst;
                }
                if (still == STORE_STILL_TURNS && idleReads == STORE_DEEP_READS)
                {
                    run.Stop(RUN_FAILED, StringFormat("%s %s: the frame stops at broker %I64d, "
                                                      "the store reaches broker %I64d, after %d "
                                                      "build reads", r.symbol, name, frameFirst,
                                                      storeFirst, reads),
                             0);
                }
                else if (still == STORE_STILL_TURNS)
                {
                    BuildRead(r, timeframe, period, name);
                    idleReads++;
                    reads++;
                    still = 0;
                }
            }
        }
    }
    // A frame built while a wait crossed the bound answers syncing like one still short.
    if (run.Going())
        KeepBuilding(r, run, name, frameFirst, storeFirst, reads);
    return bars;
}

// The open of the frame's first available row: once the frame holds more bars than the terminal's
// MaxBars, the bar at the last position a read may start from, else the frame's first date.
bool FirstRow(const HistoryRequest *r, HistoryRun &run, const int timeframe, const string name,
              const int bars, const long maxbars, long &first)
{
    if (bars > maxbars)
    {
        MqlRates rows[];
        SendBusy(BUSY_COPY_RATES_S);
        ResetLastError();
        const int copied = CopyRates(r.symbol, (ENUM_TIMEFRAMES)timeframe, (int)(maxbars - 1), 1,
                                     rows);
        const int error = GetLastError();
        ReadHub();
        if (copied == 1)
            first = (long)rows[0].time;
        else
            run.Stop(RUN_FAILED, StringFormat("%s %s: the bar at position %I64d: %d rows, "
                                              "last_error %d", r.symbol, name, maxbars - 1,
                                              copied, error),
                     error);
    }
    else
    {
        const string late = StringFormat("%s %s: the first row is not known within %d s", r.symbol,
                                         name, HUB_HISTORY_DEADLINE_S);
        while (!FirstDate(r.symbol, timeframe, first) && KeepWaiting(r, run, late))
            Pause();
    }
    return run.Going();
}

// The index in a read of a walk of its first row that passes the test, or -1: the first of two rows
// one period apart, or a row recording a spread, the current bar never tested for one, since a
// forming bar's spread is not final.
int Passing(const MqlRates &rows[], const ENUM_WALK_TEST test, const int period,
            const bool current)
{
    int passing = -1;
    int tested = ArraySize(rows);
    if (current)
        tested = ArraySize(rows) - 1;
    if (test == WALK_PERIOD_PAIR)
    {
        for (int k = 0; k + 1 < ArraySize(rows) && passing < 0; k++)
        {
            RenewEveryBusy(GetTickCount64());
            if ((long)rows[k + 1].time - (long)rows[k].time == period)
                passing = k;
        }
    }
    else
    {
        for (int k = 0; k < tested && passing < 0; k++)
        {
            RenewEveryBusy(GetTickCount64());
            if (rows[k].spread > 0)
                passing = k;
        }
    }
    return passing;
}

// Walks the frame forward from the bar opened at walk.anchor, WALK_ROWS by position per read, each
// read anchored by time, since a bar's position grows as bars form, to the first row that passes
// the test, walk.rows[walk.k]; a read reaching the current bar with none ends it exhausted.
ENUM_WALK_END WalkForward(const HistoryRequest *r, HistoryRun &run, const int timeframe,
                          const int period, const ENUM_WALK_TEST test, Walk &walk)
{
    string name = "";
    int unused = 0;
    HubSeries(timeframe, name, unused);
    ENUM_WALK_END end = WALK_STOPPED;
    bool walking = true;
    int reshifts = 0;
    while (walking && run.Going())
    {
        SendBusy(BUSY_COPY_RATES_S);
        ResetLastError();
        const int i = iBarShift(r.symbol, (ENUM_TIMEFRAMES)timeframe, (datetime)walk.anchor, true);
        walk.error = GetLastError();
        const int start = (int)Latest(i - (WALK_ROWS - 1), 0);
        const int count = i - start + 1;
        if (i < 0)
        {
            end = WALK_UNANCHORED;
            walking = false;
        }
        else if (SettleBars(r, run, READ_BARS_POS, timeframe, start, count, walk.rows))
        {
            walk.reads++;
            const int n = ArraySize(walk.rows);
            if (n != count)
            {
                run.Stop(RUN_FAILED, StringFormat("%s %s: the walk asked %d rows from position %d "
                                                  "and got %d", r.symbol, name, count, start, n),
                         0);
            }
            else if ((long)walk.rows[0].time != walk.anchor)
            {
                reshifts++;
                if (reshifts > WALK_RESHIFTS)
                    run.Stop(RUN_FAILED,
                             StringFormat("%s %s: the walk's anchor moved", r.symbol, name), 0);
            }
            else
            {
                reshifts = 0;
                walk.k = Passing(walk.rows, test, period, start == 0);
                if (walk.k >= 0)
                {
                    end = WALK_PASSED;
                    walking = false;
                }
                else if (start > 0)
                {
                    walk.anchor = (long)walk.rows[n - 1].time;
                }
                else
                {
                    end = WALK_EXHAUSTED;
                    walking = false;
                }
            }
        }
    }
    return end;
}

// Measures a built frame's floor from its first available row: that row for a daily or coarser
// frame, else the walk's first pair one period apart, or empty history when the walk finds none.
ENUM_WALK_END MeasureFrom(const HistoryRequest *r, HistoryRun &run, const int timeframe,
                          const int period, const string name, const int bars, const long maxbars,
                          Walk &walk)
{
    const bool capped = bars >= maxbars;
    ENUM_WALK_END end = WALK_STOPPED;
    long first = 0;
    if (FirstRow(r, run, timeframe, name, bars, maxbars, first))
    {
        walk.anchor = first;
        if (period >= DAY_SECONDS)
        {
            end = WALK_PASSED;
            if (KeepFloor(timeframe, first, false, capped))
                PrintFormat("ticks: %s %s: floor broker %I64d after %d reads", r.symbol, name,
                            first, walk.reads);
        }
        else
        {
            end = WalkForward(r, run, timeframe, period, WALK_PERIOD_PAIR, walk);
            KeepWalkedFloor(r, timeframe, period, name, capped, end, walk);
        }
    }
    return end;
}

// Keeps the floor a walk for a pair ended on: the pair's first row, or, past the current bar with
// none, empty history from the period after it.
void KeepWalkedFloor(const HistoryRequest *r, const int timeframe, const int period,
                     const string name, const bool capped, const ENUM_WALK_END end,
                     const Walk &walk)
{
    if (end == WALK_PASSED)
    {
        const long floor = (long)walk.rows[walk.k].time;
        if (KeepFloor(timeframe, floor, false, capped))
            PrintFormat("ticks: %s %s: floor broker %I64d after %d reads", r.symbol, name, floor,
                        walk.reads);
    }
    else if (end == WALK_EXHAUSTED)
    {
        const long after = (long)walk.rows[ArraySize(walk.rows) - 1].time + period;
        if (KeepFloor(timeframe, after, true, capped))
            PrintFormat("ticks: %s %s: empty history after %d reads", r.symbol, name, walk.reads);
    }
}

// Measures the frame's floor: the first of its first two rows one period apart, or a daily or
// coarser frame's first row; a frame holding no such pair, or one a stalled store leaves unbuilt,
// is empty history.
void MeasureFrame(const HistoryRequest *r, HistoryRun &run, const int timeframe, const int period)
{
    string name = "";
    int unused = 0;
    HubSeries(timeframe, name, unused);
    long maxbars = 0;
    int bars = 0;
    if (ReadMaxbars(r, run, maxbars))
        bars = BuiltBars(r, run, timeframe, period, name, maxbars);
    if (run.Going() && bars == 0)
    {
        if (KeepFloor(timeframe, (long)TimeTradeServer(), true, false))
            PrintFormat("ticks: %s %s: empty history: the stalled store built no frame", r.symbol,
                        name);
    }
    else if (run.Going())
    {
        Walk walk;
        ENUM_WALK_END end = MeasureFrom(r, run, timeframe, period, name, bars, maxbars, walk);
        // A first row the frame no longer holds is taken afresh, once.
        if (end == WALK_UNANCHORED)
            end = MeasureFrom(r, run, timeframe, period, name,
                              Bars(r.symbol, (ENUM_TIMEFRAMES)timeframe), maxbars, walk);
        if (end == WALK_UNANCHORED)
            run.Stop(RUN_FAILED, StringFormat("%s %s: the first row broker %I64d is not loaded: "
                                              "error %d", r.symbol, name, walk.anchor, walk.error),
                     walk.error);
    }
}

// The first M1 bar from the M1 floor on that records a spread; false, the run going, when none
// does.
bool SpreadFloor(const HistoryRequest *r, HistoryRun &run, long &spreadFloor)
{
    const Floor m1 = g_floors[FloorIndex((int)PERIOD_M1)];
    bool found = false;
    if (!m1.empty)
    {
        Walk walk;
        walk.anchor = m1.value;
        ENUM_WALK_END end = WalkForward(r, run, (int)PERIOD_M1, MINUTE_SECONDS, WALK_SPREAD, walk);
        // A row the frame no longer holds restarts the walk at the M1 floor measured afresh, once.
        if (end == WALK_UNANCHORED)
            end = WalkSpreadAfresh(r, run, walk);
        if (end == WALK_UNANCHORED)
            run.Stop(RUN_FAILED, StringFormat("%s M1: the spread walk's row broker %I64d is not "
                                              "loaded: error %d", r.symbol, walk.anchor,
                                              walk.error),
                     walk.error);
        found = end == WALK_PASSED;
        if (found)
            spreadFloor = (long)walk.rows[walk.k].time;
        PrintFormat("ticks: %s M1: spread floor broker %I64d after %d reads", r.symbol,
                    spreadFloor, walk.reads);
    }
    return found;
}

// Measures the M1 frame afresh and walks it for a spread again from its floor; a frame then of
// empty history holds none.
ENUM_WALK_END WalkSpreadAfresh(const HistoryRequest *r, HistoryRun &run, Walk &walk)
{
    ENUM_WALK_END end = WALK_STOPPED;
    MeasureFrame(r, run, (int)PERIOD_M1, MINUTE_SECONDS);
    const Floor m1 = g_floors[FloorIndex((int)PERIOD_M1)];
    if (run.Going() && m1.empty)
    {
        end = WALK_EXHAUSTED;
    }
    else if (run.Going())
    {
        walk.anchor = m1.value;
        end = WalkForward(r, run, (int)PERIOD_M1, MINUTE_SECONDS, WALK_SPREAD, walk);
    }
    return end;
}

// Measures the quote floor: the earlier of the first real tick, read once the whole tick history is
// synced, and the spread floor; both absent, the ticks are empty history.
void MeasureTicks(const HistoryRequest *r, HistoryRun &run)
{
    long spreadFloor = 0;
    const bool ticked = g_firstTick != 0;
    const bool spread = SpreadFloor(r, run, spreadFloor);
    if (run.Going())
    {
        long quote = 0;
        if (ticked && spread)
            quote = Earliest(g_firstTick, spreadFloor);
        else if (ticked)
            quote = g_firstTick;
        else if (spread)
            quote = spreadFloor;
        KeepFloor(HUB_TICK_TIMEFRAME, quote, !ticked && !spread, false);
        g_spreadHeld = spread;
        g_spreadFloor = spreadFloor;
        g_measured = true;
        PrintFormat("ticks: %s ticks: first tick broker %I64d, spread floor broker %I64d, quote "
                    "floor broker %I64d", r.symbol, g_firstTick, spreadFloor, quote);
    }
}

void MeasureFirstTick(const HistoryRequest *r, HistoryRun &run)
{
    long serverFirst = 0;
    long terminalFirst = 0;
    if (!StoreFacts(r.symbol, serverFirst, terminalFirst))
    {
        run.Stop(RUN_UNPROVEN, "the history store's first dates are unavailable", GetLastError());
        return;
    }
    MqlDateTime month;
    if (!TimeToStruct((datetime)serverFirst, month))
    {
        run.Stop(RUN_FAILED, "the history store's first date is invalid", GetLastError());
        return;
    }
    month.day = 1;
    month.hour = 0;
    month.min = 0;
    month.sec = 0;
    const ulong started = GetMicrosecondCount();
    int emptyMonths = 0;
    while (run.Going() && !g_ticksSettled)
    {
        const long from = (long)StructToTime(month) * 1000;
        month.mon++;
        if (month.mon == 13)
        {
            month.mon = 1;
            month.year++;
        }
        const long through = (long)StructToTime(month) * 1000 - 1;
        MqlTick first[];
        if (SettleTicks(r, run, READ_FIRST_TICK, from, through, first))
        {
            if (ArraySize(first) > 0)
            {
                g_firstTick = first[0].time_msc / 1000;
                g_ticksSettled = true;
            }
            else
            {
                emptyMonths++;
                if (through >= (long)TimeTradeServer() * 1000)
                    g_ticksSettled = true;
            }
        }
    }
    PrintFormat("ticks: %s: first-tick walk: %d empty months, in %.3f s", r.symbol,
                emptyMonths, (double)(GetMicrosecondCount() - started) / 1000000.0);
}

// Brings the terminal to the symbol's full picture before its first answer, each part once: the
// store settled, every frame's floor, then the ticks settled and the quote floor; measured, it
// measures again only the capped frames, whose oldest bars are trimmed as new ones form.
void MeasureSymbol(const HistoryRequest *r, HistoryRun &run)
{
    if (!g_storeSettled)
        AwaitStore(r, run);
    for (int s = 0; s < ArraySize(HUB_SERIES) && run.Going(); s++)
    {
        string name = "";
        int period = 0;
        HubSeries(HUB_SERIES[s], name, period);
        if (!FloorHeld(HUB_SERIES[s]) || FloorCapped(HUB_SERIES[s]))
            MeasureFrame(r, run, HUB_SERIES[s], period);
    }
    if (run.Going() && !g_ticksSettled)
        MeasureFirstTick(r, run);
    if (run.Going() && !g_measured)
        MeasureTicks(r, run);
}

// ── Bars ─────────────────────────────────────────────────────────────────────────────────────────

// The bars opened in [lo, the request's end], read chunk by chunk, on the series' grid and from its
// floor on, into the request's rates; a chunk answering no rows is a hole.
void ReadBars(HistoryRequest *r, HistoryRun &run, const long lo, const long span, const long floor)
{
    long los[];
    long his[];
    Chunks(lo, r.to, span, los, his);
    MqlRates rows[];
    for (int i = 0; i < ArraySize(los) && run.Going(); i++)
    {
        MqlRates part[];
        if (SettleBars(r, run, READ_BARS_RANGE, r.timeframe, los[i], his[i], part))
        {
            KeepRatesWithin(part, los[i], his[i]);
            const int at = ArraySize(rows);
            ArrayResize(rows, at + ArraySize(part));
            ArrayCopy(rows, part, at, 0, ArraySize(part));
        }
    }
    int offGrid = -1;
    if (run.Going())
        offGrid = FirstOffGrid(rows, r.period);
    if (offGrid >= 0)
    {
        run.Stop(RUN_FAILED, StringFormat("%s %s: row broker %I64d is off the grid", r.symbol,
                                          SeriesName(r), (long)rows[offGrid].time),
                 0);
    }
    else if (run.Going())
    {
        KeepRatesWithin(rows, floor, r.to);
        ArraySwap(r.rates, rows);
    }
}

void RunBars(HistoryRequest *r, HistoryRun &run)
{
    if (SelectSymbol(r, run))
    {
        const Floor floor = g_floors[FloorIndex(r.timeframe)];
        long span = 0;
        if (floor.empty || r.to < floor.value)
            ArrayFree(r.rates);
        else if (SpanSeconds(r, run, r.period, span))
            ReadBars(r, run, Latest(r.from, floor.value), span, floor.value);
    }
}

// ── Ticks ────────────────────────────────────────────────────────────────────────────────────────

// The M1 bars opened in [lo, hi], read in spans within the cap; false, the run stopped, for a read
// that fails.
bool ReadM1(const HistoryRequest *r, HistoryRun &run, const long lo, const long hi,
            MqlRates &bars[])
{
    long span = 0;
    bool read = SpanSeconds(r, run, MINUTE_SECONDS, span);
    if (read)
    {
        long los[];
        long his[];
        Chunks(lo, hi, span, los, his);
        for (int i = 0; i < ArraySize(los) && read; i++)
        {
            MqlRates part[];
            read = SettleBars(r, run, READ_BARS_RANGE, (int)PERIOD_M1, los[i], his[i], part);
            if (read)
            {
                KeepRatesWithin(part, los[i], his[i]);
                const int at = ArraySize(bars);
                ArrayResize(bars, at + ArraySize(part));
                ArrayCopy(bars, part, at, 0, ArraySize(part));
            }
        }
    }
    return read;
}

// ── The every-tick generator ─────────────────────────────────────────────────────────────────────

// The bid path and stamps MT5's "Every tick" mode generates from an M1 bar, by rules fitted to its
// tester's output. Prices are integer points; `d` is +1 for a rising bar, -1 for a falling one.

// The documented split of the nominal reference count beyond Open, 3 to 11, into the opening
// shadow's, the range's and the closing shadow's points.
const int SPLIT_OPENING[12] = {0, 0, 0, 1, 1, 1, 1, 2, 2, 2, 2, 3};
const int SPLIT_RANGE[12] = {0, 0, 0, 1, 2, 3, 4, 3, 4, 5, 6, 5};
const int SPLIT_CLOSING[12] = {0, 0, 0, 1, 1, 1, 1, 2, 2, 2, 2, 3};
// The step back a direction lookback reads at a time, within the span cap.
#define LOOKBACK_SECONDS (7 * DAY_SECONDS)

long PointsOf(const double price, const double point)
{
    return (long)MathRound(price / point);
}

// The floor of a / b for b > 0, which MQL5's integer division truncates toward zero.
long FloorDiv(const long a, const long b)
{
    long q = a / b;
    if (a % b != 0 && a < 0)
        q--;
    return q;
}

long SignOf(const long value)
{
    if (value > 0)
        return 1;
    else if (value < 0)
        return -1;
    else
        return 0;
}

void Push(long &values[], const long value)
{
    if (g_buildBusyAt != 0)
        RenewEveryBusy(GetTickCount64());
    const int n = ArraySize(values);
    ArrayResize(values, n + 1, 64);
    values[n] = value;
}

// The opening-side extreme `e` and the terminal extreme `t`.
void Extremes(const long h, const long l, const long d, long &e, long &t)
{
    if (d > 0)
    {
        e = l;
        t = h;
    }
    else
    {
        e = h;
        t = l;
    }
}

// Each price from `from` on that would leave [l, h] emitted as its step from the price before it
// taken the other way.
void ReverseOutside(long &prices[], const int from, long anchor, const long h, const long l)
{
    for (int i = from; i < ArraySize(prices); i++)
    {
        RenewEveryBusy(GetTickCount64());
        const long step = prices[i] - anchor;
        if (prices[i] < l || prices[i] > h)
            prices[i] = anchor - step;
        anchor = prices[i];
    }
}

// Open followed by the opening shadow's, the range's and the closing shadow's reference points.
void Scaffold(const long o, const long h, const long l, const long c, const long v, const long d,
              long &points[])
{
    long e = 0;
    long t = 0;
    Extremes(h, l, d, e, t);
    const int nominal = (int)Earliest(11, v - 1);
    int a = SPLIT_OPENING[nominal];
    int r = SPLIT_RANGE[nominal];
    int z = SPLIT_CLOSING[nominal];
    if (o == e)
    {
        r += a;
        a = 0;
    }
    if (c == t)
    {
        r += z;
        z = 0;
    }
    if (r % 2 == 0)
    {
        r--;
        if (a == 2)
            a = 3;
        else if (z == 2)
            z = 3;
    }
    ArrayResize(points, 0);
    Push(points, o);
    if (a == 3 && FloorDiv(o + 3 * e, 4) == FloorDiv(o + e, 2))
    {
        Push(points, o - d);
        Push(points, o);
    }
    else if (a == 3)
    {
        Push(points, FloorDiv(o + 3 * e, 4));
        Push(points, FloorDiv(o + e, 2));
    }
    else if (a == 2)
    {
        Push(points, o + d);
    }
    if (a > 0)
        Push(points, e);
    const long waves = (r + 1) / 2;
    const long step = FloorDiv(h - l - 1, waves) + 1;
    long previous = e;
    for (int pair = 0; pair < (r - 1) / 2; pair++)
    {
        Push(points, previous + d * step);
        previous = previous + d * step - d;
        Push(points, previous);
    }
    Push(points, t);
    if (z == 3 && FloorDiv(t + 3 * c, 4) == FloorDiv(t + c, 2))
    {
        Push(points, t - d);
        Push(points, t);
    }
    else if (z == 3)
    {
        Push(points, FloorDiv(t + 3 * c, 4));
        Push(points, FloorDiv(t + c, 2));
    }
    else if (z == 2 && c - d >= l && c - d <= h)
    {
        Push(points, c - d);
    }
    else if (z == 2)
    {
        Push(points, t - d);
    }
    if (z > 0)
        Push(points, c);
    ReverseOutside(points, 1, o, h, l);
}

// Appends a segment's prices given `n` ticks, `a` excluded and `b` included: a linear run when it
// spans at least `n` points, else a one-point saw drifting toward `b`, a price equal to the one
// before it dropped. Answers how many it appended.
int AppendSegment(const long a, const long b, const long n, const long h, const long l,
                  long &prices[])
{
    const int start = ArraySize(prices);
    const long s = SignOf(b - a);
    if (n <= s * (b - a))
    {
        for (long k = 1; k < n; k++)
            Push(prices, a + k * (b - a) / n);
        Push(prices, b);
    }
    else
    {
        const double u = (double)(b - a) / (double)n;
        const bool bounded = n % 2 == 0 && (a - s < l || a - s > h);
        const bool toward = n % 2 == 1 || bounded;
        long m = n;
        if (bounded)
            m = n - 1;
        // One running sum of `u` per segment: the fitted drift is repeated binary64 addition.
        double x = (double)a;
        long added = 0;
        long previous = a;
        for (long k = 1; k < m; k++)
        {
            RenewEveryBusy(GetTickCount64());
            long j = k / 2;
            if (toward)
                j = (k + 1) / 2;
            while (added < j)
            {
                x += u;
                added++;
            }
            const long base = a + (long)(x - (double)a);
            long candidate = base;
            if (k % 2 == 1 && toward)
                candidate = base + s;
            else if (k % 2 == 1)
                candidate = base - s;
            if (candidate != previous)
            {
                Push(prices, candidate);
                previous = candidate;
            }
        }
        if (b != previous)
            Push(prices, b);
    }
    ReverseOutside(prices, start, a, h, l);
    return ArraySize(prices) - start;
}

// The scaffold of a bar of volume 4 or 5, a midpoint added where it is one short.
void LowVolumeBids(const long o, const long h, const long l, const long c, const long v,
                   const long d, long &bids[])
{
    long points[];
    Scaffold(o, h, l, c, v, d, points);
    long e = 0;
    long t = 0;
    Extremes(h, l, d, e, t);
    ArrayResize(bids, 0);
    int j = -1;
    if (ArraySize(points) < v && v == 4 && o == e && c != t)
    {
        j = 0;
    }
    else if (ArraySize(points) < v)
    {
        long longest = -1;
        for (int k = 0; k + 1 < ArraySize(points); k++)
        {
            const long span = SignOf(points[k + 1] - points[k]) * (points[k + 1] - points[k]);
            if (span >= longest)
            {
                longest = span;
                j = k;
            }
        }
    }
    for (int k = 0; k < ArraySize(points); k++)
    {
        Push(bids, points[k]);
        if (k == j && o == e && c == t)
            Push(bids, points[k] + (points[k + 1] - points[k]) / 2);
        else if (k == j)
            Push(bids, FloorDiv(points[k] + points[k + 1], 2));
    }
}

// The minute's bids in integer points.
void BarBids(const long o, const long h, const long l, const long c, const long v, const long d,
             long &bids[])
{
    ArrayResize(bids, 0);
    if (v >= 2 && o == h && o == l && o == c)
    {
        for (long k = 0; k < v; k++)
            Push(bids, o);
    }
    else if (v == 1)
    {
        Push(bids, c);
    }
    else if (v == 2)
    {
        Push(bids, o);
        Push(bids, c);
    }
    else if (v == 3)
    {
        Push(bids, o);
        if ((o == l && c == h) || (o == h && c == l))
            Push(bids, FloorDiv(o + c, 2));
        else if (o == l || c == l)
            Push(bids, h);
        else
            Push(bids, l);
        Push(bids, c);
    }
    else if (v <= 5)
    {
        LowVolumeBids(o, h, l, c, v, d, bids);
    }
    else
    {
        long points[];
        Scaffold(o, h, l, c, v, d, points);
        const long segments = ArraySize(points) - 1;
        const long quota = Latest(1, (v - 2) / segments);
        long emitted = 0;
        Push(bids, o);
        for (long i = 0; i < segments; i++)
        {
            const long left = segments - i;
            const long budget = v - 1 - emitted;
            long n = quota;
            if (left == 1)
                n = budget;
            else if (quota == 1 && budget > left + 1)
                n = 2;
            else if (quota == 1)
                n = 1;
            else if (quota == 2)
                n = Latest(1, Earliest(Latest(2, (budget - 1) / left), budget - left));
            emitted += AppendSegment(points[(int)i], points[(int)i + 1], n, h, l, bids);
        }
    }
}

// Each of `n` ticks' offset from the open, in milliseconds, of a bar of volume `v` opened at broker
// second `t`: a step of 60/(v+1) s added to the open in binary64, the last tick apart.
void TickOffsets(const long t, const long v, const long n, long &offsets[])
{
    ArrayResize(offsets, 0);
    if (v == 1)
    {
        Push(offsets, 30000);
    }
    else if (v == 2)
    {
        Push(offsets, 0);
        Push(offsets, 30000);
    }
    else if (v == 3)
    {
        Push(offsets, 0);
        Push(offsets, 30000);
        Push(offsets, 59000);
    }
    else
    {
        double clock = (double)t;
        const double delta = 60.0 / (double)(v + 1);
        for (long k = 0; k + 1 < n; k++)
        {
            if (delta >= 1.0)
                Push(offsets, (long)clock * 1000 - t * 1000);
            else
                Push(offsets, (long)(clock * 1000.0) - t * 1000);
            clock += delta;
        }
        if (v <= 59)
            Push(offsets, 59000);
        else
            Push(offsets, 59000 + ((n - 1) * 60000 % ((v + 1) * 1000) + v) / (v + 1));
    }
}

// Appends the ticks the generator makes of the bar in direction `d`, each ask the bar's spread above
// its bid at the symbol's digits.
void AppendBarTicks(const MqlRates &bar, const long d, const double point, const int digits,
                    MqlTick &rows[])
{
    long bids[];
    BarBids(PointsOf(bar.open, point), PointsOf(bar.high, point), PointsOf(bar.low, point),
            PointsOf(bar.close, point), bar.tick_volume, d, bids);
    long offsets[];
    const int count = ArraySize(bids);
    TickOffsets((long)bar.time, bar.tick_volume, count, offsets);
    const double spread = bar.spread * point;
    const int n = ArraySize(rows);
    ArrayResize(rows, n + count, n + count + 4096);
    for (int k = 0; k < count; k++)
    {
        RenewEveryBusy(GetTickCount64());
        const long stamp = (long)bar.time * 1000 + offsets[k];
        const double bid = NormalizeDouble(bids[k] * point, digits);
        ZeroMemory(rows[n + k]);
        rows[n + k].time = (datetime)(stamp / 1000);
        rows[n + k].time_msc = stamp;
        rows[n + k].bid = bid;
        rows[n + k].ask = NormalizeDouble(bid + spread, digits);
        rows[n + k].flags = (uint)(TICK_FLAG_BID | TICK_FLAG_ASK);
    }
}

// The direction of the last M1 bar opened before `before` whose close differs from its open, read
// back to the M1 floor; 0 when none does. False, the run stopped, for a read that fails or a row
// off the grid.
bool LastDirection(const HistoryRequest *r, HistoryRun &run, const long before, const double point,
                   long &direction)
{
    const long floor = g_floors[FloorIndex((int)PERIOD_M1)].value;
    long span = 0;
    bool read = SpanSeconds(r, run, MINUTE_SECONDS, span);
    const long step = Earliest(LOOKBACK_SECONDS, span);
    bool found = false;
    long hi = before - 1;
    direction = 0;
    while (read && !found && hi >= floor)
    {
        const long lo = Latest(floor, hi - step + 1);
        MqlRates part[];
        read = SettleBars(r, run, READ_BARS_RANGE, (int)PERIOD_M1, lo, hi, part);
        int offGrid = -1;
        if (read)
        {
            KeepRatesWithin(part, lo, hi);
            offGrid = FirstOffGrid(part, MINUTE_SECONDS);
        }
        if (offGrid >= 0)
        {
            run.Stop(RUN_FAILED, StringFormat("%s %s: row broker %I64d is off the grid", r.symbol,
                                              EnumToString(PERIOD_M1), (long)part[offGrid].time),
                     0);
            read = false;
        }
        else if (read)
        {
            for (int i = ArraySize(part) - 1; i >= 0 && !found; i--)
            {
                RenewEveryBusy(GetTickCount64());
                const long moved = SignOf(PointsOf(part[i].close, point)
                                          - PointsOf(part[i].open, point));
                if (moved != 0)
                {
                    direction = moved;
                    found = true;
                }
            }
        }
        hi = lo - 1;
    }
    return read;
}

// Clears the mark of each bar whose minute holds one of the ticks, which lie in time order.
void UnmarkTicked(const MqlRates &bars[], const MqlTick &ticks[], bool &tickless[])
{
    int next = 0;
    for (int i = 0; i < ArraySize(bars); i++)
    {
        RenewEveryBusy(GetTickCount64());
        const long open = (long)bars[i].time * 1000;
        while (next < ArraySize(ticks) && ticks[next].time_msc < open)
        {
            RenewEveryBusy(GetTickCount64());
            next++;
        }
        if (next < ArraySize(ticks) && ticks[next].time_msc < open + MINUTE_MS)
            tickless[i] = false;
    }
}

// Marks each bar whose minute holds no real tick of any kind: the request's selection of ticks
// first, then, where it selects fewer than every kind and a bar is left marked, every tick of the
// marked bars' minutes, read once.
void MarkTickless(const HistoryRequest *r, HistoryRun &run, const MqlRates &bars[],
                  const MqlTick &real[], bool &tickless[])
{
    ArrayResize(tickless, ArraySize(bars));
    for (int i = 0; i < ArraySize(bars); i++)
    {
        RenewEveryBusy(GetTickCount64());
        tickless[i] = true;
    }
    UnmarkTicked(bars, real, tickless);
    int first = -1;
    int last = -1;
    for (int i = 0; i < ArraySize(bars); i++)
    {
        RenewEveryBusy(GetTickCount64());
        if (tickless[i] && first < 0)
            first = i;
        if (tickless[i])
            last = i;
    }
    MqlTick every[];
    if (first >= 0 && r.flags != (uint)COPY_TICKS_ALL
        && SettleTicks(r, run, READ_EVERY_TICK_RANGE, (long)bars[first].time * 1000,
                       (long)bars[last].time * 1000 + MINUTE_MS - 1, every))
    {
        const int decrease = FirstDecrease(every);
        if (decrease >= 0)
            run.Stop(RUN_FAILED, StringFormat("%s ticks: row broker msc %I64d is out of order",
                                              r.symbol, every[decrease].time_msc),
                     0);
        else
            UnmarkTicked(bars, every, tickless);
    }
}

// A positive-volume bar inside the tick era must hold a real tick of some kind.
void CheckTickEra(const HistoryRequest *r, HistoryRun &run, const long lo, const long hi,
                  const MqlTick &real[])
{
    if (g_firstTick == 0)
        return;
    const long from = Latest(lo, Latest(g_firstTick - g_firstTick % MINUTE_SECONDS,
                                        g_floors[FloorIndex((int)PERIOD_M1)].value));
    const long through = Earliest(hi, Present(r));
    MqlRates bars[];
    if (from <= through && ReadM1(r, run, from, through, bars))
    {
        KeepRatesWithin(bars, from, through);
        const int offGrid = FirstOffGrid(bars, MINUTE_SECONDS);
        if (offGrid >= 0)
            run.Stop(RUN_FAILED, StringFormat("%s %s: row broker %I64d is off the grid", r.symbol,
                                              EnumToString(PERIOD_M1), (long)bars[offGrid].time),
                     0);
    }
    bool tickless[];
    if (run.Going())
        MarkTickless(r, run, bars, real, tickless);
    for (int i = 0; i < ArraySize(bars) && run.Going(); i++)
    {
        RenewEveryBusy(GetTickCount64());
        if (tickless[i] && bars[i].tick_volume > 0)
            run.Stop(RUN_FAILED,
                     StringFormat("%s ticks: minute broker %I64d holds a bar and no tick",
                                  r.symbol, (long)bars[i].time),
                     0);
    }
}

// The generator's ticks of each M1 bar opened in [from, hi] whose minute holds no real tick, in time
// order, each with its bar's own spread. A bar opened after the time no bar opens after may be
// forming, its ticks unread, and yields none.
void SynthesiseBars(const HistoryRequest *r, HistoryRun &run, const long from, const long hi,
                    const MqlTick &real[], MqlTick &rows[])
{
    MqlRates bars[];
    if (ReadM1(r, run, from, hi, bars))
    {
        KeepRatesWithin(bars, from, Earliest(hi, Present(r)));
        const int offGrid = FirstOffGrid(bars, MINUTE_SECONDS);
        if (offGrid >= 0)
            run.Stop(RUN_FAILED, StringFormat("%s %s: row broker %I64d is off the grid", r.symbol,
                                              EnumToString(PERIOD_M1), (long)bars[offGrid].time),
                     0);
    }
    bool tickless[];
    if (run.Going())
        MarkTickless(r, run, bars, real, tickless);
    long digits = 0;
    if (run.Going() && ArraySize(bars) > 0)
    {
        ResetLastError();
        if (!SymbolInfoInteger(r.symbol, SYMBOL_DIGITS, digits))
            run.Stop(RUN_FAILED, StringFormat("SYMBOL_DIGITS of '%s' could not be read", r.symbol),
                     GetLastError());
    }
    if (run.Going() && ArraySize(bars) > 0)
        AppendTickless(r, run, bars, tickless, (int)digits, rows);
}

// Appends the generator's ticks of each marked bar, in order: a doji goes opposite the last bar at
// or before it whose close differs from its open, read back past the first bar where none of the
// bars before it does, and rises when none lies above the M1 floor. A bar recording no tick volume
// yields no tick.
void AppendTickless(const HistoryRequest *r, HistoryRun &run, const MqlRates &bars[],
                    const bool &tickless[], const int digits, MqlTick &rows[])
{
    // One point is 10^-digits, the unit MqlRates.spread counts in.
    const double point = MathPow(10.0, -(double)digits);
    int firstMoving = 0;
    while (firstMoving < ArraySize(bars)
           && PointsOf(bars[firstMoving].close, point) == PointsOf(bars[firstMoving].open, point))
    {
        RenewEveryBusy(GetTickCount64());
        firstMoving++;
    }
    bool lookback = false;
    for (int i = 0; i < firstMoving; i++)
    {
        RenewEveryBusy(GetTickCount64());
        lookback = lookback || tickless[i];
    }
    long direction = 0;
    if (lookback)
        LastDirection(r, run, (long)bars[0].time, point, direction);
    for (int i = 0; i < ArraySize(bars) && run.Going(); i++)
    {
        RenewEveryBusy(GetTickCount64());
        const long moved = SignOf(PointsOf(bars[i].close, point) - PointsOf(bars[i].open, point));
        long d = 1;
        if (moved != 0)
        {
            direction = moved;
            d = moved;
        }
        else if (direction != 0)
        {
            d = -direction;
        }
        if (tickless[i] && bars[i].tick_volume > 0)
            AppendBarTicks(bars[i], d, point, digits, rows);
    }
}

// The window's generated ticks from the spread floor on and before the first real tick's minute,
// bounded by the M1 floor where a capped frame has trimmed older bars.
void Synthesise(const HistoryRequest *r, HistoryRun &run, const long lo, const long hi,
                const MqlTick &real[], MqlTick &rows[])
{
    if (g_spreadHeld)
    {
        const long m1lo = Latest(lo, Latest(g_floors[FloorIndex((int)PERIOD_M1)].value,
                                            g_spreadFloor));
        long m1hi = hi;
        if (g_firstTick != 0)
            m1hi = Earliest(hi, g_firstTick - g_firstTick % MINUTE_SECONDS - 1);
        if (m1lo <= m1hi)
            SynthesiseBars(r, run, m1lo, m1hi, real, rows);
    }
}

// The two runs of ticks, each in time order, merged in time order.
void Merge(const MqlTick &a[], const MqlTick &b[], MqlTick &rows[])
{
    const int na = ArraySize(a);
    const int nb = ArraySize(b);
    ArrayResize(rows, na + nb);
    int i = 0;
    int j = 0;
    for (int k = 0; k < na + nb; k++)
    {
        RenewEveryBusy(GetTickCount64());
        if (j >= nb || (i < na && a[i].time_msc <= b[j].time_msc))
        {
            rows[k] = a[i];
            i++;
        }
        else
        {
            rows[k] = b[j];
            j++;
        }
    }
}

// The request's ticks of [lo, hi] in time order, cut to its window: the real ticks of the minutes,
// read first and checked against their bars inside the tick era, merged with generated ticks before
// that era; a minute the window cuts is read whole.
void ReadTickWindow(HistoryRequest *r, HistoryRun &run, const long lo, const long hi)
{
    MqlTick real[];
    if (SettleTicks(r, run, READ_TICKS_RANGE, lo * 1000, hi * 1000 + 999, real))
    {
        KeepTicksWithin(real, lo * 1000, hi * 1000 + 999);
        const int decrease = FirstDecrease(real);
        if (decrease >= 0)
            run.Stop(RUN_FAILED, StringFormat("%s ticks: row broker msc %I64d is out of order",
                                              r.symbol, real[decrease].time_msc),
                     0);
        if (run.Going())
            CheckTickEra(r, run, lo, hi, real);
        MqlTick synthesised[];
        // Synthesised ticks are quote ticks, which a selection of trade ticks holds none of.
        if (run.Going() && (r.flags & (uint)COPY_TICKS_INFO) == (uint)COPY_TICKS_INFO)
            Synthesise(r, run, lo, hi, real, synthesised);
        if (run.Going())
        {
            MqlTick rows[];
            Merge(real, synthesised, rows);
            KeepTicksWithin(rows, r.from * 1000, r.to * 1000 + 999);
            PrintFormat("ticks: request %I64u: %d real ticks in its minutes, %d synthesised", r.id,
                        ArraySize(real), ArraySize(synthesised));
            ArraySwap(r.ticks, rows);
        }
    }
}

void RunTicks(HistoryRequest *r, HistoryRun &run)
{
    if (SelectSymbol(r, run))
    {
        long lo = 0;
        long hi = 0;
        Containing(r.from, r.to, MINUTE_SECONDS, 0, lo, hi);
        const Floor floor = g_floors[FloorIndex(HUB_TICK_TIMEFRAME)];
        if (floor.empty || hi < floor.value)
        {
            ArrayFree(r.ticks);
        }
        else
        {
            Snapshot(r);
            ReadTickWindow(r, run, Latest(lo, floor.value), hi);
        }
    }
}

// ── Ranges ───────────────────────────────────────────────────────────────────────────────────────

// The terminal's MaxBars and every held floor of a series with rows, in broker seconds.
void RunRanges(HistoryRequest *r, HistoryRun &run)
{
    long maxbars = 0;
    if (ReadMaxbars(r, run, maxbars))
    {
        r.maxbars = maxbars;
        ArrayFree(r.rangeTimeframes);
        ArrayFree(r.rangeFloors);
        for (int i = 0; i < ArraySize(g_floors); i++)
        {
            if (g_floors[i].held && !g_floors[i].empty)
            {
                const int n = ArraySize(r.rangeFloors);
                ArrayResize(r.rangeTimeframes, n + 1);
                ArrayResize(r.rangeFloors, n + 1);
                r.rangeTimeframes[n] = g_floorSeries[i];
                r.rangeFloors[n] = g_floors[i].value;
            }
        }
    }
}

// ── A request's run and answer ───────────────────────────────────────────────────────────────────

int HistoryIndex(const HistoryRequest *r)
{
    for (int i = 0; i < ArraySize(g_history); i++)
        if (g_history[i] == r)
            return i;
    return -1;
}

// Takes the request off the ones in flight.
void DropHistory(HistoryRequest *r)
{
    const int index = HistoryIndex(r);
    if (index >= 0)
        ArrayRemove(g_history, index, 1);
    delete r;
}

void DropAllHistory()
{
    for (int i = ArraySize(g_history) - 1; i >= 0; i--)
        DropHistory(g_history[i]);
}

void AnswerSyncing(HistoryRequest *r, const string reason, const string told, const int error)
{
    PrintFormat("ticks: request %I64u, %s: syncing: %s", r.id, Described(r), reason);
    if (told == "")
        SendError(r.id, HUB_ERROR_SYNCING, Described(r) + ": syncing", error);
    else
        SendError(r.id, HUB_ERROR_SYNCING, Described(r) + ": syncing: " + told, error);
    DropHistory(r);
}

// A ranges answer: MaxBars, the first real tick, then each floor's timeframe and value.
void WriteRanges(BinaryWriter &body, const HistoryRequest *r)
{
    body.I64(r.maxbars);
    body.I64(g_firstTick);
    for (int i = 0; i < ArraySize(r.rangeFloors); i++)
    {
        body.I32(r.rangeTimeframes[i]);
        body.I64(r.rangeFloors[i]);
    }
}

// Sends the request's next part; true once the last is sent. A ranges answer is one part.
bool SendRowsPart(HistoryRequest *r)
{
    const int rows = RowCount(r);
    int count = 0;
    BinaryWriter body;
    switch (r.call)
    {
    case HUB_CALL_COPY_RATES_RANGE:
        count = (int)Earliest(HUB_PART_BYTES / HUB_RATES_SIZE, rows - r.sent);
        body.Rows(r.rates, r.sent, count);
        break;
    case HUB_CALL_COPY_TICKS_RANGE:
        count = (int)Earliest(HUB_PART_BYTES / HUB_TICK_SIZE, rows - r.sent);
        body.Rows(r.ticks, r.sent, count);
        break;
    case HUB_CALL_RANGES:
        count = rows;
        WriteRanges(body, r);
        break;
    }
    const bool last = r.sent + count == rows;
    ushort flags = HUB_FLAG_OK;
    if (last)
        flags = HUB_FLAG_OK | HUB_FLAG_LAST;
    uchar bytes[];
    body.Take(bytes);
    BinaryWriter frame;
    frame.Begin(HUB_FRAME_ANSWER, flags, r.id);
    frame.U32(r.part);
    frame.I32(r.lastError);
    frame.Bytes(bytes, 0, ArraySize(bytes));
    frame.Seal((uint)count);
    Send(frame);
    r.sent += count;
    r.part++;
    return last;
}

// Starts the request's answer: the read credits its first part, which a timer pass sends.
void StartAnswer(HistoryRequest *r, const HistoryRun &run)
{
    r.answering = true;
    r.lastError = run.lastError;
    PrintFormat("ticks: request %I64u, %s: %d rows", r.id, Described(r), RowCount(r));
}

// Runs the request — the symbol's measurement first, then its reads — and acts on where the run
// ends: frees a cancelled one, answers syncing or the failure, or starts the answer.
void Evaluate(HistoryRequest *r)
{
    HistoryRun run;
    MeasureSymbol(r, run);
    if (run.Going())
    {
        switch (r.call)
        {
        case HUB_CALL_RANGES:
            RunRanges(r, run);
            break;
        case HUB_CALL_COPY_RATES_RANGE:
            RunBars(r, run);
            break;
        case HUB_CALL_COPY_TICKS_RANGE:
            RunTicks(r, run);
            break;
        }
    }
    if (r.cancelled)
    {
        PrintFormat("ticks: request %I64u, %s: cancelled", r.id, Described(r));
        SendCancelled(r.id);
        DropHistory(r);
    }
    else
    {
        switch (run.state)
        {
        case RUN_UNPROVEN:
            AnswerSyncing(r, run.why, run.told, run.error);
            break;
        case RUN_FAILED:
            PrintFormat("ticks: request %I64u, %s: %s", r.id, Described(r), run.why);
            SendError(r.id, HUB_ERROR_EA_ERROR, run.why, run.error);
            DropHistory(r);
            break;
        case RUN_GOING:
            StartAnswer(r, run);
            break;
        }
    }
}

// Takes a history request: refused at once when out of what this EA serves or a window that starts
// after it ends or after the terminal's time; otherwise queued for the timer, busy from arrival.
void StartHistory(const ulong requestId, const ENUM_HUB_CALL call, RequestArguments &arguments)
{
    HistoryRequest *r = new HistoryRequest(requestId, call);
    switch (call)
    {
    case HUB_CALL_COPY_RATES_RANGE:
        r.symbol = arguments.String(HUB_ARG_COPY_RATES_RANGE_SYMBOL);
        r.timeframe = (int)arguments.Integer(HUB_ARG_COPY_RATES_RANGE_TIMEFRAME);
        r.from = arguments.Integer(HUB_ARG_COPY_RATES_RANGE_DATE_FROM);
        r.to = arguments.Integer(HUB_ARG_COPY_RATES_RANGE_DATE_TO);
        break;
    case HUB_CALL_COPY_TICKS_RANGE:
        r.symbol = arguments.String(HUB_ARG_COPY_TICKS_RANGE_SYMBOL);
        r.from = arguments.Integer(HUB_ARG_COPY_TICKS_RANGE_DATE_FROM);
        r.to = arguments.Integer(HUB_ARG_COPY_TICKS_RANGE_DATE_TO);
        r.flags = (uint)arguments.Integer(HUB_ARG_COPY_TICKS_RANGE_FLAGS);
        break;
    case HUB_CALL_RANGES:
        r.symbol = arguments.String(HUB_ARG_RANGES_SYMBOL);
        break;
    }
    const long now = (long)TimeTradeServer();
    string series = "";
    // A ranges request has no window: its zero bounds pass the window's checks.
    if (r.symbol != _Symbol)
    {
        SendError(requestId, HUB_ERROR_EA_ERROR,
                  StringFormat("the history of '%s' is not this chart's", r.symbol),
                  ERR_INVALID_PARAMETER);
        delete r;
    }
    else if (IsBars(r) && !HubSeries(r.timeframe, series, r.period))
    {
        SendError(requestId, HUB_ERROR_EA_ERROR,
                  StringFormat("timeframe %d has no history series", r.timeframe),
                  ERR_INVALID_PARAMETER);
        delete r;
    }
    else if (r.from > r.to)
    {
        SendError(requestId, HUB_ERROR_INVALID_WINDOW, "the window starts after it ends", 0);
        delete r;
    }
    else if (r.from > now)
    {
        SendError(requestId, HUB_ERROR_INVALID_WINDOW,
                  StringFormat("the window starts at broker %I64d, after the terminal's time %I64d",
                               r.from, now),
                  0);
        delete r;
    }
    else
    {
        const int n = ArraySize(g_history);
        ArrayResize(g_history, n + 1);
        g_history[n] = r;
        PrintFormat("ticks: request %I64u, %s: queued", r.id, Described(r));
    }
}

// Sends one part of the next answering request in turn whose credit stands, then runs the oldest
// request not yet run, beside any answer awaiting its credit; a run may hold this pass for minutes
// under its per-call busies.
void ServeHistory()
{
    const int requests = ArraySize(g_history);
    for (int k = 0; k < requests; k++)
    {
        const int i = (g_historyTurn + k) % requests;
        HistoryRequest *r = g_history[i];
        if (r.answering && !r.awaiting)
        {
            if (SendRowsPart(r))
            {
                DropHistory(r);
                g_historyTurn = i;
            }
            else
            {
                r.awaiting = true;
                g_historyTurn = i + 1;
            }
            break;
        }
    }
    HistoryRequest *next = NULL;
    for (int i = 0; i < ArraySize(g_history) && next == NULL; i++)
        if (!g_history[i].answering)
            next = g_history[i];
    if (next != NULL)
    {
        next.startedAt = GetTickCount64();
        g_running = next;
        Evaluate(next);
        g_running = NULL;
    }
}

// Takes the hub's credit for the part after the one its consumer confirmed.
void OnReceipt(const ulong requestId, BinaryReader &reader)
{
    const uint part = reader.U32();
    const int queued = QueuedIndex(requestId);
    HistoryRequest *history = NULL;
    for (int i = 0; i < ArraySize(g_history) && history == NULL; i++)
        if (g_history[i].id == requestId)
            history = g_history[i];
    if (!reader.Done())
        Print("ticks: a receipt frame out of its layout");
    else if (queued >= 0 && g_queued[queued].awaiting && part + 1 == g_queued[queued].part)
        g_queued[queued].awaiting = false;
    else if (history != NULL && history.awaiting && part + 1 == history.part)
        history.awaiting = false;
    else
        PrintFormat("ticks: a credit for part %u of request %I64u, which awaits none", part,
                    requestId);
}

// Frees a cancelled request and answers the cancel: at once, or for the one running once its run
// unwinds. A request already answered in full is no longer held, and its cancel goes unanswered.
void OnCancel(const ulong requestId, BinaryReader &reader)
{
    const int queued = QueuedIndex(requestId);
    HistoryRequest *history = NULL;
    for (int i = 0; i < ArraySize(g_history) && history == NULL; i++)
        if (g_history[i].id == requestId)
            history = g_history[i];
    if (!reader.Done())
    {
        Print("ticks: a cancel frame out of its layout");
    }
    else if (queued >= 0)
    {
        DropQueued(queued);
        SendCancelled(requestId);
    }
    else if (history != NULL && history == g_running)
    {
        history.cancelled = true;
    }
    else if (history != NULL)
    {
        DropHistory(history);
        SendCancelled(requestId);
    }
}

// ── Transactions, as the trade_transaction frame and an outcome carry them ───────────────────────

// Keeps a REQUEST transaction in its symbol's outcome ring, which it starts when it is the first to
// name the symbol.
void RecordOutcome(const string symbol, const uint requestId, BinaryWriter &frame)
{
    OutcomeRing *ring = RingOf(symbol);
    if (ring == NULL)
    {
        ring = new OutcomeRing(symbol);
        const int n = ArraySize(g_outcomeRings);
        ArrayResize(g_outcomeRings, n + 1, 64);
        g_outcomeRings[n] = ring;
    }
    ring.outcomes[ring.next].requestId = requestId;
    frame.Slice(HUB_HEADER_SIZE, frame.Size() - HUB_HEADER_SIZE, ring.outcomes[ring.next].record);
    ring.next = (ring.next + 1) % OUTCOME_RING;
    if (ring.held < OUTCOME_RING)
        ring.held++;
}

// ── The wanted streams ───────────────────────────────────────────────────────────────────────────

int BarIndex(const ENUM_TIMEFRAMES timeframe)
{
    for (int i = 0; i < ArraySize(g_barTimeframes); i++)
        if (g_barTimeframes[i] == timeframe)
            return i;
    return -1;
}

void ClearWanted()
{
    g_wantTicks = false;
    ArrayFree(g_barTimeframes);
    ArrayFree(g_barOpens);
}

// Count the ticks of the cursor's millisecond: ready only when the read answered every one of them
ENUM_TICK_CURSOR_STATE CountCursor(const long cursorMsc, int &cursorCount)
{
    MqlTick ticks[];
    SendBusy(BUSY_COPY_TICKS_S);
    ResetLastError();
    const int copied = CopyTicksRange(_Symbol, ticks, COPY_TICKS_INFO, (ulong)cursorMsc,
                                      (ulong)cursorMsc);
    const int error = GetLastError();
    // A timeout can return a partial count, which cannot establish the subscription boundary.
    if (copied >= 0 && error == ERR_SUCCESS)
    {
        cursorCount = copied;
        return CURSOR_READY;
    }
    else
    {
        return CURSOR_COUNT_PENDING;
    }
}

// The tick cursor of newly wanted ticks: the symbol's latest tick, so ticks from before the hub
// wanted them are never published
void StartCursor()
{
    MqlTick last;
    if (SymbolInfoTick(_Symbol, last) && last.time_msc > 0)
        g_tickCursorMsc = last.time_msc;
    else
        g_tickCursorMsc = (long)TimeTradeServer() * 1000;
    g_tickCursorCount = 0;
    g_tickCursorState = CURSOR_COUNT_PENDING;
}

// Take the hub's wanted streams for the symbol: start the tick cursor when its ticks become wanted,
// keep the opens of the timeframes that stay wanted, start the new ones
void ApplyWanted(const bool wantTicks, const ENUM_TIMEFRAMES &timeframes[])
{
    if (wantTicks && !g_wantTicks)
        StartCursor();
    g_wantTicks = wantTicks;

    ENUM_TIMEFRAMES barTimeframes[];
    datetime barOpens[];
    for (int i = 0; i < ArraySize(timeframes); i++)
    {
        const int known = BarIndex(timeframes[i]);
        const int n = ArraySize(barTimeframes);
        ArrayResize(barTimeframes, n + 1);
        ArrayResize(barOpens, n + 1);
        barTimeframes[n] = timeframes[i];
        if (known >= 0)
        {
            barOpens[n] = g_barOpens[known];
        }
        else
        {
            SendBusy(BUSY_COPY_RATES_S);
            barOpens[n] = iTime(_Symbol, timeframes[i], 0);
        }
    }
    ArraySwap(g_barTimeframes, barTimeframes);
    ArraySwap(g_barOpens, barOpens);
    PrintFormat("ticks: '%s' wanted: ticks %s, %d bar streams", _Symbol, (string)g_wantTicks,
                ArraySize(g_barTimeframes));
}

// ── The spawner's charts ─────────────────────────────────────────────────────────────────────────

// The chart comment is for the terminal GUI; identification reads terminal globals.
string Marker(const ENUM_CHART_ROLE role)
{
    return MQLInfoString(MQL_PROGRAM_NAME) + " " + ChartRoleName(role);
}

void ReadChartMarkers()
{
    ArrayResize(g_chartMarkers, 0);
    const int total = GlobalVariablesTotal();
    for (int i = 0; i < total; i++)
    {
        const string name = GlobalVariableName(i);
        if (StringFind(name, "mt5c|") != 0)
            continue;
        const int separator = StringFind(name, "|", 5);
        if (separator < 0)
            continue;
        double role;
        if (GlobalVariableGet(name, role))
        {
            const int n = ArraySize(g_chartMarkers);
            ArrayResize(g_chartMarkers, n + 1);
            g_chartMarkers[n].chart = StringToInteger(StringSubstr(name, 5, separator - 5));
            g_chartMarkers[n].role = (ENUM_CHART_ROLE)(int)role;
            g_chartMarkers[n].symbol = StringSubstr(name, separator + 1);
            g_chartMarkers[n].name = name;
        }
    }
}

int ChartMarkerIndex(const long chart)
{
    for (int i = 0; i < ArraySize(g_chartMarkers); i++)
        if (g_chartMarkers[i].chart == chart)
            return i;
    return -1;
}

// The open positions and pending orders the account holds on the symbol.
void CountHoldings(const string symbol, int &positions, int &orders)
{
    positions = 0;
    orders = 0;
    for (int i = PositionsTotal() - 1; i >= 0; i--)
        if (PositionGetSymbol(i) == symbol)
            positions++;
    for (int i = OrdersTotal() - 1; i >= 0; i--)
        if (OrderGetTicket(i) > 0 && OrderGetString(ORDER_SYMBOL) == symbol)
            orders++;
}

// The index of the chart the spawner opened for the role and symbol, or -1.
int OpenedIndex(const ENUM_CHART_ROLE role, const string symbol)
{
    for (int i = 0; i < ArraySize(g_openedCharts); i++)
        if (g_openedRoles[i] == role && g_openedSymbols[i] == symbol)
            return i;
    return -1;
}

void RememberKnownChart(const long chart, const string symbol)
{
    for (int i = 0; i < ArraySize(g_knownCharts); i++)
    {
        if (g_knownCharts[i] == chart)
        {
            g_knownSymbols[i] = symbol;
            return;
        }
    }
    Push(g_knownCharts, chart);
    Push(g_knownSymbols, symbol);
}

void ForgetKnownChart(const long chart)
{
    ForgetOpened(chart);
    for (int i = ArraySize(g_strayCharts) - 1; i >= 0; i--)
        if (g_strayCharts[i] == chart)
            ArrayRemove(g_strayCharts, i, 1);
    for (int i = ArraySize(g_knownCharts) - 1; i >= 0; i--)
    {
        if (g_knownCharts[i] == chart)
        {
            ArrayRemove(g_knownCharts, i, 1);
            ArrayRemove(g_knownSymbols, i, 1);
        }
    }
}

void RememberOpened(const long chart, const ENUM_CHART_ROLE role, const string symbol,
                    const ulong templateRound = 0, const ulong templateAt = 0)
{
    RememberKnownChart(chart, symbol);
    if (g_cleanupPhase == CLEANUP_CHARTS)
        Push(g_listedThisRound, chart);
    for (int i = 0; i < ArraySize(g_openedCharts); i++)
    {
        if (g_openedCharts[i] == chart)
        {
            g_openedTemplateRounds[i] = templateRound;
            g_openedTemplateAt[i] = templateAt;
            return;
        }
    }
    const int n = ArraySize(g_openedCharts);
    ArrayResize(g_openedCharts, n + 1);
    ArrayResize(g_openedRoles, n + 1);
    ArrayResize(g_openedSymbols, n + 1);
    ArrayResize(g_openedTemplateRounds, n + 1);
    ArrayResize(g_openedTemplateAt, n + 1);
    g_openedCharts[n] = chart;
    g_openedRoles[n] = role;
    g_openedSymbols[n] = symbol;
    g_openedTemplateRounds[n] = templateRound;
    g_openedTemplateAt[n] = templateAt;
}

void ForgetOpened(const long chart)
{
    for (int i = ArraySize(g_openedCharts) - 1; i >= 0; i--)
    {
        if (g_openedCharts[i] == chart)
        {
            ArrayRemove(g_openedCharts, i, 1);
            ArrayRemove(g_openedRoles, i, 1);
            ArrayRemove(g_openedSymbols, i, 1);
            ArrayRemove(g_openedTemplateRounds, i, 1);
            ArrayRemove(g_openedTemplateAt, i, 1);
        }
    }
}

void RememberClosing(const long chart, const string symbol, const int role = -1)
{
    const int n = ArraySize(g_closingCharts);
    ArrayResize(g_closingCharts, n + 1);
    ArrayResize(g_closingRoles, n + 1);
    ArrayResize(g_closingSymbols, n + 1);
    ArrayResize(g_closingSince, n + 1);
    ArrayResize(g_closingGateReleased, n + 1);
    g_closingCharts[n] = chart;
    g_closingRoles[n] = role;
    g_closingSymbols[n] = symbol;
    g_closingSince[n] = GetTickCount64();
    g_closingGateReleased[n] = false;
}

bool IsClosing(const long chart)
{
    for (int i = 0; i < ArraySize(g_closingCharts); i++)
        if (g_closingCharts[i] == chart)
            return true;
    return false;
}

// Whether a chart of the symbol the spawner closed may still be listed.
bool HasClosingChart(const string symbol)
{
    for (int i = 0; i < ArraySize(g_closingSymbols); i++)
        if (g_closingSymbols[i] == symbol && !g_closingGateReleased[i])
            return true;
    return false;
}

bool Listed(const long chart)
{
    long listed = ChartFirst();
    while (listed != -1)
    {
        if (listed == chart)
            return true;
        listed = ChartNext(listed);
    }
    return false;
}

void ForgetClosing(const int index)
{
    ArrayRemove(g_closingCharts, index, 1);
    ArrayRemove(g_closingRoles, index, 1);
    ArrayRemove(g_closingSymbols, index, 1);
    ArrayRemove(g_closingSince, index, 1);
    ArrayRemove(g_closingGateReleased, index, 1);
}

// A slow teardown releases its symbol's open gate without making the chart inspectable.
void ForgetGoneClosing()
{
    const ulong now = GetTickCount64();
    for (int i = ArraySize(g_closingCharts) - 1; i >= 0; i--)
    {
        if (!Listed(g_closingCharts[i]))
        {
            ForgetKnownChart(g_closingCharts[i]);
            if (!Holds(g_goneSymbols, g_closingSymbols[i]))
                Push(g_goneSymbols, g_closingSymbols[i]);
            ForgetClosing(i);
        }
        else if (!g_closingGateReleased[i]
                 && now - g_closingSince[i] >= (ulong)CHART_CLOSE_GONE_SECONDS * 1000)
        {
            PrintFormat("ticks: chart %I64d of '%s' is still listed %d s after its close",
                        g_closingCharts[i], g_closingSymbols[i], CHART_CLOSE_GONE_SECONDS);
            g_closingGateReleased[i] = true;
        }
    }
}

// Whether the chart is one the spawner opened for the hub and has not closed.
bool OpenedChart(const long chart)
{
    for (int i = 0; i < ArraySize(g_openedCharts); i++)
        if (g_openedCharts[i] == chart)
            return true;
    return false;
}

// Ownership is recorded at template submission or by the cursor's marker identification.
bool Allocated(const long chart)
{
    return chart == ChartID() || OpenedChart(chart);
}

bool KnownStray(const long chart)
{
    for (int i = 0; i < ArraySize(g_strayCharts); i++)
        if (g_strayCharts[i] == chart)
            return true;
    return false;
}

long UnallocatedChart(const string symbol)
{
    for (int i = 0; i < ArraySize(g_strayCharts); i++)
    {
        const long chart = g_strayCharts[i];
        bool templateFailed = false;
        for (int j = 0; j < ArraySize(g_templateFailedCharts) && !templateFailed; j++)
            templateFailed = g_templateFailedCharts[j] == chart;
        if (!templateFailed && !Allocated(chart) && !IsClosing(chart) && !Swept(chart))
            for (int j = 0; j < ArraySize(g_knownCharts); j++)
                if (g_knownCharts[j] == chart && g_knownSymbols[j] == symbol && Listed(chart))
                    return chart;
    }
    return -1;
}

bool IdentifyChart(const long chart, const string symbol)
{
    const int marker = ChartMarkerIndex(chart);
    if (marker >= 0)
    {
        RememberOpened(chart, g_chartMarkers[marker].role, g_chartMarkers[marker].symbol);
        PrintFormat("ticks: chart %I64d identified as the %s chart of '%s'", chart,
                    ChartRoleName(g_chartMarkers[marker].role), g_chartMarkers[marker].symbol);
        return true;
    }
    Push(g_strayCharts, chart);
    PrintFormat("ticks: chart %I64d identified as the unallocated chart of '%s'", chart, symbol);
    return true;
}

bool Seen(const long chart)
{
    for (int i = 0; i < ArraySize(g_unallocatedSeen); i++)
        if (g_unallocatedSeen[i] == chart)
            return true;
    return false;
}

bool Swept(const long chart)
{
    for (int i = 0; i < ArraySize(g_sweptCharts); i++)
        if (g_sweptCharts[i] == chart)
            return true;
    return false;
}

bool Holds(const string &values[], const string value)
{
    for (int i = 0; i < ArraySize(values); i++)
        if (values[i] == value)
            return true;
    return false;
}

void Push(string &values[], const string value)
{
    const int n = ArraySize(values);
    ArrayResize(values, n + 1, 64);
    values[n] = value;
}

// Forgets the swept charts the terminal no longer lists, since it may reuse an id.
void KeepListed(const long &listed[])
{
    for (int i = 0; i < ArraySize(g_chartMarkers); i++)
    {
        bool found = false;
        for (int j = 0; j < ArraySize(listed) && !found; j++)
            found = listed[j] == g_chartMarkers[i].chart;
        if (!found)
            GlobalVariableDel(g_chartMarkers[i].name);
    }
    for (int i = ArraySize(g_sweptCharts) - 1; i >= 0; i--)
    {
        bool found = false;
        for (int j = 0; j < ArraySize(listed) && !found; j++)
            found = listed[j] == g_sweptCharts[i];
        if (!found)
            ArrayRemove(g_sweptCharts, i, 1);
    }
    for (int i = ArraySize(g_knownCharts) - 1; i >= 0; i--)
    {
        bool found = false;
        for (int j = 0; j < ArraySize(listed) && !found; j++)
            found = listed[j] == g_knownCharts[i];
        if (!found)
            ForgetKnownChart(g_knownCharts[i]);
    }
}

void CloseUnallocated(const long chart, const string symbol)
{
    g_chartCloseUsed = true;
    Push(g_sweptCharts, chart);
    PrintFormat("ticks: closing the unallocated chart of '%s' (chart %I64d)", symbol, chart);
    SendBusy(BUSY_TERMINAL_CALL_S);
    if (ChartClose(chart))
    {
        RememberClosing(chart, symbol);
        PrintFormat("ticks: closed chart %I64d of '%s', which the connector has not allocated",
                    chart, symbol);
    }
    else
    {
        PrintFormat("ticks: ChartClose of the unallocated chart %I64d of '%s' failed: %d", chart,
                    symbol, GetLastError());
    }
}

bool WaitingOpen(const string symbol)
{
    for (int i = 0; i < ArraySize(g_chartFrameKinds); i++)
        if (g_chartFrameKinds[i] == HUB_FRAME_OPEN_CHART && g_chartFrameSymbols[i] == symbol)
            return true;
    return false;
}

void ForgetReported(string &values[], const string symbol)
{
    for (int i = ArraySize(values) - 1; i >= 0; i--)
        if (values[i] == symbol)
            ArrayRemove(values, i, 1);
}

void CleanupSymbol(const string symbol)
{
    if (SymbolInfoInteger(symbol, SYMBOL_VISIBLE) == 0)
        return;
    if (HasClosingChart(symbol) || WaitingOpen(symbol) || Holds(g_knownSymbols, symbol))
        return;
    int positions = 0;
    int orders = 0;
    CountHoldings(symbol, positions, orders);
    if (positions > 0 || orders > 0)
    {
        Push(g_heldThisRound, symbol);
        if (!Holds(g_heldReported, symbol))
        {
            Push(g_heldReported, symbol);
            PrintFormat("ticks: '%s' stays in Market Watch: %d open positions, %d pending "
                        "orders", symbol, positions, orders);
        }
    }
    else if (!g_deselectUsed)
    {
        g_deselectUsed = true;
        ForgetReported(g_heldReported, symbol);
        SendBusy(BUSY_TERMINAL_CALL_S);
        if (SymbolSelect(symbol, false))
        {
            ForgetReported(g_refusedReported, symbol);
            PrintFormat("ticks: took '%s' out of Market Watch", symbol);
        }
        else
        {
            Push(g_refusedThisRound, symbol);
            if (!Holds(g_refusedReported, symbol))
            {
                Push(g_refusedReported, symbol);
                PrintFormat("ticks: '%s' stays in Market Watch: SymbolSelect refused it: %d",
                            symbol, GetLastError());
            }
        }
    }
}

// An absent marker warrants retry only after startup and a full round begun after the apply.
int CursorTemplateRetry()
{
    if (g_cleanupPhase != CLEANUP_CHARTS || !g_cleanupStarted || g_cleanupChart == -1
        || IsClosing(g_cleanupChart) || Swept(g_cleanupChart))
        return -1;
    for (int i = 0; i < ArraySize(g_openedCharts); i++)
    {
        if (g_openedCharts[i] == g_cleanupChart
            && g_openedRoles[i] != ROLE_SPAWNER
            && g_openedTemplateRounds[i] + 1 < g_cleanupRound
            && GetTickCount64() - g_openedTemplateAt[i] >= (ulong)CHART_EA_STARTUP_S * 1000)
        {
            if (ChartMarkerIndex(g_cleanupChart) < 0)
                return i;
        }
    }
    return -1;
}

bool InspectChart(const long chart)
{
    if (IsClosing(chart) || Swept(chart) || Allocated(chart))
        return true;
    for (int i = 0; i < ArraySize(g_unreadCharts); i++)
        if (g_unreadCharts[i] == chart)
            return true;
    g_cleanupReportRound = true;
    int known = -1;
    for (int i = 0; i < ArraySize(g_knownCharts); i++)
        if (g_knownCharts[i] == chart)
            known = i;
    bool identified = KnownStray(chart);
    if (!identified)
    {
        if (known < 0)
        {
            SendBusy(BUSY_TERMINAL_CALL_S);
            ResetLastError();
            const string symbol = ChartSymbol(chart);
            if (symbol != "")
            {
                PrintFormat("ticks: chart %I64d reads as '%s'", chart, symbol);
                RememberKnownChart(chart, symbol);
                return false;
            }
        }
        else
        {
            identified = IdentifyChart(chart, g_knownSymbols[known]);
        }
        if (!identified)
        {
            g_identifyFailures++;
            if (g_identifyFailures == 3)
            {
                Push(g_unreadCharts, chart);
                PrintFormat("ticks: leaving chart %I64d unread after three failed reads: %d",
                            chart, GetLastError());
                return true;
            }
            return false;
        }
    }
    if (KnownStray(chart))
    {
        Push(g_unallocatedThisRound, chart);
        if (Seen(chart) && !g_chartCloseUsed && !WaitingOpen(g_knownSymbols[known]))
            CloseUnallocated(chart, g_knownSymbols[known]);
    }
    return true;
}

// One terminal item per pass; a close and a deselect have independent budgets.
void Sweep()
{
    if (ArraySize(g_goneSymbols) > 0)
    {
        const string symbol = g_goneSymbols[0];
        ArrayRemove(g_goneSymbols, 0, 1);
        CleanupSymbol(symbol);
    }
    if (g_cleanupPhase == CLEANUP_CHARTS)
    {
        if (!g_cleanupStarted)
        {
            g_cleanupRound++;
            ReadChartMarkers();
            g_cleanupChart = ChartFirst();
            g_cleanupStarted = true;
            g_cleanupListed = 0;
            if (ArraySize(g_strayCharts) > 0)
                g_cleanupReportRound = true;
        }
        if (g_cleanupChart == -1)
        {
            for (int i = 0; i < ArraySize(g_chartFrameKinds); i++)
            {
                if (g_chartFrameRounds[i] > 1)
                    g_chartFrameRounds[i]--;
                else if (g_chartFrameRounds[i] == 1)
                    g_chartFrameRounds[i] = -1;
            }
            ArraySwap(g_unallocatedSeen, g_unallocatedThisRound);
            ArrayResize(g_unallocatedThisRound, 0);
            ArrayResize(g_unreadCharts, 0);
            KeepListed(g_listedThisRound);
            ArrayResize(g_listedThisRound, 0);
            g_cleanupPhase = CLEANUP_SYMBOLS;
            g_cleanupSymbol = SymbolsTotal(true) - 1;
            ArrayResize(g_heldThisRound, 0);
            ArrayResize(g_refusedThisRound, 0);
        }
        else
        {
            const long chart = g_cleanupChart;
            if (InspectChart(chart))
            {
                g_cleanupListed++;
                g_cleanupChart = ChartNext(chart);
                Push(g_listedThisRound, chart);
                g_identifyFailures = 0;
            }
        }
    }
    else if (g_cleanupSymbol >= 0)
    {
        const string symbol = SymbolName(g_cleanupSymbol, true);
        g_cleanupSymbol--;
        if (symbol != "")
            CleanupSymbol(symbol);
    }
    else
    {
        ArraySwap(g_heldReported, g_heldThisRound);
        ArraySwap(g_refusedReported, g_refusedThisRound);
        if (g_cleanupReportRound)
            PrintFormat("ticks: cursor round complete: %d charts listed", g_cleanupListed);
        g_cleanupReportRound = false;
        g_cleanupPhase = CLEANUP_CHARTS;
        g_cleanupStarted = false;
    }
}

// The template that attaches the EA in the role.
string TemplateOf(const ENUM_CHART_ROLE role)
{
    if (role == ROLE_ACCOUNT)
        return AccountTemplate;
    else if (role == ROLE_HISTORY)
        return HistoryTemplate;
    else if (role == ROLE_EXECUTION)
        return ExecutionTemplate;
    else
        return ChartTemplate;
}

bool ApplyChartTemplate(const long chart, const ENUM_CHART_ROLE role, const string symbol,
                        int &error)
{
    ResetLastError();
    const ulong templateAt = GetTickCount64();
    const bool applied = ChartApplyTemplate(chart, TemplateOf(role));
    error = GetLastError();
    ObserveStep(PASS_TEMPLATE_APPLY, templateAt);
    if (!applied)
    {
        ForgetOpened(chart);
        Push(g_templateFailedCharts, chart);
        Push(g_templateFailedSymbols, symbol);
        RememberKnownChart(chart, symbol);
        if (!KnownStray(chart))
            Push(g_strayCharts, chart);
        g_cleanupReportRound = true;
    }
    else
    {
        RememberOpened(chart, role, symbol, g_cleanupRound, GetTickCount64());
        for (int i = ArraySize(g_strayCharts) - 1; i >= 0; i--)
            if (g_strayCharts[i] == chart)
                ArrayRemove(g_strayCharts, i, 1);
    }
    return applied;
}

void CreateChart(const ENUM_CHART_ROLE role, const string symbol, const long unallocated,
                 ENUM_CHART_OPEN_CALL &failing, int &error)
{
    long chart = unallocated;
    if (chart < 0)
    {
        SendBusy(BUSY_TERMINAL_CALL_S);
        ResetLastError();
        const ulong openedAt = GetTickCount64();
        chart = ChartOpen(symbol, PERIOD_M1);
        error = GetLastError();
        ObserveStep(PASS_CHART_OPEN, openedAt);
    }
    if (chart == 0)
    {
        failing = OPEN_CALL_CHART_OPEN;
    }
    else
    {
        if (unallocated < 0)
            g_limitRefusedAt = 0;
        if (!ApplyChartTemplate(chart, role, symbol, error))
        {
            failing = OPEN_CALL_TEMPLATE;
        }
        else
        {
            if (unallocated >= 0)
                PrintFormat("ticks: adopted chart %I64d as the %s chart of '%s'", chart,
                            ChartRoleName(role), symbol);
            else
                PrintFormat("ticks: opened the %s chart of '%s'", ChartRoleName(role), symbol);
        }
    }
}

bool OpenChart(const ENUM_CHART_ROLE role, const string symbol, int &rounds)
{
    int opened = OpenedIndex(role, symbol);
    if (opened >= 0 && !Listed(g_openedCharts[opened]))
    {
        ForgetKnownChart(g_openedCharts[opened]);
        opened = -1;
    }
    const uint count = ChartCount();
    ENUM_CHART_OPEN_CALL failing = OPEN_CALL_NONE;
    int error = 0;
    long unallocated = -1;
    if (opened < 0)
        unallocated = UnallocatedChart(symbol);
    if (rounds > 0 && opened < 0 && unallocated < 0)
        return false;
    if (opened >= 0)
    {
        PrintFormat("ticks: the %s chart of '%s' is loading its EA", ChartRoleName(role), symbol);
    }
    else if (unallocated < 0 && count >= CHARTS_MAX)
    {
        failing = OPEN_CALL_LIMIT;
        error = ERR_CHART_CANNOT_OPEN;
    }
    else
    {
        bool custom = false;
        ResetLastError();
        if (!SymbolExist(symbol, custom))
        {
            failing = OPEN_CALL_SYMBOL_EXIST;
            error = ERR_MARKET_UNKNOWN_SYMBOL;
        }
        else
        {
            SendBusy(BUSY_TERMINAL_CALL_S);
            ResetLastError();
            const ulong selectedAt = GetTickCount64();
            const bool selected = SymbolSelect(symbol, true);
            error = GetLastError();
            ObserveStep(PASS_SYMBOL_SELECT, selectedAt);
            if (!selected)
            {
                failing = OPEN_CALL_SYMBOL_SELECT;
            }
            else
            {
                if (rounds == -1 && unallocated < 0)
                    PrintFormat("ticks: retrying the %s chart open of '%s' after a cursor round",
                                ChartRoleName(role), symbol);
                CreateChart(role, symbol, unallocated, failing, error);
                if (failing == OPEN_CALL_CHART_OPEN && error == ERR_CHART_CANNOT_OPEN)
                    g_limitRefusedAt = count;
            }
        }
    }
    if (failing == OPEN_CALL_NONE)
    {
        SendChartOpened(role, symbol);
    }
    else if (failing == OPEN_CALL_CHART_OPEN && error == ERR_CHART_NO_REPLY)
    {
        // A round already in progress cannot establish that this open made no chart.
        rounds = g_cleanupPhase == CLEANUP_CHARTS && g_cleanupStarted ? 2 : 1;
        PrintFormat("ticks: holding the %s chart open of '%s' after ChartOpen error %d",
                    ChartRoleName(role), symbol, error);
        SendChartStatus();
        return false;
    }
    else
    {
        if (failing == OPEN_CALL_LIMIT)
            PrintFormat("ticks: cannot open '%s': chart capacity is %u "
                        "(the terminal's chart limit is %d)", symbol, count, CHARTS_MAX);
        else if (failing == OPEN_CALL_CHART_OPEN)
            PrintFormat("ticks: cannot open '%s': ChartOpen failed: %d "
                        "(the terminal's chart limit is %d)", symbol, error, CHARTS_MAX);
        else
        {
            string callName = "";
            switch (failing)
            {
            case OPEN_CALL_SYMBOL_EXIST: callName = "SymbolExist"; break;
            case OPEN_CALL_SYMBOL_SELECT: callName = "SymbolSelect"; break;
            case OPEN_CALL_TEMPLATE: callName = "ChartApplyTemplate"; break;
            }
            PrintFormat("ticks: cannot open the %s chart of '%s': %s failed with error %d",
                        ChartRoleName(role), symbol, callName, error);
        }
        SendChartFailed(role, symbol, error);
    }
    SendChartStatus();
    return true;
}

// Close the chart of the role and symbol; while the account holds positions or pending orders on
// the symbol its publisher's chart stays, and the hub is told. A close the terminal refuses still
// releases the chart: the hub no longer wants it.
void CloseChart(const ENUM_CHART_ROLE role, const string symbol)
{
    g_chartCloseUsed = true;
    const int opened = OpenedIndex(role, symbol);
    for (int i = 0; opened < 0 && i < ArraySize(g_closingCharts); i++)
    {
        if (g_closingRoles[i] == role && g_closingSymbols[i] == symbol
            && Listed(g_closingCharts[i]))
        {
            PrintFormat("ticks: closing the %s chart of '%s' (chart %I64d) again, still listed "
                        "%I64u s after its close", ChartRoleName(role), symbol,
                        g_closingCharts[i], (GetTickCount64() - g_closingSince[i]) / 1000);
            SendBusy(BUSY_TERMINAL_CALL_S);
            if (!ChartClose(g_closingCharts[i]))
                PrintFormat("ticks: ChartClose of the %s chart of '%s' failed: %d",
                            ChartRoleName(role), symbol, GetLastError());
            return;
        }
    }
    int positions = 0;
    int orders = 0;
    CountHoldings(symbol, positions, orders);
    long chart = -1;
    if (opened >= 0)
        chart = g_openedCharts[opened];
    if (role == ROLE_PUBLISHER && (positions > 0 || orders > 0))
    {
        PrintFormat("ticks: kept the %s chart of '%s' (chart %I64d): %d positions, %d pending "
                    "orders", ChartRoleName(role), symbol, chart, positions, orders);
        SendChartKept(role, symbol, positions, orders);
    }
    else if (chart < 0)
    {
        PrintFormat("ticks: no %s chart of '%s' is open", ChartRoleName(role), symbol);
    }
    else
    {
        PrintFormat("ticks: closing the %s chart of '%s' (chart %I64d)", ChartRoleName(role),
                    symbol, chart);
        SendBusy(BUSY_TERMINAL_CALL_S);
        if (!ChartClose(chart))
        {
            PrintFormat("ticks: ChartClose of the %s chart of '%s' failed: %d", ChartRoleName(role),
                        symbol, GetLastError());
            ForgetOpened(chart);
        }
        else
        {
            ForgetOpened(chart);
            RememberClosing(chart, symbol, role);
            PrintFormat("ticks: closed the %s chart of '%s'", ChartRoleName(role), symbol);
        }
    }
}

// Close this EA's chart, which unloads the EA
void CloseOwnChart()
{
    PrintFormat("ticks: another EA serves the %s of '%s'; closing this chart", ChartRoleName(Role),
                _Symbol);
    SendBusy(BUSY_TERMINAL_CALL_S);
    if (ChartClose(0))
        g_closing = true;
    else
        PrintFormat("ticks: ChartClose failed: %d", GetLastError());
}

// The hub refused this EA's hello: another EA serves its role and symbol
void OnDuplicate()
{
    const ulong now = GetTickCount64();
    g_refused = true;
    if (Role != ROLE_SPAWNER)
    {
        CloseOwnChart();
    }
    else if (g_firstRefusal == 0)
    {
        // The spawner may be this terminal's own earlier connection, which the hub drops at most
        // HubPingTimeoutSec after its last pong while its writes to it drain; the reconnect then
        // says hello again.
        g_firstRefusal = now;
        PrintFormat("ticks: another EA serves the spawner; saying hello again every %d s for %d s",
                    ReconnectIntervalSec, HubPingTimeoutSec);
    }
    else if (now - g_firstRefusal >= (ulong)HubPingTimeoutSec * 1000)
    {
        CloseOwnChart();
    }
}

// Frames from the hub
void OnWanted(const uint count, BinaryReader &reader)
{
    const string symbol = reader.String();
    const uchar ticks = reader.U8();
    ENUM_TIMEFRAMES timeframes[];
    if (!reader.failed && count <= (uint)reader.Remaining() / 4)
    {
        ArrayResize(timeframes, (int)count);
        for (uint i = 0; i < count; i++)
            timeframes[i] = (ENUM_TIMEFRAMES)reader.I32();
    }
    if (!reader.Done() || ArraySize(timeframes) != (int)count || ticks > 1)
        Print("ticks: a wanted frame out of its layout");
    else if (Role != ROLE_PUBLISHER)
        Print("ticks: a wanted frame to an EA that publishes no stream");
    else if (symbol != _Symbol)
        PrintFormat("ticks: a wanted frame for '%s', not '%s'", symbol, _Symbol);
    else
        ApplyWanted(ticks == 1, timeframes);
}

// An open_chart or close_chart frame, which the hub sends the spawner, queued to be served.
void OnChartFrame(const ENUM_HUB_FRAME kind, BinaryReader &reader)
{
    const string roleName = reader.String();
    const string symbol = reader.String();
    ENUM_CHART_ROLE role = ROLE_PUBLISHER;
    if (!reader.Done() || !ChartRoleNamed(roleName, role) || symbol == "")
        Print("ticks: a chart frame out of its layout");
    else if (Role != ROLE_SPAWNER)
        Print("ticks: a chart frame to an EA that is not the spawner");
    else if (role == ROLE_SPAWNER)
        PrintFormat("ticks: a chart frame for the spawner's chart of '%s', which the startup "
                    "script alone opens", symbol);
    else
        QueueChartFrame(kind, role, symbol);
}

// One open is queued per role and symbol: a repeat joins it, keeping a held open's wait, and a
// close removes it.
void QueueChartFrame(const ENUM_HUB_FRAME kind, const ENUM_CHART_ROLE role, const string symbol)
{
    for (int i = ArraySize(g_chartFrameKinds) - 1; i >= 0; i--)
    {
        if (g_chartFrameKinds[i] == HUB_FRAME_OPEN_CHART && g_chartFrameRoles[i] == role
            && g_chartFrameSymbols[i] == symbol)
        {
            if (kind == HUB_FRAME_OPEN_CHART)
                return;
            else
                ForgetChartFrame(i);
        }
    }
    const int n = ArraySize(g_chartFrameKinds);
    ArrayResize(g_chartFrameKinds, n + 1);
    ArrayResize(g_chartFrameRoles, n + 1);
    ArrayResize(g_chartFrameSymbols, n + 1);
    ArrayResize(g_chartFrameRounds, n + 1);
    g_chartFrameKinds[n] = kind;
    g_chartFrameRoles[n] = role;
    g_chartFrameSymbols[n] = symbol;
    g_chartFrameRounds[n] = 0;
}

void ForgetChartFrame(const int i)
{
    ArrayRemove(g_chartFrameKinds, i, 1);
    ArrayRemove(g_chartFrameRoles, i, 1);
    ArrayRemove(g_chartFrameSymbols, i, 1);
    ArrayRemove(g_chartFrameRounds, i, 1);
}

// A fresh open waits only on its own symbol's teardown.
bool PrepareOpen(const int i)
{
    return !HasClosingChart(g_chartFrameSymbols[i])
           && (g_chartFrameRounds[i] <= 0
               || OpenedIndex(g_chartFrameRoles[i], g_chartFrameSymbols[i]) >= 0
               || UnallocatedChart(g_chartFrameSymbols[i]) >= 0);
}

void ServeChartFrame()
{
    if (Role != ROLE_SPAWNER || !wss.isConnected() || g_refused)
        return;
    g_chartCloseUsed = false;
    g_deselectUsed = false;
    ForgetGoneClosing();
    const ulong inspectedAt = GetTickCount64();
    const int retry = CursorTemplateRetry();
    ObserveStep(PASS_CURSOR, inspectedAt);
    const ulong openedAt = GetTickCount64();
    int nextOpen = -1;
    // Only a history open yields its place to the first eligible publisher open.
    for (int i = 0; i < ArraySize(g_chartFrameKinds); i++)
    {
        bool priorClose = false;
        for (int j = 0; j < i && !priorClose; j++)
            priorClose = g_chartFrameKinds[j] == HUB_FRAME_CLOSE_CHART
                         && g_chartFrameSymbols[j] == g_chartFrameSymbols[i];
        if (g_chartFrameKinds[i] == HUB_FRAME_OPEN_CHART && !priorClose
            && PrepareOpen(i))
        {
            if (nextOpen < 0)
                nextOpen = i;
            if (g_chartFrameRoles[nextOpen] != ROLE_HISTORY)
                break;
            if (g_chartFrameRoles[i] == ROLE_PUBLISHER)
            {
                nextOpen = i;
                break;
            }
        }
    }
    bool closingAtLimit = false;
    if (nextOpen >= 0 && ArraySize(g_closingCharts) > 0
        && OpenedIndex(g_chartFrameRoles[nextOpen], g_chartFrameSymbols[nextOpen]) < 0
        && UnallocatedChart(g_chartFrameSymbols[nextOpen]) < 0)
    {
        closingAtLimit = ChartCount() >= CHARTS_MAX;
    }
    ObserveStep(PASS_OPEN, openedAt);
    if (retry >= 0
        && (nextOpen < 0 || closingAtLimit || g_openedRoles[retry] != ROLE_HISTORY
            || g_chartFrameRoles[nextOpen] != ROLE_PUBLISHER))
    {
        const long chart = g_openedCharts[retry];
        const ENUM_CHART_ROLE role = g_openedRoles[retry];
        const string symbol = g_openedSymbols[retry];
        int error = 0;
        if (ApplyChartTemplate(chart, role, symbol, error))
        {
            PrintFormat("ticks: applied the %s template again to chart %I64d of '%s': "
                        "no EA loaded", ChartRoleName(role), chart, symbol);
            SendChartOpened(role, symbol);
        }
        else
        {
            PrintFormat("ticks: cannot open the %s chart of '%s': ChartApplyTemplate "
                        "failed with error %d", ChartRoleName(role), symbol, error);
            SendChartFailed(role, symbol, error);
        }
        SendChartStatus();
    }
    else if (nextOpen >= 0 && !closingAtLimit)
    {
        if (OpenChart(g_chartFrameRoles[nextOpen], g_chartFrameSymbols[nextOpen],
                      g_chartFrameRounds[nextOpen]))
            ForgetChartFrame(nextOpen);
    }
    const ulong closedAt = GetTickCount64();
    if (!g_chartCloseUsed)
    {
        for (int i = 0; i < ArraySize(g_chartFrameKinds); i++)
        {
            if (g_chartFrameKinds[i] == HUB_FRAME_CLOSE_CHART
                && !HasClosingChart(g_chartFrameSymbols[i]))
            {
                CloseChart(g_chartFrameRoles[i], g_chartFrameSymbols[i]);
                ForgetChartFrame(i);
                break;
            }
        }
        if (!g_chartCloseUsed && ArraySize(g_templateFailedCharts) > 0)
        {
            const long chart = g_templateFailedCharts[0];
            const string symbol = g_templateFailedSymbols[0];
            ArrayRemove(g_templateFailedCharts, 0, 1);
            ArrayRemove(g_templateFailedSymbols, 0, 1);
            if (Listed(chart) && !IsClosing(chart) && !Allocated(chart))
                CloseUnallocated(chart, symbol);
        }
    }
    ObserveStep(PASS_CLOSE, closedAt);
    const ulong cursorAt = GetTickCount64();
    Sweep();
    ObserveStep(PASS_CURSOR, cursorAt);
}

void OnDuplicateFrame(BinaryReader &reader)
{
    const string roleName = reader.String();
    const string symbol = reader.String();
    ENUM_CHART_ROLE role = ROLE_PUBLISHER;
    if (!reader.Done() || !ChartRoleNamed(roleName, role))
        Print("ticks: a duplicate frame out of its layout");
    else if (role != Role || symbol != _Symbol)
        PrintFormat("ticks: a duplicate frame for the %s of '%s'", roleName, symbol);
    else
        OnDuplicate();
}

void OnHubFrame(const uchar &data[])
{
    BinaryReader reader;
    reader.Load(data);
    HubHeader header;
    if (!reader.Header(header) || header.flags != 0)
    {
        PrintFormat("ticks: a hub frame out of the protocol, %d bytes", ArraySize(data));
    }
    else
    {
        switch (header.kind)
        {
        case HUB_FRAME_REQUEST:
            OnRequest(header.correlation, header.count, reader);
            break;
        case HUB_FRAME_RECEIPT:
            OnReceipt(header.correlation, reader);
            break;
        case HUB_FRAME_CANCEL:
            OnCancel(header.correlation, reader);
            break;
        case HUB_FRAME_WANTED:
            OnWanted(header.count, reader);
            break;
        case HUB_FRAME_OPEN_CHART:
        case HUB_FRAME_CLOSE_CHART:
            OnChartFrame((ENUM_HUB_FRAME)header.kind, reader);
            break;
        case HUB_FRAME_DUPLICATE:
            OnDuplicateFrame(reader);
            break;
        case HUB_FRAME_ERROR:
            PrintFormat("ticks: the hub refused a frame: %s", reader.String());
            break;
        default:
            PrintFormat("ticks: a hub frame of kind %d, which no EA reads", header.kind);
            break;
        }
    }
}

// Read what the hub sent
void ReadHub()
{
    ulong started = 0;
    if (TimeOrders)
    {
        g_pass++;
        started = GetMicrosecondCount();
    }
    // The library answers a ping and acknowledges a close only while it reads, and it reads nothing
    // while a message it holds is unread.
    IWebSocketMessage *msg = wss.readMessage(false);
    while (msg != NULL)
    {
        if (TimeOrders)
            g_readAt = GetMicrosecondCount();
        uchar data[];
        msg.getData(data);
        delete msg;
        OnHubFrame(data);
        msg = wss.readMessage(false);
    }
    if (TimeOrders)
        PrintOrderTimings(started);
}

// Publish the symbol's ticks since its cursor, a batch per frame
void PublishCursorTicks()
{
    // The read starts at the cursor's millisecond, so it takes the ticks of it already consumed on
    // top of a batch of new ones.
    MqlTick ticks[];
    SendBusy(BUSY_COPY_TICKS_S);
    const int copied = CopyTicks(_Symbol, ticks, COPY_TICKS_INFO, (ulong)g_tickCursorMsc,
                                 (uint)(g_tickCursorCount + TICK_BATCH));
    if (copied < 0)
        PrintFormat("ticks: CopyTicks '%s' failed: %d", _Symbol, GetLastError());
    BinaryWriter frame;
    frame.Begin(HUB_FRAME_TICK, 0, 0);
    frame.String(_Symbol);
    uint published = 0;
    int atCursor = 0;
    for (int i = 0; i < copied; i++)
    {
        if (ticks[i].time_msc != g_tickCursorMsc)
        {
            frame.Tick(ticks[i]);
            published++;
            g_tickCursorMsc = ticks[i].time_msc;
            g_tickCursorCount = 1;
            atCursor = 1;
        }
        else
        {
            atCursor++;
            if (atCursor > g_tickCursorCount)
            {
                frame.Tick(ticks[i]);
                published++;
                g_tickCursorCount = atCursor;
            }
        }
    }
    if (published > 0)
    {
        frame.Seal(published);
        Send(frame);
    }
}

// Publish the symbol's ticks since its cursor while they are wanted, once the cursor's count is
// complete
void PublishTicks()
{
    if (g_wantTicks && g_tickCursorState == CURSOR_COUNT_PENDING)
    {
        g_tickCursorState = CountCursor(g_tickCursorMsc, g_tickCursorCount);
        if (g_tickCursorState == CURSOR_READY)
            PrintFormat("ticks: '%s' count complete at %I64d; publication enabled", _Symbol,
                        g_tickCursorMsc);
    }
    if (g_wantTicks && g_tickCursorState == CURSOR_READY)
        PublishCursorTicks();
}

// Publish the bar that closed for every wanted timeframe whose forming bar moved on
void PublishBars()
{
    for (int b = 0; b < ArraySize(g_barTimeframes); b++)
    {
        SendBusy(BUSY_COPY_RATES_S);
        const datetime open = iTime(_Symbol, g_barTimeframes[b], 0);
        if (open != 0 && open != g_barOpens[b])
        {
            if (g_barOpens[b] == 0)
            {
                g_barOpens[b] = open;
            }
            else
            {
                MqlRates rates[];
                SendBusy(BUSY_COPY_RATES_S);
                if (CopyRates(_Symbol, g_barTimeframes[b], 1, 1, rates) == 1)
                {
                    SendBar(g_barTimeframes[b], rates[0]);
                    g_barOpens[b] = open;
                }
                else
                {
                    PrintFormat("ticks: CopyRates '%s' %s failed: %d", _Symbol,
                                EnumToString(g_barTimeframes[b]), GetLastError());
                }
            }
        }
    }
}

// Connect to the hub again; it tells a reconnected publisher what it wants, so nothing missed while
// away is published
void Reconnect()
{
    g_lastReconnect = TimeLocal();
    // A connection that said hello and ended unrefused was taken: the spawner's next refusal is a
    // first one.
    if (g_helloSent && !g_refused)
        g_firstRefusal = 0;
    g_helloSent = false;
    g_refused = false;
    ClearWanted();
    Print("Reconnecting");
    if (!wss.open())
        Print("Failed to reconnect to server");
    else
        SendHello();
}

// Whether MqlTick and MqlRates pack to the sizes the protocol carries them at.
bool PodsPackToTheProtocol()
{
    MqlTick tick;
    MqlRates rates;
    ZeroMemory(tick);
    ZeroMemory(rates);
    uchar tickBytes[];
    uchar ratesBytes[];
    StructToCharArray(tick, tickBytes);
    StructToCharArray(rates, ratesBytes);
    const bool packed = ArraySize(tickBytes) == HUB_TICK_SIZE
                        && ArraySize(ratesBytes) == HUB_RATES_SIZE;
    if (!packed)
        PrintFormat("ticks: MqlTick packs to %d bytes and MqlRates to %d, not %d and %d",
                    ArraySize(tickBytes), ArraySize(ratesBytes), HUB_TICK_SIZE, HUB_RATES_SIZE);
    return packed;
}

int OnInit()
{
    PrintFormat("trading allowed: terminal=%s, expert=%s",
                TerminalInfoInteger(TERMINAL_TRADE_ALLOWED) ? "true" : "false",
                MQLInfoInteger(MQL_TRADE_ALLOWED) ? "true" : "false");
    PrintFormat("ticks EA initializing as the %s of '%s'", ChartRoleName(Role), _Symbol);
    if (RelaySeconds < 1)
    {
        Print("RelaySeconds ", RelaySeconds, " is not positive");
        return INIT_PARAMETERS_INCORRECT;
    }
    if (PollMilliseconds < 1)
    {
        Print("PollMilliseconds ", PollMilliseconds, " is not positive");
        return INIT_PARAMETERS_INCORRECT;
    }
    if (HubPingTimeoutSec < 1)
    {
        Print("HubPingTimeoutSec ", HubPingTimeoutSec, " is not positive");
        return INIT_PARAMETERS_INCORRECT;
    }
    if (!PodsPackToTheProtocol())
        return INIT_FAILED;
    g_chartMarker = "mt5c|" + (string)ChartID() + "|" + _Symbol;
    if (StringLen(g_chartMarker) > 63)
    {
        PrintFormat("ticks: terminal-global chart marker exceeds 63 characters: %d",
                    StringLen(g_chartMarker));
        return INIT_FAILED;
    }
    ResetLastError();
    if (!GlobalVariableTemp(g_chartMarker) || GlobalVariableSet(g_chartMarker, (double)Role) == 0)
    {
        PrintFormat("ticks: terminal-global chart marker is not set: %d", GetLastError());
        return INIT_FAILED;
    }
    if (!ChartSetString(0, CHART_COMMENT, Marker(Role)))
        PrintFormat("ticks: the chart's role marker is not set: %d", GetLastError());
    if (Role == ROLE_SPAWNER)
        RememberKnownChart(ChartID(), _Symbol);
    // The timer fires whether or not the market ticks, so the EA reconnects, reads the hub and
    // relays while the market is closed too.
    if (!EventSetMillisecondTimer(PollMilliseconds))
    {
        Print("EventSetMillisecondTimer failed: ", GetLastError());
        return INIT_FAILED;
    }

    wss = new WebSocketClient<Hybi>(Server);
    wss.setTimeOut(10000);
    if (wss.open())
    {
        SendHello();
        Print("ticks EA initialization successful");
    }
    else
    {
        Print("Failed to connect to server");
    }
    return INIT_SUCCEEDED;
}

void OnDeinit(const int reason)
{
    if (g_chartMarker != "")
        GlobalVariableDel(g_chartMarker);
    EventKillTimer();
    DropAllHistory();
    DropAllQueued();
    DropAllOutcomes();
    if (wss != NULL)
    {
        wss.close();
        delete wss;
        wss = NULL;
        Print("WebSocket client closed");
    }
    Print("Deinitialization");
}

void OnTimer()
{
    if (g_closing)
        return;
    const ulong started = GetTickCount64();
    g_longestStepMs = 0;
    ReadHub();
    ObserveStep(PASS_DRAIN, started);
    if (!g_closing)
        ServeChartFrame();
    // TimeLocal, not TimeCurrent: the time of the last quote stands still while the market is
    // closed.
    if (!g_closing && !wss.isConnected() && TimeLocal() - g_lastReconnect >= ReconnectIntervalSec)
    {
        const ulong reconnectAt = GetTickCount64();
        Reconnect();
        ObserveStep(PASS_RECONNECT, reconnectAt);
    }
    if (!g_closing && wss.isConnected())
    {
        // The terminal queues no tick event while one is queued or handled, so a tick that arrives
        // then is read from the cursor here, at the latest one poll interval on.
        if (Role == ROLE_PUBLISHER)
        {
            const ulong ticksAt = GetTickCount64();
            PublishTicks();
            ObserveStep(PASS_TICKS, ticksAt);
            const ulong barsAt = GetTickCount64();
            PublishBars();
            ObserveStep(PASS_BARS, barsAt);
        }
        // Every role queues the parts of an answer past its first.
        const ulong queueAt = GetTickCount64();
        ServeQueue();
        ObserveStep(PASS_QUEUE, queueAt);
        if (Role == ROLE_HISTORY)
        {
            const ulong historyAt = GetTickCount64();
            ServeHistory();
            ObserveStep(PASS_HISTORY, historyAt);
        }
        if (GetTickCount64() - g_lastRelay >= (ulong)RelaySeconds * 1000)
        {
            const ulong relayAt = GetTickCount64();
            Relay();
            ObserveStep(PASS_RELAY, relayAt);
        }
    }
    FinishPass(started);
}

void OnTick()
{
    if (g_closing)
        return;
    const ulong started = GetTickCount64();
    g_longestStepMs = 0;
    ReadHub();
    ObserveStep(PASS_DRAIN, started);
    if (!g_closing && wss.isConnected() && Role == ROLE_PUBLISHER)
    {
        const ulong ticksAt = GetTickCount64();
        PublishTicks();
        ObserveStep(PASS_TICKS, ticksAt);
        const ulong barsAt = GetTickCount64();
        PublishBars();
        ObserveStep(PASS_BARS, barsAt);
    }
    FinishPass(started);
}

// The execution EA's: every trade transaction of the account, as it arrives, a REQUEST transaction
// also into its symbol's outcome ring. Every EA receives the account's whole stream; it alone
// publishes it, so each transaction is published once.
void OnTradeTransaction(const MqlTradeTransaction &trans,
                        const MqlTradeRequest &request,
                        const MqlTradeResult &result)
{
    if (!g_closing && Role == ROLE_EXECUTION)
    {
        BinaryWriter frame;
        frame.Begin(HUB_FRAME_TRADE_TRANSACTION, 0, 0);
        WriteTradeTransaction(frame, trans);
        WriteTradeRequest(frame, request);
        WriteTradeResult(frame, result);
        frame.Seal(0);
        // MQL5 fills only a request transaction's type; its request names the symbol.
        if (trans.type == TRADE_TRANSACTION_REQUEST)
            RecordOutcome(request.symbol, result.request_id, frame);
        Send(frame);
    }
}
