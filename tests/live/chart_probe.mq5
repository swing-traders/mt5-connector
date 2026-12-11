#property script_show_inputs
#property strict

#include <hub_wire.mqh>

input string OutputFile = "connector-chart-probe.tsv";
input string CommandsFile = "connector-chart-probe.commands.tsv";
input uint SampleMilliseconds = 10;

enum ProbeEvent
{
    START, CHART_ADDED, CHART_GONE, WATCH_SELECTED, WATCH_GONE, WATCH_HELD,
    CONNECTED, DISCONNECTED, ACK, FAILED, TRADE_OPEN, TRADE_CLOSED, FIRST_TICK, STORE_FIRST,
    FRAME_FIRST, CHART_SAMPLE, STORE_SETTLED, TICK_WINDOW, TICK_WINDOWS_DONE, STOPPED, SERVER_FIRST
};
enum ProbeCommand
{
    OPEN_STRAY = 1, CLOSE_SYMBOL = 2, SELECT_SYMBOL = 3, FIND_PUBLISHER = 4,
    CREATE_TICKS = 5, BURST_TICKS = 6, TRADE_SESSION = 7, LOG_BOUNDARY = 8, FIRST_TICK_READ = 9,
    SETTLE_STORE = 10, FIRST_TICK_WINDOWS = 11, RELOAD_SPAWNER = 12, APPLY_PUBLISHER = 13,
    OPEN_PUBLISHER = 14, CREATE_EMPTY_HISTORY = 15, SEED_TICK = 16
};
struct ChartState { long id; string symbol; };
struct WatchState { string symbol; bool visible; int positions; int orders; };

int output = INVALID_HANDLE;
bool failed = false;
ChartState previousCharts[];
WatchState previousWatch[];

void Record(const ProbeEvent event, const string symbol = "", const long chart = 0,
            const bool selected = false, const bool visible = false,
            const int positions = 0, const int orders = 0, const string token = "",
            const long value = 0, const int lastError = 0, const int chartCount = 0,
            const ulong walkUs = 0, const ulong symbolUs = 0, const int copied = 0,
            const long fromMsc = 0, const long toMsc = 0, const ulong elapsedUs = 0)
{
    if (FileWrite(output, GetMicrosecondCount(), EnumToString(event), symbol, chart,
                  (int)selected, (int)visible, positions, orders, token, value, lastError,
                  chartCount, walkUs, symbolUs, copied, fromMsc, toMsc, elapsedUs) == 0)
    {
        PrintFormat("chart probe: FileWrite failed: %d", GetLastError());
        failed = true;
    }
}

int ChartAt(const ChartState &rows[], const long id)
{
    for (int i = 0; i < ArraySize(rows); i++)
        if (rows[i].id == id) return i;
    return -1;
}

long NewChartOf(const string symbol, const ChartState &before[])
{
    for (long chart = ChartFirst(); chart != -1; chart = ChartNext(chart))
        if (ChartAt(before, chart) == -1 && ChartSymbol(chart) == symbol) return chart;
    return 0;
}

int WatchAt(const WatchState &rows[], const string symbol)
{
    for (int i = 0; i < ArraySize(rows); i++)
        if (rows[i].symbol == symbol) return i;
    return -1;
}

void Charts()
{
    ChartState current[];
    const ulong started = GetMicrosecondCount();
    for (long chart = ChartFirst(); chart != -1; chart = ChartNext(chart))
    {
        const int index = ArraySize(current);
        ArrayResize(current, index + 1);
        current[index].id = chart;
    }
    const ulong walkUs = GetMicrosecondCount() - started;
    ulong symbolUs = 0;
    for (int index = 0; index < ArraySize(current); index++)
    {
        const long chart = current[index].id;
        const int prior = ChartAt(previousCharts, chart);
        const ulong reading = GetMicrosecondCount();
        current[index].symbol = ChartSymbol(chart);
        const ulong elapsed = GetMicrosecondCount() - reading;
        if (elapsed > symbolUs) symbolUs = elapsed;
        // A closing chart's empty property read must not erase its observed identity.
        if (current[index].symbol == "" && prior != -1)
            current[index].symbol = previousCharts[prior].symbol;
        if (current[index].symbol != "" && (prior == -1 || previousCharts[prior].symbol == ""))
            Record(CHART_ADDED, current[index].symbol, chart);
    }
    Record(CHART_SAMPLE, "", 0, false, false, 0, 0, "", 0, 0, ArraySize(current),
           walkUs, symbolUs);
    for (int i = 0; i < ArraySize(previousCharts); i++)
        if (ChartAt(current, previousCharts[i].id) == -1)
            Record(CHART_GONE, previousCharts[i].symbol, previousCharts[i].id);
    ArraySwap(current, previousCharts);
}

void ChartDisappearances()
{
    ChartState listed[];
    for (long chart = ChartFirst(); chart != -1; chart = ChartNext(chart))
    {
        const int index = ArraySize(listed);
        ArrayResize(listed, index + 1);
        listed[index].id = chart;
    }
    ChartState remaining[];
    for (int i = 0; i < ArraySize(previousCharts); i++)
    {
        if (ChartAt(listed, previousCharts[i].id) == -1)
            Record(CHART_GONE, previousCharts[i].symbol, previousCharts[i].id);
        else
        {
            const int index = ArraySize(remaining);
            ArrayResize(remaining, index + 1);
            remaining[index] = previousCharts[i];
        }
    }
    ArraySwap(remaining, previousCharts);
}

bool StoreDates(const string symbol, long &server, long &terminal)
{
    const bool a = SeriesInfoInteger(symbol, PERIOD_M1, SERIES_SERVER_FIRSTDATE, server);
    const bool b = SeriesInfoInteger(symbol, PERIOD_M1, SERIES_TERMINAL_FIRSTDATE, terminal);
    return a && b && server > 0 && terminal > 0;
}

void ReadDeep(const string symbol)
{
    MqlRates rows[];
    CopyRates(symbol, PERIOD_M1, (datetime)86400, (datetime)86460, rows);
}

bool SettleStore(const string symbol, const string token)
{
    const ulong started = GetMicrosecondCount();
    if (!SymbolSelect(symbol, true)) return false;
    long server = 0;
    long terminal = 0;
    bool known = StoreDates(symbol, server, terminal);
    bool settled = known && terminal <= server;
    if (!settled) ReadDeep(symbol);
    bool watching = known;
    long watched = terminal;
    int still = 0;
    int reads = 1;
    while (!settled && !IsStopped() && GetMicrosecondCount() - started < 900000000)
    {
        known = StoreDates(symbol, server, terminal);
        if (known && terminal <= server)
            settled = true;
        else
        {
            if (known && watching && terminal != watched)
            {
                still = 0;
                reads = 0;
            }
            else if (known && watching)
                still++;
            if (known)
            {
                watching = true;
                watched = terminal;
            }
            if (still == 30 && reads == 3)
                settled = true;
            else if (still == 30)
            {
                ReadDeep(symbol);
                reads++;
                still = 0;
            }
            if (!settled) Sleep(1000);
        }
    }
    Record(STORE_SETTLED, symbol, 0, settled, false, 0, 0, token, server,
           GetLastError(), 0, 0, 0, 0, terminal, 0, GetMicrosecondCount() - started);
    FileFlush(output);
    return settled;
}

bool FirstTickWindows(const string symbol, const string token)
{
    long server = 0;
    long terminal = 0;
    if (!StoreDates(symbol, server, terminal)) return false;
    MqlDateTime month;
    if (!TimeToStruct((datetime)server, month)) return false;
    month.day = 1;
    month.hour = 0;
    month.min = 0;
    month.sec = 0;
    const ulong started = GetMicrosecondCount();
    long first = 0;
    bool finished = false;
    while (!finished && !IsStopped())
    {
        const long from = (long)StructToTime(month) * 1000;
        month.mon++;
        if (month.mon == 13)
        {
            month.mon = 1;
            month.year++;
        }
        const long to = (long)StructToTime(month) * 1000 - 1;
        bool empty = false;
        bool missing = false;
        while (!empty && !finished && !IsStopped())
        {
            MqlTick rows[];
            ResetLastError();
            const ulong reading = GetMicrosecondCount();
            const int copied = CopyTicksRange(symbol, rows, (uint)COPY_TICKS_ALL,
                                             (ulong)from, (ulong)to);
            const int error = GetLastError();
            const ulong elapsed = GetMicrosecondCount() - reading;
            Record(TICK_WINDOW, symbol, 0, false, false, 0, 0, token,
                   copied > 0 ? rows[0].time_msc : 0, error, 0, 0, 0, copied,
                   from, to, elapsed);
            FileFlush(output);
            if (elapsed > 10000000 || GetMicrosecondCount() - started > 60000000)
                finished = true;
            else if (error == ERR_HISTORY_TIMEOUT)
                missing = false;
            else if (error == ERR_HISTORY_NOT_FOUND)
            {
                empty = missing;
                missing = true;
            }
            else if (error == 0 && copied > 0)
            {
                first = rows[0].time_msc;
                finished = true;
            }
            else if (error == 0 && copied == 0)
                empty = true;
            else
                return false;
            if (!finished && !empty && elapsed < 1000000)
                Sleep((int)((1000000 - elapsed) / 1000));
        }
        if (to >= (long)TimeTradeServer() * 1000) finished = true;
    }
    Record(TICK_WINDOWS_DONE, symbol, 0, false, false, 0, 0, token, first,
           0, 0, 0, 0, 0, 0, 0, GetMicrosecondCount() - started);
    FileFlush(output);
    return !IsStopped();
}

void MarketWatch()
{
    WatchState current[];
    for (int i = 0; i < SymbolsTotal(true); i++)
    {
        const string symbol = SymbolName(i, true);
        const int index = ArraySize(current);
        ArrayResize(current, index + 1);
        current[index].symbol = symbol;
        current[index].visible = (bool)SymbolInfoInteger(symbol, SYMBOL_VISIBLE);
        current[index].positions = 0;
        current[index].orders = 0;
        for (int p = 0; p < PositionsTotal(); p++)
            if (PositionGetSymbol(p) == symbol) current[index].positions++;
        for (int o = 0; o < OrdersTotal(); o++)
        {
            const ulong ticket = OrderGetTicket(o);
            if (ticket != 0 && OrderGetString(ORDER_SYMBOL) == symbol) current[index].orders++;
        }
        const int prior = WatchAt(previousWatch, symbol);
        if (prior == -1 || previousWatch[prior].visible != current[index].visible)
            Record(WATCH_SELECTED, symbol, 0, true, current[index].visible,
                   current[index].positions, current[index].orders);
        else if (previousWatch[prior].positions != current[index].positions
                 || previousWatch[prior].orders != current[index].orders)
            Record(WATCH_HELD, symbol, 0, true, current[index].visible,
                   current[index].positions, current[index].orders);
    }
    // Symbol reads can outlive a chart: refresh presence before publishing watch removals.
    ChartDisappearances();
    for (int i = 0; i < ArraySize(previousWatch); i++)
        if (WatchAt(current, previousWatch[i].symbol) == -1)
            Record(WATCH_GONE, previousWatch[i].symbol, 0, false, previousWatch[i].visible,
                   previousWatch[i].positions, previousWatch[i].orders);
    ArraySwap(current, previousWatch);
}

bool ReadTradeSession(const string symbol, bool &open)
{
    open = false;
    MqlDateTime clock;
    if (!TimeToStruct(TimeTradeServer(), clock))
        return false;
    const long seconds = clock.hour * 3600 + clock.min * 60 + clock.sec;
    for (int previous = 0; previous <= 1; previous++)
    {
        const ENUM_DAY_OF_WEEK day = (ENUM_DAY_OF_WEEK)((clock.day_of_week + 7 - previous) % 7);
        datetime from, to;
        for (uint index = 0; SymbolInfoSessionTrade(symbol, day, index, from, to); index++)
        {
            const long start = (long)from % 86400;
            const long end = (long)to % 86400;
            if (previous == 0
                && ((start == end) || (start < end && seconds >= start && seconds < end)
                    || (start > end && seconds >= start)))
            {
                open = true;
                return true;
            }
            if (previous == 1 && start > end && seconds < end)
            {
                open = true;
                return true;
            }
        }
    }
    return true;
}

void Commands()
{
    if (!FileIsExist(CommandsFile, FILE_COMMON)) return;
    const int handle = FileOpen(CommandsFile, FILE_COMMON | FILE_READ | FILE_CSV | FILE_ANSI,
                               '\t', CP_UTF8);
    if (handle == INVALID_HANDLE)
    {
        Record(FAILED);
        failed = true;
        return;
    }
    const string token = FileReadString(handle);
    const int operation = (int)StringToInteger(FileReadString(handle));
    const string symbol = FileReadString(handle);
    const ulong argument = (ulong)StringToInteger(FileReadString(handle));
    FileClose(handle);
    if (!FileDelete(CommandsFile, FILE_COMMON))
    {
        Record(FAILED, symbol, 0, false, false, 0, 0, token);
        failed = true;
        return;
    }
    bool ok = true;
    long opened = 0;
    int commandError = 0;
    int commandChartCount = 0;
    if (operation == OPEN_STRAY || operation == OPEN_PUBLISHER)
    {
        ChartState before[];
        for (long chart = ChartFirst(); chart != -1; chart = ChartNext(chart))
        {
            const int index = ArraySize(before);
            ArrayResize(before, index + 1);
            before[index].id = chart;
        }
        ResetLastError();
        if (SymbolSelect(symbol, true))
            opened = ChartOpen(symbol, PERIOD_M2);
        commandError = GetLastError();
        for (long chart = ChartFirst(); chart != -1; chart = ChartNext(chart))
            commandChartCount++;
        // A 4102 is an open still in progress: the stray exists once MT5 lists it.
        if (operation == OPEN_STRAY && opened == 0 && commandError == ERR_CHART_NO_REPLY)
        {
            const ulong started = GetMicrosecondCount();
            while (opened == 0 && !IsStopped()
                   && GetMicrosecondCount() - started < argument * 1000000)
            {
                opened = NewChartOf(symbol, before);
                if (opened == 0) Sleep(SampleMilliseconds);
            }
        }
        ok = opened != 0;
        if (ok && operation == OPEN_PUBLISHER)
        {
            ResetLastError();
            ok = ChartApplyTemplate(opened, "ticks.tpl");
            commandError = GetLastError();
        }
    }
    else if (operation == CLOSE_SYMBOL)
    {
        for (long chart = ChartFirst(); chart != -1;)
        {
            const long next = ChartNext(chart);
            if (chart != ChartID() && ChartSymbol(chart) == symbol)
                ok = ChartClose(chart) && ok;
            chart = next;
        }
    }
    else if (operation == SELECT_SYMBOL)
        ok = SymbolSelect(symbol, true);
    else if (operation == FIND_PUBLISHER)
    {
        int count = 0;
        for (long chart = ChartFirst(); chart != -1; chart = ChartNext(chart))
        {
            double role;
            const string marker = "mt5c|" + (string)chart + "|" + symbol;
            if (GlobalVariableGet(marker, role) && role == ROLE_PUBLISHER)
            {
                opened = chart;
                count++;
            }
        }
        ok = count <= 1;
    }
    else if (operation == CREATE_TICKS || operation == CREATE_EMPTY_HISTORY
             || operation == SEED_TICK)
    {
        if (operation == SEED_TICK)
            ok = (bool)SymbolInfoInteger(symbol, SYMBOL_CUSTOM)
                 && (bool)SymbolInfoInteger(symbol, SYMBOL_SELECT);
        else
            ok = CustomSymbolCreate(symbol, "ConnectorProbe", _Symbol)
                 && CustomSymbolSetInteger(symbol, SYMBOL_TRADE_MODE, SYMBOL_TRADE_MODE_DISABLED)
                 && SymbolSelect(symbol, true);
        if (ok && operation != CREATE_EMPTY_HISTORY)
        {
            MqlTick seed[];
            ArrayResize(seed, 1);
            ZeroMemory(seed[0]);
            seed[0].time = TimeTradeServer() - 10;
            seed[0].time_msc = (long)seed[0].time * 1000;
            seed[0].bid = 1;
            seed[0].ask = 1.0001;
            seed[0].flags = TICK_FLAG_BID | TICK_FLAG_ASK;
            ok = CustomTicksAdd(symbol, seed) == 1;
            if (ok && operation == SEED_TICK)
            {
                MqlTick quote;
                while (!IsStopped()
                       && (!SymbolInfoTick(symbol, quote) || quote.time_msc != seed[0].time_msc))
                    Sleep(1);
                ok = !IsStopped();
            }
        }
        else if (ok)
        {
            long serverFirst = 0;
            long terminalFirst = 0;
            SeriesInfoInteger(symbol, PERIOD_M1, SERIES_SERVER_FIRSTDATE, serverFirst);
            SeriesInfoInteger(symbol, PERIOD_M1, SERIES_TERMINAL_FIRSTDATE, terminalFirst);
            Record(SERVER_FIRST, symbol, 0, false, false, 0, 0, token, serverFirst);
            Record(STORE_FIRST, symbol, 0, false, false, 0, 0, token, terminalFirst);
        }
    }
    else if (operation == BURST_TICKS)
    {
        ok = (bool)SymbolInfoInteger(symbol, SYMBOL_CUSTOM);
        if (ok)
        {
            MqlTick ticks[];
            ArrayResize(ticks, 5000);
            const long first = (long)TimeTradeServer() * 1000 - 5000;
            for (int i = 0; i < ArraySize(ticks); i++)
            {
                ZeroMemory(ticks[i]);
                ticks[i].time_msc = first + i;
                ticks[i].time = (datetime)(ticks[i].time_msc / 1000);
                ticks[i].bid = 1 + i * 0.00001;
                ticks[i].ask = ticks[i].bid + 0.0001;
                ticks[i].flags = TICK_FLAG_BID | TICK_FLAG_ASK;
            }
            ok = CustomTicksAdd(symbol, ticks) == ArraySize(ticks);
        }
    }
    else if (operation == TRADE_SESSION)
    {
        bool custom = false;
        ok = SymbolExist(symbol, custom) && (bool)TerminalInfoInteger(TERMINAL_CONNECTED);
        bool open = false;
        if (ok)
            ok = ReadTradeSession(symbol, open);
        if (ok)
            Record(open ? TRADE_OPEN : TRADE_CLOSED,
                   symbol, 0, false, false, 0, 0, token);
    }
    else if (operation == FIRST_TICK_READ)
    {
        MqlTick ticks[];
        ResetLastError();
        const int copied = CopyTicks(symbol, ticks, (uint)COPY_TICKS_ALL, argument, 1);
        const int error = GetLastError();
        Record(FIRST_TICK, symbol, 0, false, false, 0, 0, token,
               copied > 0 ? ticks[0].time_msc : 0, error);
        long store = 0;
        long frame = 0;
        SeriesInfoInteger(symbol, PERIOD_M1, SERIES_TERMINAL_FIRSTDATE, store);
        SeriesInfoInteger(symbol, PERIOD_M1, SERIES_FIRSTDATE, frame);
        Record(STORE_FIRST, symbol, 0, false, false, 0, 0, token, store);
        Record(FRAME_FIRST, symbol, 0, false, false, 0, 0, token, frame);
    }
    else if (operation == SETTLE_STORE)
        ok = SettleStore(symbol, token);
    else if (operation == FIRST_TICK_WINDOWS)
        ok = FirstTickWindows(symbol, token);
    else if (operation == RELOAD_SPAWNER)
    {
        opened = ChartID();
        ResetLastError();
        ok = ChartApplyTemplate(opened, "ticks_spawner.tpl");
        commandError = GetLastError();
    }
    else if (operation == APPLY_PUBLISHER)
    {
        opened = (long)argument;
        ResetLastError();
        ok = ChartApplyTemplate(opened, "ticks.tpl");
        commandError = GetLastError();
    }
    else if (operation == LOG_BOUNDARY)
        PrintFormat("chart probe: log boundary %s", token);
    else
        ok = false;
    // A refused command fails the case that sent it; the probe keeps sampling for the next case.
    if (ok) Record(ACK, symbol, opened, false, false, 0, 0, token,
                   0, commandError, commandChartCount);
    else Record(FAILED, symbol, 0, false, false, 0, 0, token,
                0, commandError, commandChartCount);
    if (operation == RELOAD_SPAWNER) FileFlush(output);
}

void OnStart()
{
    if (SampleMilliseconds == 0)
    {
        Print("chart probe: SampleMilliseconds must be positive");
        return;
    }
    output = FileOpen(OutputFile, FILE_COMMON | FILE_WRITE | FILE_CSV | FILE_SHARE_READ
                      | FILE_ANSI, '\t', CP_UTF8);
    if (output == INVALID_HANDLE)
    {
        PrintFormat("chart probe: FileOpen failed: %d", GetLastError());
        return;
    }
    FileWrite(output, "microseconds", "event", "symbol", "chart", "selected", "visible",
              "positions", "orders", "token", "value", "last_error", "chart_count",
              "walk_us", "symbol_us", "copied", "from_msc", "to_msc", "elapsed_us");
    Record(START, _Symbol, ChartID());
    bool connected = (bool)TerminalInfoInteger(TERMINAL_CONNECTED);
    Record(connected ? CONNECTED : DISCONNECTED);
    while (!IsStopped() && !failed)
    {
        Commands();
        Charts();
        MarketWatch();
        const bool nowConnected = (bool)TerminalInfoInteger(TERMINAL_CONNECTED);
        if (nowConnected != connected)
        {
            connected = nowConnected;
            Record(connected ? CONNECTED : DISCONNECTED);
        }
        FileFlush(output);
        Sleep(SampleMilliseconds);
    }
    Record(STOPPED);
    FileFlush(output);
    FileClose(output);
}
