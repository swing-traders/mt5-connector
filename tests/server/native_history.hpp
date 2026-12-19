// Deterministic terminal doubles for executing the EA's history functions on the host.
#include <algorithm>
#include <cmath>
#include <ctime>
#include <iostream>
#include <string>
#include <vector>

static_assert(sizeof(long) == 8 && sizeof(unsigned long) == 8);
static_assert(sizeof(double) == 8 && sizeof(unsigned int) == 4);

using string = std::string;
using datetime = long;
using ENUM_TIMEFRAMES = int;
using ENUM_HUB_CALL = int;
template <typename T> using Array = std::vector<T>;
template <typename T> int ArraySize(const Array<T>& a) { return int(a.size()); }
template <typename T> void ArrayResize(Array<T>& a, int n, int = 0) { a.resize(n); }
template <typename T> void ArrayFree(Array<T>& a) { a.clear(); }
template <typename T> void ArraySwap(Array<T>& a, Array<T>& b) { a.swap(b); }
template <typename T>
void ArrayCopy(Array<T>& to, const Array<T>& from, int at, int start, int count) {
    std::copy_n(from.begin() + start, count, to.begin() + at);
}
template <typename T> void ZeroMemory(T& value) { value = {}; }
template <typename... Args> string StringFormat(string format, Args...) { return format; }
template <typename... Args> void PrintFormat(string, Args...) {}
string EnumToString(int value) { return std::to_string(value); }
double MathRound(double value) { return std::round(value); }
double MathPow(double a, double b) { return std::pow(a, b); }
double MathFloor(double value) { return std::floor(value); }
double MathAbs(double value) { return std::abs(value); }
double NormalizeDouble(double value, int digits) {
    const double scale = std::pow(10.0, digits);
    return std::round(value * scale) / scale;
}

constexpr long DAY_SECONDS = 86400;
constexpr int PERIOD_M1 = 1;
constexpr int PERIOD_W1 = 32769;
constexpr int HUB_SPAN_MARGIN = 11;
constexpr int HUB_HISTORY_DEADLINE_S = 1;
constexpr int HISTORY_CALL_SPACING_MS = 100;
constexpr int BUSY_COPY_RATES_S = 180, BUSY_COPY_TICKS_S = 180, BUSY_PAUSE_S = 16;
constexpr int BUSY_TERMINAL_CALL_S = 30;
constexpr int ERR_HISTORY_NOT_FOUND = 4401, ERR_HISTORY_TIMEOUT = 4403;
constexpr int TERMINAL_MAXBARS = 1, SERIES_SERVER_FIRSTDATE = 2, SYMBOL_DIGITS = 3;
constexpr int SERIES_FIRSTDATE = 4;
constexpr int HUB_CALL_COPY_RATES_RANGE = 13, HUB_CALL_COPY_TICKS_RANGE = 15, HUB_CALL_RANGES = 17;
constexpr int COPY_TICKS_ALL = 3, COPY_TICKS_INFO = 1, COPY_TICKS_TRADE = 2;
constexpr unsigned TICK_FLAG_BID = 2, TICK_FLAG_ASK = 4, TICK_FLAG_LAST = 8, TICK_FLAG_VOLUME = 16;
constexpr int HUB_TICK_TIMEFRAME = 0;
Array<int> HUB_SERIES = {1};

struct MqlRates {
    datetime time = 0;
    double open = 0, high = 0, low = 0, close = 0;
    long tick_volume = 0;
    int spread = 0;
    long real_volume = 0;
};
struct MqlTick {
    datetime time = 0;
    double bid = 0, ask = 0, last = 0;
    unsigned long volume = 0;
    long time_msc = 0;
    unsigned flags = 0;
    double volume_real = 0;
};
struct MqlDateTime { int year, mon, day, hour, min, sec; };
bool TimeToStruct(datetime value, MqlDateTime& out) {
    const auto date = *std::gmtime(&value);
    out = {date.tm_year + 1900, date.tm_mon + 1, date.tm_mday,
           date.tm_hour, date.tm_min, date.tm_sec};
    return true;
}
long StructToTime(const MqlDateTime& value) {
    std::tm date{};
    date.tm_year = value.year - 1900; date.tm_mon = value.mon - 1;
    date.tm_mday = value.day; date.tm_hour = value.hour; date.tm_min = value.min;
    date.tm_sec = value.sec;
    return timegm(&date);
}

Array<MqlRates> native_bars;
Array<MqlTick> native_ticks;
Array<std::pair<long, long>> range_reads;
Array<std::pair<int, int>> position_reads;
Array<int> position_busies;
long maxbars = 100000, history_start = 60, error_through = 0;
long local_first = 0, capacity_first = 0;
int rates_error = 0, ticks_error = 0, last_error = 0, digits = 2;
int position_error = 0, rates_failures = 0, last_busy = 0;
bool position_empty_success = false;
bool rates_empty_success = false, first_date_available = true;
unsigned long clock_ms = 1;
unsigned long g_buildBusyAt = 0;
bool g_closing = false;
bool frame_built = false;
long g_firstTick = 0;
struct Socket { bool isConnected() { return true; } } wss;
void ResetLastError() { last_error = 0; }
int GetLastError() { return last_error; }
unsigned long GetTickCount64() { return clock_ms++; }
unsigned long GetMicrosecondCount() { return clock_ms * 1000; }
void Sleep(int ms) { clock_ms += ms; }
void SendBusy(int bound) { last_busy = bound; }
void RenewEveryBusy(unsigned long) {}
void ReadHub() {}
bool IsStopped() { return false; }
bool SymbolSelect(string, bool) { return true; }
long TerminalInfoInteger(int) { return maxbars; }
int Bars(string, int) {
    if (!frame_built) return 0;
    return std::count_if(native_bars.begin(), native_bars.end(),
                         [](const MqlRates& row) { return row.time >= local_first; });
}
bool SeriesInfoInteger(string, int, int property, long& first) {
    first = history_start;
    if (property == SERIES_FIRSTDATE) {
        first = 0;
        if (frame_built)
            for (const auto& row : native_bars)
                if (row.time >= local_first) { first = row.time; break; }
        return first_date_available;
    }
    return true;
}
bool SymbolInfoInteger(string, int, long& value) { value = digits; return true; }
void HubSeries(int timeframe, string& name, int& period) {
    name = timeframe == PERIOD_W1 ? "W1" : "M1";
    period = timeframe == PERIOD_W1 ? 7 * DAY_SECONDS : 60;
}
template <typename R> string SeriesName(const R*) { return "fixture"; }

int CopyRates(string, int, datetime from, datetime through, Array<MqlRates>& out) {
    range_reads.emplace_back(from, through);
    out.clear();
    const bool capped = capacity_first > 0;
    if ((capped && through < capacity_first) || rates_failures-- > 0) {
        last_error = ERR_HISTORY_NOT_FOUND;
        return -1;
    }
    if (rates_empty_success) { last_error = 0; return 0; }
    for (const auto& row : native_bars)
        if (from <= row.time && row.time <= through && (!capped || row.time >= capacity_first))
            out.push_back(row);
    if (rates_error == -1) { last_error = 0; return -1; }
    last_error = error_through == 0 || from <= error_through ? rates_error : 0;
    if (!out.empty() && last_error == 0) {
        frame_built = true;
        if (!capped && from < local_first) local_first = out.front().time;
    }
    return int(out.size());
}
int CopyRates(string, int, int position, int count, Array<MqlRates>& out) {
    position_reads.emplace_back(position, count);
    position_busies.push_back(last_busy);
    const int end = std::max(0, int(native_bars.size()) - position);
    const int start = std::max(0, end - count);
    if (start == end) {
        out.clear();
        if (position_empty_success) {
            last_error = 0;
            return 0;
        }
        last_error = ERR_HISTORY_NOT_FOUND;
        return -1;
    }
    out.assign(native_bars.begin() + start, native_bars.begin() + end);
    if (position_error == -1) { last_error = 0; return -1; }
    last_error = position_error;
    if (last_error == 0) frame_built = true;
    return int(out.size());
}
int CopyTicksRange(string, Array<MqlTick>& out, unsigned, unsigned long from,
                   unsigned long through) {
    out.clear();
    for (const auto& row : native_ticks)
        if (long(from) <= row.time_msc && row.time_msc <= long(through)) out.push_back(row);
    last_error = ticks_error;
    return int(out.size());
}
