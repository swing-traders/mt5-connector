#pragma once
#include "native_spawner_io.hpp"

ENUM_CHART_ROLE Role = ROLE_SPAWNER;
bool g_refused = false, g_chartCloseUsed = false, g_deselectUsed = false;
bool g_cleanupStarted = false;
int g_cleanupPhase = CLEANUP_CHARTS, g_limitRefusedAt = 0;
Array<ENUM_HUB_FRAME> g_chartFrameKinds;
Array<ENUM_CHART_ROLE> g_chartFrameRoles, g_openedRoles;
Array<string> g_chartFrameSymbols, g_openedSymbols, g_templateFailedSymbols;
Array<int> g_chartFrameRounds;
Array<long> g_openedCharts, g_closingCharts, g_templateFailedCharts;
long next_chart = 1;
int last_error = 0;

void ResetLastError() { last_error = 0; }
int GetLastError() { return last_error; }
unsigned long GetTickCount64() { return 1; }
void SendBusy(int seconds) { std::cout << "busy " << seconds << std::endl; }
void ObserveStep(int step, unsigned long) {
    if (step == PASS_OPEN) Gate("selection");
}
bool Listed(long chart) {
    return std::find(g_openedCharts.begin(), g_openedCharts.end(), chart)
        != g_openedCharts.end();
}
int OpenedIndex(ENUM_CHART_ROLE role, const string& symbol) {
    for (int i = 0; i < ArraySize(g_openedCharts); ++i)
        if (g_openedRoles[i] == role && g_openedSymbols[i] == symbol) return i;
    return -1;
}
void ForgetKnownChart(long chart) {
    for (int i = 0; i < ArraySize(g_openedCharts); ++i) {
        if (g_openedCharts[i] == chart) {
            ArrayRemove(g_openedCharts, i, 1);
            ArrayRemove(g_openedRoles, i, 1);
            ArrayRemove(g_openedSymbols, i, 1);
            return;
        }
    }
}
unsigned ChartCount() { return g_openedCharts.size(); }
long UnallocatedChart(const string&) { return -1; }
bool HasClosingChart(const string&) { return false; }
void ForgetGoneClosing() {}
int CursorTemplateRetry() { return -1; }
void Sweep() {}
bool IsClosing(long) { return false; }
bool Allocated(long chart) { return Listed(chart); }
void CloseUnallocated(long, const string&) {}
bool SymbolExist(const string&, bool&) { return true; }
bool SymbolSelect(const string& symbol, bool) {
    Gate("symbol_select", symbol);
    Gate("symbol_selected", symbol);
    return true;
}
long ChartOpen(const string& symbol, int) {
    Gate("chart_open", symbol);
    Gate("chart_opened", symbol);
    if (symbol == unresolved) {
        last_error = ERR_CHART_NO_REPLY;
        return 0;
    }
    std::cout << "opened " << symbol << std::endl;
    return next_chart++;
}
bool ApplyChartTemplate(long chart, ENUM_CHART_ROLE role, const string& symbol, int&) {
    if (!Listed(chart)) {
        Push(g_openedCharts, chart);
        Push(g_openedRoles, role);
        Push(g_openedSymbols, symbol);
    }
    return true;
}
void SendChartOpened(ENUM_CHART_ROLE role, const string& symbol) {
    std::cout << "ack " << ChartRoleName(role) << ' ' << symbol << std::endl;
}
void SendChartFailed(ENUM_CHART_ROLE, const string&, int) {}
void SendChartStatus() {}
void CloseChart(ENUM_CHART_ROLE role, const string& symbol) {
    g_chartCloseUsed = true;
    const int i = OpenedIndex(role, symbol);
    if (i >= 0) ForgetKnownChart(g_openedCharts[i]);
    std::cout << "closed " << symbol << std::endl;
}
