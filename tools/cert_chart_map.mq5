#property strict

#include <hub_wire.mqh>

void OnStart()
{
    const int file = FileOpen("certification-chart-map.tsv",
                             FILE_COMMON | FILE_WRITE | FILE_CSV | FILE_ANSI,
                             '\t', CP_UTF8);
    if (file == INVALID_HANDLE)
    {
        PrintFormat("certification chart map: FileOpen failed: %d", GetLastError());
        return;
    }
    FileWrite(file, "chart", "symbol", "role", "window");
    for (long chart = ChartFirst(); chart != -1; chart = ChartNext(chart))
    {
        const string prefix = "mt5c|" + (string)chart + "|";
        const int total = GlobalVariablesTotal();
        for (int i = 0; i < total; i++)
        {
            const string name = GlobalVariableName(i);
            double role;
            if (StringFind(name, prefix) == 0 && GlobalVariableGet(name, role))
            {
                FileWrite(file, chart, StringSubstr(name, StringLen(prefix)),
                          "ticks " + ChartRoleName((ENUM_CHART_ROLE)(int)role),
                          ChartGetInteger(chart, CHART_WINDOW_HANDLE));
            }
        }
    }
    FileFlush(file);
    FileClose(file);
}
