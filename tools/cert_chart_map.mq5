#property strict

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
        FileWrite(file, chart, ChartSymbol(chart), ChartGetString(chart, CHART_COMMENT),
                  ChartGetInteger(chart, CHART_WINDOW_HANDLE));
    FileFlush(file);
    FileClose(file);
}
