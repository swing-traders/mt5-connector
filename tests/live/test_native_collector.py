"""Execute native collector startup before the terminal has received its first quote."""

import subprocess
from pathlib import Path

import pytest

pytestmark = pytest.mark.unit


@pytest.fixture(scope="module")
def startup(tmp_path_factory):
    directory = tmp_path_factory.mktemp("native-collector-startup")
    source = Path(__file__).with_name("tickgen_raw.mq5").read_text()
    body = source[source.index("void OnStart()") :]
    for kind, name in (
        ("string", "labels"),
        ("long", "froms"),
        ("long", "tos"),
        ("string", "fields"),
    ):
        body = body.replace(f"{kind} {name}[];", f"std::vector<{kind}> {name};")
    body = body.replace("MqlTick ticks[];", "std::vector<MqlTick> ticks;")
    body = body.replace("MqlRates bars[];", "std::vector<MqlRates> bars;")
    harness = directory / "startup.cpp"
    harness.write_text(
        r"""
#include <iostream>
#include <sstream>
#include <string>
#include <vector>
using string = std::string;
using ulong = unsigned long;
struct MqlTick { long time = 0; };
struct MqlRates {};
constexpr int INVALID_HANDLE = -1, FILE_READ = 1, FILE_TXT = 2, FILE_ANSI = 4;
constexpr int FILE_WRITE = 8, PERIOD_M1 = 1, SERIES_FIRSTDATE = 1;
constexpr int TERMINAL_BUILD = 1, TERMINAL_MAXBARS = 2;
#define PARAMETERS "parameters"
const string OUTPUT = "output/";
#define READ_BOUND_S 1800
std::vector<string> parameters;
int cursor = 0, quotes = 0;
string outcome;
bool Connected() { return true; }
bool IsStopped() { return false; }
ulong GetTickCount64() { return 0; }
void Sleep(int) {}
bool SymbolSelect(string, bool) { return true; }
bool SeriesInfoInteger(string, int, int, long& first) { first = 60; return true; }
bool SymbolInfoTick(string, MqlTick&) { quotes++; return false; }
long TerminalInfoInteger(int) { return 6316; }
int GetLastError() { return 4304; }
int FileOpen(string, int) { return 1; }
void FolderCreate(string) {}
void FileClose(int) {}
bool FileIsEnding(int) { return cursor == int(parameters.size()); }
string FileReadString(int) { return parameters.at(cursor++); }
void FileWriteString(int, string text) { outcome = text; }
void Log(string) {}
template <typename... T> string StringFormat(string format, T...) { return format; }
template <typename T> int ArraySize(const std::vector<T>& values) { return values.size(); }
template <typename T> void ArrayResize(std::vector<T>& values, int count) { values.resize(count); }
int StringSplit(string text, char delimiter, std::vector<string>& fields) {
    std::stringstream input(text);
    string part;
    while (std::getline(input, part, delimiter)) fields.push_back(part);
    return fields.size();
}
long StringToInteger(string text) { return std::stol(text); }
bool NativeWindow(string, string, long, long&, long&, string&) { return true; }
bool ReadTicks(string, long, long, std::vector<MqlTick>&) { return true; }
bool ReadBars(string, long, long, std::vector<MqlRates>&) { return true; }
bool WriteTicks(string, const std::vector<MqlTick>&) { return true; }
bool WriteBars(string, const std::vector<MqlRates>&) { return true; }
"""
        + body
        + r"""
int main(int argc, char** argv) {
    parameters.push_back("fixture");
    if (argc > 1) parameters.push_back(argv[1]);
    OnStart();
    std::cout << quotes << '\n' << outcome;
}
"""
    )
    executable = directory / "startup"
    subprocess.run(
        ["g++", "-std=c++17", "-Wall", "-Werror", str(harness), "-o", str(executable)],
        capture_output=True,
        text=True,
        check=True,
        timeout=60,
    )
    return executable


@pytest.mark.parametrize("window", [None, "fixed 60 119"])
def test_native_floor_and_fixed_windows_succeed_before_the_first_quote(startup, window):
    result = subprocess.run(
        [str(startup), *([] if window is None else [window])],
        capture_output=True,
        text=True,
        check=True,
        timeout=10,
    )
    quotes, outcome = result.stdout.split("\n", 1)
    assert outcome.startswith("done\n")
    assert quotes == "0"


def test_an_automatic_window_still_requires_its_latest_native_tick(startup):
    result = subprocess.run(
        [str(startup), "five-days 0 0"],
        capture_output=True,
        text=True,
        check=True,
        timeout=10,
    )
    assert result.stdout == "1\nfailed: the latest native tick is not known"
