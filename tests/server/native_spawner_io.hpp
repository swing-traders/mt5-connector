#pragma once
#include <algorithm>
#include <cstdlib>
#include <deque>
#include <iostream>
#include <sstream>
#include <string>
#include <vector>

using string = std::string;
using uchar = unsigned char;
template<class T> using Array = std::vector<T>;
template<class T> int ArraySize(const Array<T>& a) { return a.size(); }
template<class T> void ArrayResize(Array<T>& a, int n) { a.resize(n); }
template<class T> void ArrayRemove(Array<T>& a, int i, int n) {
    a.erase(a.begin() + i, a.begin() + i + n);
}
template<class T> void Push(Array<T>& a, T value) { a.push_back(value); }

std::deque<string> incoming;
string unresolved;
void Configure(const string& line) { unresolved = line.substr(11); }
void Deliver(const string& line) { incoming.push_back(line.substr(8)); }
void Gate(const string& name, const string& symbol = "-") {
    std::cout << "gate " << name << ' ' << symbol << std::endl;
    string line;
    while (std::getline(std::cin, line)) {
        if (line == "continue") return;
        if (line.rfind("deliver ", 0) == 0) Deliver(line);
        else if (line.rfind("unresolved ", 0) == 0) Configure(line);
        else std::exit(3);
    }
    std::exit(4);
}

enum ENUM_CHART_ROLE {
    ROLE_PUBLISHER, ROLE_HISTORY, ROLE_ACCOUNT, ROLE_EXECUTION, ROLE_SPAWNER
};
enum ENUM_HUB_FRAME { HUB_FRAME_OPEN_CHART, HUB_FRAME_CLOSE_CHART };
enum ENUM_CHART_OPEN_CALL {
    OPEN_CALL_NONE, OPEN_CALL_LIMIT, OPEN_CALL_SYMBOL_EXIST, OPEN_CALL_SYMBOL_SELECT,
    OPEN_CALL_CHART_OPEN, OPEN_CALL_TEMPLATE
};
enum { CLEANUP_CHARTS, CLEANUP_SYMBOLS };
enum { PASS_CURSOR, PASS_OPEN, PASS_CLOSE, PASS_SYMBOL_SELECT, PASS_CHART_OPEN };
enum { BUSY_TERMINAL_CALL_S = 30, PERIOD_M1 = 1, CHARTS_MAX = 100 };
enum { ERR_CHART_NO_REPLY = 4102, ERR_CHART_CANNOT_OPEN = 4105,
       ERR_MARKET_UNKNOWN_SYMBOL = 4301 };

bool ChartRoleNamed(const string& name, ENUM_CHART_ROLE& role) {
    const string names[] = {"publisher", "history", "account", "execution", "spawner"};
    for (int i = 0; i < 5; ++i)
        if (names[i] == name) { role = ENUM_CHART_ROLE(i); return true; }
    return false;
}
string ChartRoleName(ENUM_CHART_ROLE role) {
    const string names[] = {"publisher", "history", "account", "execution", "spawner"};
    return names[role];
}
class BinaryReader {
    std::istringstream stream;
public:
    explicit BinaryReader(const string& text): stream(text) {}
    string String() { string word; stream >> word; return word; }
    bool Done() { return !stream.fail() && stream.peek() == EOF; }
};
class IWebSocketMessage {
    string text;
public:
    explicit IWebSocketMessage(string value): text(value) {}
    void getData(Array<uchar>& data) { data.assign(text.begin(), text.end()); }
};
struct Socket {
    bool isConnected() { return true; }
    IWebSocketMessage* readMessage(bool) {
        if (incoming.empty()) { Gate("drained"); return nullptr; }
        auto* message = new IWebSocketMessage(incoming.front());
        incoming.pop_front();
        return message;
    }
} wss;

void OnChartFrame(ENUM_HUB_FRAME kind, BinaryReader& reader);
void OnHubFrame(const Array<uchar>& data) {
    string text(data.begin(), data.end());
    const auto space = text.find(' ');
    BinaryReader reader(text.substr(space + 1));
    OnChartFrame(text.substr(0, space) == "open" ? HUB_FRAME_OPEN_CHART
                                              : HUB_FRAME_CLOSE_CHART, reader);
}
template<class... T> void PrintFormat(const char*, T...) {}
void Print(const char*) {}
