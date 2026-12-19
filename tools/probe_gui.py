import csv
import ctypes as c
import pathlib
import sys
import time
from ctypes import wintypes as w

sys.path.insert(0, r"Z:\opt\mt5")
import terminal_gui

terminal_gui.dismiss_dialogs("")
script = sys.argv[1]
common = pathlib.Path(r"C:\users\mt5\AppData\Roaming\MetaQuotes\Terminal\Common\Files")
u = c.WinDLL("user32", use_last_error=True)
k = c.WinDLL("kernel32", use_last_error=True)
u.SendMessageW.argtypes = [w.HWND, w.UINT, c.c_size_t, c.c_ssize_t]
u.SendMessageW.restype = c.c_ssize_t
u.PostMessageW.argtypes = [w.HWND, w.UINT, c.c_size_t, c.c_ssize_t]
u.GetWindowTextW.argtypes = [w.HWND, w.LPWSTR, c.c_int]
u.GetClassNameW.argtypes = [w.HWND, w.LPWSTR, c.c_int]
u.GetWindowThreadProcessId.argtypes = [w.HWND, c.POINTER(w.DWORD)]
u.GetParent.argtypes = [w.HWND]
u.GetParent.restype = w.HWND
k.OpenProcess.argtypes = [w.DWORD, w.BOOL, w.DWORD]
k.OpenProcess.restype = w.HANDLE
k.VirtualAllocEx.argtypes = [w.HANDLE, c.c_void_p, c.c_size_t, w.DWORD, w.DWORD]
k.VirtualAllocEx.restype = c.c_void_p
k.WriteProcessMemory.argtypes = [w.HANDLE, c.c_void_p, c.c_void_p, c.c_size_t, c.c_void_p]
k.ReadProcessMemory.argtypes = [w.HANDLE, c.c_void_p, c.c_void_p, c.c_size_t, c.c_void_p]
k.VirtualFreeEx.argtypes = [w.HANDLE, c.c_void_p, c.c_size_t, w.DWORD]
k.CloseHandle.argtypes = [w.HANDLE]
callback = c.WINFUNCTYPE(w.BOOL, w.HWND, w.LPARAM)


def text(hwnd, cls=False):
    buffer = c.create_unicode_buffer(512)
    (u.GetClassNameW if cls else u.GetWindowTextW)(hwnd, buffer, 512)
    return buffer.value


def windows(parent=None):
    result = []
    collect = callback(lambda hwnd, ignored: result.append(hwnd) or True)
    if parent is None:
        u.EnumWindows(collect, 0)
    else:
        u.EnumChildWindows(parent, collect, 0)
    return result


class TVITEM(c.Structure):
    _fields_ = [
        ("mask", w.UINT),
        ("hItem", c.c_void_p),
        ("state", w.UINT),
        ("stateMask", w.UINT),
        ("pszText", c.c_void_p),
        ("cchTextMax", c.c_int),
        ("iImage", c.c_int),
        ("iSelectedImage", c.c_int),
        ("cChildren", c.c_int),
        ("lParam", c.c_ssize_t),
    ]


main = next(hwnd for hwnd in windows() if text(hwnd, True) == "MetaQuotes::MetaTrader::5.00")
mdi = next(hwnd for hwnd in windows(main) if text(hwnd, True) == "MDIClient")
if script == "chart_probe":
    with (common / "certification-chart-map.tsv").open(encoding="utf-8-sig") as file:
        roles = list(csv.DictReader(file, delimiter="\t"))
    spawners = [row for row in roles if row["role"].endswith(" spawner")]
    assert len(spawners) == 1, "the terminal map must identify one spawner"
    chart_window = int(spawners[0]["window"])
    assert u.IsWindow(chart_window), "the mapped spawner window no longer exists"
    # The map holds the chart's view; the MDI client activates only the frame that contains it.
    while chart_window and u.GetParent(chart_window) != mdi:
        chart_window = u.GetParent(chart_window)
    assert chart_window, "the mapped spawner window is not a chart in the terminal"
    print("PROBE_TARGET", spawners[0], flush=True)
    output = common / "connector-chart-probe.tsv"
else:
    charts = [hwnd for hwnd in windows(mdi) if u.GetParent(hwnd) == mdi and "," in text(hwnd)]
    assert charts, "the terminal has no chart on which to run its read-only map"
    chart_window = charts[-1]
    output = common / "certification-chart-map.tsv"
u.SendMessageW(mdi, 0x222, chart_window, 0)
trees = [hwnd for hwnd in windows(main) if text(hwnd, True) == "SysTreeView32"]
assert trees, "Navigator is not present"
found = None
for tree in trees:
    pid = w.DWORD()
    u.GetWindowThreadProcessId(tree, c.byref(pid))
    process = k.OpenProcess(0x438, False, pid.value)
    assert process
    memory = k.VirtualAllocEx(process, None, 4096, 0x3000, 4)
    assert memory
    try:

        def visit(item, *, tree=tree, process=process, memory=memory):
            global found
            while item:
                request = TVITEM(mask=1, hItem=item, pszText=memory + 512, cchTextMax=512)
                assert k.WriteProcessMemory(
                    process, memory, c.byref(request), c.sizeof(request), None
                )
                assert u.SendMessageW(tree, 0x113E, 0, memory)
                value = c.create_unicode_buffer(512)
                assert k.ReadProcessMemory(process, memory + 512, value, c.sizeof(value), None)
                if value.value == "Scripts":
                    u.SendMessageW(tree, 0x1102, 2, item)
                if value.value == script:
                    found = (tree, item)
                child = u.SendMessageW(tree, 0x110A, 4, item)
                if child:
                    visit(child)
                item = u.SendMessageW(tree, 0x110A, 1, item)

        visit(u.SendMessageW(tree, 0x110A, 0, 0))
    finally:
        k.VirtualFreeEx(process, memory, 0, 0x8000)
        k.CloseHandle(process)
assert found is not None, f"Navigator does not list {script}"
tree, item = found
u.SendMessageW(tree, 0x110B, 9, item)
u.SendMessageW(tree, 0x1114, 0, item)
u.SetForegroundWindow(main)
command = terminal_gui.command_id(terminal_gui._menus(), ("Navigator: programs", "Attach to Chart"))
u.PostMessageW(u.GetParent(tree), 0x111, command, 0)
deadline = time.monotonic() + 20
while time.monotonic() < deadline:
    if output.exists() and output.stat().st_size:
        print("SCRIPT_STARTED", script, flush=True)
        break
    for dialog in windows():
        if text(dialog, True) == "#32770" and script in text(dialog):
            for control in windows(dialog):
                if text(control, True) == "Button" and text(control).replace("&", "") == "OK":
                    u.SendMessageW(control, 0xF5, 0, 0)
    time.sleep(0.1)
else:
    raise TimeoutError(f"{script} did not write its evidence file within 20 s")
