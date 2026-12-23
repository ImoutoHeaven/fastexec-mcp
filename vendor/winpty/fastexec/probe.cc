// Standalone Win7 contract check. No dependency on Rust, Git Bash or a DLL.
#include <winpty.h>
#include "../src/shared/DebugClient.h"
#include "../src/libwinpty/WinptyInternal.h"
#include "../src/shared/Buffer.h"
#include "../src/shared/AgentMsg.h"
#include <cstdio>
#include <string>

static winpty_error_ptr_t error;
static void check(bool ok, int line) {
    if (!ok) {
        fwprintf(stderr, L"FAIL line %d (Win32 %lu) %ls\n", line, GetLastError(),
                 error ? winpty_error_msg(error) : L"");
        ExitProcess(1);
    }
}
#define CHECK(expr) check(!!(expr), __LINE__)

static int child() {
    HANDLE input = GetStdHandle(STD_INPUT_HANDLE);
    HANDLE output = GetStdHandle(STD_OUTPUT_HANDLE);
    DWORD n;
    if (IsWindowVisible(GetConsoleWindow())) return 10;
    if (!SetConsoleMode(input, ENABLE_LINE_INPUT | ENABLE_PROCESSED_INPUT)) return 11;
    if (!WriteConsoleA(output, "WP_READY", 8, &n, nullptr)) return 12;
    wchar_t line[2048] = {};
    if (!ReadConsoleW(input, line, 2047, &n, nullptr) ||
        std::wstring(line, n) != std::wstring(1400, L'x') + L"hidden-check\r\n") return 13;
    CONSOLE_SCREEN_BUFFER_INFO info;
    if (!GetConsoleScreenBufferInfo(output, &info)) return 14;
    SMALL_RECT r = info.srWindow;
    if (r.Right - r.Left != 89 || r.Bottom - r.Top != 24) return 15;
    if (!WriteConsoleA(output, "\r\nWP_FINAL", 10, &n, nullptr)) return 16;
    return 37;
}

static HANDLE connectPipe(LPCWSTR name, DWORD access, DWORD pid) {
    HANDLE h = CreateFileW(name, access, 0, nullptr, OPEN_EXISTING,
                           SECURITY_SQOS_PRESENT | SECURITY_IDENTIFICATION, nullptr);
    CHECK(h != INVALID_HANDLE_VALUE);
    ULONG server;
    CHECK(GetNamedPipeServerProcessId(h, &server) && pid == server);
    return h;
}

// The child writes only two short markers, well within the pipe buffer.
static void readUntil(HANDLE output, std::string &text, const char *marker) {
    ULONGLONG start = GetTickCount64();
    while (!marker || text.find(marker) == std::string::npos) {
        CHECK(GetTickCount64() - start < 5000);
        DWORD n;
        if (!PeekNamedPipe(output, nullptr, 0, nullptr, &n, nullptr)) {
            CHECK(!marker && GetLastError() == ERROR_BROKEN_PIPE);
            return;
        }
        if (!n) {
            Sleep(10);
            continue;
        }
        char buf[1024];
        CHECK(ReadFile(output, buf, sizeof(buf), &n, nullptr) && n);
        text.append(buf, n);
        CHECK(text.size() < 65536);
    }
}

// Observe the suspended root without claiming the handles or acknowledging
// the reply. Dropping the client here exercises the handoff gap.
static HANDLE interruptTransfer(winpty_t *wp, LPCWSTR exe, const std::wstring &cmd) {
    WriteBuffer packet;
    packet.putRawValue<uint64_t>(0);
    packet.putInt32(AgentMsg::StartProcess);
    packet.putInt64(WINPTY_SPAWN_FLAG_SUSPENDED);
    packet.putInt32(1);
    packet.putInt32(1);
    packet.putWString(exe);
    packet.putWString(cmd);
    for (int i = 0; i < 3; ++i) packet.putWString(L"");
    auto &b = packet.buf();
    packet.replaceRawValue<uint64_t>(0, b.size());
    OVERLAPPED ov = {};
    ov.hEvent = wp->ioEvent.get();
    HANDLE pipe = wp->controlPipe.get();
    DWORD n;
    if (!WriteFile(pipe, b.data(), DWORD(b.size()), &n, &ov)) {
        CHECK(GetLastError() == ERROR_IO_PENDING);
        CHECK(WaitForSingleObject(ov.hEvent, 5000) == WAIT_OBJECT_0);
        CHECK(GetOverlappedResult(pipe, &ov, &n, FALSE));
    }
    CHECK(n == b.size());
    std::vector<char> bytes(128);
    ULONGLONG start = GetTickCount64();
    uint64_t size = 0;
    do {
        CHECK(GetTickCount64() - start < 5000);
        Sleep(10);
        CHECK(PeekNamedPipe(pipe, bytes.data(), DWORD(bytes.size()), &n, nullptr, nullptr));
        if (n >= sizeof(size)) memcpy(&size, bytes.data(), sizeof(size));
    } while (!size || n < size);
    ReadBuffer reply(std::move(bytes));
    reply.getRawValue<uint64_t>();
    CHECK(reply.getInt32() == int(StartProcessResult::ProcessCreated));
    HANDLE root;
    CHECK(DuplicateHandle(wp->agentProcess.get(), HANDLE(reply.getInt64()),
                          GetCurrentProcess(), &root, SYNCHRONIZE, FALSE, 0));
    return root;
}

enum Mode { Interrupt, Disconnect, Interactive };
static void run(LPCWSTR agent, LPCWSTR exe, Mode mode) {
    winpty_t *wp = winpty_open_at(agent, 80, 24, &error);
    CHECK(wp);
    HANDLE server;
    HANDLE self = GetCurrentProcess();
    CHECK(DuplicateHandle(self, winpty_agent_process(wp), self, &server,
                          0, FALSE, DUPLICATE_SAME_ACCESS));
    DWORD pid = GetProcessId(server);
    HANDLE input = connectPipe(winpty_conin_name(wp), GENERIC_WRITE, pid);
    HANDLE output = connectPipe(winpty_conout_name(wp), GENERIC_READ, pid);
    HANDLE process = nullptr, thread = nullptr;
    DWORD code;
    if (mode == Disconnect) {
        auto bad = winpty_spawn_config_new(WINPTY_SPAWN_FLAG_SUSPENDED,
                    L"Z:\\missing\\bad.exe", L"bad", nullptr, nullptr, &error);
        CHECK(bad);
        CHECK(!winpty_spawn(wp, bad, &process, &thread, &code, &error) && code);
        winpty_spawn_config_free(bad);
        winpty_error_free(error);
        error = nullptr;
    }
    std::wstring cmd = std::wstring(L"\"") + exe + L"\" child";
    if (mode == Interrupt) {
        process = interruptTransfer(wp, exe, cmd);
    } else {
        auto cfg = winpty_spawn_config_new(WINPTY_SPAWN_FLAG_SUSPENDED, exe,
                                             cmd.c_str(), nullptr, nullptr, &error);
        CHECK(cfg);
        CHECK(winpty_spawn(wp, cfg, &process, &thread, &code, &error));
        winpty_spawn_config_free(cfg);
    }
    CHECK(WaitForSingleObject(process, 30) == WAIT_TIMEOUT);
    if (mode == Interactive) {
        CHECK(ResumeThread(thread) == 1);
        std::string text;
        readUntil(output, text, "WP_READY");
        CHECK(winpty_set_size(wp, 90, 25, &error));
        const auto key = std::string(1400, 'x') + "hidden-check\r";
        DWORD n;
        CHECK(WriteFile(input, key.data(), DWORD(key.size()), &n, nullptr) && n == key.size());
        CHECK(WaitForSingleObject(process, 5000) == WAIT_OBJECT_0);
        CHECK(GetExitCodeProcess(process, &code));
        printf("child exit %lu\n", code);
        CHECK(code == 37);
        CHECK(winpty_finish(wp, &error));
        readUntil(output, text, nullptr);
        CHECK(text.find("WP_FINAL") != std::string::npos);
        CHECK(text.find("xxxx") == std::string::npos);
        CHECK(text.find("hidden-check") == std::string::npos);
    }
    ULONGLONG start = GetTickCount64();
    winpty_free(wp);
    CHECK(WaitForSingleObject(server, 3000) == WAIT_OBJECT_0);
    CHECK(WaitForSingleObject(process, 3000) == WAIT_OBJECT_0);
    CHECK(GetTickCount64() - start < 5000);
    for (HANDLE h : {input, output, process, thread, server}) if (h) CloseHandle(h);
    puts(mode == Interrupt ? "PASS interrupt before handle adoption" :
         mode == Disconnect ? "PASS launch error and suspended disconnect" :
                      "PASS hidden input, resize, exit, final output and EOF");
}

int wmain(int argc, wchar_t **) {
    if (argc == 2) return child();
    SetEnvironmentVariableW(L"WINPTY_DEBUG", L"trace,input");
    SetEnvironmentVariableW(L"WINPTY_SHOW_CONSOLE", L"1");
    CHECK(!isTracingEnabled() && !hasDebugFlag("input"));
    wchar_t exe[MAX_PATH];
    DWORD n = GetModuleFileNameW(nullptr, exe, MAX_PATH);
    CHECK(n && n < MAX_PATH);
    std::wstring path(exe);
    path.resize(path.rfind(L'\\') + 1);
    path += L"winpty-agent.exe";
    CHECK(!winpty_open_at(L"winpty-agent.exe", 80, 24, nullptr));
    CHECK(!winpty_open_at((path + L".missing.exe").c_str(), 80, 24, &error));
    CHECK(winpty_error_code(error) == WINPTY_ERROR_AGENT_CREATION_FAILED);
    winpty_error_free(error);
    error = nullptr;
    run(path.c_str(), exe, Interrupt);
    run(path.c_str(), exe, Disconnect);
    run(path.c_str(), exe, Interactive);
    auto wp = winpty_open_at(path.c_str(), 80, 24, &error);
    CHECK(wp);
    CHECK(!winpty_set_size(wp, 30000, 24, &error));
    CHECK(wcsstr(winpty_error_msg(error), L"Requested console size"));
    winpty_error_free(error);
    error = nullptr;
    CHECK(winpty_set_size(wp, 120, 30, &error));
    winpty_free(wp);
    puts("PASS bad path and impossible size");
}
