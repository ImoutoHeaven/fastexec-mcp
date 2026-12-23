// Standalone Win7 contract check. No dependency on Rust, Git Bash or a DLL.
#include <winpty.h>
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

static void expectKey(HANDLE input, WORD vk, DWORD state, wchar_t ch) {
    for (;;) {
        INPUT_RECORD r;
        DWORD n;
        CHECK(ReadConsoleInputW(input, &r, 1, &n) && n == 1);
        if (r.EventType != KEY_EVENT) continue;
        const auto &k = r.Event.KeyEvent;
        if (!k.bKeyDown || k.wVirtualKeyCode == VK_CONTROL ||
            k.wVirtualKeyCode == VK_SHIFT || k.wVirtualKeyCode == VK_MENU) continue;
        CHECK(k.wVirtualKeyCode == vk && k.dwControlKeyState == state && k.uChar.UnicodeChar == ch);
        return;
    }
}

static HANDLE interrupted;
static BOOL WINAPI onInterrupt(DWORD event) {
    return event == CTRL_C_EVENT && SetEvent(interrupted);
}

static int child(bool flood) {
    HANDLE input = GetStdHandle(STD_INPUT_HANDLE);
    HANDLE output = GetStdHandle(STD_OUTPUT_HANDLE);
    DWORD n;
    if (IsWindowVisible(GetConsoleWindow())) return 10;
    if (!SetConsoleMode(input, ENABLE_LINE_INPUT | ENABLE_PROCESSED_INPUT)) return 11;
    if (flood) {
        const std::wstring row = std::wstring(75, L'z') + L"\r\n";
        std::wstring batch;
        for (int i = 0; i < 64; ++i) batch += row;
        for (int i = 0; i < 216; ++i)
            CHECK(WriteConsoleW(output, batch.data(), DWORD(batch.size()), &n, nullptr) && n == batch.size());
        CHECK(WriteConsoleA(output, "WP_DRAIN", 8, &n, nullptr));
        return 37;
    }
    if (!WriteConsoleA(output, "WP_READY", 8, &n, nullptr)) return 12;
    wchar_t line[2048] = {};
    if (!ReadConsoleW(input, line, 2047, &n, nullptr) ||
        std::wstring(line, n) != std::wstring(1400, L'x') + L"hidden-check\r\n") return 13;
    CONSOLE_SCREEN_BUFFER_INFO info;
    if (!GetConsoleScreenBufferInfo(output, &info)) return 14;
    SMALL_RECT r = info.srWindow;
    if (r.Right - r.Left != 89 || r.Bottom - r.Top != 24) return 15;
    CHECK(SetConsoleMode(input, 0));
    CHECK(WriteConsoleA(output, "\r\nWP_KEYS", 9, &n, nullptr));
    expectKey(input, VK_F3, LEFT_CTRL_PRESSED, 0);
    expectKey(input, VK_F3, SHIFT_PRESSED, 0);
    expectKey(input, VK_ESCAPE, 0, 27);
    expectKey(input, 'X', 0, 'x');
    expectKey(input, 'X', LEFT_ALT_PRESSED, 'x');
    expectKey(input, 'C', LEFT_CTRL_PRESSED, 3);

    interrupted = CreateEventW(nullptr, TRUE, FALSE, nullptr);
    CHECK(interrupted && SetConsoleCtrlHandler(onInterrupt, TRUE));
    CHECK(SetConsoleMode(input, ENABLE_PROCESSED_INPUT));
    CHECK(WriteConsoleA(output, "\r\nWP_CTRL", 9, &n, nullptr));
    CHECK(WaitForSingleObject(interrupted, 5000) == WAIT_OBJECT_0);
    CHECK(SetConsoleCtrlHandler(onInterrupt, FALSE));
    CloseHandle(interrupted);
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

static void readUntil(HANDLE output, std::string &text, const char *marker) {
    ULONGLONG start = GetTickCount64();
    while (!marker || text.find(marker) == std::string::npos) {
        CHECK(GetTickCount64() - start < 15000);
        DWORD n;
        if (!PeekNamedPipe(output, nullptr, 0, nullptr, &n, nullptr)) {
            CHECK(!marker && GetLastError() == ERROR_BROKEN_PIPE);
            return;
        }
        if (!n) {
            Sleep(1);
            continue;
        }
        char buf[16384];
        CHECK(ReadFile(output, buf, sizeof(buf), &n, nullptr) && n);
        text.append(buf, n);
        CHECK(text.size() < 4 * 1024 * 1024);
    }
}

static HANDLE observeRoot(winpty_t *wp, std::vector<char> bytes) {
    ReadBuffer reply(std::move(bytes));
    reply.getRawValue<uint64_t>();
    CHECK(reply.getInt32() == int(StartProcessResult::ProcessCreated));
    HANDLE root;
    CHECK(DuplicateHandle(wp->agentProcess.get(), HANDLE(reply.getInt64()),
                          GetCurrentProcess(), &root, SYNCHRONIZE | PROCESS_TERMINATE, FALSE, 0));
    return root;
}

// Observe the suspended root without claiming the handles or acknowledging
// the reply. Dropping the client here exercises the handoff gap.
static HANDLE interruptTransfer(winpty_t *wp, LPCWSTR exe, const std::wstring &cmd) {
    WriteBuffer packet;
    packet.putRawValue<uint64_t>(0);
    packet.putInt32(AgentMsg::StartProcess);
    packet.putInt64(WINPTY_SPAWN_FLAG_SUSPENDED);
    packet.putWString(exe);
    packet.putWString(cmd);
    for (int i = 0; i < 2; ++i) packet.putWString(L"");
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
    return observeRoot(wp, std::move(bytes));
}

// Keep the agent connected past the client's deadline and collect its
// reply independently. Only the agent can reap the root on disconnect.
static HANDLE timedOutTransfer(winpty_t *wp, LPCWSTR exe, const std::wstring &cmd, HANDLE &pipe) {
    HANDLE self = GetCurrentProcess();
    CHECK(DuplicateHandle(self, wp->controlPipe.get(), self, &pipe, 0, FALSE, DUPLICATE_SAME_ACCESS));
    std::vector<char> bytes(128);
    OVERLAPPED ov{};
    OwnedHandle event(CreateEventW(nullptr, TRUE, FALSE, nullptr));
    ov.hEvent = event.get();
    DWORD n;
    CHECK(ov.hEvent && !ReadFile(pipe, bytes.data(), DWORD(bytes.size()), &n, &ov));
    CHECK(GetLastError() == ERROR_IO_PENDING);
    const winpty_spawn_args_t args{WINPTY_SPAWN_FLAG_SUSPENDED, exe, cmd.c_str()};
    HANDLE process, thread;
    DWORD code;
    const auto start = GetTickCount64();
    CHECK(!winpty_spawn(wp, &args, &process, &thread, &code, &error));
    CHECK(!process && !thread && !code && winpty_error_code(error) == WINPTY_ERROR_AGENT_TIMEOUT);
    CHECK(GetTickCount64() - start < 10000);
    winpty_error_free(error);
    error = nullptr;
    CHECK(GetOverlappedResult(pipe, &ov, &n, FALSE));
    bytes.resize(n);
    return observeRoot(wp, std::move(bytes));
}

static void sendBytes(HANDLE input, const std::string &bytes) {
    DWORD n;
    CHECK(WriteFile(input, bytes.data(), DWORD(bytes.size()), &n, nullptr) && n == bytes.size());
}

enum Mode {
    Interrupt, LaunchTimeout, Disconnect, Interactive, Truncated, Stalled, Slow, LostReader, TruncatedAtFinish
};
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
        winpty_spawn_args_t bad{WINPTY_SPAWN_FLAG_SUSPENDED,
                                L"Z:\\missing\\bad.exe", L"bad", nullptr, L"\0", 1};
        CHECK(!winpty_spawn(wp, &bad, &process, &thread, &code, &error));
        CHECK(!process && !thread && !code && winpty_error_code(error) == WINPTY_ERROR_UNSPECIFIED);
        winpty_error_free(error);
        error = nullptr;
        bad.env_len = 2;
        CHECK(!winpty_spawn(wp, &bad, &process, &thread, &code, &error) && code);
        CHECK(!process && !thread &&
              winpty_error_code(error) == WINPTY_ERROR_SPAWN_CREATE_PROCESS_FAILED);
        winpty_error_free(error);
        error = nullptr;
    }
    std::wstring cmd = std::wstring(L"\"") + exe + L"\" child";
    if (mode == Stalled || mode == Slow) cmd += L" flood";
    if (mode == TruncatedAtFinish) cmd += L" short task";
    HANDLE delayedClose = nullptr;
    if (mode == LaunchTimeout) {
        process = timedOutTransfer(wp, exe, cmd, delayedClose);
    } else if (mode == Interrupt) {
        process = interruptTransfer(wp, exe, cmd);
    } else {
        winpty_spawn_args_t args{WINPTY_SPAWN_FLAG_SUSPENDED, exe, cmd.c_str()};
        constexpr wchar_t env[] = L"WP_FIRST=one\0WP_LAST=two\0";
        if (mode == TruncatedAtFinish) {
            args.env = env;
            args.env_len = _countof(env);
        }
        CHECK(winpty_spawn(wp, &args, &process, &thread, &code, &error));
        CHECK(process && thread && !code && !error);
    }
    CHECK(WaitForSingleObject(process, 30) == WAIT_TIMEOUT);
    if (mode == Stalled || mode == Slow || mode == TruncatedAtFinish) {
        if (mode == TruncatedAtFinish) sendBytes(input, "\x02\x1b");
        CHECK(ResumeThread(thread) == 1);
        CHECK(WaitForSingleObject(process, 10000) == WAIT_OBJECT_0);
        CHECK(GetExitCodeProcess(process, &code) && code == 37);
        CloseHandle(input);
        input = nullptr;
        if (mode == Slow) {
            std::string text;
            readUntil(output, text, "WP_DRAIN");
            CHECK(winpty_finish(wp, &error));
            readUntil(output, text, nullptr);
            CHECK(text.size() > 1024 * 1024);
        } else {
            const auto start = GetTickCount64();
            CHECK(!winpty_finish(wp, &error));
            CHECK(GetTickCount64() - start < 5000);
            winpty_error_free(error);
            error = nullptr;
        }
    } else if (mode == LostReader) {
        CHECK(ResumeThread(thread) == 1);
        std::string text;
        readUntil(output, text, "WP_READY");
        CloseHandle(output);
        output = nullptr;
        CHECK(WaitForSingleObject(server, 5000) == WAIT_OBJECT_0);
        CHECK(GetExitCodeProcess(server, &code) && code != 0);
    } else if (mode == Truncated) {
        CHECK(ResumeThread(thread) == 1);
        std::string text;
        readUntil(output, text, "WP_READY");
        sendBytes(input, "\x02\x1b");
        CloseHandle(input);
        input = nullptr;
        CHECK(WaitForSingleObject(server, 5000) == WAIT_OBJECT_0);
        CHECK(GetExitCodeProcess(server, &code) && code != 0);
    } else if (mode == Interactive) {
        CHECK(ResumeThread(thread) == 1);
        std::string text;
        readUntil(output, text, "WP_READY");
        winpty_resize_t result{};
        CHECK(winpty_set_size(wp, 90, 25, &result, &error));
        CHECK(result.cols == 90 && result.rows == 25 && result.buffer_cols == 90);
        CHECK(result.through >= text.size());
        CHECK(winpty_resume_output(wp, &error));
        const auto line = std::string(1400, 'x') + "hidden-check\r";
        const auto size = uint32_t(line.size());
        const auto frame = '\x01' + std::string(reinterpret_cast<const char *>(&size), 4) + line;
        sendBytes(input, frame.substr(0, 2));
        sendBytes(input, frame.substr(2, 13));
        sendBytes(input, frame.substr(15));
        readUntil(output, text, "WP_KEYS");
        std::string keys;
        for (const auto &record : {std::string("\2\x72\4\0\0\0\0", 7),
             std::string("\2\x72\1\0\0\0\0", 7), std::string("\2\x1b\0\x1b\0\0\0", 7),
             std::string("\2X\0x\0\0\0", 7), std::string("\2X\2x\0\0\0", 7)}) keys += record;
        const std::string ctrlC("\2C\4\3\0\0\0", 7);
        sendBytes(input, keys + ctrlC);
        readUntil(output, text, "WP_CTRL");
        sendBytes(input, ctrlC);
        CloseHandle(input);
        input = nullptr;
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
    if (delayedClose) CloseHandle(delayedClose);
    CHECK(WaitForSingleObject(server, 3000) == WAIT_OBJECT_0);
    const bool reaped = WaitForSingleObject(process, 3000) == WAIT_OBJECT_0;
    if (!reaped && mode == LaunchTimeout) {
        CHECK(TerminateProcess(process, 1));
        CHECK(WaitForSingleObject(process, 3000) == WAIT_OBJECT_0);
    }
    CHECK(reaped);
    CHECK(GetTickCount64() - start < 5000);
    for (HANDLE h : {input, output, process, thread, server}) if (h) CloseHandle(h);
    puts(mode == Interrupt ? "PASS interrupt before handle adoption" :
         mode == LaunchTimeout ? "PASS timed out launch and delayed disconnect" :
         mode == Disconnect ? "PASS launch error and suspended disconnect" :
         mode == Slow ? "PASS output resumes after backpressure" :
         mode == TruncatedAtFinish ? "PASS truncated input on final capture" :
         mode == LostReader ? "PASS idle output disconnect" :
         mode == Stalled ? "PASS stalled output cleanup" :
         mode == Truncated ? "PASS truncated input rejected" :
         "PASS hidden input, key identity, raw and processed Ctrl-C, resize, exit, final output and EOF");
}

int wmain(int argc, wchar_t **) {
    if (argc > 3) {
        wchar_t value[4];
        CHECK(GetEnvironmentVariableW(L"WP_FIRST", value, _countof(value)) == 3 &&
              !wcscmp(value, L"one"));
        CHECK(GetEnvironmentVariableW(L"WP_LAST", value, _countof(value)) == 3 &&
              !wcscmp(value, L"two"));
        return 37;
    }
    if (argc > 1) return child(argc > 2);
    SetEnvironmentVariableW(L"WINPTY_DEBUG", L"trace,input");
    SetEnvironmentVariableW(L"WINPTY_SHOW_CONSOLE", L"1");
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
    run(path.c_str(), exe, LaunchTimeout);
    run(path.c_str(), exe, Disconnect);
    run(path.c_str(), exe, Interactive);
    run(path.c_str(), exe, Truncated);
    run(path.c_str(), exe, TruncatedAtFinish);
    run(path.c_str(), exe, LostReader);
    run(path.c_str(), exe, Stalled);
    run(path.c_str(), exe, Slow);
    auto wp = winpty_open_at(path.c_str(), 80, 24, &error);
    CHECK(wp);
    winpty_resize_t result{};
    CHECK(!winpty_set_size(wp, 30000, 24, &result, &error));
    CHECK(wcsstr(winpty_error_msg(error), L"Requested console size"));
    winpty_error_free(error);
    error = nullptr;
    CHECK(winpty_set_size(wp, 120, 30, &result, &error) && !result.through);
    CHECK(result.cols == 120 && result.rows == 30 && result.buffer_cols == 120);
    CHECK(winpty_resume_output(wp, &error));
    winpty_free(wp);
    puts("PASS bad path and impossible size");
    return 0;
}
