// Use the real parent/agent relationship so peer checks stay enabled.
#include "../src/agent/NamedPipe.h"
#include "../src/shared/GenRandom.h"
#include <cstdio>
#include <exception>

static void check(bool ok, int line) {
    if (!ok) {
        fprintf(stderr, "FAIL queue line %d (Win32 %lu)\n", line, GetLastError());
        ExitProcess(1);
    }
}
#define CHECK(expr) check(!!(expr), __LINE__)

constexpr DWORD block = 64 * 1024;
constexpr DWORD limit = 16 * 1024 * 1024;

static void progress(NamedPipe &pipe) {
    std::vector<HANDLE> wait;
    while (!pipe.serviceIo(&wait)) {
        CHECK(!wait.empty());
        CHECK(WaitForMultipleObjects(DWORD(wait.size()), wait.data(), FALSE, 5000) < wait.size());
        wait.clear();
    }
}

static void writer(const std::wstring &name, HANDLE ready) {
    NamedPipe pipe;
    pipe.openServerPipe(name.c_str(), NamedPipe::OpenMode::Writing, 8192, 0);
    CHECK(SetEvent(ready));
    progress(pipe);

    // Withhold reads until one write exceeds the kernel buffer.
    pipe.write(std::string(block, '\0').data(), block);
    std::vector<HANDLE> wait;
    CHECK(!pipe.serviceIo(&wait) && wait.size() == 2);
    CHECK(pipe.bytesToSend() == block);
    for (DWORD i = 1; i < limit / block; ++i) {
        pipe.write(std::string(block, char(i)).data(), block);
    }
    bool rejected = false;
    try {
        pipe.write("x", 1);
    } catch (const std::exception &) {
        rejected = true;
    }
    CHECK(rejected && pipe.bytesToSend() == limit && pipe.totalWritten() == limit);
    CHECK(SetEvent(ready));
    while (pipe.bytesToSend()) progress(pipe);
    CHECK(pipe.outputDrained() && pipe.totalWritten() == limit);
    CHECK(SetEvent(ready));

    // The reader now closes while there is nothing left to write.
    progress(pipe);
    CHECK(pipe.isClosed());
}

int wmain(int argc, wchar_t **argv) {
    const std::wstring id = argc > 1 ? argv[1] : GenRandom::uniqueName();
    const auto name = L"\\\\.\\pipe\\winpty-queue-" + id;
    if (argc > 1) {
        OwnedHandle ready(OpenEventW(EVENT_MODIFY_STATE, FALSE, id.c_str()));
        CHECK(ready.get());
        writer(name, ready.get());
        return 0;
    }

    OwnedHandle ready(CreateEventW(nullptr, FALSE, FALSE, id.c_str()));
    CHECK(ready.get() && GetLastError() != ERROR_ALREADY_EXISTS);
    wchar_t exe[MAX_PATH];
    const DWORD n = GetModuleFileNameW(nullptr, exe, MAX_PATH);
    CHECK(n && n < MAX_PATH);
    std::wstring cmd = L"queue " + id;
    STARTUPINFOW si{};
    si.cb = sizeof(si);
    PROCESS_INFORMATION child{};
    CHECK(CreateProcessW(exe, cmd.data(), nullptr, nullptr, FALSE, 0, nullptr, nullptr, &si, &child));
    CloseHandle(child.hThread);
    OwnedHandle process(child.hProcess);
    CHECK(WaitForSingleObject(ready.get(), 5000) == WAIT_OBJECT_0);
    OwnedHandle reader(CreateFileW(name.c_str(), GENERIC_READ, 0, nullptr, OPEN_EXISTING,
                                   SECURITY_SQOS_PRESENT | SECURITY_IDENTIFICATION, nullptr));
    CHECK(reader.get() != INVALID_HANDLE_VALUE);
    CHECK(WaitForSingleObject(ready.get(), 5000) == WAIT_OBJECT_0);
    std::string bytes(block, '\0');
    for (DWORD i = 0; i < limit / block; ++i) {
        DWORD got = 0;
        while (got < block) {
            DWORD count;
            CHECK(ReadFile(reader.get(), bytes.data() + got, block - got, &count, nullptr) && count);
            got += count;
        }
        CHECK(bytes == std::string(block, char(i)));
    }
    CHECK(WaitForSingleObject(ready.get(), 5000) == WAIT_OBJECT_0);
    reader.dispose();
    if (WaitForSingleObject(process.get(), 5000) != WAIT_OBJECT_0) {
        TerminateProcess(process.get(), 1);
        CHECK(false);
    }
    DWORD code;
    CHECK(GetExitCodeProcess(process.get(), &code) && code == 0);
    puts("PASS in-flight charge, 16 MiB limit, ordered drain and idle disconnect");
    return 0;
}
