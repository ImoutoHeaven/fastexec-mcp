// Copyright (c) 2011-2016 Ryan Prichard
//
// Permission is hereby granted, free of charge, to any person obtaining a copy
// of this software and associated documentation files (the "Software"), to
// deal in the Software without restriction, including without limitation the
// rights to use, copy, modify, merge, publish, distribute, sublicense, and/or
// sell copies of the Software, and to permit persons to whom the Software is
// furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in
// all copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING
// FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS
// IN THE SOFTWARE.

#include "WinptyInternal.h"

#include <cwchar>
#include <memory>
#include <new>
#include "../shared/AgentMsg.h"
#include "../shared/Buffer.h"
#include "../shared/GenRandom.h"
#include "../shared/WindowsSecurity.h"

struct winpty_error_s {
    DWORD code;
    wchar_t message[192];
};

static winpty_error_s outOfMemory{WINPTY_ERROR_OUT_OF_MEMORY, L"Out of memory"};

DWORD winpty_error_code(winpty_error_ptr_t err) {
    return err ? err->code : WINPTY_ERROR_SUCCESS;
}

LPCWSTR winpty_error_msg(winpty_error_ptr_t err) {
    return err ? err->message : L"Success";
}

void winpty_error_free(winpty_error_ptr_t err) {
    if (err != &outOfMemory) delete err;
}

template<typename F>
static auto api(winpty_error_ptr_t *err, F call) noexcept -> decltype(call()) {
    if (err) *err = nullptr;
    winpty_error_s error;
    try {
        return call();
    } catch (const winpty_error_s &e) {
        error = e;
    } catch (const std::bad_alloc &) {
        error = outOfMemory;
    } catch (const ReadBuffer::DecodeError &) {
        error = {WINPTY_ERROR_UNSPECIFIED, L"Malformed agent reply"};
    } catch (...) {
        error = {WINPTY_ERROR_UNSPECIFIED, L"Native console operation failed"};
    }
    if (err) {
        *err = new (std::nothrow) winpty_error_s(error);
        if (!*err) *err = &outOfMemory;
    }
    return {};
}

[[noreturn]] static void windowsError(LPCWSTR operation, DWORD lastError = GetLastError(),
                                     DWORD code = WINPTY_ERROR_UNSPECIFIED) {
    winpty_error_s error{code, {}};
    swprintf(error.message, 192, L"%ls failed (Windows error %lu)", operation, lastError);
    throw error;
}

winpty_s::~winpty_s() {
    controlPipe.dispose();
    // Until handoff, only the agent can reap a late suspended root.
    // Let it observe the disconnect when CreateProcessW returns.
    if (launch == Launch::Pending) return;
    HANDLE agent = agentProcess.get();
    if (agent && WaitForSingleObject(agent, 1000) == WAIT_TIMEOUT) {
        TerminateProcess(agent, 1);
        WaitForSingleObject(agent, 500);
    }
}

void winpty_free(winpty_t *wp) {
    delete wp;
}

HANDLE winpty_agent_process(winpty_t *wp) {
    return wp ? wp->agentProcess.get() : nullptr;
}

LPCWSTR winpty_conin_name(winpty_t *wp) {
    return wp ? wp->coninPipeName.c_str() : nullptr;
}

LPCWSTR winpty_conout_name(winpty_t *wp) {
    return wp ? wp->conoutPipeName.c_str() : nullptr;
}

// All fragments of one RPC share a deadline. Cancellation must finish before
// the caller can release the OVERLAPPED and its buffer.
static void complete(winpty_t &wp, OVERLAPPED &over, DWORD &actual) {
    DWORD error = GetLastError();
    if (error == ERROR_IO_PENDING) {
        HANDLE events[] = {wp.ioEvent.get(), wp.agentProcess.get()};
        const auto now = GetTickCount64();
        const auto left = now < wp.deadline ? static_cast<DWORD>(wp.deadline - now) : 0;
        DWORD result = WaitForMultipleObjects(2, events, FALSE, left);
        if (result != WAIT_OBJECT_0) {
            const DWORD last = GetLastError();
            CancelIo(wp.controlPipe.get());
            GetOverlappedResult(wp.controlPipe.get(), &over, &actual, TRUE);
            if (result == WAIT_TIMEOUT)
                throw winpty_error_s{WINPTY_ERROR_AGENT_TIMEOUT, L"Agent timed out"};
            if (result == WAIT_OBJECT_0 + 1)
                throw winpty_error_s{WINPTY_ERROR_AGENT_DIED, L"Agent exited"};
            windowsError(L"WaitForMultipleObjects", last);
        }
        if (GetOverlappedResult(wp.controlPipe.get(), &over, &actual, TRUE)) return;
        error = GetLastError();
    }
    if (error == ERROR_BROKEN_PIPE || error == ERROR_NO_DATA || error == ERROR_PIPE_NOT_CONNECTED)
        throw winpty_error_s{WINPTY_ERROR_LOST_CONNECTION, L"Lost connection to agent"};
    windowsError(L"Agent control pipe", error);
}

static WriteBuffer request(AgentMsg::Type type) {
    WriteBuffer packet;
    packet.putRawValue<uint64_t>(0);
    packet.putInt32(type);
    return packet;
}

static void sendPacket(winpty_t &wp, WriteBuffer packet) {
    const auto &bytes = packet.buf();
    packet.replaceRawValue<uint64_t>(0, bytes.size());
    OVERLAPPED over{};
    over.hEvent = wp.ioEvent.get();
    DWORD actual = 0;
    if (!WriteFile(wp.controlPipe.get(), bytes.data(), static_cast<DWORD>(bytes.size()),
                   &actual, &over)) {
        complete(wp, over, actual);
    }
    if (actual != bytes.size())
        throw winpty_error_s{WINPTY_ERROR_UNSPECIFIED, L"Short write to agent"};
}

static void readAll(winpty_t &wp, char *data, DWORD size) {
    while (size) {
        if (GetTickCount64() >= wp.deadline)
            throw winpty_error_s{WINPTY_ERROR_AGENT_TIMEOUT, L"Agent timed out"};
        OVERLAPPED over{};
        over.hEvent = wp.ioEvent.get();
        DWORD actual = 0;
        if (!ReadFile(wp.controlPipe.get(), data, size, &actual, &over)) {
            complete(wp, over, actual);
        }
        if (!actual || actual > size) throw ReadBuffer::DecodeError();
        data += actual;
        size -= actual;
    }
}

static ReadBuffer receive(winpty_t &wp) {
    uint64_t size = 0;
    readAll(wp, reinterpret_cast<char *>(&size), sizeof(size));
    if (size < sizeof(size) || size > 4096) throw ReadBuffer::DecodeError();
    std::vector<char> payload(size - sizeof(size));
    readAll(wp, payload.data(), static_cast<DWORD>(payload.size()));
    return ReadBuffer(std::move(payload));
}

static void requireSize(int cols, int rows) {
    if (cols < 20 || cols > 500 || rows < 5 || rows > 200)
        throw winpty_error_s{WINPTY_ERROR_UNSPECIFIED, L"Requested console size out of range"};
}

static winpty_resize_t readSize(ReadBuffer &reply) {
    winpty_resize_t size{0, reply.getInt32(), reply.getInt32(), reply.getInt32()};
    if (size.cols <= 0 || size.rows <= 0 || size.buffer_cols < size.cols)
        throw ReadBuffer::DecodeError();
    return size;
}

static void checkSize(int cols, int rows, const winpty_resize_t &size) {
    if (cols == size.cols && rows == size.rows && cols == size.buffer_cols) return;
    winpty_error_s error{WINPTY_ERROR_UNSPECIFIED, {}};
    swprintf(error.message, 192, L"Requested console size %dx%d unavailable, got %dx%d (buffer width %d)",
             cols, rows, size.cols, size.rows, size.buffer_cols);
    throw error;
}

static bool absoluteExe(LPCWSTR path) {
    if (!path) return false;
    if (wcsncmp(path, L"\\\\?\\", 4) == 0) path += 4;
    const auto length = wcslen(path);
    const bool drive = (path[0] >= L'A' && path[0] <= L'Z') ||
                       (path[0] >= L'a' && path[0] <= L'z');
    return length > 7 && drive && path[1] == L':' && (path[2] == L'\\' || path[2] == L'/') &&
           !wcschr(path, L'"') && _wcsicmp(path + length - 4, L".exe") == 0;
}

static std::wstring pipeName(ReadBuffer &reply, const std::wstring &prefix) {
    auto name = reply.getWString();
    if (name.size() != prefix.size() + 32 || name.compare(0, prefix.size(), prefix) ||
        name.find_first_not_of(L"0123456789abcdef", prefix.size()) != std::wstring::npos) {
        throw ReadBuffer::DecodeError();
    }
    return name;
}

winpty_t *winpty_open_at(LPCWSTR path, int cols, int rows, winpty_error_ptr_t *err) {
    return api(err, [&] {
        if (!absoluteExe(path))
            throw winpty_error_s{WINPTY_ERROR_UNSPECIFIED, L"Expected an absolute agent .exe path"};
        requireSize(cols, rows);
        auto wp = std::make_unique<winpty_t>();
        wp->deadline = GetTickCount64() + 5000;
        wp->ioEvent = OwnedHandle(CreateEventW(nullptr, TRUE, FALSE, nullptr));
        if (!wp->ioEvent.get()) windowsError(L"CreateEventW");
        const auto pipe = L"\\\\.\\pipe\\winpty-control-" + GenRandom::uniqueName();
        wp->controlPipe = OwnedHandle(createPrivatePipe(pipe.c_str(), PIPE_ACCESS_DUPLEX, 8192, 256));
        if (wp->controlPipe.get() == INVALID_HANDLE_VALUE) windowsError(L"CreateNamedPipeW");

        const std::wstring exe(path);
        const auto dir = exe.substr(0, exe.find_last_of(L"\\/") + 1);
        auto cmd = L"\"" + exe + L"\" " + pipe + L" " + std::to_wstring(cols) +
                   L" " + std::to_wstring(rows);
        STARTUPINFOW startup{};
        startup.cb = sizeof(startup);
        startup.dwFlags = STARTF_USESHOWWINDOW;
        startup.wShowWindow = SW_HIDE;
        PROCESS_INFORMATION process{};
        if (!CreateProcessW(path, cmd.data(), nullptr, nullptr, FALSE, CREATE_NEW_CONSOLE,
                            nullptr, dir.c_str(), &startup, &process)) {
            windowsError(L"CreateProcessW for console agent", GetLastError(),
                         WINPTY_ERROR_AGENT_CREATION_FAILED);
        }
        wp->agentProcess = OwnedHandle(process.hProcess);
        CloseHandle(process.hThread);
        OVERLAPPED over{};
        over.hEvent = wp->ioEvent.get();
        DWORD actual = 0;
        if (!ConnectNamedPipe(wp->controlPipe.get(), &over) && GetLastError() != ERROR_PIPE_CONNECTED)
            complete(*wp, over, actual);
        ULONG peer = 0;
        if (!GetNamedPipeClientProcessId(wp->controlPipe.get(), &peer) || peer != process.dwProcessId)
            throw winpty_error_s{WINPTY_ERROR_UNSPECIFIED, L"Unexpected control pipe client"};

        auto reply = receive(*wp);
        wp->coninPipeName = pipeName(reply, L"\\\\.\\pipe\\winpty-conin-");
        wp->conoutPipeName = pipeName(reply, L"\\\\.\\pipe\\winpty-conout-");
        const auto size = readSize(reply);
        reply.assertEof();
        checkSize(cols, rows, size);
        return wp.release();
    });
}

// Disconnect on a partial request or broken reply. Reusing this stream could
// apply the next request to the wrong state.
class Rpc {
    winpty_t &wp;
    std::lock_guard<std::mutex> guard;
    bool complete = false;
public:
    explicit Rpc(winpty_t *pty, bool resume = false) :
        wp(pty ? *pty : throw winpty_error_s{WINPTY_ERROR_UNSPECIFIED, L"Missing terminal"}),
        guard(wp.mutex) {
        if (wp.finished || !wp.controlPipe.get() || wp.held != resume)
            throw winpty_error_s{WINPTY_ERROR_UNSPECIFIED, L"Invalid console session state"};
        wp.deadline = GetTickCount64() + 5000;
    }
    ~Rpc() {
        if (!complete) wp.controlPipe.dispose();
    }
    void success() { complete = true; }
};

winpty_spawn_config_t *winpty_spawn_config_new(UINT64 flags, LPCWSTR app, LPCWSTR cmdline,
                                                LPCWSTR cwd, LPCWSTR env,
                                                winpty_error_ptr_t *err) {
    return api(err, [&] {
        if ((flags & ~WINPTY_SPAWN_FLAG_BREAKAWAY) != WINPTY_SPAWN_FLAG_SUSPENDED ||
            !app || !*app)
            throw winpty_error_s{WINPTY_ERROR_UNSPECIFIED, L"Expected a suspended launch"};
        auto cfg = std::make_unique<winpty_spawn_config_t>();
        cfg->flags = flags;
        cfg->app = app;
        if (cmdline) cfg->cmdline = cmdline;
        if (cwd) cfg->cwd = cwd;
        if (env) {
            const wchar_t *end = env;
            while (*end) end += wcslen(end) + 1;
            cfg->env.assign(env, end - env + 1);
            if (end == env) cfg->env.push_back(L'\0');
        }
        return cfg.release();
    });
}

void winpty_spawn_config_free(winpty_spawn_config_t *cfg) {
    delete cfg;
}

static OwnedHandle stealHandle(HANDLE agent, int64_t remote) {
    HANDLE local = nullptr;
    if (!DuplicateHandle(agent, reinterpret_cast<HANDLE>(remote), GetCurrentProcess(),
                         &local, 0, FALSE, DUPLICATE_CLOSE_SOURCE | DUPLICATE_SAME_ACCESS)) {
        windowsError(L"DuplicateHandle");
    }
    return OwnedHandle(local);
}

BOOL winpty_spawn(winpty_t *wp, const winpty_spawn_config_t *cfg, HANDLE *process,
                  HANDLE *thread, DWORD *createError, winpty_error_ptr_t *err) {
    return api(err, [&] {
        if (process) *process = nullptr;
        if (thread) *thread = nullptr;
        if (createError) *createError = 0;
        if (!cfg || !process || !thread || process == thread)
            throw winpty_error_s{WINPTY_ERROR_UNSPECIFIED, L"Invalid suspended launch arguments"};
        Rpc rpc(wp);
        if (wp->launch != Launch::Idle) {
            rpc.success();
            throw winpty_error_s{WINPTY_ERROR_UNSPECIFIED, L"Terminal already has a root process"};
        }
        auto packet = request(AgentMsg::StartProcess);
        packet.putInt64(cfg->flags);
        packet.putWString(cfg->app);
        packet.putWString(cfg->cmdline);
        packet.putWString(cfg->cwd);
        packet.putWString(cfg->env);
        wp->launch = Launch::Pending;
        sendPacket(*wp, std::move(packet));

        auto reply = receive(*wp);
        const int result = reply.getInt32();
        if (result == static_cast<int>(StartProcessResult::CreateProcessFailed)) {
            const DWORD last = reply.getInt32();
            reply.assertEof();
            if (!last) throw ReadBuffer::DecodeError();
            wp->launch = Launch::Idle;
            if (createError) *createError = last;
            rpc.success();
            windowsError(L"CreateProcessW", last, WINPTY_ERROR_SPAWN_CREATE_PROCESS_FAILED);
        }
        if (result != static_cast<int>(StartProcessResult::ProcessCreated))
            throw ReadBuffer::DecodeError();
        const auto remoteProcess = reply.getInt64();
        const auto remoteThread = reply.getInt64();
        reply.assertEof();
        if (remoteProcess <= 0 || remoteThread <= 0 || remoteProcess == remoteThread)
            throw ReadBuffer::DecodeError();
        const HANDLE agent = wp->agentProcess.get();
        auto root = stealHandle(agent, remoteProcess);
        auto primary = stealHandle(agent, remoteThread);
        const DWORD pid = GetProcessId(root.get());
        const DWORD agentPid = GetProcessId(agent);
        if (!pid || !agentPid || pid == GetCurrentProcessId() || pid == agentPid ||
            GetProcessIdOfThread(primary.get()) != pid) throw ReadBuffer::DecodeError();
        // The agent may enter blocking console operations after this point.
        try {
            sendPacket(*wp, request(AgentMsg::Adopted));
        } catch (...) {
            TerminateProcess(root.get(), 1);
            if (WaitForSingleObject(root.get(), 1000) != WAIT_OBJECT_0)
                throw winpty_error_s{WINPTY_ERROR_UNSPECIFIED, L"Suspended root cleanup unconfirmed"};
            wp->launch = Launch::Idle;
            throw;
        }
        wp->launch = Launch::Adopted;
        *process = root.release();
        *thread = primary.release();
        rpc.success();
        return TRUE;
    });
}

BOOL winpty_set_size(winpty_t *wp, int cols, int rows, winpty_resize_t *result,
                     winpty_error_ptr_t *err) {
    return api(err, [&] {
        if (!result)
            throw winpty_error_s{WINPTY_ERROR_UNSPECIFIED, L"Missing output watermark"};
        requireSize(cols, rows);
        Rpc rpc(wp);
        auto packet = request(AgentMsg::SetSize);
        packet.putInt32(cols);
        packet.putInt32(rows);
        sendPacket(*wp, std::move(packet));
        auto reply = receive(*wp);
        auto size = readSize(reply);
        size.through = reply.getRawValue<uint64_t>();
        reply.assertEof();
        if (size.through < wp->watermark) throw ReadBuffer::DecodeError();
        rpc.success();
        wp->held = true;
        wp->watermark = size.through;
        *result = size;
        return TRUE;
    });
}

BOOL winpty_resume_output(winpty_t *wp, winpty_error_ptr_t *err) {
    return api(err, [&] {
        Rpc rpc(wp, true);
        sendPacket(*wp, request(AgentMsg::ResumeOutput));
        receive(*wp).assertEof();
        wp->held = false;
        rpc.success();
        return TRUE;
    });
}

BOOL winpty_finish(winpty_t *wp, winpty_error_ptr_t *err) {
    return api(err, [&] {
        Rpc rpc(wp);
        if (wp->launch != Launch::Adopted)
            throw winpty_error_s{WINPTY_ERROR_UNSPECIFIED, L"Terminal has no root process"};
        wp->deadline = GetTickCount64() + 1500;
        sendPacket(*wp, request(AgentMsg::Finish));
        receive(*wp).assertEof();
        wp->finished = true;
        rpc.success();
        return TRUE;
    });
}
