// Copyright (c) 2011-2012 Ryan Prichard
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

#include "NamedPipe.h"

#include <tlhelp32.h>
#include <algorithm>
#include <cstring>
#include <utility>
#include "../shared/WindowsSecurity.h"
#include "../shared/WinptyAssert.h"

static DWORD parentProcessId() {
    OwnedHandle snapshot(CreateToolhelp32Snapshot(TH32CS_SNAPPROCESS, 0));
    ASSERT(snapshot.get() != INVALID_HANDLE_VALUE);
    PROCESSENTRY32W entry{};
    entry.dwSize = sizeof(entry);
    const DWORD self = GetCurrentProcessId();
    for (BOOL ok = Process32FirstW(snapshot.get(), &entry); ok;
         ok = Process32NextW(snapshot.get(), &entry)) {
        if (entry.th32ProcessID == self) return entry.th32ParentProcessID;
    }
    return 0;
}

static void verifyPeer(HANDLE pipe, bool server) {
    // The parent serves the control pipe and connects to both data pipes.
    static const DWORD parent = parentProcessId();
    ULONG peer = 0;
    const BOOL known = server ? GetNamedPipeClientProcessId(pipe, &peer)
                              : GetNamedPipeServerProcessId(pipe, &peer);
    ASSERT(known && parent && peer == parent);
}

void NamedPipe::Operation::start() {
    if (!event.get()) {
        event = OwnedHandle(CreateEventW(nullptr, TRUE, FALSE, nullptr));
        ASSERT(event.get());
    }
    over = {};
    over.hEvent = event.get();
}

void NamedPipe::Operation::finish(HANDLE pipe) {
    if (!pending) return;
    DWORD actual = 0;
    GetOverlappedResult(pipe, &over, &actual, TRUE);
    pending = false;
}

void NamedPipe::closePipe() {
    if (isClosed()) return;
    // Cancellation can race with completion. Keep both buffers alive until then.
    CancelIo(m_handle.get());
    m_read.finish(m_handle.get());
    m_write.finish(m_handle.get());
    m_handle.dispose();
}

void NamedPipe::openServerPipe(LPCWSTR name, OpenMode::t mode, int outSize, int inSize) {
    ASSERT(isClosed() && (mode == OpenMode::Reading || mode == OpenMode::Writing));
    m_name = name;
    m_mode = mode;
    // Keep a read pending on the output pipe to detect a silent reader disconnect.
    const auto access = mode == OpenMode::Writing ? PIPE_ACCESS_DUPLEX : PIPE_ACCESS_INBOUND;
    m_handle = OwnedHandle(createPrivatePipe(name, access, outSize, inSize));
    ASSERT(m_handle.get() != INVALID_HANDLE_VALUE);
    m_read.start();
    if (!ConnectNamedPipe(m_handle.get(), &m_read.over)) {
        const DWORD error = GetLastError();
        if (error == ERROR_IO_PENDING) {
            m_read.pending = m_connecting = true;
            return;
        }
        ASSERT(error == ERROR_PIPE_CONNECTED);
    }
    verifyPeer(m_handle.get(), true);
}

void NamedPipe::connectToServer(LPCWSTR name, OpenMode::t mode) {
    ASSERT(isClosed() && mode == OpenMode::Duplex);
    m_name = name;
    m_mode = mode;
    m_handle = OwnedHandle(CreateFileW(name, GENERIC_READ | GENERIC_WRITE, 0,
        nullptr, OPEN_EXISTING, SECURITY_SQOS_PRESENT | SECURITY_IDENTIFICATION |
        FILE_FLAG_OVERLAPPED, nullptr));
    ASSERT(m_handle.get() != INVALID_HANDLE_VALUE);
    verifyPeer(m_handle.get(), false);
}

NamedPipe::Result NamedPipe::result(Operation &op, BOOL ok, DWORD &actual,
                                    std::vector<HANDLE> &wait) {
    if (op.pending)
        ok = GetOverlappedResult(m_handle.get(), &op.over, &actual, FALSE);
    if (!ok) {
        const DWORD error = GetLastError();
        if (error == (op.pending ? ERROR_IO_INCOMPLETE : ERROR_IO_PENDING)) {
            op.pending = true;
            wait.push_back(op.event.get());
            return Result::Pending;
        }
        op.pending = false;
        // Only a peer shutdown can be treated as clean stdin EOF.
        ASSERT(error == ERROR_BROKEN_PIPE || error == ERROR_NO_DATA ||
               error == ERROR_PIPE_NOT_CONNECTED);
        closePipe();
        return Result::Closed;
    }
    op.pending = false;
    return Result::Done;
}

bool NamedPipe::serviceIo(std::vector<HANDLE> *wait) {
    if (isClosed()) return false;
    if (m_connecting) {
        DWORD actual = 0;
        auto state = result(m_read, FALSE, actual, *wait);
        if (state == Result::Pending) return false;
        if (state == Result::Done) {
            m_connecting = false;
            verifyPeer(m_handle.get(), true);
        }
        return true;
    }

    // At most one chunk per direction before the loop services control and input.
    bool progress = false;
    if (m_input.size() < m_readLimit) {
        const DWORD room = m_mode == OpenMode::Writing ? 1 :
            static_cast<DWORD>(std::min(chunkSize, m_readLimit - m_input.size()));
        DWORD actual = 0;
        BOOL ok = FALSE;
        if (!m_read.pending) {
            m_read.start();
            ok = ReadFile(m_handle.get(), m_buffer, room, &actual, &m_read.over);
        }
        switch (result(m_read, ok, actual, *wait)) {
        case Result::Pending: break;
        case Result::Closed: return true;
        case Result::Done:
            ASSERT(m_mode != OpenMode::Writing && actual && actual <= room);
            m_input.append(m_buffer, actual);
            progress = true;
            break;
        }
    }
    if (!m_output.empty()) {
        auto &chunk = m_output.front();
        const DWORD size = static_cast<DWORD>(chunk.end - chunk.begin);
        DWORD actual = 0;
        BOOL ok = FALSE;
        if (!m_write.pending) {
            m_write.start();
            ok = WriteFile(m_handle.get(), chunk.bytes + chunk.begin, size, &actual, &m_write.over);
        }
        switch (result(m_write, ok, actual, *wait)) {
        case Result::Pending: break;
        case Result::Closed: return true;
        case Result::Done:
            ASSERT(actual && actual <= size);
            chunk.begin += actual;
            m_queued -= actual;
            if (chunk.begin == chunk.end) m_output.pop_front();
            progress = true;
            break;
        }
    }
    return progress;
}

bool NamedPipe::outputDrained() const {
    if (isClosed() || m_connecting || m_queued) return false;
    verifyPeer(m_handle.get(), true);
    return true;
}

void NamedPipe::write(const void *data, size_t size) {
    ASSERT((m_mode & OpenMode::Writing) && !isClosed());
    // The front chunk stays charged and pinned until WriteFile completes.
    ASSERT(size <= capacity - m_queued && size <= UINT64_MAX - m_total);
    auto source = static_cast<const char *>(data);
    while (size) {
        if (m_output.empty() || m_output.back().end == chunkSize ||
            (m_write.pending && m_output.size() == 1)) {
            m_output.emplace_back();
        }
        auto &chunk = m_output.back();
        const auto count = std::min(size, chunkSize - chunk.end);
        std::memcpy(chunk.bytes + chunk.end, source, count);
        chunk.end += count;
        source += count;
        size -= count;
        m_queued += count;
        m_total += count;
    }
}

void NamedPipe::setReadBufferSize(size_t size) {
    ASSERT(size >= m_readLimit && size <= capacity);
    m_readLimit = size;
}

size_t NamedPipe::peek(void *data, size_t size) const {
    const auto count = std::min(size, m_input.size());
    std::memcpy(data, m_input.data(), count);
    return count;
}

size_t NamedPipe::read(void *data, size_t size) {
    const auto count = peek(data, size);
    m_input.erase(0, count);
    return count;
}

std::string NamedPipe::readAllToString() {
    return std::exchange(m_input, {});
}
