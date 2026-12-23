// Copyright (c) 2011-2015 Ryan Prichard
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

#include "Agent.h"

#include <windows.h>

#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include <algorithm>
#include <string>
#include <utility>
#include <vector>

#include "../include/winpty_constants.h"

#include "../shared/AgentMsg.h"
#include "../shared/Buffer.h"
#include "../shared/GenRandom.h"
#include <VersionHelpers.h>
#include "../shared/WinptyAssert.h"

#include "ConsoleFont.h"
#include "ConsoleInput.h"
#include "NamedPipe.h"
#include "Scraper.h"
#include "Terminal.h"
#include "Win32ConsoleBuffer.h"

namespace {

static BOOL WINAPI consoleCtrlHandler(DWORD dwCtrlType)
{
    if (dwCtrlType == CTRL_C_EVENT) {
        // Do nothing and claim to have handled the event.
        return TRUE;
    }
    return FALSE;
}

// We can detect the new Windows 10 console by observing the effect of the
// Mark command.  In older consoles, Mark temporarily moves the cursor to the
// top-left of the console window.  In the new console, the cursor isn't
// initially moved.
//
// We might like to use Mark to freeze the console, but we can't, because when
// the Mark command ends, the console moves the cursor back to its starting
// point, even if the console application has moved it in the meantime.
static void detectNewWindows10Console(
        Win32Console &console, Win32ConsoleBuffer &buffer)
{
    if (!IsWindows8OrGreater()) {
        return;
    }

    ConsoleScreenBufferInfo info = buffer.bufferInfo();

    // Make sure the window isn't 1x1.  AFAIK, this should never happen
    // accidentally.  It is difficult to make it happen deliberately.
    if (info.srWindow.Left == info.srWindow.Right &&
            info.srWindow.Top == info.srWindow.Bottom) {
        setSmallFont(buffer.conout(), 400, false);
        buffer.moveWindow(SmallRect(0, 0, 1, 1));
        buffer.resizeBuffer(Coord(400, 1));
        buffer.moveWindow(SmallRect(0, 0, 2, 1));
        // This use of GetLargestConsoleWindowSize ought to be unnecessary
        // given the behavior I've seen from moveWindow(0, 0, 1, 1), but
        // I'd like to be especially sure, considering that this code will
        // rarely be tested.
        const auto largest = GetLargestConsoleWindowSize(buffer.conout());
        buffer.moveWindow(
            SmallRect(0, 0, std::min(largest.X, buffer.bufferSize().X), 1));
        info = buffer.bufferInfo();
        ASSERT(info.srWindow.Right > info.srWindow.Left &&
            "Could not expand console window from 1x1");
    }

    // Test whether MARK moves the cursor.
    const Coord initialPosition(info.srWindow.Right, info.srWindow.Bottom);
    buffer.setCursorPosition(initialPosition);
    ASSERT(!console.frozen());
    console.setFreezeUsesMark(true);
    console.setFrozen(true);
    const bool isNewW10 = (buffer.cursorPosition() == initialPosition);
    console.setFrozen(false);
    buffer.setCursorPosition(Coord(0, 0));

    console.setFreezeUsesMark(false);
    console.setNewW10(isNewW10);
}

void putSize(WriteBuffer &packet, const ConsoleScreenBufferInfo &info) {
    const auto window = info.windowRect();
    packet.putInt32(window.width());
    packet.putInt32(window.height());
    packet.putInt32(info.dwSize.X);
}

static inline WriteBuffer newPacket() {
    WriteBuffer packet;
    packet.putRawValue<uint64_t>(0); // Reserve space for size.
    return packet;
}

static HANDLE duplicateHandle(HANDLE h) {
    HANDLE ret = nullptr;
    if (!DuplicateHandle(
            GetCurrentProcess(), h,
            GetCurrentProcess(), &ret,
            0, FALSE, DUPLICATE_SAME_ACCESS)) {
        ASSERT(false && "DuplicateHandle failed!");
    }
    return ret;
}

// It's safe to truncate a handle from 64-bits to 32-bits, or to sign-extend it
// back to 64-bits.  See the MSDN article, "Interprocess Communication Between
// 32-bit and 64-bit Applications".
// https://msdn.microsoft.com/en-us/library/windows/desktop/aa384203.aspx
static int64_t int64FromHandle(HANDLE h) {
    return static_cast<int64_t>(reinterpret_cast<intptr_t>(h));
}

} // anonymous namespace

Agent::Agent(LPCWSTR name, int cols, int rows)
{
    ASSERT(cols >= 20 && cols <= 500);
    ASSERT(rows >= 5 && rows <= 200);
    auto buffer = Win32ConsoleBuffer::openConout();
    detectNewWindows10Console(m_console, *buffer);
    m_controlPipe = &connectToControlPipe(name);
    m_coninPipe = &createDataServerPipe(false, L"conin");
    m_conoutPipe = &createDataServerPipe(true, L"conout");
    m_scraper = std::make_unique<Scraper>(
        m_console, *buffer, std::make_unique<Terminal>(*m_conoutPipe),
        Coord(cols, rows));
    // A blank title avoids a legacy cmd.exe startup error.
    m_console.setTitle(L" ");
    m_input = std::make_unique<ConsoleInput>(GetStdHandle(STD_INPUT_HANDLE));
    ASSERT(SetConsoleCtrlHandler(nullptr, FALSE));
    ASSERT(SetConsoleCtrlHandler(consoleCtrlHandler, TRUE));

    auto setup = newPacket();
    setup.putWString(m_coninPipe->name());
    setup.putWString(m_conoutPipe->name());
    putSize(setup, buffer->bufferInfo());
    writePacket(setup);
}

Agent::~Agent()
{
    if (m_childProcess != nullptr) {
        // The client can disappear before it receives the suspended process.
        if (WaitForSingleObject(m_childProcess, 0) != WAIT_OBJECT_0) {
            TerminateProcess(m_childProcess, 1);
        }
        CloseHandle(m_childProcess);
    }
}

NamedPipe &Agent::connectToControlPipe(LPCWSTR pipeName)
{
    NamedPipe &pipe = createNamedPipe();
    pipe.connectToServer(pipeName, NamedPipe::OpenMode::Duplex);
    pipe.setReadBufferSize(64 * 1024);
    return pipe;
}

// Returns a new server named pipe.  It has not yet been connected.
NamedPipe &Agent::createDataServerPipe(bool write, const wchar_t *kind)
{
    const auto name = L"\\\\.\\pipe\\winpty-" + std::wstring(kind)
                      + L'-' + GenRandom::uniqueName();
    NamedPipe &pipe = createNamedPipe();
    pipe.openServerPipe(
        name.c_str(),
        write ? NamedPipe::OpenMode::Writing
              : NamedPipe::OpenMode::Reading,
        write ? 8192 : 0,
        write ? 0 : 256);
    if (!write) {
        pipe.setReadBufferSize(64 * 1024);
    }
    return pipe;
}

void Agent::onPipeIo(NamedPipe &namedPipe)
{
    if (&namedPipe == m_conoutPipe) {
        ASSERT(!namedPipe.isClosed() && "Output reader disconnected");
        finishOutput();
    } else if (&namedPipe == m_coninPipe && m_adopted) {
        pollConinPipe();
        finishOutput();
    } else if (&namedPipe == m_controlPipe) {
        pollControlPipe();
    }
}

void Agent::pollControlPipe()
{
    if (m_controlPipe->isClosed()) {
        shutdown();
        return;
    }

    while (true) {
        uint64_t packetSize = 0;
        const auto amt1 =
            m_controlPipe->peek(&packetSize, sizeof(packetSize));
        if (amt1 < sizeof(packetSize)) {
            break;
        }
        ASSERT(packetSize >= sizeof(packetSize) && packetSize <= 16 * 1024 * 1024);
        if (m_controlPipe->bytesAvailable() < packetSize) {
            if (m_controlPipe->readBufferSize() < packetSize) {
                m_controlPipe->setReadBufferSize(packetSize);
            }
            break;
        }
        std::vector<char> packetData;
        packetData.resize(packetSize);
        const auto amt2 = m_controlPipe->read(packetData.data(), packetSize);
        ASSERT(amt2 == packetSize);
        ReadBuffer buffer(std::move(packetData));
        buffer.getRawValue<uint64_t>(); // Discard the size.
        handlePacket(buffer);
    }
}

void Agent::handlePacket(ReadBuffer &packet)
{
    ASSERT(!m_finishing);
    const int type = packet.getInt32();
    // Keep synchronous console calls out of the suspended handle transfer.
    if (m_childProcess && !m_adopted) {
        ASSERT(type == AgentMsg::Adopted);
        packet.assertEof();
        m_adopted = true;
        setPollInterval(5);
        pollConinPipe();
        return;
    }
    ASSERT(!m_resizing || type == AgentMsg::ResumeOutput);
    switch (type) {
    case AgentMsg::StartProcess:
        handleStartProcessPacket(packet);
        break;
    case AgentMsg::SetSize:
        handleSetSizePacket(packet);
        break;
    case AgentMsg::ResumeOutput: {
        packet.assertEof();
        ASSERT(m_resizing);
        m_resizing = false;
        if (m_adopted) sample();
        auto reply = newPacket();
        writePacket(reply);
        break;
    }
    case AgentMsg::Finish:
        packet.assertEof();
        ASSERT(m_adopted && WaitForSingleObject(m_childProcess, 0) == WAIT_OBJECT_0);
        m_finishing = true;
        setPollInterval(0);
        sample();
        finishOutput();
        break;
    default:
        ASSERT(false && "Unrecognized agent message");
    }
}

void Agent::writePacket(WriteBuffer &packet)
{
    const auto &bytes = packet.buf();
    packet.replaceRawValue<uint64_t>(0, bytes.size());
    m_controlPipe->write(bytes.data(), bytes.size());
}

void Agent::handleStartProcessPacket(ReadBuffer &packet)
{
    ASSERT(m_childProcess == nullptr);

    const uint64_t spawnFlags = packet.getInt64();
    ASSERT((spawnFlags & ~WINPTY_SPAWN_FLAG_BREAKAWAY) == WINPTY_SPAWN_FLAG_SUSPENDED);
    const auto program = packet.getWString();
    auto cmdline = packet.getWString();
    const auto cwd = packet.getWString();
    auto env = packet.getWString();
    packet.assertEof();

    ASSERT(!program.empty() && program.find(L'\0') == std::wstring::npos);
    ASSERT(cmdline.find(L'\0') == std::wstring::npos && cwd.find(L'\0') == std::wstring::npos);
    ASSERT(env.empty() || (env.size() >= 2 &&
        env.back() == L'\0' && env[env.size() - 2] == L'\0'));

    LPWSTR cmdlineArg = cmdline.empty() ? nullptr : cmdline.data();
    LPCWSTR cwdArg = cwd.empty() ? nullptr : cwd.c_str();
    LPWSTR envArg = env.empty() ? nullptr : env.data();

    STARTUPINFOW sui = {};
    PROCESS_INFORMATION pi = {};
    sui.cb = sizeof(sui);
    DWORD flags = CREATE_UNICODE_ENVIRONMENT | CREATE_SUSPENDED;
    if (spawnFlags & WINPTY_SPAWN_FLAG_BREAKAWAY) {
        flags |= CREATE_BREAKAWAY_FROM_JOB;
    }
    auto reply = newPacket();
    const BOOL success =
        CreateProcessW(program.c_str(), cmdlineArg, nullptr, nullptr,
                       FALSE,
                       flags,
                       envArg, cwdArg, &sui, &pi);
    if (success) {
        m_childProcess = pi.hProcess;
        // The client steals both handles with DUPLICATE_CLOSE_SOURCE.
        reply.putInt32(static_cast<int32_t>(StartProcessResult::ProcessCreated));
        reply.putInt64(int64FromHandle(duplicateHandle(pi.hProcess)));
        reply.putInt64(int64FromHandle(pi.hThread));
    } else {
        const DWORD lastError = GetLastError();
        reply.putInt32(static_cast<int32_t>(StartProcessResult::CreateProcessFailed));
        reply.putInt32(lastError);
    }
    writePacket(reply);
}

void Agent::handleSetSizePacket(ReadBuffer &packet)
{
    const int cols = packet.getInt32();
    const int rows = packet.getInt32();
    packet.assertEof();
    ASSERT(cols >= 20 && cols <= 500);
    ASSERT(rows >= 5 && rows <= 200);
    // No bytes at the new width until the reader has consumed all old rows.
    if (m_adopted) sample();
    auto buffer = Win32ConsoleBuffer::openConout();
    ConsoleScreenBufferInfo info;
    m_scraper->resizeWindow(*buffer, Coord(cols, rows), info);
    // Even a clipped resize can have changed the viewport. Wait until the
    // client has invalidated its screen before emitting anything at that size.
    m_resizing = true;
    if (m_adopted && info.matchesSize({SHORT(cols), SHORT(rows)})) {
        INPUT_RECORD event{};
        event.EventType = WINDOW_BUFFER_SIZE_EVENT;
        event.Event.WindowBufferSizeEvent.dwSize = info.dwSize;
        DWORD written = 0;
        ASSERT(WriteConsoleInputW(GetStdHandle(STD_INPUT_HANDLE), &event, 1, &written)
               && written == 1);
    }
    auto reply = newPacket();
    putSize(reply, info);
    reply.putRawValue<uint64_t>(m_conoutPipe->totalWritten());
    writePacket(reply);
}

void Agent::pollConinPipe()
{
    const auto data = m_coninPipe->readAllToString();
    if (!data.empty()) {
        m_input->writeInput(data);
        m_idle = 0;
        setPollInterval(5);
    }
    if (m_coninPipe->isClosed()) m_input->finish();
}

void Agent::onPollTimeout()
{
    if (m_finishing || m_resizing) return;
    if (m_conoutPipe->bytesToSend() >= 1024 * 1024) {
        setPollInterval(25);
        return;
    }
    const auto start = m_conoutPipe->totalWritten();
    sample();
    const auto delta = m_conoutPipe->totalWritten() - start;
    m_idle = delta ? 0 : std::min(m_idle + 1, 8u);
    // Stay responsive after input, then leave an idle console alone longer.
    setPollInterval(delta >= 4096 ? 2 : m_idle < 3 ? 8 : m_idle < 8 ? 25 : 60);
}

void Agent::finishOutput()
{
    if (!m_finishing || !m_coninPipe->isClosed() || !m_conoutPipe->outputDrained()) return;
    m_conoutPipe->closePipe();
    auto reply = newPacket();
    writePacket(reply);
}

void Agent::sample()
{
    ConsoleScreenBufferInfo info;
    m_scraper->scrapeBuffer(*Win32ConsoleBuffer::openConout(), info);
}
