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

#ifndef AGENT_H
#define AGENT_H

#include <windows.h>
#include <stdint.h>

#include <memory>
#include <string>

#include "EventLoop.h"
#include "Win32Console.h"

class ConsoleInput;
class NamedPipe;
class ReadBuffer;
class Scraper;
class WriteBuffer;

class Agent final : public EventLoop {
public:
    Agent(LPCWSTR controlPipeName, int cols, int rows);
    ~Agent() override;

private:
    NamedPipe &connectToControlPipe(LPCWSTR name);
    NamedPipe &createDataServerPipe(bool write, const wchar_t *kind);
    void pollControlPipe();
    void handlePacket(ReadBuffer &packet);
    void writePacket(WriteBuffer &packet);
    void handleStartProcessPacket(ReadBuffer &packet);
    void handleSetSizePacket(ReadBuffer &packet);
    void pollConinPipe();
    void onPollTimeout() override;
    void onPipeIo(NamedPipe &pipe) override;
    void finishOutput();
    void sample();

    Win32Console m_console;
    std::unique_ptr<Scraper> m_scraper;
    std::unique_ptr<ConsoleInput> m_input;
    NamedPipe *m_controlPipe;
    NamedPipe *m_coninPipe;
    NamedPipe *m_conoutPipe;
    bool m_adopted = false;
    bool m_resizing = false;
    bool m_finishing = false;
    unsigned m_idle = 0;
    HANDLE m_childProcess = nullptr;
};

#endif
