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

#pragma once

#include <windows.h>
#include <cstdint>
#include <deque>
#include <string>
#include <vector>
#include "../shared/OwnedHandle.h"

class NamedPipe {
public:
    NamedPipe() = default;
    ~NamedPipe() { closePipe(); }

    struct OpenMode {
        enum t { Reading = 1, Writing = 2, Duplex = 3 };
    };

    const std::wstring &name() const { return m_name; }
    void openServerPipe(LPCWSTR name, OpenMode::t mode, int outSize, int inSize);
    void connectToServer(LPCWSTR name, OpenMode::t mode);
    void closePipe();
    bool serviceIo(std::vector<HANDLE> *waitHandles);
    bool isClosed() const { return !m_handle.get() || m_handle.get() == INVALID_HANDLE_VALUE; }

    size_t bytesToSend() const { return m_queued; }
    uint64_t totalWritten() const { return m_total; }
    bool outputDrained() const;
    void write(const void *data, size_t size);

    size_t readBufferSize() const { return m_readLimit; }
    void setReadBufferSize(size_t size);
    size_t bytesAvailable() const { return m_input.size(); }
    size_t peek(void *data, size_t size) const;
    size_t read(void *data, size_t size);
    std::string readAllToString();

private:
    struct Operation {
        OwnedHandle event;
        OVERLAPPED over{};
        bool pending = false;
        void start();
        void finish(HANDLE pipe);
    };
    enum class Result { Pending, Closed, Done };
    Result result(Operation &op, BOOL ok, DWORD &actual, std::vector<HANDLE> &wait);
    static constexpr size_t chunkSize = 64 * 1024;
    static constexpr size_t capacity = 16 * 1024 * 1024;
    struct Chunk {
        char bytes[chunkSize];
        size_t begin = 0;
        size_t end = 0;
    };

    std::wstring m_name;
    OpenMode::t m_mode = OpenMode::Duplex;
    OwnedHandle m_handle;
    bool m_connecting = false;
    Operation m_read;
    Operation m_write;
    char m_buffer[chunkSize];
    size_t m_readLimit = chunkSize;
    std::string m_input;
    std::deque<Chunk> m_output;
    size_t m_queued = 0;
    uint64_t m_total = 0;
};
