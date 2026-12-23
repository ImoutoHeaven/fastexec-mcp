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

#include "Win32ConsoleBuffer.h"
#include "../shared/WinptyAssert.h"
#include <algorithm>
#include <VersionHelpers.h>

std::unique_ptr<Win32ConsoleBuffer> Win32ConsoleBuffer::openConout() {
    auto buffer = std::unique_ptr<Win32ConsoleBuffer>(new Win32ConsoleBuffer);
    buffer->m_conout = CreateFileW(L"CONOUT$", GENERIC_READ | GENERIC_WRITE,
                                   FILE_SHARE_READ | FILE_SHARE_WRITE, nullptr,
                                   OPEN_EXISTING, 0, nullptr);
    ASSERT(buffer->m_conout != INVALID_HANDLE_VALUE);
    return buffer;
}

ConsoleScreenBufferInfo Win32ConsoleBuffer::bufferInfo() const {
    ConsoleScreenBufferInfo info{};
    ASSERT(GetConsoleScreenBufferInfo(m_conout, &info));
    const auto &w = info.srWindow;
    ASSERT(w.Left >= 0 && w.Top >= 0 && w.Right >= w.Left && w.Bottom >= w.Top &&
           w.Right < info.dwSize.X && w.Bottom < info.dwSize.Y);
    return info;
}

void Win32ConsoleBuffer::setCursorPosition(Coord position) {
    ASSERT(SetConsoleCursorPosition(m_conout, position));
}

bool Win32ConsoleBuffer::resizeBuffer(Coord size) {
    return SetConsoleScreenBufferSize(m_conout, size) != FALSE;
}

bool Win32ConsoleBuffer::moveWindow(const SmallRect &window) {
    return SetConsoleWindowInfo(m_conout, TRUE, &window) != FALSE;
}

void Win32ConsoleBuffer::read(const SmallRect &region, CHAR_INFO *cells) const {
    static const bool largeReads = IsWindows8OrGreater();
    const int width = region.width();
    ASSERT(region.Left >= 0 && region.Top >= 0 && width > 0 && region.height() > 0);
    // Win7's console RPC limits the payload. A clipped read can crash its caller.
    const int step = largeReads ? region.height() : std::max(1, 2500 / width);
    for (int row = region.Top; row <= region.Bottom; row += step) {
        const SmallRect part(region.Left, SHORT(row), SHORT(width),
                             SHORT(std::min(step, region.Bottom + 1 - row)));
        const Coord size = bufferSize();
        ASSERT(part.Right < size.X && part.Bottom < size.Y);
        SmallRect actual = part;
        ASSERT(ReadConsoleOutputW(m_conout, cells, part.size(), {}, &actual) && actual == part);
        cells += part.height() * width;
    }
}
