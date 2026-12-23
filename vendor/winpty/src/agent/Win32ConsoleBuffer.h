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

#pragma once
#include <memory>
#include "SmallRect.h"

struct ConsoleScreenBufferInfo : CONSOLE_SCREEN_BUFFER_INFO {
    Coord bufferSize() const { return dwSize; }
    SmallRect windowRect() const { return srWindow; }
    bool matchesSize(Coord size) const {
        // Vertical history is independent of the viewport. Horizontal
        // overflow would hide output before the console wraps a line.
        return dwSize.X == size.X && windowRect().size() == size;
    }
    Coord cursorPosition() const { return dwCursorPosition; }
};

class Win32ConsoleBuffer {
public:
    static std::unique_ptr<Win32ConsoleBuffer> openConout();
    ~Win32ConsoleBuffer() {
        if (m_conout != INVALID_HANDLE_VALUE) CloseHandle(m_conout);
    }
    Win32ConsoleBuffer(const Win32ConsoleBuffer &) = delete;
    Win32ConsoleBuffer &operator=(const Win32ConsoleBuffer &) = delete;

    HANDLE conout() const { return m_conout; }
    ConsoleScreenBufferInfo bufferInfo() const;
    Coord bufferSize() const { return bufferInfo().bufferSize(); }
    Coord cursorPosition() const { return bufferInfo().cursorPosition(); }
    void setCursorPosition(Coord position);
    bool resizeBuffer(Coord size);
    bool moveWindow(const SmallRect &window);
    void read(const SmallRect &region, CHAR_INFO *cells) const;

private:
    Win32ConsoleBuffer() = default;
    HANDLE m_conout = INVALID_HANDLE_VALUE;
};
