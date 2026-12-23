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

#include "Win32Console.h"
#include "../shared/WinptyAssert.h"

Win32Console::Win32Console() : m_hwnd(GetConsoleWindow()) {
    ASSERT(m_hwnd);
}

void Win32Console::setTitle(LPCWSTR title) {
    ASSERT(SetConsoleTitleW(title));
}

void Win32Console::setFrozen(bool frozen) {
    if (frozen == m_frozen) return;
    // Select All holds the buffer still across Win7's short reads.
    // Mark moves the cursor on old consoles and is only used at startup.
    constexpr WPARAM mark = 0xFFF2, selectAll = 0xFFF5;
    if (frozen) {
        SendMessageW(m_hwnd, WM_SYSCOMMAND, m_freezeUsesMark ? mark : selectAll, 0);
    } else {
        SendMessageW(m_hwnd, WM_CHAR, VK_ESCAPE, 0x00010001);
    }
    m_frozen = frozen;
}
