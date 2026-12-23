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
#include <windows.h>

class Win32Console {
public:
    Win32Console();
    void setTitle(LPCWSTR title);
    void setFreezeUsesMark(bool useMark) { m_freezeUsesMark = useMark; }
    void setNewW10(bool isNewW10) { m_isNewW10 = isNewW10; }
    bool isNewW10() const { return m_isNewW10; }
    void setFrozen(bool frozen);
    bool frozen() const { return m_frozen; }

    class FreezeGuard {
    public:
        explicit FreezeGuard(Win32Console &console) : m_console(console) {
            m_console.setFrozen(true);
        }
        ~FreezeGuard() { m_console.setFrozen(false); }
        FreezeGuard(const FreezeGuard &) = delete;
        FreezeGuard &operator=(const FreezeGuard &) = delete;
    private:
        Win32Console &m_console;
    };

private:
    HWND m_hwnd;
    bool m_frozen = false;
    bool m_freezeUsesMark = false;
    bool m_isNewW10 = false;
};
