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

#include "ConsoleInput.h"

#include <cstdint>
#include <cstring>
#include <vector>

#include "../shared/WinptyAssert.h"

namespace {

// src/term/keys.rs sends one fixed record per key, including in a burst.
// Text and emulator replies carry a byte length and literal UTF-8.
constexpr uint8_t Text = 1, Key = 2, Reply = 3;
constexpr uint8_t Shift = 1, Alt = 2, Ctrl = 4, Enhanced = 8;

uint32_t read32(const char *p) {
    uint32_t value;
    std::memcpy(&value, p, sizeof(value));
    return value;
}

class Events {
    HANDLE m_conin;
    // A single Win7 console RPC must fit in 32 KiB.
    INPUT_RECORD m_records[1024];
    DWORD m_used = 0;

    void add(WORD vk, wchar_t ch, DWORD state, BOOL down) {
        if (m_used == 1024) flush();
        auto &record = m_records[m_used++];
        record = {};
        record.EventType = KEY_EVENT;
        auto &event = record.Event.KeyEvent;
        event.bKeyDown = down;
        event.wRepeatCount = 1;
        event.wVirtualKeyCode = vk;
        event.wVirtualScanCode = static_cast<WORD>(MapVirtualKeyW(vk, MAPVK_VK_TO_VSC));
        event.uChar.UnicodeChar = ch;
        event.dwControlKeyState = state;
    }

    void press(WORD vk, DWORD state, wchar_t first, wchar_t second = 0) {
        for (BOOL down : {TRUE, FALSE}) {
            add(vk, first, state, down);
            if (second) add(vk, second, state, down);
        }
    }

public:
    explicit Events(HANDLE conin) : m_conin(conin) {}

    void flush() {
        for (DWORD offset = 0; offset < m_used;) {
            DWORD written = 0;
            ASSERT(WriteConsoleInputW(m_conin, m_records + offset, m_used - offset, &written));
            ASSERT(written > 0 && written <= m_used - offset);
            offset += written;
        }
        m_used = 0;
    }

    void key(WORD vk, uint8_t flags, uint32_t ch) {
        ASSERT((flags & ~0xf) == 0 && vk != 0xff);
        ASSERT(ch <= 0x10ffff && (ch < 0xd800 || ch > 0xdfff));
        if (vk == 'C' && flags == Ctrl && ch == 3) {
            DWORD mode = 0;
            ASSERT(GetConsoleMode(m_conin, &mode));
            if (mode & ENABLE_PROCESSED_INPUT) {
                flush();
                ASSERT(GenerateConsoleCtrlEvent(CTRL_C_EVENT, 0));
                return;
            }
        }
        DWORD state = 0;
        if (flags & Ctrl) add(VK_CONTROL, 0, state |= LEFT_CTRL_PRESSED, TRUE);
        if (flags & Alt) add(VK_MENU, 0, state |= LEFT_ALT_PRESSED, TRUE);
        if (flags & Shift) add(VK_SHIFT, 0, state |= SHIFT_PRESSED, TRUE);
        if (flags & Enhanced) state |= ENHANCED_KEY;
        if (ch <= 0xffff) {
            press(vk, state, static_cast<wchar_t>(ch));
        } else {
            press(vk, state, static_cast<wchar_t>(0xd800 + ((ch - 0x10000) >> 10)),
                             static_cast<wchar_t>(0xdc00 + (ch & 0x3ff)));
        }
        state &= ~ENHANCED_KEY;
        if (flags & Shift) add(VK_SHIFT, 0, state &= ~SHIFT_PRESSED, FALSE);
        if (flags & Alt) add(VK_MENU, 0, state &= ~LEFT_ALT_PRESSED, FALSE);
        if (flags & Ctrl) add(VK_CONTROL, 0, state &= ~LEFT_CTRL_PRESSED, FALSE);
    }

    void text(const char *bytes, int length) {
        std::vector<wchar_t> units(length);
        const int count = MultiByteToWideChar(CP_UTF8, MB_ERR_INVALID_CHARS,
            bytes, length, units.data(), length);
        ASSERT(count > 0);
        for (int i = 0; i < count; ++i) {
            const wchar_t ch = units[i];
            if (IS_HIGH_SURROGATE(ch)) {
                ASSERT(i + 1 < count && IS_LOW_SURROGATE(units[i + 1]));
                press(0, 0, ch, units[++i]);
            } else {
                const SHORT scan = VkKeyScanW(ch);
                press(scan == -1 ? 0 : LOBYTE(scan), 0, ch);
            }
        }
    }
};

} // namespace

ConsoleInput::ConsoleInput(HANDLE conin) : m_conin(conin) {
    DWORD mode = 0;
    ASSERT(GetConsoleMode(conin, &mode));
    ASSERT(SetConsoleMode(conin, mode | ENABLE_EXTENDED_FLAGS |
        ENABLE_INSERT_MODE | ENABLE_QUICK_EDIT_MODE));
}

void ConsoleInput::writeInput(const std::string &input) {
    m_pending.append(input);
    Events events(m_conin);
    size_t offset = 0;
    while (offset < m_pending.size()) {
        const char *p = m_pending.data() + offset;
        const size_t left = m_pending.size() - offset;
        const uint8_t tag = p[0];
        if (tag == Key) {
            if (left < 7) break;
            events.key(static_cast<uint8_t>(p[1]), static_cast<uint8_t>(p[2]), read32(p + 3));
            offset += 7;
        } else {
            ASSERT(tag == Text || tag == Reply);
            if (left < 5) break;
            const auto len = read32(p + 1);
            ASSERT(len > 0 && len <= (tag == Text ? 16u << 10 : 1u << 20));
            if (left - 5 < len) break;
            events.text(p + 5, static_cast<int>(len));
            offset += 5 + len;
        }
    }
    events.flush();
    m_pending.erase(0, offset);
}

void ConsoleInput::finish() const {
    ASSERT(m_pending.empty());
}
