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

#include "Terminal.h"
#include "NamedPipe.h"
#include <algorithm>
#include <cstring>

namespace {
// Console colors are BGRI. The VT palette numbers use RGBI.
int palette(int color) {
    return (color & 10) | ((color & 1) << 2) | ((color & 4) >> 2);
}

void setColor(std::string &bytes, WORD attributes) {
    const int fg = palette(attributes);
    const int bg = palette(attributes >> 4);
    bytes += "\x1b[0;";
    bytes += std::to_string((fg & 8 ? 90 : 30) + (fg & 7));
    bytes += ';';
    bytes += std::to_string((bg & 8 ? 100 : 40) + (bg & 7));
    if (attributes & COMMON_LVB_REVERSE_VIDEO) bytes += ";7";
    if (attributes & COMMON_LVB_UNDERSCORE) bytes += ";4";
    bytes += 'm';
}

int used(const CHAR_INFO *cells, int width) {
    while (width > 0 && cells[width - 1].Char.UnicodeChar == L' ' &&
           cells[width - 1].Attributes == 7) --width;
    return width;
}

int unitWidth(const CHAR_INFO *cell, int remaining) {
    return remaining >= 2 && (cell->Attributes & COMMON_LVB_LEADING_BYTE) &&
           (cell[1].Attributes & COMMON_LVB_TRAILING_BYTE) &&
           cell->Char.UnicodeChar == cell[1].Char.UnicodeChar ? 2 : 1;
}

// A surrogate pair can occupy four cells when both halves are double-width.
int appendCharacter(std::string &bytes, const CHAR_INFO *cell, int remaining) {
    int count = unitWidth(cell, remaining);
    wchar_t units[2] = {cell->Char.UnicodeChar, 0};
    int length = 1;
    if (IS_HIGH_SURROGATE(units[0]) && remaining > count &&
        IS_LOW_SURROGATE(cell[count].Char.UnicodeChar)) {
        units[length++] = cell[count].Char.UnicodeChar;
        count += unitWidth(cell + count, remaining - count);
    } else if (IS_LOW_SURROGATE(units[0]) || IS_HIGH_SURROGATE(units[0]) ||
               units[0] < 0x20 || (units[0] >= 0x7f && units[0] <= 0x9f)) {
        // A control in a screen cell is data. Never execute it as VT.
        units[0] = units[0] == 0 ? L' ' : L'\ufffd';
    }
    if (units[0] < 0x80) {
        bytes += char(units[0]);
    } else {
        char utf8[4];
        const int n = WideCharToMultiByte(CP_UTF8, WC_ERR_INVALID_CHARS,
                                          units, length, utf8, sizeof(utf8),
                                          nullptr, nullptr);
        if (n) bytes.append(utf8, n);
        else bytes += "\xef\xbf\xbd";
    }
    return count;
}
} // namespace

void Terminal::reset() {
    if (m_openRow >= 0) m_bytes += "\x1b[H\r\n";
    m_openRow = -1;
    m_bytes += "\x1b[0m\x1b[H\x1b[2J";
    m_cursor = {0, 0};
    m_atTextEnd = false;
}

void Terminal::resized(Coord previous) {
    // Anchor the resized screen before moving down. When the console
    // cursor was outside the viewport, use the last row we wrote so
    // stripping cursor commands still leaves the intervening newlines.
    const bool offscreen = previous.X < 0;
    if (offscreen) previous = {0, m_cursor.Y};
    m_cursor = {-1, -1};
    m_atTextEnd = false;
    if (previous.Y >= 0) move(previous);
    // The anchor sets the row only. A redraw on that row still needs
    // a carriage return to overwrite the open line in cleaned output.
    if (offscreen) m_cursor.X = -1;
}

void Terminal::move(Coord target) {
    if (target == m_cursor) return;
    m_atTextEnd = false;
    if (m_cursor.Y >= 0 && target.Y > m_cursor.Y) {
        // Absolute positioning alone would join rows in the cleaned output.
        for (int y = m_cursor.Y; y < target.Y; ++y) m_bytes += "\r\n";
        m_openRow = -1;
        m_cursor = {0, target.Y};
        if (target == m_cursor) return;
    }
    if (target.X == 0 && target.Y == m_cursor.Y) {
        m_bytes += '\r';
    } else {
        m_bytes += "\x1b[";
        m_bytes += std::to_string(target.Y + 1);
        m_bytes += ';';
        m_bytes += std::to_string(target.X + 1);
        m_bytes += 'H';
    }
    m_cursor = target;
}

void Terminal::scroll(int rows) {
    const Coord bottom{0, SHORT(rows - 1)};
    if (m_cursor.Y != bottom.Y) move(bottom);
    m_bytes += "\r\n";
    m_openRow = -1;
    m_cursor = bottom;
    m_atTextEnd = false;
    flush();
}

void Terminal::line(int row, const CHAR_INFO *cells, int width, int cursorColumn,
                    const CHAR_INFO *oldCells, int oldWidth) {
    const int previous = used(oldCells, oldWidth);
    const int content = used(cells, width);
    // Keep a prompt's trailing space in the output stream.
    const int end = content ? std::max(content, cursorColumn) : 0;
    if (!previous && !end) return;
    int start = 0;
    // Only printable single-cell ASCII has the same prefix width in
    // both terminals. Redraw other prefixes, including partial pairs.
    if (previous && m_atTextEnd && m_cursor.Y == row && m_cursor.X >= previous &&
        m_cursor.X < end && m_cursor.X <= oldWidth &&
        std::all_of(cells, cells + m_cursor.X, [](const CHAR_INFO &cell) {
            const auto c = cell.Char.UnicodeChar;
            return c >= 0x20 && c < 0x7f &&
                   !(cell.Attributes & (COMMON_LVB_LEADING_BYTE | COMMON_LVB_TRAILING_BYTE));
        }) &&
        std::memcmp(cells, oldCells, m_cursor.X * sizeof(CHAR_INFO)) == 0) {
        start = m_cursor.X;
    } else {
        // The cursor can move up before a redraw. End the old line at
        // the top of the screen so the line feed cannot scroll it.
        if (m_openRow >= 0 && row != m_openRow && row <= m_cursor.Y) {
            m_bytes += "\x1b[H\r\n";
            m_cursor = {-1, -1};
        }
        move({0, SHORT(row)});
        if (previous) m_bytes += "\x1b[2K";
    }
    int color = -1;
    int maxColumns = start;
    bool ascii = true;
    for (int i = start; i < content;) {
        const WORD attributes = cells[i].Attributes &
            (0xff | COMMON_LVB_REVERSE_VIDEO | COMMON_LVB_UNDERSCORE);
        if (attributes != color) {
            setColor(m_bytes, attributes);
            color = attributes;
        }
        // A different glyph width in Live must not spill into the next row.
        if (ascii && cells[i].Char.UnicodeChar >= 0x80) {
            m_bytes += "\x1b[?7l";
            ascii = false;
        }
        maxColumns += cells[i].Char.UnicodeChar >= 0x80 ? 2 : 1;
        i += appendCharacter(m_bytes, cells + i, content - i);
    }
    if (color != -1) m_bytes += "\x1b[0m";
    // Styled padding would reflow as text after the cursor moves away.
    // With wrapping off, an extra space would overwrite the last glyph.
    const int padding = end - std::max(start, content);
    m_bytes.append(std::min(padding, std::max(0, width - maxColumns)), ' ');
    if (!ascii) m_bytes += "\x1b[?7h";
    m_openRow = end ? row : -1;
    m_atTextEnd = ascii;
    m_cursor = {SHORT(ascii ? end : -1), SHORT(row)};
    flush();
}

void Terminal::cursor(Coord position, bool visible) {
    if (position.X >= 0) move(position);
    if (visible != m_visible) {
        m_bytes += visible ? "\x1b[?25h" : "\x1b[?25l";
        m_visible = visible;
    }
    flush();
}

void Terminal::flush() {
    if (m_bytes.empty()) return;
    m_output.write(m_bytes.data(), m_bytes.size());
    m_bytes.clear();
}
