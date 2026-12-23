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

#include "Scraper.h"
#include "ConsoleFont.h"
#include "Win32Console.h"
#include "../shared/WinptyAssert.h"
#include <algorithm>
#include <cstring>
#include <utility>

namespace {
// Each of the two snapshots can hold half of the 16 MiB cell budget.
constexpr int maxCells = 8 * 1024 * 1024 / sizeof(CHAR_INFO);
int historyRows(int width) {
    return std::min(16384, maxCells / width);
}

bool sameRow(const CHAR_INFO *a, const CHAR_INFO *b, int width) {
    return std::memcmp(a, b, width * sizeof(CHAR_INFO)) == 0;
}

bool blank(const CHAR_INFO *cells, int width) {
    for (int i = 0; i < width; ++i) {
        if (cells[i].Char.UnicodeChar != L' ' || cells[i].Attributes != 7) return false;
    }
    return true;
}

// Shrink the viewport before changing the buffer and keep the cursor in view.
int windowTop(const ConsoleScreenBufferInfo &info, int height) {
    const int limit = info.dwSize.Y - height;
    int top = std::min<int>(info.srWindow.Top, limit);
    const int y = info.dwCursorPosition.Y;
    if (y >= info.srWindow.Top && y <= info.srWindow.Bottom) {
        top = std::clamp(top, y - height + 1, y);
    }
    return top;
}
} // namespace

Scraper::Scraper(Win32Console &console, Win32ConsoleBuffer &buffer,
                 std::unique_ptr<Terminal> terminal, Coord initialSize)
    : m_console(console), m_terminal(std::move(terminal)) {
    ASSERT(SetConsoleTextAttribute(buffer.conout(), 7));
    ConsoleScreenBufferInfo info{};
    resizeWindow(buffer, initialSize, info);
    buffer.setCursorPosition({0, 0});
    m_resized = false;
}

void Scraper::resizeWindow(Win32ConsoleBuffer &buffer, Coord size, ConsoleScreenBufferInfo &info) {
    info = buffer.bufferInfo();
    if (size == m_size && info.matchesSize(size)) return;
    if (size.X <= 0 || size.Y <= 0 || size.Y > historyRows(size.X)) return;
    const bool ownBuffer = !m_size.X ||
        (info.dwSize.X == m_size.X && info.dwSize.Y == historyRows(m_size.X));
    // Selecting a font or resizing a buffer while frozen can hang conhost.
    if (size.X != m_size.X) setSmallFont(buffer.conout(), size.X, m_console.isNewW10());
    const auto largest = GetLargestConsoleWindowSize(buffer.conout());
    info = buffer.bufferInfo();
    if (size.X <= largest.X && size.Y <= largest.Y) {
        const int h = std::min<int>(info.windowRect().height(), size.Y);
        const auto w = std::min(info.windowRect().width(), size.X);
        const SmallRect temporary(0, SHORT(windowTop(info, h)), w, SHORT(h));
        if (buffer.moveWindow(temporary)) {
            int target = ownBuffer ? historyRows(size.X) :
                std::clamp<int>(info.dwSize.Y, size.Y, historyRows(size.X));
            // Some Win7 consoles have less space available for scrollback.
            while (!buffer.resizeBuffer({size.X, SHORT(target)}) && target > size.Y) {
                target = std::max<int>(size.Y, target / 2);
            }
            info = buffer.bufferInfo();
            if (info.dwSize.X == size.X && info.dwSize.Y >= size.Y) {
                const int top = windowTop(info, size.Y);
                buffer.moveWindow({0, SHORT(top), size.X, size.Y});
            }
            info = buffer.bufferInfo();
        }
    }
    m_size = info.windowRect().size();
    m_resized = true;
}

const CHAR_INFO *Scraper::Snapshot::row(int y) const {
    ASSERT(y >= first && y < top + height);
    return cells.data() + (y - first) * width;
}

void Scraper::Snapshot::readGeometry(const Win32ConsoleBuffer &source,
                                     ConsoleScreenBufferInfo &info, Coord size) {
    info = source.bufferInfo();
    buffer = info.dwSize;
    const auto window = info.windowRect();
    left = window.Left;
    top = window.Top;
    width = std::min<int>(window.width(), size.X);
    height = std::min<int>(window.height(), size.Y);
    ASSERT(width > 0 && width <= MAX_CONSOLE_WIDTH && height > 0 &&
           height <= MAX_CONSOLE_HEIGHT && height <= historyRows(width));
    CONSOLE_CURSOR_INFO caret{};
    ASSERT(GetConsoleCursorInfo(source.conout(), &caret));
    cursor = {SHORT(info.dwCursorPosition.X - left), SHORT(info.dwCursorPosition.Y - top)};
    if (cursor.X < 0 || cursor.X >= width || cursor.Y < 0 || cursor.Y >= height) {
        cursor = {-1, -1};
    }
    visible = caret.bVisible && cursor.X >= 0;

    // A line feed at a shorter application's bottom cannot scroll Live.
    fullHeight = height == size.Y;
}

// Returns whether earlier rows would still fit in this snapshot.
bool Scraper::Snapshot::readRows(const Win32ConsoleBuffer &source, int start) {
    const int bottom = top + height;
    const int earliest = std::max(0, bottom - historyRows(width));
    first = std::max(start, earliest);
    ASSERT(first <= top);
    const int count = (bottom - first) * width;
    ASSERT(count > 0 && count <= maxCells);
    if (size_t(count) > cells.capacity()) {
        std::vector<CHAR_INFO>().swap(cells);
    }
    cells.resize(count);
    source.read({SHORT(left), SHORT(first), SHORT(width), SHORT(bottom - first)},
                cells.data());
    return first > earliest;
}

bool Scraper::Frame::compatible(const Frame &other) const {
    return buffer == other.buffer && width == other.width &&
           height == other.height && left == other.left;
}

void Scraper::Frame::captureWithHistory(const Win32ConsoleBuffer &source,
                                        const Frame &previous, bool resized) {
    const bool continuous = !resized && compatible(previous) && fullHeight;
    int start = continuous ? std::min(top, previous.top) : top;
    if (!previous.width && !resized && fullHeight) start = 0;
    // At the bottom the buffer itself may shift. Keep one viewport of
    // history as evidence even across otherwise unchanged samples.
    if (fullHeight && top + height == buffer.Y) start -= height;
    const bool canExtend = readRows(source, start);
    if (continuous && canExtend) {
        const int earlier = extendedStart(previous);
        if (earlier < first) readRows(source, earlier);
    }
}

int Scraper::Frame::extendedStart(const Frame &previous) const {
    if (!canShift(previous)) return first;
    const int limit = std::max(0, first - 2048);
    if (historyChanged(previous)) return limit;
    // A run of identical rows can hide a shift in the short sample.
    if (previous.first < first &&
        (top > previous.top || !sameRow(row(top), previous.row(top), height * width))) {
        return std::max(previous.first, limit);
    }
    return first;
}

bool Scraper::Frame::canShift(const Frame &previous) const {
    return top + height == buffer.Y && height >= 3 &&
           top >= previous.top && previous.top >= first;
}

// The first move to the bottom can also shift the buffer, even with
// zero history. Once stationary, only changed history warrants a search.
bool Scraper::Frame::historyChanged(const Frame &previous) const {
    const int start = std::max(first, previous.first);
    const int count = previous.top - start + (top > previous.top ? height - 1 : 0);
    return count && !sameRow(row(start), previous.row(start), count * width);
}

// Search backwards from the last finished row. This puts the viewport
// first and the older history last. KMP compares a linear number of rows
// even when a single edit interrupts thousands of identical lines.
int Scraper::Frame::findViewport(const Frame &previous) const {
    const int rows = height - 1;
    const int last = previous.top + rows - 1;
    const int length = std::min(last - previous.first + 1, last - first);
    if (length < rows) return -1;

    std::vector<int> border(length);
    auto extend = [&](int count, const CHAR_INFO *line) {
        while (!sameRow(previous.row(last - count), line, width)) {
            if (!count) return 0;
            count = border[count - 1];
        }
        return count + 1;
    };
    for (int i = 1; i < length; ++i) {
        border[i] = extend(border[i - 1], previous.row(last - i));
    }

    int match = -1;
    int count = 0;
    for (int y = last - 1; y >= first; --y) {
        count = extend(count, row(y));
        if (count == length) {
            if (match != -1) return -1;
            match = y + count - rows;
            count = border[count - 1];
        }
    }
    // A shorter match is valid only at the start of the current sample.
    // Its longest proper border may contain another complete viewport.
    if (count < rows) return match;
    if (match != -1 || border[count - 1] >= rows) return -1;
    return first + count - rows;
}

// A match alone can be an old copy with one line edited. Check whether
// a row left its source and appeared at a different destination. Follow
// the displacement through runs of equal rows to check both ends.
bool Scraper::Frame::hasMotion(const Frame &previous, int y) const {
    const int step = previous.top - y;
    const int overlap = std::min(previous.top - previous.first, y - first);
    const int start = std::max(previous.first, y - overlap);
    const int end = y + height - 1;
    auto changes = [&](int from, int to, int stride) {
        int count = 0;
        for (int i = from; i < to && count < 2; i += stride) {
            if (!sameRow(row(i), previous.row(i), width)) ++count;
        }
        return count;
    };
    if (start >= end) {
        // An unseen copy can match the whole prefix. A single history
        // edit needs more evidence than a change to the title row.
        const int history = std::min(height, previous.top - previous.first);
        if (overlap < history) return false;
        const int moved = changes(previous.top - history, previous.top, 1);
        return moved > 1 || (moved == 1 && changes(previous.top, end + step, 1) > 1);
    }
    for (int dest = start; dest < end && dest < start + step; ++dest) {
        if (changes(dest, end + step, step) > 1) return true;
    }
    return false;
}

int Scraper::Frame::scrollFrom(const Frame &previous) const {
    if (!fullHeight) return 0;
    if (!previous.width) return top - first;
    const int distance = top - previous.top;
    if (!canShift(previous) || !historyChanged(previous)) return distance;
    const int y = findViewport(previous);
    if (y < 0 || !hasMotion(previous, y)) return distance;
    return top - y;
}

bool Scraper::Frame::stableResize(const Frame &previous) const {
    if (top || previous.top || left || previous.left || !previous.width) return false;
    // Live may wrap blank cells or scroll to keep its last cursor in view.
    if ((width < previous.width && (previous.cursor.X < 0 || previous.cursor.X >= width)) ||
        (height < previous.height && (previous.cursor.Y < 0 || previous.cursor.Y >= height))) {
        return false;
    }
    // A row that may have wrapped can move every subsequent row in Live.
    const int limit = std::min(width, previous.width) - 1;
    for (int y = 0; y < previous.height; ++y) {
        const int from = y < height ? limit : 0;
        const auto *line = previous.row(y);
        if (!blank(line + from, previous.width - from)) return false;
        // Live can use two columns for a single native cell. Its width
        // may change even when an app keeps the same narrow viewport.
        int extra = 0;
        for (int x = 0; x < from; ++x) {
            if (line[x].Char.UnicodeChar >= 0x80) ++extra;
            if (x + extra >= limit && !blank(line + x, 1)) return false;
        }
    }
    return true;
}

void Scraper::Frame::render(Terminal &output, const Frame &old, bool resized) const {
    const bool compare = resized ? stableResize(old) :
        compatible(old) && top >= old.top && old.top >= first &&
        (fullHeight || top == old.top);
    if (old.width && !compare) output.reset();
    if (resized && compare) output.resized(old.cursor);
    const int scroll = !resized && (compare || !old.width) ? scrollFrom(old) : 0;
    for (int y = top - scroll; y < top + height; ++y) {
        const int index = y - (top - scroll);
        const auto *line = row(y);
        const bool pushed = index >= height;
        const auto *prior = compare && !pushed && index < old.height
            ? old.row(old.top + index) : nullptr;
        if (prior) {
            const int common = std::min(old.width, width);
            if (sameRow(line, prior, common) &&
                blank(line + common, width - common) &&
                blank(prior + common, old.width - common)) continue;
        }
        if (pushed) output.scroll(height);
        const int column = y == top + cursor.Y ? cursor.X : -1;
        output.line(std::min(index, height - 1), line, width,
                    column, prior, prior ? old.width : 0);
    }
    output.cursor(cursor, visible);
}

void Scraper::Frame::advance(Frame &previous, bool resized) {
    // A short sample must not erase evidence of an earlier copy, even
    // just before reaching the bottom. Retain history for comparison
    // while the shared rows above the viewport agree.
    if (!resized && fullHeight && previous.fullHeight && compatible(previous) &&
        top == previous.top && previous.first < first &&
        sameRow(row(first), previous.row(first), (top - first) * width)) {
        std::copy_n(row(top), height * width,
                    previous.cells.data() + (top - previous.first) * width);
        previous.cursor = cursor;
        previous.visible = visible;
        return;
    }
    std::swap(*this, previous);
}

void Scraper::scrapeBuffer(Win32ConsoleBuffer &buffer, ConsoleScreenBufferInfo &info) {
    {
        Win32Console::FreezeGuard guard(m_console);
        m_current.readGeometry(buffer, info, m_size);
        m_current.captureWithHistory(buffer, m_previous, m_resized);
    }
    m_current.render(*m_terminal, m_previous, m_resized);
    m_current.advance(m_previous, m_resized);
    m_resized = false;
}
