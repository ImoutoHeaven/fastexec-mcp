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
#include "Scraper.h"
#include <algorithm>
#include <cstring>

namespace FrameComparison {
using Snapshot = Scraper::Snapshot;

inline bool sameRow(const CHAR_INFO *a, const CHAR_INFO *b, int width) {
    return std::memcmp(a, b, width * sizeof(CHAR_INFO)) == 0;
}

inline bool blank(const CHAR_INFO *cells, int width) {
    for (int i = 0; i < width; ++i) {
        if (cells[i].Char.UnicodeChar != L' ' || cells[i].Attributes != 7) return false;
    }
    return true;
}

inline bool compatible(const Snapshot &current, const Snapshot &other) {
    return current.buffer == other.buffer && current.width == other.width &&
           current.height == other.height && current.left == other.left;
}

inline bool canShift(const Snapshot &current, const Snapshot &previous) {
    return current.top + current.height == current.buffer.Y && current.height >= 3 &&
           current.top >= previous.top && previous.top >= current.first;
}

// The first move to the bottom can also shift the buffer, even with
// zero history. Once stationary, only changed history warrants a search.
inline bool historyChanged(const Snapshot &current, const Snapshot &previous) {
    const int start = std::max(current.first, previous.first);
    const int count = previous.top - start + (current.top > previous.top ? current.height - 1 : 0);
    return count && !sameRow(current.row(start), previous.row(start), count * current.width);
}

// Search backwards from the last finished row. This puts the viewport
// first and the older history last. KMP compares a linear number of rows
// even when a single edit interrupts thousands of identical lines.
inline int findViewport(const Snapshot &current, const Snapshot &previous) {
    const int rows = current.height - 1;
    const int last = previous.top + rows - 1;
    const int length = std::min(last - previous.first + 1, last - current.first);
    if (length < rows) return -1;

    std::vector<int> border(length);
    auto extend = [&](int count, const CHAR_INFO *line) {
        while (!sameRow(previous.row(last - count), line, current.width)) {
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
    for (int y = last - 1; y >= current.first; --y) {
        count = extend(count, current.row(y));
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
    return current.first + count - rows;
}

// A match alone can be an old copy with one line edited. Check whether
// a row left its source and appeared at a different destination. Follow
// the displacement through runs of equal rows to check both ends.
inline bool hasMotion(const Snapshot &current, const Snapshot &previous, int y) {
    const int step = previous.top - y;
    const int overlap = std::min(previous.top - previous.first, y - current.first);
    const int start = std::max(previous.first, y - overlap);
    const int end = y + current.height - 1;
    auto changes = [&](int from, int to, int stride) {
        int count = 0;
        for (int i = from; i < to && count < 2; i += stride) {
            if (!sameRow(current.row(i), previous.row(i), current.width)) ++count;
        }
        return count;
    };
    if (start >= end) {
        // An unseen copy can match the whole prefix. A single history
        // edit needs more evidence than a change to the title row.
        const int history = std::min(current.height, previous.top - previous.first);
        if (overlap < history) return false;
        const int moved = changes(previous.top - history, previous.top, 1);
        return moved > 1 || (moved == 1 && changes(previous.top, end + step, 1) > 1);
    }
    for (int dest = start; dest < end && dest < start + step; ++dest) {
        if (changes(dest, end + step, step) > 1) return true;
    }
    return false;
}

inline int scrollFrom(const Snapshot &current, const Snapshot &previous) {
    if (!current.fullHeight) return 0;
    if (!previous.width) return current.top - current.first;
    const int distance = current.top - previous.top;
    if (!canShift(current, previous) || !historyChanged(current, previous)) return distance;
    const int y = findViewport(current, previous);
    if (y < 0 || !hasMotion(current, previous, y)) return distance;
    return current.top - y;
}

inline bool stableResize(const Snapshot &current, const Snapshot &previous) {
    if (current.top || previous.top || current.left || previous.left || !previous.width) return false;
    // Live may wrap blank cells or scroll to keep its last cursor in view.
    if ((current.width < previous.width && (previous.cursor.X < 0 || previous.cursor.X >= current.width)) ||
        (current.height < previous.height && (previous.cursor.Y < 0 || previous.cursor.Y >= current.height))) {
        return false;
    }
    // A row that may have wrapped can move every subsequent row in Live.
    const int limit = std::min(current.width, previous.width) - 1;
    for (int y = 0; y < previous.height; ++y) {
        const int from = y < current.height ? limit : 0;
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

inline Scraper::Frame::Change compare(const Snapshot &current, const Snapshot &old, bool resized) {
    const bool reuse = resized ? stableResize(current, old) :
        compatible(current, old) && current.top >= old.top && old.top >= current.first &&
        (current.fullHeight || current.top == old.top);
    const int scroll = !resized && (reuse || !old.width) ? scrollFrom(current, old) : 0;
    return {reuse, scroll};
}
} // namespace FrameComparison
