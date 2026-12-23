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
#include "Terminal.h"
#include "Win32ConsoleBuffer.h"
#include <memory>
#include <vector>

class Win32Console;

constexpr int MAX_CONSOLE_WIDTH = 2500;
constexpr int MAX_CONSOLE_HEIGHT = 2000;

class Scraper {
public:
    Scraper(Win32Console &console, Win32ConsoleBuffer &buffer,
            std::unique_ptr<Terminal> terminal, Coord initialSize);
    void resizeWindow(Win32ConsoleBuffer &buffer, Coord size, ConsoleScreenBufferInfo &info);
    void scrapeBuffer(Win32ConsoleBuffer &buffer, ConsoleScreenBufferInfo &info);

    struct Snapshot {
        Coord buffer{};
        Coord cursor{-1, -1};
        bool visible = false;
        bool fullHeight = true;
        int first = 0, left = 0, top = 0, width = 0, height = 0;
        std::vector<CHAR_INFO> cells;

        const CHAR_INFO *row(int y) const;
        void readGeometry(const Win32ConsoleBuffer &source, ConsoleScreenBufferInfo &info,
                          Coord size);
        bool readRows(const Win32ConsoleBuffer &source, int start);
    };

    struct Frame : Snapshot {
        void captureWithHistory(const Win32ConsoleBuffer &source, const Frame &previous,
                                bool resized);
        int extendedStart(const Frame &previous) const;
        void advance(Frame &previous, bool resized);
        void render(Terminal &output, const Frame &previous, bool resized) const;
    private:
        bool compatible(const Frame &other) const;
        bool canShift(const Frame &previous) const;
        bool historyChanged(const Frame &previous) const;
        int findViewport(const Frame &previous) const;
        bool hasMotion(const Frame &previous, int y) const;
        int scrollFrom(const Frame &previous) const;
        bool stableResize(const Frame &previous) const;
    };

private:
    Win32Console &m_console;
    std::unique_ptr<Terminal> m_terminal;
    Coord m_size{};
    Frame m_previous, m_current;
    bool m_resized = false;
};
