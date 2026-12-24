// Link the agent's snapshot comparison and VT encoder with an in-memory pipe.
#include "../src/agent/NamedPipe.h"
#include "../src/agent/FrameComparison.h"

#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <initializer_list>
#include <string_view>

static std::string bytes;
void NamedPipe::closePipe() {}
void NamedPipe::write(const void *data, size_t size) {
    bytes.append(static_cast<const char *>(data), size);
}

static void check(bool ok, int line) {
    if (ok) return;
    std::fprintf(stderr, "FAIL replay.cc line %d\n", line);
    std::exit(1);
}
#define CHECK(expr) check(!!(expr), __LINE__)

using Frame = Scraper::Frame;
static Frame frame(int top, std::initializer_list<std::wstring_view> rows, SHORT width = 16) {
    Frame f;
    f.buffer = {width, SHORT(rows.size())};
    f.top = top;
    f.height = f.buffer.Y - top;
    f.width = f.buffer.X;
    for (auto row : rows) {
        CHECK(row.size() <= size_t(f.width));
        for (int i = 0; i < f.width; ++i) {
            CHAR_INFO cell{};
            cell.Char.UnicodeChar = size_t(i) < row.size() ? row[i] : L' ';
            cell.Attributes = 7;
            f.cells.push_back(cell);
        }
    }
    return f;
}

static void blankRows(Terminal &out) {
    auto f = frame(0, {L"FIRST", L"", L"LAST", L""});
    f.cursor = {0, 3};
    f.visible = true;
    bytes.clear();
    f.render(out, {}, false);
    CHECK(bytes == "\x1b[0;37;40mFIRST\x1b[0m\r\n\r\n\x1b[0;37;40mLAST\x1b[0m\r\n");
    bytes.clear();
    f.render(out, f, false);
    CHECK(bytes.empty());
}

static void widenedLines(Terminal &out, bool inView) {
    auto old = frame(0, {L"FIRST", L"", L"", L"", L""}, 80);
    if (inView) old.cursor = {5, 0};
    old.visible = inView;
    old.render(out, {}, false);
    auto next = frame(0, {L"FIRST", L"", L"LAST", L"", L""}, 90);
    next.cursor = {0, 3};
    next.visible = inView;
    bytes.clear();
    next.render(out, old, true);
    const std::string start = inView ? "\x1b[1;6H" : "\x1b[1;1H";
    CHECK(bytes == start + "\r\n\r\n\x1b[0;37;40mLAST\x1b[0m\r\n");
}

static void widenedEdit(NamedPipe &pipe) {
    for (bool idle : {false, true}) {
        Terminal out(pipe);
        auto old = frame(0, {L"ONE", L"", L"", L"", L""}, 80);
        auto wide = frame(0, {L"ONE", L"", L"", L"", L""}, 90);
        auto edit = frame(0, {L"TWO", L"", L"", L"", L""}, 90);
        bytes.clear();
        old.render(out, {}, false);
        if (idle) wide.render(out, old, true);
        edit.render(out, idle ? wide : old, !idle);
        CHECK(bytes == "\x1b[0;37;40mONE\x1b[0m\x1b[?25l\x1b[1;1H"
                       "\r\x1b[2K\x1b[0;37;40mTWO\x1b[0m");
    }
}

static void indentation(Terminal &out) {
    auto first = frame(0, {L"FIRST", L"", L"", L""});
    first.cursor = {2, 2};
    first.visible = true;
    bytes.clear();
    first.render(out, {}, false);
    auto next = frame(0, {L"FIRST", L"", L"  LAST", L""});
    next.cursor = {0, 3};
    next.visible = true;
    next.render(out, first, false);
    CHECK(bytes == "\x1b[0;37;40mFIRST\x1b[0m\r\n\r\n\x1b[3;3H\r\x1b[0;37;40m  LAST\x1b[0m\r\n");

    auto left = frame(0, {L"FIRST"});
    left.cursor = {5, 0};
    left.render(out, {}, false);
    auto spaces = left;
    spaces.cursor.X = 8;
    spaces.render(out, left, false);
    auto right = frame(0, {L"FIRST   LAST"});
    right.cursor = {12, 0};
    bytes.clear();
    right.render(out, spaces, false);
    CHECK(bytes == "\r\x1b[2K\x1b[0;37;40mFIRST   LAST\x1b[0m");

    // A trailing space already emitted with a prompt must not repeat it.
    auto prompt = frame(0, {L"FIRST"});
    prompt.cursor = {8, 0};
    prompt.render(out, {}, false);
    bytes.clear();
    right.render(out, prompt, false);
    CHECK(bytes == "\x1b[0;37;40mLAST\x1b[0m");
}

// The only LF in this edit occurs at home. It ends the open output
// line without scrolling the screen or writing any other row.
static const std::string titleRedraw =
    "\x1b[H\r\n\x1b[1;1H\x1b[2K\x1b[0;37;40mTWO\x1b[0m";

static void upwardRedraw(NamedPipe &pipe) {
    for (Coord cursor : {Coord{7, 4}, Coord{0, 0}}) {
        Terminal out(pipe);
        auto old = frame(0, {L"ONE", L"B", L"C", L"D", L"FIXED42"});
        old.cursor = cursor;
        old.render(out, {}, false);
        auto next = frame(0, {L"TWO", L"B", L"C", L"D", L"FIXED42"});
        next.cursor = {3, 0};
        bytes.clear();
        next.render(out, old, false);
        CHECK(bytes == titleRedraw);
    }
}

static void history(Terminal &out) {
    // The previous viewport already occurred just above it in scrollback.
    auto old = frame(4, {L"ONE", L"FIXED42", L"C", L"D", L"ONE", L"FIXED42", L"C", L"D"});
    old.render(out, {}, false);
    bytes.clear();
    old.render(out, old, false);
    CHECK(bytes.empty());
    auto edit = frame(4, {L"ONE", L"FIXED42", L"C", L"D", L"TWO", L"FIXED42", L"C", L"D"});
    edit.render(out, old, false);
    CHECK(bytes == titleRedraw);

    // Editing across the viewport edge does not move an earlier copy.
    old = frame(5, {L"ONE", L"FIXED42", L"C", L"D", L"E",
                    L"ONE", L"FIXED42", L"C", L"D", L"E"}, 20);
    old.render(out, {}, false);
    bytes.clear();
    frame(5, {L"ONE", L"FIXED42", L"C", L"D", L"X",
              L"TWO", L"FIXED42", L"C", L"D", L"E"}, 20).render(out, old, false);
    CHECK(bytes == titleRedraw);

    // The second read can extend beyond the old snapshot.
    old.first = 1;
    old.top = 6;
    old.buffer.Y = 11;
    old.render(out, {}, false);
    bytes.clear();
    frame(6, {L"E", L"ONE", L"FIXED42", L"C", L"D", L"X",
              L"TWO", L"FIXED42", L"C", L"D", L"E"}, 20).render(out, old, false);
    CHECK(bytes == titleRedraw);

    // The earlier copy starts outside the old snapshot. Its visible
    // suffix still shows that this block did not move.
    old = frame(5, {L"FIXED42", L"C", L"D", L"E", L"f",
                    L"ONE", L"FIXED42", L"C", L"D", L"E"}, 20);
    old.first = 1;
    old.top = 6;
    old.buffer.Y = 11;
    old.render(out, {}, false);
    bytes.clear();
    frame(6, {L"ONE", L"FIXED42", L"C", L"D", L"E", L"X",
              L"TWO", L"FIXED42", L"C", L"D", L"E"}, 20).render(out, old, false);
    CHECK(bytes == titleRedraw);

    // An extended read finds an older copy outside the entire previous
    // sample, with no earlier rows to corroborate a shift.
    old = frame(5, {L"a", L"b", L"c", L"d", L"e",
                    L"ONE", L"FIXED42", L"C", L"D", L"E"}, 20);
    old.first = 4;
    old.top = 9;
    old.buffer.Y = 14;
    old.render(out, {}, false);
    bytes.clear();
    frame(9, {L"ONE", L"FIXED42", L"C", L"D", L"a", L"b", L"c", L"d", L"X",
              L"TWO", L"FIXED42", L"C", L"D", L"E"}, 20).render(out, old, false);
    CHECK(bytes == titleRedraw);

    // Moving the window one row to the bottom does not establish that
    // the buffer scrolled as well.
    auto brief = frame(0, {L"ONE", L"FIXED42", L"C", L"D", L"E"}, 20);
    brief.first = brief.top = 9;
    for (auto prior : {old, brief}) {
        prior.buffer.Y = 15;
        prior.render(out, {}, false);
        bytes.clear();
        frame(10, {L"ONE", L"FIXED42", L"C", L"D", L"a", L"b", L"c", L"d", L"e",
                   L"TWO", L"FIXED42", L"C", L"D", L"E", L"F"}, 20).render(out, prior, false);
        CHECK(bytes == titleRedraw + "\r\n\r\n\r\n\r\n\r\n\x1b[0;37;40mF\x1b[0m");
    }

    // A truncated prefix outside the old sample still cannot establish
    // motion. With a complete viewport of matching history a fast scroll
    // can move all of the old visible rows beyond the old sample.
    old.first = 10;
    old.top = 15;
    old.buffer.Y = 20;
    old.render(out, {}, false);
    bytes.clear();
    frame(15, {L"e", L"ONE", L"FIXED42", L"C", L"D", L"E", L"f", L"g", L"h", L"i",
               L"a", L"b", L"c", L"d", L"X", L"TWO", L"FIXED42", L"C", L"D", L"E"},
          20).render(out, old, false);
    CHECK(bytes == titleRedraw);

    old.render(out, {}, false);
    bytes.clear();
    frame(15, {L"a", L"b", L"c", L"d", L"e", L"ONE", L"FIXED42", L"C", L"D", L"E",
               L"F", L"G", L"H", L"I", L"J", L"K", L"L", L"M", L"N", L"O"},
          20).render(out, old, false);
    CHECK(bytes.find("FIXED42") == bytes.npos);
    CHECK(bytes.find('F') != bytes.npos && bytes.find('O') != bytes.npos);
    CHECK(std::count(bytes.begin(), bytes.end(), '\n') == 10);

    // The same block can be a stationary copy outside the previous sample.
    for (bool editTitle : {false, true}) {
        old.render(out, {}, false);
        bytes.clear();
        frame(15, {L"a", L"b", L"c", L"d", L"e", L"ONE", L"FIXED42", L"C", L"D", L"E",
                   L"a", L"b", L"c", L"d", L"X", editTitle ? L"TWO" : L"ONE", L"FIXED42",
                   L"C", L"D", L"E"}, 20).render(out, old, false);
        if (editTitle) CHECK(bytes == titleRedraw);
        else CHECK(bytes.empty());
    }

    // The history moved ten rows even though all visible rows still say X.
    old = frame(5, {L"a", L"b", L"c", L"d", L"e", L"X", L"X", L"X", L"X", L"X"}, 20);
    old.first = 10;
    old.top = 15;
    old.buffer.Y = 20;
    old.render(out, {}, false);
    bytes.clear();
    frame(15, {L"a", L"b", L"c", L"d", L"e", L"X", L"X", L"X", L"X", L"X",
               L"X", L"X", L"X", L"X", L"X", L"X", L"X", L"X", L"X", L"X"},
          20).render(out, old, false);
    CHECK(std::count(bytes.begin(), bytes.end(), '\n') == 10);
    CHECK(std::count(bytes.begin(), bytes.end(), 'X') == 10);

    // The last five history rows fit a four-row shift. The first
    // row of the extended read rules it out.
    old = frame(10, {L"p", L"a", L"ONE", L"FIXED42", L"C",
                     L"a", L"ONE", L"FIXED42", L"C", L"a",
                     L"ONE", L"FIXED42", L"C", L"D", L"E"}, 20);
    old.render(out, {}, false);
    bytes.clear();
    frame(10, {L"p", L"a", L"ONE", L"FIXED42", L"C",
               L"a", L"ONE", L"FIXED42", L"C", L"D",
               L"TWO", L"FIXED42", L"C", L"D", L"E"}, 20).render(out, old, false);
    CHECK(bytes == titleRedraw);

    // Editing just above an existing copy cannot prove it moved.
    old = frame(5, {L"Q", L"ONE", L"FIXED42", L"C", L"D",
                    L"ONE", L"FIXED42", L"C", L"D", L"E"}, 20);
    old.render(out, {}, false);
    bytes.clear();
    frame(5, {L"D", L"ONE", L"FIXED42", L"C", L"D",
              L"ONE", L"FIXED42", L"C", L"D", L"E"}, 20).render(out, old, false);
    CHECK(bytes.empty());
    bytes.clear();
    frame(5, {L"D", L"ONE", L"FIXED42", L"C", L"D",
              L"TWO", L"FIXED42", L"C", L"D", L"E"}, 20).render(out, old, false);
    CHECK(bytes == titleRedraw);

    // An isolated history edit just before or inside an earlier copy
    // of the screen does not establish that the copy moved.
    for (bool inside : {false, true}) {
        old = frame(10, {L"C", L"X", L"ONE", L"FIXED42", L"C", L"X", L"ONE", L"FIXED42", L"C",
                         inside ? L"X" : L"D", L"ONE", L"FIXED42", L"C", L"D", L"E"}, 20);
        for (const auto *title : {L"ONE", L"TWO"}) {
            old.render(out, {}, false);
            bytes.clear();
            frame(10, {L"C", L"X", L"ONE", L"FIXED42", L"C", inside ? L"X" : L"D", L"ONE",
                       L"FIXED42", L"C", L"D", title, L"FIXED42", L"C", L"D", L"E"}, 20)
                .render(out, old, false);
            if (std::wstring_view(title) == L"ONE") CHECK(bytes.empty());
            else CHECK(bytes == titleRedraw);
        }
    }

    // Identical adjacent rows can move as a run with only its two edges changing.
    old = frame(6, {L"a", L"a", L"b", L"b", L"c", L"c", L"X", L"X", L"X", L"X"});
    old.render(out, {}, false);
    bytes.clear();
    frame(6, {L"a", L"b", L"b", L"c", L"c", L"X", L"X", L"X", L"X", L"X"}).render(out, old, false);
    CHECK(std::count(bytes.begin(), bytes.end(), '\n') == 1);
    CHECK(bytes.find('X') != bytes.npos && bytes.find('X') == bytes.rfind('X'));

    // The whole viewport repeats, but the history above it moved.
    old = frame(4, {L"a", L"b", L"c", L"X", L"X", L"X", L"X", L"X"});
    old.render(out, {}, false);
    bytes.clear();
    frame(4, {L"b", L"c", L"X", L"X", L"X", L"X", L"X", L"X"}).render(out, old, false);
    CHECK(bytes.find("\r\n") != bytes.npos);
    CHECK(bytes.find('X') != bytes.npos && bytes.find('X') == bytes.rfind('X'));

    old = frame(4, {L"a", L"b", L"c", L"d", L"A", L"B", L"X", L"X"});
    old.render(out, {}, false);
    bytes.clear();
    auto scroll = frame(4, {L"b", L"c", L"d", L"A", L"B", L"X", L"X", L"X"});
    scroll.render(out, old, false);
    CHECK(bytes.find("\r\n") != bytes.npos);
    CHECK(bytes.find('X') != bytes.npos && bytes.find('X') == bytes.rfind('X'));
    CHECK(bytes.find('B') == bytes.npos);

    // The application shrank its native viewport. A newline on its last
    // line would move down into an extra row in the taller Rust terminal.
    old.fullHeight = scroll.fullHeight = false;
    bytes.clear();
    scroll.render(out, old, false);
    CHECK(bytes.find('B') != bytes.npos);
    CHECK(bytes.find("\x1b[2K") != bytes.npos);
    bytes.clear();
    scroll.render(out, {}, false);
    CHECK(bytes.find('a') == bytes.npos && bytes.find('d') == bytes.npos);
}

static void idleHistory(Terminal &out, bool sample) {
    auto old = frame(17, {L"p", L"q", L"a", L"b", L"c", L"d", L"e",
                          L"ONE", L"FIXED42", L"C", L"D", L"E", L"a", L"b", L"c", L"d",
                          L"e", L"ONE", L"FIXED42", L"C", L"D", L"E"}, 20);
    old.render(out, {}, false);
    auto idle = frame(5, {L"a", L"b", L"c", L"d", L"e", L"ONE", L"FIXED42", L"C", L"D", L"E"}, 20);
    idle.first = 12;
    idle.top = 17;
    idle.buffer.Y = 22;
    bytes.clear();
    if (sample) {
        idle.render(out, old, false);
        CHECK(bytes.empty());
        idle.advance(old, false);
    }
    frame(17, {L"p", L"q", L"a", L"b", L"c", L"d", L"e", L"ONE", L"FIXED42", L"C", L"D", L"E",
               L"a", L"b", L"c", L"d", L"X", L"TWO", L"FIXED42", L"C", L"D", L"E"}, 20)
        .render(out, old, false);
    CHECK(bytes == titleRedraw);
}

static Frame shortSample(Frame f, int first) {
    f.first = first;
    f.cells.erase(f.cells.begin(), f.cells.begin() + first * f.width);
    return f;
}

static void motionAndRetention(NamedPipe &pipe) {
    auto initial = frame(7, {L"P", L"Q", L"X", L"X", L"X", L"X", L"X",
                             L"X", L"X", L"X", L"X", L"X"});
    initial.buffer.Y = 13;
    for (bool forceScroll : {false, true}) {
        Terminal out(pipe);
        auto old = initial;
        old.render(out, {}, false);
        auto repeated = shortSample(old, old.top - 1);
        CHECK(repeated.extendedStart(old) == 6);
        auto change = FrameComparison::compare(repeated, old, false);
        CHECK(change.reuse && change.scroll == 0);
        if (forceScroll) change.scroll = 1;
        bytes.clear();
        repeated.emit(out, old, false, change);
        CHECK(bytes == (forceScroll ? "\r\n\x1b[0;37;40mX\x1b[0m" : ""));
        repeated.advance(old, false);
        CHECK(old.first == 0 && old.cells.size() == initial.cells.size());
        CHECK(FrameComparison::sameRow(old.row(0), initial.row(0), old.width * 12));

        auto next = frame(8, {L"Q", L"X", L"X", L"X", L"X", L"X", L"X",
                              L"X", L"X", L"X", L"X", L"B", L"C"});
        auto brief = shortSample(next, next.top - next.height);
        CHECK(brief.extendedStart(old) == 0);
        CHECK(FrameComparison::compare(next, old, false).scroll == 2);
        bytes.clear();
        next.render(out, old, false);
        CHECK(bytes == "\r\n\x1b[0;37;40mB\x1b[0m\r\n\x1b[0;37;40mC\x1b[0m");
    }
}

static void repeatedHistory(NamedPipe &pipe) {
    for (bool moved : {false, true}) {
        Terminal out(pipe);
        auto old = frame(7, {L"P", L"Q", L"X", L"X", L"X", L"X", L"X",
                             L"X", L"B", L"C", L"D", L"E"}, 80);
        old.render(out, {}, false);
        auto idle = shortSample(old, old.top - old.height);
        CHECK(idle.extendedStart(old) == idle.first);
        bytes.clear();
        idle.render(out, old, false);
        CHECK(bytes.empty());
        idle.advance(old, false);
        CHECK(old.first == 0);
        idle.cursor = {1, 4};
        CHECK(idle.extendedStart(old) == idle.first);

        auto next = frame(7, {moved ? L"Q" : L"P", moved ? L"X" : L"Q",
                              L"X", L"X", L"X", L"X", L"X", L"B", L"C", L"D", L"E", L"F"}, 80);
        auto brief = shortSample(next, old.top - old.height);
        CHECK(brief.extendedStart(idle) == brief.first);
        CHECK(brief.extendedStart(old) == next.first);
        next.render(out, old, false);
        if (moved) {
            CHECK(bytes == "\r\n\x1b[0;37;40mF\x1b[0m");
        } else {
            for (char c : std::string_view("BCDEF")) {
                CHECK(std::count(bytes.begin(), bytes.end(), c) == 1);
            }
        }
    }
}

static void repeatedBeforeBottom(NamedPipe &pipe) {
    for (bool moved : {false, true}) {
        Terminal out(pipe);
        auto old = frame(7, {L"P", L"Q", L"X", L"X", L"X", L"X", L"X",
                             L"X", L"X", L"X", L"X", L"X"}, 80);
        old.buffer.Y = 13;
        old.render(out, {}, false);
        auto idle = shortSample(old, old.top);
        CHECK(idle.extendedStart(old) == idle.first);
        bytes.clear();
        idle.render(out, old, false);
        CHECK(bytes.empty());
        idle.advance(old, false);
        CHECK(old.first == 0);

        auto next = frame(8, {moved ? L"Q" : L"P", moved ? L"X" : L"Q",
                              L"X", L"X", L"X", L"X", L"X", L"X", L"X", L"X", L"X", L"B", L"C"}, 80);
        auto brief = shortSample(next, old.top - old.height);
        CHECK(brief.extendedStart(old) == next.first);
        next.render(out, old, false);
        const std::string start = moved ? "\r\n" : "\r\x1b[2K";
        CHECK(bytes == start + "\x1b[0;37;40mB\x1b[0m\r\n\x1b[0;37;40mC\x1b[0m");
    }
}

static void idleBeforeBottom(Terminal &out, bool sample) {
    auto old = frame(5, {L"p", L"q", L"ONE", L"FIXED42", L"C",
                         L"ONE", L"FIXED42", L"C", L"TWO", L"E"}, 20);
    old.buffer.Y = 11;
    old.render(out, {}, false);
    bytes.clear();
    if (sample) {
        auto idle = frame(0, {L"ONE", L"FIXED42", L"C", L"TWO", L"E"}, 20);
        idle.first = idle.top = 5;
        idle.buffer.Y = 11;
        idle.render(out, old, false);
        CHECK(bytes.empty());
        idle.advance(old, false);
    }
    frame(6, {L"p", L"q", L"ONE", L"FIXED42", L"C", L"TWO",
              L"FIXED42", L"C", L"TWO", L"E", L"F"}, 20).render(out, old, false);
    CHECK(bytes.find("FIXED42") == bytes.npos && bytes.find('F') != bytes.npos);

    // A burst can push the viewport past the bottom on the very next sample.
    old.render(out, {}, false);
    bytes.clear();
    frame(6, {L"C", L"ONE", L"FIXED42", L"C", L"TWO", L"E",
              L"F", L"G", L"H", L"I", L"J"}, 20).render(out, old, false);
    CHECK(std::count(bytes.begin(), bytes.end(), '\n') == 5);
    CHECK(bytes.find('F') != bytes.npos && bytes.find('J') != bytes.npos);
}

static void firstBottom(Terminal &out) {
    auto old = frame(0, {L"A", L"B", L"C", L"D"});
    old.first = old.top = 3;
    old.buffer.Y = 8;
    old.render(out, {}, false);
    auto next = frame(4, {L"", L"A", L"A", L"B", L"C", L"D", L"E", L"F"});
    bytes.clear();
    next.render(out, old, false);
    CHECK(bytes == "\r\n\x1b[0;37;40mE\x1b[0m\r\n\x1b[0;37;40mF\x1b[0m");

    // One unchanged history row can be part of a run of identical rows.
    auto brief = frame(1, {L"A", L"A", L"B", L"C", L"D"});
    brief.first = 2;
    brief.top = 3;
    brief.buffer.Y = 8;
    brief.render(out, {}, false);
    bytes.clear();
    next.render(out, brief, false);
    CHECK(bytes == "\r\n\x1b[0;37;40mE\x1b[0m\r\n\x1b[0;37;40mF\x1b[0m");

    // The burst moves the entire sample, including its one history row.
    brief.first = 5;
    brief.top = 6;
    brief.buffer.Y = 11;
    brief.render(out, {}, false);
    bytes.clear();
    frame(7, {L"A", L"A", L"B", L"C", L"D", L"E", L"F", L"G", L"H", L"I", L"J"})
        .render(out, brief, false);
    CHECK(bytes.find('E') != bytes.npos && bytes.find('J') != bytes.npos);
    CHECK(std::count(bytes.begin(), bytes.end(), '\n') == 6);

    // The old rows still fit at their original coordinates.
    old.render(out, {}, false);
    bytes.clear();
    frame(4, {L"A", L"B", L"C", L"A", L"B", L"C", L"D", L"E"}).render(out, old, false);
    CHECK(bytes == "\r\n\x1b[0;37;40mE\x1b[0m");

    // Both shifted positions fit. Only the window movement is certain.
    old = frame(0, {L"A", L"B", L"A", L"B"});
    old.first = old.top = 3;
    old.buffer.Y = 8;
    old.render(out, {}, false);
    bytes.clear();
    frame(4, {L"A", L"B", L"A", L"B", L"A", L"B", L"E", L"F"}).render(out, old, false);
    CHECK(bytes.find("\x1b[2K") != bytes.npos);
}

static void promptPadding(Terminal &out) {
    auto prompt = frame(0, {L"READY", L"", L"", L"", L""}, 80);
    prompt.cursor = {40, 0};
    prompt.visible = true;
    bytes.clear();
    prompt.render(out, {}, false);
    CHECK(bytes == "\x1b[0;37;40mREADY\x1b[0m" + std::string(35, ' '));
    auto home = prompt;
    home.cursor.X = 0;
    bytes.clear();
    home.render(out, prompt, false);
    CHECK(bytes == "\r");
    auto next = frame(0, {L"READY", L"", L"", L"", L""}, 20);
    next.cursor = home.cursor;
    next.visible = true;
    bytes.clear();
    next.render(out, home, true);
    CHECK(bytes == "\x1b[1;1H");
}

static void widePrompt(Terminal &out) {
    auto prompt = frame(0, {L"中中中中中中中中中中", L"", L"", L"", L""}, 20);
    prompt.cursor = {11, 0};
    prompt.visible = true;
    bytes.clear();
    prompt.render(out, {}, false);
    CHECK(bytes == u8"\x1b[0;37;40m\x1b[?7l中中中中中中中中中中\x1b[0m\x1b[?7h\x1b[1;12H");
}

static void wideResize(Terminal &out) {
    // The console allocated one cell per glyph. Live uses two.
    auto wide = frame(0, {L"中中中中中中中中中中中", L"", L"", L"", L""}, 80);
    auto narrowed = frame(0, {L"中中中中中中中中中中中", L"", L"", L"", L""}, 20);
    wide.cursor = narrowed.cursor = {0, 0};
    wide.visible = narrowed.visible = true;
    const std::string line = u8"\x1b[0;37;40m\x1b[?7l中中中中中中中中中中中\x1b[0m\x1b[?7h\r";
    bytes.clear();
    wide.render(out, {}, false);
    CHECK(bytes == line);
    bytes.clear();
    narrowed.render(out, wide, true);
    CHECK(bytes == "\x1b[H\r\n\x1b[0m\x1b[H\x1b[2J" + line);
    bytes.clear();
    // The app may have already narrowed its window before Live resizes.
    // Both samples are 20 columns, but Live still has to reflow from 80.
    narrowed.render(out, narrowed, true);
    CHECK(bytes == "\x1b[H\r\n\x1b[0m\x1b[H\x1b[2J" + line);
    bytes.clear();
    wide.render(out, narrowed, true);
    CHECK(bytes == "\x1b[H\r\n\x1b[0m\x1b[H\x1b[2J" + line);
}

static void narrow(Terminal &out) {
    auto old = frame(0, {L"READY", L"", L"", L"", L""}, 80);
    auto next = frame(0, {L"READY", L"", L"", L"", L""}, 20);
    old.cursor = {40, 4};
    next.cursor = {19, 4};
    old.visible = next.visible = true;
    bytes.clear();
    old.render(out, {}, false);
    CHECK(bytes == "\x1b[0;37;40mREADY\x1b[0m\r\n\r\n\r\n\r\n\x1b[5;41H");
    bytes.clear();
    next.render(out, old, true);
    CHECK(bytes == "\x1b[0m\x1b[H\x1b[2J\x1b[0;37;40mREADY\x1b[0m\r\n\r\n\r\n\r\n\x1b[5;20H");

    old.cursor = {-1, -1};
    bytes.clear();
    next.render(out, old, true);
    CHECK(bytes.find("READY") != bytes.npos);

    old.cursor = next.cursor;
    bytes.clear();
    next.render(out, old, true);
    CHECK(bytes == "\x1b[5;20H");
}

static void shorten(Terminal &out) {
    auto old = frame(0, {L"READY", L"", L"", L"", L"", L""}, 80);
    old.cursor = {19, 5};
    old.visible = true;
    bytes.clear();
    old.render(out, {}, false);
    auto away = old;
    away.cursor = {-1, -1};
    away.visible = false;
    away.render(out, old, false);
    CHECK(bytes == "\x1b[0;37;40mREADY\x1b[0m\r\n\r\n\r\n\r\n\r\n\x1b[6;20H\x1b[?25l");

    auto next = frame(0, {L"READY", L"", L"", L"", L""}, 80);
    next.cursor = {19, 4};
    next.visible = true;
    bytes.clear();
    next.render(out, away, true);
    CHECK(bytes == "\x1b[0m\x1b[H\x1b[2J\x1b[0;37;40mREADY\x1b[0m\r\n\r\n\r\n\r\n\x1b[5;20H\x1b[?25h");
}

static void pairedCells(Terminal &out) {
    auto old = frame(0, {L"\xd83e"});
    old.cursor = {1, 0};
    bytes.clear();
    old.render(out, {}, false);
    CHECK(bytes.find(u8"\ufffd") != bytes.npos);
    auto joined = old;
    joined.cells[1].Char.UnicodeChar = L'\xdd80';
    joined.cursor.X = 2;
    bytes.clear();
    joined.render(out, old, false);
    CHECK(bytes.find("\x1b[2K") != bytes.npos);
    CHECK(bytes.find(u8"🦀") != bytes.npos && bytes.find(u8"\ufffd") == bytes.npos);

    old = frame(0, {L"中"});
    old.cells[0].Attributes |= COMMON_LVB_LEADING_BYTE;
    old.cursor = {1, 0};
    old.render(out, {}, false);
    joined = old;
    joined.cells[1].Char.UnicodeChar = L'中';
    joined.cells[1].Attributes |= COMMON_LVB_TRAILING_BYTE;
    joined.cells[2].Char.UnicodeChar = L'\u0301';
    joined.cursor.X = 3;
    bytes.clear();
    joined.render(out, old, false);
    CHECK(bytes.find("\x1b[2K") != bytes.npos);
    CHECK(bytes.find(u8"中\u0301") != bytes.npos);
    CHECK(bytes.find(u8"中") == bytes.rfind(u8"中"));

    // In Live the combining accent takes no column, even though the
    // console stored it in a cell and placed the cursor after that cell.
    auto extended = joined;
    extended.cells[3].Char.UnicodeChar = L'x';
    extended.cursor.X = 4;
    bytes.clear();
    extended.render(out, joined, false);
    CHECK(bytes == u8"\r\x1b[2K\x1b[0;37;40m\x1b[?7l中\u0301x\x1b[0m\x1b[?7h\x1b[1;5H");

    bytes.clear();
    frame(0, {L"x"}).render(out, extended, false);
    CHECK(bytes.find("\x1b[2K") != bytes.npos && bytes.find('x') != bytes.npos);
}

static void attributes(Terminal &out) {
    auto f = frame(0, {L"R", L"\x1b]0;bad\a", L"\x9b\x7f\xdd80", L"", L""});
    f.cells[0].Attributes = 0x1c | COMMON_LVB_REVERSE_VIDEO | COMMON_LVB_UNDERSCORE;
    f.cursor = {11, 4};
    f.visible = false;
    bytes.clear();
    f.render(out, {}, false);
    CHECK(bytes.find("\x1b[0;91;44;7;4mR") != bytes.npos);
    CHECK(bytes.find("\x1b[5;12H\x1b[?25l") != bytes.npos);
    CHECK(bytes.find("\x1b]") == bytes.npos && bytes.find('\a') == bytes.npos);
    CHECK(bytes.find(u8"\ufffd]0;bad\ufffd") != bytes.npos);
    CHECK(bytes.find(u8"\ufffd\ufffd\ufffd") != bytes.npos);
    bytes.clear();
    f.render(out, f, false);
    CHECK(bytes.empty());
}

static void resizeGeometry() {
    ConsoleScreenBufferInfo info{};
    info.srWindow = SmallRect(0, 10, 80, 24);
    info.dwSize = {120, 16384};
    const Coord requested{80, 24};
    // The temporary window shrank but the buffer still wraps at column 120.
    CHECK(!info.matchesSize(requested));
    info.dwSize.X = 80;
    CHECK(info.matchesSize(requested));
    info.srWindow.Right = 78;
    CHECK(!info.matchesSize(requested));
    info.srWindow = SmallRect(0, 10, 80, 23);
    CHECK(!info.matchesSize(requested));
}

int main() {
    resizeGeometry();
    NamedPipe pipe;
    Terminal a(pipe), b(pipe), c(pipe), d(pipe), e(pipe);
    Terminal gaps(pipe);
    blankRows(gaps);
    Terminal indented(pipe);
    indentation(indented);
    Terminal idle(pipe), widened(pipe);
    idleHistory(idle, false);
    idleHistory(idle, true);
    motionAndRetention(pipe);
    repeatedHistory(pipe);
    repeatedBeforeBottom(pipe);
    idleBeforeBottom(idle, false);
    idleBeforeBottom(idle, true);
    widenedLines(widened, true);
    Terminal hidden(pipe);
    widenedLines(hidden, false);
    widenedEdit(pipe);
    upwardRedraw(pipe);
    history(a);
    firstBottom(a);
    pairedCells(b);
    attributes(c);
    Terminal prompt(pipe);
    promptPadding(prompt);
    Terminal wide(pipe);
    wideResize(wide);
    Terminal padded(pipe);
    widePrompt(padded);
    narrow(d);
    shorten(e);
    std::puts("PASS snapshot history, resize, redraws, paired cells, colors, controls and cursor");
}
