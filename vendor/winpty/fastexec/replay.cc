// Link the agent's snapshot comparison and VT encoder with an in-memory pipe.
#include "../src/agent/NamedPipe.h"
#include "../src/agent/Scraper.h"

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
static Frame frame(int top, std::initializer_list<std::wstring_view> rows) {
    Frame f;
    f.buffer = {16, SHORT(rows.size())};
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

static void history(Terminal &out) {
    // The previous viewport already occurred just above it in scrollback.
    auto old = frame(4, {L"ONE", L"FIXED42", L"C", L"D", L"ONE", L"FIXED42", L"C", L"D"});
    old.render(out, {}, false);
    bytes.clear();
    old.render(out, old, false);
    CHECK(bytes.empty());
    auto edit = frame(4, {L"ONE", L"FIXED42", L"C", L"D", L"TWO", L"FIXED42", L"C", L"D"});
    edit.render(out, old, false);
    CHECK(bytes.find("TWO") != bytes.npos);
    CHECK(bytes.find("FIXED42") == bytes.npos);
    CHECK(bytes.find('\n') == bytes.npos);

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
    bytes.clear();
    frame(0, {L"x"}).render(out, joined, false);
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

int main() {
    NamedPipe pipe;
    Terminal a(pipe), b(pipe), c(pipe);
    history(a);
    pairedCells(b);
    attributes(c);
    std::puts("PASS snapshot history, redraws, paired cells, colors, controls and cursor");
}
