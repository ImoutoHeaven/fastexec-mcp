// Copyright (c) 2015 Ryan Prichard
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

#include "ConsoleFont.h"
#include <algorithm>
#include <VersionHelpers.h>
#include <cwchar>

namespace {
struct Size { int pixels, width; };

// The console rejects fonts that make the window too narrow in pixels.
// These measured sizes also preserve two-cell CJK glyphs where possible.
constexpr Size lucida[] = {
    {5,3}, {6,4}, {8,5}, {10,6}, {12,7}, {14,8}, {16,10}, {18,11},
    {20,12}, {36,22}, {48,29}, {60,36}, {72,43}
};
constexpr Size eastAsian[] = {
    {6,3}, {8,4}, {10,5}, {12,6}, {14,7}, {16,8}, {18,9}, {20,10},
    {22,11}, {24,12}, {36,18}, {48,24}, {60,30}, {72,36}
};
constexpr Size japanese7[] = {
    {6,3}, {8,4}, {10,5}, {12,6}, {13,7}, {15,8}, {17,9}, {19,10}, {21,11}
};
constexpr Size japanese8[] = {
    {5,3}, {7,4}, {9,5}, {11,6}, {13,7}, {15,8}, {17,9}, {20,10},
    {22,11}, {24,12}, {36,18}, {48,24}, {60,30}, {72,36}
};

template<size_t N>
bool selectFont(HANDLE output, int columns, LPCWSTR face, const Size (&table)[N]) {
    const int narrow = std::min(columns, std::max(40, columns / 2));
    int pixels = table[N - 1].pixels;
    for (const auto size : table) {
        if (size.width * narrow >= 160) {
            pixels = size.pixels;
            break;
        }
    }
    CONSOLE_FONT_INFOEX font{};
    font.cbSize = sizeof(font);
    font.dwFontSize.Y = SHORT(pixels);
    font.FontFamily = 0x36;
    font.FontWeight = 400;
    wcscpy_s(font.FaceName, face);
    return SetCurrentConsoleFontEx(output, FALSE, &font) &&
           GetCurrentConsoleFontEx(output, FALSE, &font) &&
           std::wcsncmp(font.FaceName, face, LF_FACESIZE) == 0;
}
} // namespace

void setSmallFont(HANDLE output, int columns, bool modern) {
    switch (GetConsoleOutputCP()) {
    case 932: {
        constexpr auto face = L"ＭＳ ゴシック";
        if (modern ? selectFont(output, columns, face, eastAsian)
                   : IsWindows8OrGreater() ? selectFont(output, columns, face, japanese8)
                                           : selectFont(output, columns, face, japanese7)) return;
        break;
    }
    case 936:
        if (selectFont(output, columns, L"新宋体", eastAsian)) return;
        break;
    case 949:
        if (selectFont(output, columns, L"굴림체", eastAsian)) return;
        break;
    case 950:
        if (selectFont(output, columns, L"細明體", eastAsian)) return;
        break;
    }
    // The dimensions read back after moving the window decide whether it fits.
    selectFont(output, columns, L"Lucida Console", lucida);
}
