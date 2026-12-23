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

#include <windows.h>
#include <cwchar>
#include <string>

#include "Agent.h"
#include "../shared/WinptyAssert.h"

static int dimension(const wchar_t *s, int min, int max) {
    wchar_t *end = nullptr;
    const long value = wcstol(s, &end, 10);
    ASSERT(*end == 0 && value >= min && value <= max);
    return static_cast<int>(value);
}

int wmain(int argc, wchar_t **argv) try {
    ASSERT(argc == 4);
    const std::wstring name(argv[1]);
    const std::wstring prefix = L"\\\\.\\pipe\\winpty-control-";
    ASSERT(name.compare(0, prefix.size(), prefix) == 0 && name.size() == prefix.size() + 32);
    ASSERT(name.find_first_not_of(L"0123456789abcdef", prefix.size()) == std::wstring::npos);
    Agent agent(name.c_str(), dimension(argv[2], 20, 500), dimension(argv[3], 5, 200));
    agent.run();
    return 0;
} catch (...) {
    return 1;
}
