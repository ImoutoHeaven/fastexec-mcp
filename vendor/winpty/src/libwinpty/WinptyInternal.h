// Copyright (c) 2016 Ryan Prichard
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

#include <mutex>
#include <string>
#include "../include/winpty.h"
#include "../shared/OwnedHandle.h"

enum class Launch { Idle, Pending, Adopted };

struct winpty_s {
    ~winpty_s();
    std::mutex mutex;
    OwnedHandle agentProcess;
    OwnedHandle controlPipe;
    OwnedHandle ioEvent;
    std::wstring coninPipeName;
    std::wstring conoutPipeName;
    ULONGLONG deadline = 0;
    uint64_t watermark = 0;
    Launch launch = Launch::Idle;
    bool held = false;
    bool finished = false;
};

struct winpty_spawn_config_s {
    UINT64 flags;
    std::wstring app;
    std::wstring cmdline;
    std::wstring cwd;
    std::wstring env;
};
