/*
 * Copyright (c) 2011-2016 Ryan Prichard
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to
 * deal in the Software without restriction, including without limitation the
 * rights to use, copy, modify, merge, publish, distribute, sublicense, and/or
 * sell copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in
 * all copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING
 * FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS
 * IN THE SOFTWARE.
 */

#pragma once

#include <windows.h>
#include <stdint.h>
#include "winpty_constants.h"

#ifdef __cplusplus
extern "C" {
#endif

typedef struct winpty_s winpty_t;
typedef struct winpty_spawn_config_s winpty_spawn_config_t;
typedef struct winpty_error_s *winpty_error_ptr_t;

DWORD winpty_error_code(winpty_error_ptr_t err);
LPCWSTR winpty_error_msg(winpty_error_ptr_t err);
void winpty_error_free(winpty_error_ptr_t err);

/* The client pins the executable at this absolute path for the session. */
winpty_t *winpty_open_at(LPCWSTR agentPath, int cols, int rows, winpty_error_ptr_t *err);
HANDLE winpty_agent_process(winpty_t *wp);
LPCWSTR winpty_conin_name(winpty_t *wp);
LPCWSTR winpty_conout_name(winpty_t *wp);

/* Strings are copied. A non-null environment must end with two NULs. */
winpty_spawn_config_t *winpty_spawn_config_new(
    UINT64 flags, LPCWSTR app, LPCWSTR cmdline, LPCWSTR cwd, LPCWSTR env,
    winpty_error_ptr_t *err);
void winpty_spawn_config_free(winpty_spawn_config_t *cfg);

/* The caller owns both returned handles and adopts the root before resume. */
BOOL winpty_spawn(winpty_t *wp, const winpty_spawn_config_t *cfg,
                  HANDLE *process, HANDLE *thread, DWORD *createError,
                  winpty_error_ptr_t *err);

typedef struct { uint64_t through; int cols, rows, buffer_cols; } winpty_resize_t;
/* On RPC success, drain at the old width and check actual dimensions.
 * Always resume after invalidating or updating the emulator. */
BOOL winpty_set_size(winpty_t *wp, int cols, int rows, winpty_resize_t *result,
                     winpty_error_ptr_t *err);
BOOL winpty_resume_output(winpty_t *wp, winpty_error_ptr_t *err);

/* After tree exit, close CONIN in write order and keep reading CONOUT through Finish. */
BOOL winpty_finish(winpty_t *wp, winpty_error_ptr_t *err);
void winpty_free(winpty_t *wp);

#ifdef __cplusplus
}
#endif
