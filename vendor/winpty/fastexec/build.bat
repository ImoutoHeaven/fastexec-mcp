@echo off
setlocal EnableExtensions DisableDelayedExpansion
rem Build out of tree. Only the standalone check needs the probe executable.
if "%~1"=="" exit /b 2
set "out=%~f1"
if defined FASTEXEC_YY_THUNKS_OBJ for %%I in ("%FASTEXEC_YY_THUNKS_OBJ%") do set "FASTEXEC_YY_THUNKS_OBJ=%%~fI"
set "src=%~dp0..\src"
if /i "%VSCMD_ARG_TGT_ARCH%"=="x64" goto build
set "vs="
for /f "usebackq tokens=*" %%I in (`"%ProgramFiles(x86)%\Microsoft Visual Studio\Installer\vswhere.exe" -latest -products * -requires Microsoft.VisualStudio.Component.VC.Tools.x86.x64 -property installationPath`) do set "vs=%%I"
if not defined vs exit /b 2
call "%vs%\VC\Auxiliary\Build\vcvars64.bat" >nul || exit /b 2
:build
if not exist "%out%\agent" mkdir "%out%\agent" || exit /b 2
if not exist "%out%\client" mkdir "%out%\client" || exit /b 2
pushd "%out%" || exit /b 2
set "flags=/nologo /MP /MT /O2 /EHsc /std:c++17 /utf-8 /DUNICODE /D_UNICODE /D_WIN32_WINNT=0x0601 /DNOMINMAX"
set "libs=advapi32.lib user32.lib"
if defined FASTEXEC_YY_THUNKS_OBJ set libs=%libs% "%FASTEXEC_YY_THUNKS_OBJ%"
type nul >common.rsp
for %%F in (Buffer GenRandom WindowsSecurity) do >>common.rsp echo "%src%\shared\%%F.cc"
type nul >agent.rsp
for %%F in (Agent ConsoleFont ConsoleInput EventLoop NamedPipe Scraper Terminal Win32Console Win32ConsoleBuffer main) do >>agent.rsp echo "%src%\agent\%%F.cc"
cl %flags% /I"%src%\include" /Foagent\ @common.rsp @agent.rsp /Fewinpty-agent.exe /link /SUBSYSTEM:CONSOLE,6.01 %libs% || exit /b 1
cl %flags% /I"%src%\include" /Foclient\ /c @common.rsp "%src%\libwinpty\winpty.cc" || exit /b 1
lib /nologo /OUT:winpty.lib client\Buffer.obj client\GenRandom.obj client\WindowsSecurity.obj client\winpty.obj || exit /b 1
if /i "%~2"=="probe" (
    cl %flags% /I"%src%\include" "%~dp0probe.cc" winpty.lib /Fewinpty-probe.exe /link /SUBSYSTEM:CONSOLE,6.01 %libs% || exit /b 1
    cl %flags% /I"%src%\include" "%~dp0queue.cc" agent\NamedPipe.obj winpty.lib /Fewinpty-queue.exe /link /SUBSYSTEM:CONSOLE,6.01 %libs% || exit /b 1
    cl %flags% /I"%src%\include" "%~dp0replay.cc" agent\Scraper.obj agent\Terminal.obj agent\ConsoleFont.obj agent\Win32Console.obj agent\Win32ConsoleBuffer.obj /Fewinpty-replay.exe /link /SUBSYSTEM:CONSOLE,6.01 %libs% || exit /b 1
)
popd
exit /b 0
