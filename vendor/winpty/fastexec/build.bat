@echo off
setlocal EnableExtensions DisableDelayedExpansion
rem Build out of tree. Only the standalone check needs the probe executable.
if "%~1"=="" exit /b 2
set "out=%~f1"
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
> GenVersion.h echo #define GenVersion_Version "0.4.4-dev"
>>GenVersion.h echo #define GenVersion_Commit "7e59fe2-fastexec"
set "flags=/nologo /MP /MT /O2 /EHsc /std:c++17 /utf-8 /DUNICODE /D_UNICODE /D_WIN32_WINNT=0x0601 /DNOMINMAX /DWINPTY_STATIC"
set "libs=advapi32.lib user32.lib shell32.lib"
if defined FASTEXEC_YY_THUNKS_OBJ set libs=%libs% "%FASTEXEC_YY_THUNKS_OBJ%"
> common.rsp echo "%~dp0NoDebug.cc"
for %%F in (BackgroundDesktop Buffer GenRandom OwnedHandle StringUtil WindowsSecurity WindowsVersion WinptyAssert WinptyException WinptyVersion) do >>common.rsp echo "%src%\shared\%%F.cc"
type nul >agent.rsp
for %%F in (Agent AgentCreateDesktop ConsoleFont ConsoleInput ConsoleInputReencoding ConsoleLine DebugShowInput DefaultInputMap EventLoop InputMap LargeConsoleRead NamedPipe Scraper Terminal Win32Console Win32ConsoleBuffer main) do >>agent.rsp echo "%src%\agent\%%F.cc"
cl %flags% /DWINPTY_AGENT_ASSERT /I. /I"%src%\include" /Foagent\ @common.rsp @agent.rsp /Fewinpty-agent.exe /link /SUBSYSTEM:CONSOLE,6.01 %libs% || exit /b 1
cl %flags% /I. /I"%src%\include" /Foclient\ /c @common.rsp "%src%\libwinpty\winpty.cc" "%src%\libwinpty\AgentLocation.cc" || exit /b 1
lib /nologo /OUT:winpty.lib client\NoDebug.obj client\BackgroundDesktop.obj client\Buffer.obj client\GenRandom.obj client\OwnedHandle.obj client\StringUtil.obj client\WindowsSecurity.obj client\WindowsVersion.obj client\WinptyAssert.obj client\WinptyException.obj client\WinptyVersion.obj client\winpty.obj client\AgentLocation.obj || exit /b 1
if /i "%~2"=="probe" (
    cl %flags% /I"%src%\include" "%~dp0probe.cc" winpty.lib /Fewinpty-probe.exe /link /SUBSYSTEM:CONSOLE,6.01 %libs% || exit /b 1
)
popd
exit /b 0
