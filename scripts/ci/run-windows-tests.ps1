# Actions' step Job does not allow breakaway. Task Scheduler runs the suite outside that Job.
param([switch]$Legacy)
$ErrorActionPreference = 'Stop'

function Read-TestExitCode($path) {
    $text = [IO.File]::ReadAllText($path)
    $rc = 0
    if ($text -notmatch '\A(-?[0-9]+)\r?\n\z' -or -not [int]::TryParse($Matches[1], [ref]$rc)) {
        throw "invalid test exit code in $path"
    }
    return $rc
}

$stem = if ($Legacy) { 'windows-legacy-test' } else { 'windows-test' }
$task = if ($Legacy) { 'fastexec-ci-legacy' } else { 'fastexec-ci' }
$log = Join-Path $env:RUNNER_TEMP "$stem.log"
$done = Join-Path $env:RUNNER_TEMP "$stem.exit"
$pending = "$done.tmp"
$cmd = Join-Path $env:RUNNER_TEMP "$stem.cmd"
$seenLines = @{}
function Show-TestLogs {
    $paths = @($log) + @(Get-ChildItem "$env:GITHUB_WORKSPACE\ci-*.log" -ErrorAction SilentlyContinue | ForEach-Object FullName)
    foreach ($path in $paths) {
        if (-not (Test-Path -LiteralPath $path)) { continue }
        $lines = @(Get-Content -LiteralPath $path -ErrorAction SilentlyContinue)
        $seen = [int]$seenLines[$path]
        if ($lines.Count -lt $seen) { $seen = 0 }
        if ($lines.Count -gt $seen) {
            Write-Host "--- $path ---"
            $lines | Select-Object -Skip $seen
            $seenLines[$path] = $lines.Count
        }
    }
}

foreach ($old in @($done, $pending, $log)) {
    if (Test-Path -LiteralPath $old) { Remove-Item -LiteralPath $old -Force }
}
$rustupHome = if ($env:RUSTUP_HOME) { $env:RUSTUP_HOME } else { "$env:USERPROFILE\.rustup" }
$cargoHome = if ($env:CARGO_HOME) { $env:CARGO_HOME } else { "$env:USERPROFILE\.cargo" }
$features = if ($Legacy) { '--features legacy-windows' } else { '' }
$thunkEnv = if ($Legacy) { "set `"FASTEXEC_YY_THUNKS_OBJ=$env:YY_THUNKS_OBJ_PATH`"" } else { '' }
$smoke = if ($Legacy) {
    @"
if not "%rc%"=="0" goto publish
"$env:ProgramFiles\Git\bin\bash.exe" scripts/ci/smoke-win7-guest.sh target/release/fastexec.exe >> "$log" 2>&1
set "rc=%ERRORLEVEL%"
"@
}
@"
@echo off
set "CI=true"
set "RUSTUP_HOME=$rustupHome"
set "CARGO_HOME=$cargoHome"
$thunkEnv
set "PATH=$cargoHome\bin;$env:PATH"
cd /d "$env:GITHUB_WORKSPACE"
"$((Get-Command python).Source)" scripts\ci\run-tests.py --timeout 1200 --assert-outside-job --save-artifacts ci-artifacts.json $features > "$log" 2>&1
set "rc=%ERRORLEVEL%"
$smoke
:publish
>"$pending" echo %rc%
move /Y "$pending" "$done" >nul
"@ | Set-Content -Encoding ASCII -LiteralPath $cmd

schtasks /create /tn $task /tr $cmd /sc once /st 00:00 /ru SYSTEM /f | Out-Null
if ($LASTEXITCODE -ne 0) { throw "schtasks /create failed: $LASTEXITCODE" }
try {
    schtasks /run /tn $task | Out-Null
    if ($LASTEXITCODE -ne 0) { throw "schtasks /run failed: $LASTEXITCODE" }
    for ($waited = 0; -not (Test-Path -LiteralPath $log) -and $waited -lt 120; $waited += 5) {
        Start-Sleep 5
    }
    if (-not (Test-Path -LiteralPath $log)) {
        schtasks /query /tn $task /v /fo list
        throw 'the scheduled test run did not start'
    }
    for ($waited = 0; -not (Test-Path -LiteralPath $done) -and $waited -lt 2400; $waited += 5) {
        Show-TestLogs
        Start-Sleep 5
    }
    Show-TestLogs
    if (-not (Test-Path -LiteralPath $done)) { throw 'the scheduled test run did not finish' }
    exit (Read-TestExitCode $done)
} finally {
    Show-TestLogs
    foreach ($arguments in @("/end /tn $task", "/delete /tn $task /f")) {
        $cleanup = Start-Process schtasks -ArgumentList $arguments -PassThru -NoNewWindow
        if (-not $cleanup.WaitForExit(15000)) {
            $cleanup.Kill()
            Write-Warning "scheduled-task cleanup exceeded 15s: $arguments"
        }
    }
}
