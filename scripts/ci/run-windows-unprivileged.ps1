# Run the ignored unprivileged:: MCP contract tests under an ephemeral standard Windows user.
# CLI: scripts/ci/run-windows-unprivileged.ps1 -Bin <fastexec.exe> -McpTest <mcp-test.exe> [-Log <log_path>]
# PowerShell 2.0-safe: no $PSScriptRoot, Get-Content -Raw, ConvertFrom-Json, [ordered], or LocalAccounts/ScheduledTasks.

param(
    [Parameter(Mandatory=$true)][string]$Bin,
    [Parameter(Mandatory=$true)][string]$McpTest,
    [string]$Log = ''
)

$ErrorActionPreference = 'Stop'

function Get-RandomHex([int]$byteCount) {
    $bytes = New-Object byte[] $byteCount
    $rng = New-Object System.Security.Cryptography.RNGCryptoServiceProvider
    try {
        $rng.GetBytes($bytes)
    } finally {
        if ($rng -is [System.IDisposable]) { $rng.Dispose() }
    }
    $sb = New-Object System.Text.StringBuilder
    foreach ($b in $bytes) {
        [void]$sb.Append($b.ToString('x2'))
    }
    return $sb.ToString()
}

function New-ComplexPassword([int]$length) {
    $upper = 'ABCDEFGHJKLMNPQRSTUVWXYZ'
    $lower = 'abcdefghijkmnopqrstuvwxyz'
    $digits = '23456789'
    $symbols = '@#_-+='
    $all = $upper + $lower + $digits + $symbols
    $bytes = New-Object byte[] $length
    $rng = New-Object System.Security.Cryptography.RNGCryptoServiceProvider
    try {
        $rng.GetBytes($bytes)
    } finally {
        if ($rng -is [System.IDisposable]) { $rng.Dispose() }
    }
    $chars = New-Object char[] $length
    $chars[0] = $upper[[int]($bytes[0] % $upper.Length)]
    $chars[1] = $lower[[int]($bytes[1] % $lower.Length)]
    $chars[2] = $digits[[int]($bytes[2] % $digits.Length)]
    $chars[3] = $symbols[[int]($bytes[3] % $symbols.Length)]
    for ($i = 4; $i -lt $length; $i++) {
        $chars[$i] = $all[[int]($bytes[$i] % $all.Length)]
    }
    return New-Object string (,$chars)
}

function Write-MinimalBatchInf([string]$path, [string]$value) {
    $content = "[Unicode]`r`nUnicode=yes`r`n[Version]`r`nsignature=`"`$CHICAGO`$`"`r`nRevision=1`r`n[Privilege Rights]`r`nSeBatchLogonRight = $value`r`n"
    $utf16 = New-Object System.Text.UnicodeEncoding($false, $true)
    [System.IO.File]::WriteAllText($path, $content, $utf16)
}

function Invoke-Checked([string]$exe, [string[]]$cliArgs, [string]$label) {
    & $exe @cliArgs | Out-Null
    if ($LASTEXITCODE -ne 0) {
        throw "FAIL: $label failed with exit code $LASTEXITCODE"
    }
}

$binAbs = (Resolve-Path -LiteralPath $Bin).Path
$mcpTestAbs = (Resolve-Path -LiteralPath $McpTest).Path
$logAbs = ''
if ($Log -ne '') {
    if ([System.IO.Path]::IsPathRooted($Log)) {
        $logAbs = $Log
    } else {
        $logAbs = [System.IO.Path]::Combine((Get-Location).Path, $Log)
    }
    $logParent = [System.IO.Path]::GetDirectoryName($logAbs)
    if (($logParent -ne '') -and (-not (Test-Path -LiteralPath $logParent))) {
        New-Item -ItemType Directory -Path $logParent | Out-Null
    }
}

$hex = Get-RandomHex 3
$userName = "fxsmk$hex"
$userFilter = "USERNAME eq $env:COMPUTERNAME\$userName"
$password = New-ComplexPassword 20
$taskName = "fxu-task-$hex"
$stage = "C:\fxu-$hex"
$policyDir = Join-Path $env:TEMP "fxu-pol-$hex"

$userCreated = $false
$taskCreated = $false
$policyModified = $false
$stageCreated = $false
$policyDirCreated = $false
$origBatchValue = ''
$origInf = Join-Path $policyDir 'orig.inf'
$grantInf = Join-Path $policyDir 'grant.inf'
$restoreInf = Join-Path $policyDir 'restore.inf'
$seceditDb = Join-Path $policyDir 'secedit.sdb'

$utf8NoBom = New-Object System.Text.UTF8Encoding($false)
$runLogs = Join-Path $stage 'run-logs'
$outLog = Join-Path $runLogs 'unprivileged.log'
$cleanupLog = Join-Path $runLogs 'cleanup.log'
$exitFile = Join-Path $runLogs 'run.exit'
$exitTmp = Join-Path $runLogs 'run.exit.tmp'
$cmdPath = Join-Path $stage 'run.cmd'

$seenLines = 0
function Stream-Output {
    if (Test-Path -LiteralPath $outLog) {
        $lines = @(Get-Content -LiteralPath $outLog -Encoding UTF8 -ErrorAction SilentlyContinue)
        if ($lines.Count -gt $script:seenLines) {
            for ($i = $script:seenLines; $i -lt $lines.Count; $i++) {
                Write-Output $lines[$i]
            }
            $script:seenLines = $lines.Count
        }
    }
}

$cleanupFailed = $false
function Invoke-Cleanup([scriptblock]$operation) {
    try {
        & $operation
    } catch {
        $script:cleanupFailed = $true
        Write-Warning $_.Exception.Message
    }
}

try {
    New-Item -ItemType Directory -Path $policyDir | Out-Null
    $policyDirCreated = $true
    New-Item -ItemType Directory -Path $stage | Out-Null
    $stageCreated = $true

    Invoke-Checked 'net.exe' @('user', $userName, $password, '/add', '/y') 'net user /add'
    $userCreated = $true

    $ntAccount = New-Object System.Security.Principal.NTAccount($userName)
    $userSid = $ntAccount.Translate([System.Security.Principal.SecurityIdentifier]).Value

    $adminsOut = @(& net.exe localgroup Administrators)
    if ($LASTEXITCODE -ne 0) {
        throw "FAIL: net localgroup Administrators failed with exit code $LASTEXITCODE"
    }
    foreach ($line in $adminsOut) {
        if ($line.Trim() -ieq $userName) {
            throw "FAIL: ephemeral user $userName is unexpectedly in Administrators"
        }
    }

    Invoke-Checked 'secedit.exe' @('/export', '/areas', 'USER_RIGHTS', '/cfg', $origInf) 'secedit /export'
    $infLines = [System.IO.File]::ReadAllLines($origInf, [System.Text.Encoding]::Unicode)
    foreach ($line in $infLines) {
        if ($line -match '^\s*SeBatchLogonRight\s*=\s*(.*)$') {
            $origBatchValue = $Matches[1].Trim()
            break
        }
    }
    if ($origBatchValue -ne '') {
        $newBatchValue = "$origBatchValue,*$userSid"
    } else {
        $newBatchValue = "*$userSid"
    }
    Write-MinimalBatchInf -path $grantInf -value $newBatchValue
    Write-MinimalBatchInf -path $restoreInf -value $origBatchValue
    $policyModified = $true
    Invoke-Checked 'secedit.exe' @('/configure', '/db', $seceditDb, '/cfg', $grantInf, '/areas', 'USER_RIGHTS') 'secedit /configure (grant)'

    $binDir = Join-Path $stage 'bin'
    $homeDir = Join-Path $stage 'home'
    $tmpDir = Join-Path $stage 'tmp'
    $workDir = Join-Path $stage 'work'
    $localAppData = Join-Path $stage 'localappdata'
    $fixturesDir = Join-Path $stage 'fixtures'
    $roDir = Join-Path $fixturesDir 'ro-dir'
    $protectedDir = Join-Path $fixturesDir 'protected-dir'
    $noAccessDir = Join-Path $fixturesDir 'no-access-dir'
    $noReadFile = Join-Path $fixturesDir 'no-read.txt'
    $protectedFile = Join-Path $protectedDir 'protected.txt'

    foreach ($dir in @($binDir, $homeDir, $tmpDir, $workDir, $localAppData, $runLogs, $fixturesDir, $roDir, $protectedDir, $noAccessDir)) {
        New-Item -ItemType Directory -Path $dir | Out-Null
    }

    $stagedFastexec = Join-Path $binDir 'fastexec.exe'
    $stagedMcpTest = Join-Path $binDir 'mcp-test.exe'
    Copy-Item -LiteralPath $binAbs -Destination $stagedFastexec -Force
    Copy-Item -LiteralPath $mcpTestAbs -Destination $stagedMcpTest -Force

    [System.IO.File]::WriteAllText($noReadFile, "secret`n", $utf8NoBom)
    [System.IO.File]::WriteAllText($protectedFile, "protected-sentinel`n", $utf8NoBom)

    # Locale-independent SID-based ACLs: S-1-5-18 (SYSTEM), S-1-5-32-544 (Administrators).
    Invoke-Checked 'icacls.exe' @($stage, '/inheritance:r', '/grant:r', '*S-1-5-18:(OI)(CI)F', '*S-1-5-32-544:(OI)(CI)F', "*$($userSid):RX") 'icacls stage'
    Invoke-Checked 'icacls.exe' @($binDir, '/inheritance:r', '/grant:r', '*S-1-5-18:(OI)(CI)F', '*S-1-5-32-544:(OI)(CI)F', "*$($userSid):(OI)(CI)RX") 'icacls bin'
    Invoke-Checked 'icacls.exe' @($stagedFastexec, '/inheritance:r', '/grant:r', '*S-1-5-18:F', '*S-1-5-32-544:F', "*$($userSid):RX") 'icacls fastexec.exe'
    Invoke-Checked 'icacls.exe' @($stagedMcpTest, '/inheritance:r', '/grant:r', '*S-1-5-18:F', '*S-1-5-32-544:F', "*$($userSid):RX") 'icacls mcp-test.exe'

    foreach ($privDir in @($homeDir, $tmpDir, $workDir, $localAppData, $runLogs)) {
        Invoke-Checked 'icacls.exe' @($privDir, '/inheritance:r', '/grant:r', '*S-1-5-18:(OI)(CI)F', '*S-1-5-32-544:(OI)(CI)F', "*$($userSid):(OI)(CI)F") "icacls $privDir"
    }

    Invoke-Checked 'icacls.exe' @($fixturesDir, '/inheritance:r', '/grant:r', '*S-1-5-18:(OI)(CI)F', '*S-1-5-32-544:(OI)(CI)F', "*$($userSid):RX") 'icacls fixtures'
    Invoke-Checked 'icacls.exe' @($noReadFile, '/inheritance:r', '/grant:r', '*S-1-5-18:F', '*S-1-5-32-544:F') 'icacls no-read.txt'
    Invoke-Checked 'icacls.exe' @($roDir, '/inheritance:r', '/grant:r', '*S-1-5-18:(OI)(CI)F', '*S-1-5-32-544:(OI)(CI)F', "*$($userSid):(OI)(CI)RX") 'icacls ro-dir'
    Invoke-Checked 'icacls.exe' @($protectedDir, '/inheritance:r', '/grant:r', '*S-1-5-18:(OI)(CI)F', '*S-1-5-32-544:(OI)(CI)F', "*$($userSid):(OI)(CI)RX") 'icacls protected-dir'
    Invoke-Checked 'icacls.exe' @($protectedFile, '/inheritance:r', '/grant:r', '*S-1-5-18:F', '*S-1-5-32-544:F', "*$($userSid):RX") 'icacls protected.txt'
    Invoke-Checked 'icacls.exe' @($noAccessDir, '/inheritance:r', '/grant:r', '*S-1-5-18:(OI)(CI)F', '*S-1-5-32-544:(OI)(CI)F', '/deny', "*$($userSid):(OI)(CI)F") 'icacls no-access-dir'

    $runPath = 'C:\Windows\System32;C:\Windows;C:\Windows\System32\Wbem'
    foreach ($gp in @('C:\Program Files\Git\bin', 'C:\Program Files\Git\usr\bin', 'C:\Program Files\Git\cmd')) {
        if (Test-Path -LiteralPath $gp) {
            $runPath = "$gp;$runPath"
        }
    }

    # Only the scheduled user can remove the private runtime and ConPTY files.
    $cleanupPath = Join-Path $binDir 'cleanup-runtime.ps1'
    $cleanupScript = @'
$ErrorActionPreference = 'Stop'
$stage = Split-Path -Parent (Split-Path -Parent $MyInvocation.MyCommand.Path)
if ($stage -notmatch '\AC:\\fxu-([0-9a-f]{6})\z' -or $env:LOCALAPPDATA -ne "$stage\localappdata") {
    throw 'Unexpected stage for test cleanup'
}
$owner = "$env:COMPUTERNAME\fxsmk$($Matches[1])"
if ([System.Security.Principal.WindowsIdentity]::GetCurrent().Name -ne $owner) {
    throw "Expected cleanup to run as $owner"
}
$roots = @("$stage\localappdata", "$stage\work", "$stage\tmp")
$cache = "$stage\localappdata\fastexec\bin"
foreach ($dir in @($stage) + $roots + @("$stage\localappdata\fastexec", $cache)) {
    if ((Test-Path -LiteralPath $dir) -and ((Get-Item -LiteralPath $dir -Force).Attributes -band [System.IO.FileAttributes]::ReparsePoint)) {
        throw "Unexpected reparse point at $dir"
    }
}
# A failed test may have skipped daemon stop.
if ($env:rc -ne '0') {
    foreach ($image in (Get-ChildItem -LiteralPath $cache -ErrorAction SilentlyContinue)) {
        if (-not $image.PSIsContainer -and $image.Name -cmatch '\A[0-9a-f]{64}\.exe\z') {
            & {
                $ErrorActionPreference = 'SilentlyContinue'
                & taskkill.exe /F /T /FI "USERNAME eq $owner" /IM $image.Name 2>&1 | Out-Null
            }
        }
    }
}
for ($attempt = 1; ; $attempt++) {
    $failure = $null
    foreach ($dir in $roots) {
        try {
            if (-not (Test-Path -LiteralPath $dir)) { continue }
            Remove-Item -LiteralPath $dir -Recurse -Force
            if (Test-Path -LiteralPath $dir) { throw "Failed to remove $dir" }
        } catch {
            $failure = $_
        }
    }
    if ($null -eq $failure) { exit 0 }
    if ($attempt -eq 40) { throw $failure }
    Start-Sleep -Milliseconds 250
}
'@
    [System.IO.File]::WriteAllText($cleanupPath, $cleanupScript, $utf8NoBom)

    $cmdLines = @(
        '@echo off',
        "set `"HOME=$homeDir`"",
        "set `"USERPROFILE=$homeDir`"",
        "set `"LOCALAPPDATA=$localAppData`"",
        "set `"TEMP=$tmpDir`"",
        "set `"TMP=$tmpDir`"",
        "set `"PATH=$runPath`"",
        "set `"FASTEXEC_UNPRIV_BIN=$stagedFastexec`"",
        "set `"FASTEXEC_UNPRIV_EXPECT_USER=$userName`"",
        "set `"FASTEXEC_UNPRIV_WORK_DIR=$workDir`"",
        "set `"FASTEXEC_UNPRIV_NO_READ_FILE=$noReadFile`"",
        "set `"FASTEXEC_UNPRIV_RO_DIR=$roDir`"",
        "set `"FASTEXEC_UNPRIV_PROTECTED_FILE=$protectedFile`"",
        "set `"FASTEXEC_UNPRIV_NO_ACCESS_DIR=$noAccessDir`"",
        'set "FASTEXEC_TEST_RUNTIME_DIR="',
        "cd /d `"$workDir`"",
        "`"$stagedMcpTest`" --ignored unprivileged:: --test-threads=1 --nocapture > `"$outLog`" 2>&1",
        'set "rc=%ERRORLEVEL%"',
        "cd /d `"$stage`"",
        "set `"TEMP=$homeDir`"",
        "set `"TMP=$homeDir`"",
        "`"%SystemRoot%\System32\WindowsPowerShell\v1.0\powershell.exe`" -NoProfile -NonInteractive -ExecutionPolicy Bypass -File `"$cleanupPath`" > `"$cleanupLog`" 2>&1",
        'if not "%ERRORLEVEL%"=="0" if "%rc%"=="0" set "rc=1"',
        ">`"$exitTmp`" echo %rc%",
        "move /Y `"$exitTmp`" `"$exitFile`" >nul"
    )
    [System.IO.File]::WriteAllText($cmdPath, (($cmdLines -join "`r`n") + "`r`n"), (New-Object System.Text.ASCIIEncoding))
    Invoke-Checked 'icacls.exe' @($cmdPath, '/inheritance:r', '/grant:r', '*S-1-5-18:F', '*S-1-5-32-544:F', "*$($userSid):RX") 'icacls run.cmd'

    Invoke-Checked 'schtasks.exe' @('/create', '/tn', $taskName, '/tr', $cmdPath, '/sc', 'once', '/st', '00:00', '/ru', $userName, '/rp', $password, '/f') 'schtasks /create'
    $taskCreated = $true
    Invoke-Checked 'schtasks.exe' @('/run', '/tn', $taskName) 'schtasks /run'

    for ($waited = 0; ($waited -lt 300) -and (-not (Test-Path -LiteralPath $exitFile)); $waited += 2) {
        Stream-Output
        Start-Sleep -Seconds 2
    }
    $timedOut = -not (Test-Path -LiteralPath $exitFile)
    if ($timedOut) {
        # Leave run.cmd alive so the runtime owner can finish cleanup.
        Invoke-Cleanup {
            $ErrorActionPreference = 'SilentlyContinue'
            & taskkill.exe /F /T /FI $userFilter /IM mcp-test.exe 2>&1 | Out-Null
        }
        for ($grace = 0; ($grace -lt 15) -and (-not (Test-Path -LiteralPath $exitFile)); $grace++) {
            Start-Sleep -Seconds 1
        }
    }
    Stream-Output
    if (Test-Path -LiteralPath $cleanupLog) {
        Get-Content -LiteralPath $cleanupLog -ErrorAction SilentlyContinue
    }

    if ($logAbs -ne '' -and (Test-Path -LiteralPath $outLog)) {
        Copy-Item -LiteralPath $outLog -Destination $logAbs -Force
    }

    if ($timedOut) {
        throw "FAIL: unprivileged scheduled task did not finish within 300s"
    }

    $exitText = [System.IO.File]::ReadAllText($exitFile)
    $rc = 0
    if (($exitText -notmatch '\A(-?[0-9]+)\r?\n\z') -or (-not [int]::TryParse($Matches[1], [ref]$rc))) {
        throw "FAIL: invalid exit code in $exitFile"
    }
    if ($rc -ne 0) {
        throw "FAIL: unprivileged Windows run exited with code $rc"
    }

    $allLines = @(Get-Content -LiteralPath $outLog -Encoding UTF8 -ErrorAction SilentlyContinue)
    $required = @(
        'test unprivileged::ordinary_operations ... ok',
        'test unprivileged::permission_denied ... ok',
        'test unprivileged::daemon_lifecycle ... ok'
    )
    foreach ($req in $required) {
        $found = $false
        foreach ($line in $allLines) {
            if ($line.TrimEnd("`r") -ceq $req) {
                $found = $true
                break
            }
        }
        if (-not $found) {
            throw "FAIL: missing required pass line: $req"
        }
    }

    $summaryFound = $false
    foreach ($line in $allLines) {
        if ($line.Contains('test result: ok. 3 passed; 0 failed; 0 ignored;')) {
            $summaryFound = $true
            break
        }
    }
    if (-not $summaryFound) {
        throw 'FAIL: missing required summary line: test result: ok. 3 passed; 0 failed; 0 ignored;'
    }
} finally {
    # The task and its processes may have already exited.
    if ($taskCreated) {
        Invoke-Cleanup {
            $ErrorActionPreference = 'SilentlyContinue'
            & schtasks.exe /end /tn $taskName 2>&1 | Out-Null
        }
        Invoke-Cleanup {
            Invoke-Checked 'schtasks.exe' @('/delete', '/tn', $taskName, '/f') 'schtasks /delete'
        }
    }
    if ($userCreated) {
        Invoke-Cleanup {
            $ErrorActionPreference = 'SilentlyContinue'
            & taskkill.exe /F /FI $userFilter 2>&1 | Out-Null
        }
    }
    if ($policyModified) {
        Invoke-Cleanup {
            Invoke-Checked 'secedit.exe' @('/configure', '/db', $seceditDb, '/cfg', $restoreInf, '/areas', 'USER_RIGHTS') 'secedit /configure (restore)'
        }
    }
    if ($stageCreated) {
        Invoke-Cleanup { Remove-Item -LiteralPath $stage -Recurse -Force }
    }
    if ($policyDirCreated) {
        Invoke-Cleanup { Remove-Item -LiteralPath $policyDir -Recurse -Force }
    }
    if ($userCreated) {
        Invoke-Cleanup { Invoke-Checked 'net.exe' @('user', $userName, '/delete') "delete $userName" }
    }
}
if ($cleanupFailed) {
    throw "FAIL: unprivileged Windows cleanup failed for $userName"
}
Write-Output "PASS: unprivileged Windows contract tests passed as $userName"
