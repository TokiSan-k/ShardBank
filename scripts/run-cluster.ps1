<#
.SYNOPSIS
  Start, stop and inspect a local ShardBank cluster (ROADMAP 0.8).

.DESCRIPTION
  One java process per node in the config, all on this machine, each started from the
  project root so that a relative storage dir (./data) always lands in the same place.

  Running nodes are found by their command line (replica.jar ... --node N), not by a pid
  file, so stop and status also see nodes started by hand or by an earlier session.

  Stopping a node is a hard kill on Windows - the same as a crash. With engine: sqlite
  that is safe: a committed write is in the WAL file and survives it (ARCHITECTURE 15.1).

  'driver' opens the driver (ROADMAP 1.8) in this console, against the same -Config, so
  the nodes and the client can never be pointed at different files.

.EXAMPLE
  .\scripts\run-cluster.ps1 start                 # every node of config\cluster-3x3.yaml
  .\scripts\run-cluster.ps1 status
  .\scripts\run-cluster.ps1 stop -Node 3          # crash n3 ...
  .\scripts\run-cluster.ps1 start -Node 3         # ... and bring it back from its data file
  .\scripts\run-cluster.ps1 logs -Node 3
  .\scripts\run-cluster.ps1 stop
  .\scripts\run-cluster.ps1 reset                 # stop, then delete the data dir (asks first)
  .\scripts\run-cluster.ps1 start -Config config\cluster-1x5.yaml
  .\scripts\run-cluster.ps1 driver               # the shardbank> prompt
  .\scripts\run-cluster.ps1 driver -Csv driver\scenarios\02-cross-shard.csv
  .\scripts\run-cluster.ps1 driver -Csv driver\scenarios\01-arity-one.csv -NoPause
  .\scripts\run-cluster.ps1 start -CrashPoints    # nodes that can be told to halt (crash-test.ps1)
#>
[CmdletBinding()]
param(
    [Parameter(Position = 0, Mandatory = $true)]
    [ValidateSet('start', 'stop', 'restart', 'status', 'logs', 'reset', 'driver')]
    [string] $Command,

    [string] $Config = 'config\cluster-3x3.yaml',

    # Only this node: 3 for n3. Without it, every node in the config.
    [int] $Node = 0,

    # One console window per node, instead of hidden processes logging to logs\.
    [switch] $Windows,

    # Build first: mvn -o -q install -DskipTests.
    [switch] $Build,

    # start: nodes accept POST /crashpoint, which makes them halt themselves at a named
    # point (ROADMAP 5.2). crash-test.ps1 starts its nodes this way. Off by default: the
    # admin port has no auth.
    [switch] $CrashPoints,

    # reset: delete without asking.
    [switch] $Force,

    # start: how long to wait for every cluster to elect a leader.
    [int] $TimeoutSec = 180,

    # driver: a scenario file to run, set by set (ARCHITECTURE 21).
    [string] $Csv,

    # driver: run every set of -Csv without stopping in between, then exit.
    [switch] $NoPause,

    # driver: the client id. One driver per id at a time - a node keeps one session per id.
    [int] $Client = 1
)

$ErrorActionPreference = 'Stop'
$Root = Split-Path -Parent $PSScriptRoot
$Jar = Join-Path $Root 'replica\target\replica.jar'
$LogDir = Join-Path $Root 'logs'
# Every request below goes to 127.0.0.1: never through a system proxy, and do not spend
# time detecting one.
[System.Net.WebRequest]::DefaultWebProxy = New-Object System.Net.WebProxy

# ---- config ------------------------------------------------------------------------------

# A path as typed, relative to where you are or to the project root.
function Resolve-ProjectPath([string] $path, [string] $what) {
    if (Test-Path $path) { return (Resolve-Path $path).Path }
    $fromRoot = Join-Path $Root $path
    if (Test-Path $fromRoot) { return (Resolve-Path $fromRoot).Path }
    throw "$what not found: $path"
}

# Only what this script needs - nodes, engine, data dir - read with regexes over the shipped
# format. The node itself parses the file properly (ConfigLoader).
function Read-ClusterConfig([string] $path) {
    $nodes = @()
    $engine = 'memory'
    $dir = './data'
    foreach ($line in Get-Content $path) {
        $text = ($line -split '#', 2)[0]
        if ($text -match '^\s*-\s*\{\s*id:\s*n(\d+)\s*,\s*cluster:\s*c(\d+)\s*,\s*host:\s*([^,\s]+)\s*,\s*port:\s*(\d+)\s*,\s*admin:\s*(\d+)\s*\}') {
            $nodes += [pscustomobject]@{
                Id       = [int] $Matches[1]
                Name     = "n$($Matches[1])"
                Cluster  = "c$($Matches[2])"
                HostName = $Matches[3]
                Port     = [int] $Matches[4]
                Admin    = [int] $Matches[5]
            }
        } elseif ($text -match '^\s+engine:\s*(\S+)') {
            $engine = $Matches[1]
        } elseif ($text -match '^\s+dir:\s*(\S+)') {
            $dir = $Matches[1]
        }
    }
    if ($nodes.Count -eq 0) {
        throw "no nodes in $path (expected lines like '- {id: n1, cluster: c1, host: 127.0.0.1, port: 9001, admin: 9101}')"
    }
    # Nodes run with the project root as their working directory, so that is what a
    # relative dir is relative to.
    if ([System.IO.Path]::IsPathRooted($dir)) { $dataDir = $dir } else { $dataDir = Join-Path $Root $dir }
    return [pscustomobject]@{
        Path    = $path
        Nodes   = $nodes
        Engine  = $engine
        DataDir = [System.IO.Path]::GetFullPath($dataDir)
    }
}

# ---- what is running -----------------------------------------------------------------------

# Node id -> Win32_Process, for every replica.jar running on this machine.
function Get-NodeProcesses {
    $map = @{}
    foreach ($p in @(Get-CimInstance Win32_Process -Filter "Name = 'java.exe'")) {
        $cmd = $p.CommandLine
        if ($cmd -and ($cmd -match 'replica\.jar') -and ($cmd -match '--node\s+"?(\d+)')) {
            $map[[int] $Matches[1]] = $p
        }
    }
    return $map
}

# The node's /health JSON, or $null if it does not answer (down, starting, or 503).
function Get-Health($n) {
    try {
        return Invoke-RestMethod -Uri "http://$($n.HostName):$($n.Admin)/health" -TimeoutSec 2
    } catch {
        return $null
    }
}

# ---- commands ------------------------------------------------------------------------------

function Quote([string] $arg) {
    if ($arg -match '\s') { return '"' + $arg + '"' } else { return $arg }
}

function Start-Nodes($cfg, $targets) {
    if (-not (Test-Path $Jar)) {
        throw "$Jar not found - build first: mvn -o install -DskipTests (or add -Build)"
    }
    $running = Get-NodeProcesses
    $already = @($targets | Where-Object { $running.ContainsKey($_.Id) })
    if ($already.Count -gt 0) {
        Write-Host ("  already running, left alone: " + (($already | ForEach-Object { $_.Name }) -join ' '))
    }
    $toStart = @($targets | Where-Object { -not $running.ContainsKey($_.Id) })
    if ($toStart.Count -eq 0) { return $true }

    if ($cfg.Engine -eq 'sqlite' -and (Test-Path $cfg.DataDir) -and @(Get-ChildItem $cfg.DataDir -Filter '*.db').Count -gt 0) {
        Write-Host "  resuming from the data in $($cfg.DataDir) - 'reset' first for a clean start"
    }
    New-Item -ItemType Directory -Force $LogDir | Out-Null
    foreach ($n in $toStart) {
        $javaArgs = @('-jar', (Quote $Jar), '--config', (Quote $cfg.Path), '--node', "$($n.Id)")
        if ($CrashPoints) { $javaArgs += '--crashpoints' }
        if ($Windows) {
            Start-Process java -ArgumentList $javaArgs -WorkingDirectory $Root | Out-Null
        } else {
            Start-Process java -ArgumentList $javaArgs -WorkingDirectory $Root -WindowStyle Hidden `
                -RedirectStandardOutput (Join-Path $LogDir "$($n.Name).log") `
                -RedirectStandardError (Join-Path $LogDir "$($n.Name).err.log") | Out-Null
        }
        Write-Host "  started $($n.Name) ($($n.Cluster))  grpc :$($n.Port)  admin http://$($n.HostName):$($n.Admin)/health"
    }
    return (Wait-ForCluster $cfg $toStart)
}

# All nodes: until every cluster has a leader. One node: until it answers, because the
# rest of its cluster may be down on purpose.
function Wait-ForCluster($cfg, $started) {
    $clusters = @($cfg.Nodes | ForEach-Object { $_.Cluster } | Sort-Object -Unique)
    $wholeCluster = ($Node -eq 0)
    $begin = Get-Date
    $deadline = $begin.AddSeconds($TimeoutSec)
    if ($wholeCluster) { Write-Host -NoNewline "  waiting for a leader in each of $($clusters.Count) cluster(s)" }
    else { Write-Host -NoNewline "  waiting for $($started[0].Name) to answer" }
    while ((Get-Date) -lt $deadline) {
        Start-Sleep -Seconds 2
        $leaders = @{}
        $answering = 0
        foreach ($n in $cfg.Nodes) {
            $h = Get-Health $n
            if ($h) {
                if (@($started | Where-Object { $_.Id -eq $n.Id }).Count -gt 0) { $answering++ }
                if ($h.role -eq 'leader') { $leaders[$n.Cluster] = $n.Name }
            }
        }
        $ready = ($answering -eq $started.Count) -and ((-not $wholeCluster) -or $leaders.Count -eq $clusters.Count)
        if ($ready) {
            Write-Host (" - ready after {0:N0} s" -f ((Get-Date) - $begin).TotalSeconds)
            if ($wholeCluster) {
                Write-Host ("  leaders: " + (($leaders.Keys | Sort-Object | ForEach-Object { "$_=$($leaders[$_])" }) -join '  '))
            }
            return $true
        }
        Write-Host -NoNewline '.'
    }
    Write-Host ''
    Write-Warning "not ready after $TimeoutSec s. Check '.\scripts\run-cluster.ps1 status' and the logs in $LogDir"
    return $false
}

function Stop-Nodes($cfg, $targets) {
    $running = Get-NodeProcesses
    $stopped = 0
    foreach ($n in $targets) {
        if ($running.ContainsKey($n.Id)) {
            $procId = $running[$n.Id].ProcessId
            Stop-Process -Id $procId -Force -ErrorAction SilentlyContinue
            Write-Host "  stopped $($n.Name) (pid $procId)"
            $stopped++
        }
    }
    if ($stopped -eq 0) { Write-Host '  nothing to stop: none of those nodes is running' }
}

function Show-Status($cfg) {
    $running = Get-NodeProcesses
    $rows = foreach ($n in $cfg.Nodes) {
        $h = Get-Health $n
        $isRunning = $running.ContainsKey($n.Id)
        if ($h) { $role = $h.role }
        elseif ($isRunning) { $role = '(not answering)' }
        else { $role = 'down' }
        [pscustomobject]@{
            Node        = $n.Name
            Cluster     = $n.Cluster
            Pid         = $(if ($isRunning) { $running[$n.Id].ProcessId } else { '-' })
            Role        = $role
            LastApplied = $(if ($h) { $h.lastAppliedSeq } else { '' })
            Failed      = $(if ($h -and $h.failed) { 'FAILED' } else { '' })
            Admin       = "http://$($n.HostName):$($n.Admin)"
        }
    }
    $rows | Format-Table -AutoSize | Out-String -Width 200 | Write-Host
    Write-Host "  config: $($cfg.Path)"
    Write-Host "  engine: $($cfg.Engine)   data: $($cfg.DataDir)   logs: $LogDir"
}

# In this console, not Start-Process: the driver reads what you type.
function Start-Driver($cfg) {
    $driverJar = Join-Path $Root 'driver\target\driver.jar'
    if (-not (Test-Path $driverJar)) {
        throw "$driverJar not found - build first: mvn -o install -DskipTests (or add -Build)"
    }
    $anyAnswering = $false
    foreach ($n in $cfg.Nodes) {
        if (Get-Health $n) { $anyAnswering = $true; break }
    }
    if (-not $anyAnswering) {
        Write-Warning "no node of this config answers - start the cluster first: .\scripts\run-cluster.ps1 start"
    }
    $driverArgs = @('-jar', $driverJar, '--config', $cfg.Path, '--client', "$Client")
    if ($Csv) { $driverArgs += @('--csv', (Resolve-ProjectPath $Csv 'scenario file')) }
    if ($NoPause) { $driverArgs += '--no-pause' }
    Push-Location $Root
    try { & java @driverArgs } finally { Pop-Location }
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
}

function Reset-Data($cfg) {
    Stop-Nodes $cfg $cfg.Nodes
    if ($cfg.Engine -ne 'sqlite') {
        Write-Host "  engine is $($cfg.Engine): state lives in each process, so a fresh start is already clean"
        return
    }
    if (-not (Test-Path $cfg.DataDir)) {
        Write-Host "  nothing to delete: $($cfg.DataDir) does not exist"
        return
    }
    $files = @(Get-ChildItem $cfg.DataDir -File)
    Write-Host "  this deletes $($cfg.DataDir): $($files.Count) file(s) - every node's Paxos log, balances and sessions"
    if (-not $Force) {
        $answer = Read-Host '  delete it? [y/N]'
        if ($answer -ne 'y') { Write-Host '  kept'; return }
    }
    # A process that was just killed can hold its files open for a moment.
    for ($attempt = 1; $attempt -le 10; $attempt++) {
        try {
            Remove-Item -Recurse -Force $cfg.DataDir
            Write-Host '  deleted. The next start creates fresh files, migrates them, and seeds every account again.'
            return
        } catch {
            if ($attempt -eq 10) { throw }
            Start-Sleep -Milliseconds 500
        }
    }
}

# ---- main ----------------------------------------------------------------------------------

$cfg = Read-ClusterConfig (Resolve-ProjectPath $Config 'config')
$targets = $cfg.Nodes
if ($Node -gt 0) {
    $targets = @($cfg.Nodes | Where-Object { $_.Id -eq $Node })
    if ($targets.Count -eq 0) { throw "n$Node is not in $($cfg.Path)" }
}

if ($Build) {
    Write-Host '  building: mvn -o -q install -DskipTests'
    Push-Location $Root
    try { & mvn -o -q install -DskipTests } finally { Pop-Location }
    if ($LASTEXITCODE -ne 0) { throw "build failed (exit code $LASTEXITCODE)" }
}

switch ($Command) {
    'start' {
        if (-not (Start-Nodes $cfg $targets)) { exit 1 }
    }
    'stop' {
        Stop-Nodes $cfg $targets
    }
    'restart' {
        Stop-Nodes $cfg $targets
        Start-Sleep -Seconds 1
        if (-not (Start-Nodes $cfg $targets)) { exit 1 }
    }
    'status' {
        Show-Status $cfg
    }
    'logs' {
        if ($Node -le 0) { throw "logs needs -Node, for example: .\scripts\run-cluster.ps1 logs -Node 3" }
        $file = Join-Path $LogDir "n$Node.log"
        if (-not (Test-Path $file)) { throw "no log at $file (a node started with -Windows logs to its own window)" }
        Get-Content $file -Tail 40 -Wait
    }
    'reset' {
        Reset-Data $cfg
    }
    'driver' {
        Start-Driver $cfg
    }
}
