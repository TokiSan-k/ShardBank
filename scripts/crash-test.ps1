<#
.SYNOPSIS
  ROADMAP 5.2: kill -9 nodes at named points mid-2PC, restart them from their data files,
  and check that the cluster converges with every invariant intact.

.DESCRIPTION
  Until M5, "failure" meant F/R: a node that stops hearing but keeps its memory. Here the
  process dies (Runtime.halt, same as kill -9) and only its SQLite file survives.

  Each round of the matrix:
    1. waits until the cluster has settled, and finds each cluster's leader;
    2. arms a crash point on the victim(s) - POST /crashpoint (CrashPoints.java);
    3. runs ONE operation through the driver, on accounts no other round touches, and
       records what the client was told: COMMITTED, ABORTED_*, or NO REPLY;
    4. waits for the victim to die, and checks its stderr for the CRASHPOINT line - a
       point that never fired makes the round INVALID, not passed;
    5. restarts every dead node (run-cluster.ps1 start), from its data file;
    6. waits until every cluster has settled: all nodes up, equal lastApplied and state
       digest within a cluster, nothing in doubt, no locks held anywhere (I5);
    7. checks: I1 (money plus fees is what it should be), I4 (both halves of the
       transaction moved, or neither), the answer against the state (COMMITTED means it
       happened, ABORTED means it did not, NO REPLY allows either), and the row's own
       expectation;
    8. checks liveness: a fresh cross-shard payment commits.

  It runs its own cluster: config\cluster-3x3.yaml with engine: sqlite and the data in
  data\crash-test, on the same ports, so a cluster you started yourself must be stopped
  first. Each run's evidence (driver output, the victims' logs, results.txt) goes to
  logs\crash-test\<time>.

  Slow by nature: every round restarts at least one JVM. Expect a minute or two per row.

.EXAMPLE
  .\scripts\crash-test.ps1 -List                # the matrix, and nothing else
  .\scripts\crash-test.ps1                      # every row
  .\scripts\crash-test.ps1 -Rows 6,7,8          # just these
  .\scripts\crash-test.ps1 -Random 10 -Seed 7   # 10 rounds drawn from the single-victim rows
  .\scripts\crash-test.ps1 -Rows 8 -StopOnFail -KeepRunning   # leave a failure up to inspect
  .\scripts\crash-test.ps1 -Rows 9 -Resume -KeepRunning         # next round on the same cluster
#>
[CmdletBinding()]
param(
    # Matrix rows to run, by Id. Default: all of them.
    [int[]] $Rows,

    # Instead of -Rows: this many rounds, each a random single-victim row.
    [int] $Random = 0,

    [int] $Seed = -1,

    # Print the matrix and exit.
    [switch] $List,

    # Build first: mvn -o -q install -DskipTests.
    [switch] $Build,

    # Stop at the first FAIL, leaving the evidence as it is.
    [switch] $StopOnFail,

    # Leave the cluster running at the end.
    [switch] $KeepRunning,

    # Carry on with the test cluster and data a previous run left (with -KeepRunning, or
    # stopped): no reset, so no 80 s cold start of all nine, and rounds continue from the
    # last one's number so every round still has accounts of its own.
    [switch] $Resume,

    # The config the test cluster is made from. Its storage section is overridden.
    [string] $BaseConfig = 'config\cluster-3x3.yaml',

    # How long a restart plus settling may take. A cold JVM with Hibernate takes a while here.
    [int] $SettleSec = 300,

    # JVM options for nodes and driver: nine JVMs on one machine need small heaps.
    [string] $JavaOptions = '-Xmx256m -XX:+UseSerialGC -XX:TieredStopAtLevel=1'
)

$ErrorActionPreference = 'Stop'
$Root = Split-Path -Parent $PSScriptRoot
$RunCluster = Join-Path $PSScriptRoot 'run-cluster.ps1'
$DriverJar = Join-Path $Root 'driver\target\driver.jar'
$LogDir = Join-Path $Root 'logs'
$WorkDir = Join-Path $LogDir 'crash-test'
[System.Net.WebRequest]::DefaultWebProxy = New-Object System.Net.WebProxy

# The client id every operation of the test is sent under. One driver at a time uses it.
$ClientId = 52
# Accounts start at S = 10, C = 10 in the shipped configs (demo profile). Read below.
$Amount = 5          # every SEND_PAYMENT moves this much
$CheckAmount = 25    # every WRITE_CHECK writes this much: 25 > S + C = 20, so it pays the penalty
$MaxRounds = 199     # each round gets its own accounts; see Get-Accounts

# ---- the matrix ----------------------------------------------------------------------------
#
# c1 coordinates (N1 is in c1), c2 participates. Arm: who is armed at which point - Role is
# leader, backup (one of them) or backups (all of them). Deaths: how many armed nodes must
# die for the round to count. K: what the transaction may have done in the end, 0 or 1 -
# where 0 is allowed for a transaction that aborted, 1 is too when the client's retry (the
# same request, resent by the client library while the cluster recovers) ran it again.

function Row($id, $op, $arm, $k, $what, $deaths = 1, $after = $null) {
    [pscustomobject]@{ Id = $id; Op = $op; Arm = $arm; K = $k; What = $what; Deaths = $deaths; After = $after }
}
function At($cluster, $role, $point) { @{ Cluster = $cluster; Role = $role; Point = $point } }

$Matrix = @(
    (Row 1 'SP' @((At 'c1' 'leader' 'before-send:Accept:P')) @(0, 1) `
        'coordinator leader dies after TPC_PREPARE, before its own P (read-resolution window)')
    (Row 2 'AMG' @((At 'c1' 'leader' 'before-send:Accept:P')) @(0, 1) `
        'the same for AMALGAMATE: c2 holds a P built from an M c1 never logged (11.5)')
    (Row 3 'SP' @((At 'c2' 'leader' 'before-send:Accept:P')) @(0, 1) `
        'participant leader dies before PREPARED')
    (Row 4 'SP' @((At 'c2' 'leader' 'before-send:TpcPrepared')) @(0, 1) `
        'participant leader dies after its P executed, before voting YES')
    (Row 5 'SP' @((At 'c1' 'leader' 'before-send:Accept:C')) @(0, 1) `
        'coordinator leader dies after P, before C: the new leader must abort')
    (Row 6 'SP' @((At 'c1' 'leader' 'before-send:Commit:C')) @(1) `
        'the classic: C chosen on a quorum, COMMIT never sent')
    (Row 7 'SP' @((At 'c1' 'leader' 'before-send:TpcCommit')) @(1) `
        'C executed on c1, TPC_COMMIT never sent: c2 must ask')
    (Row 8 'SP' @((At 'c2' 'leader' 'before-send:Accept:C')) @(1) `
        'participant voted YES, dies before its C: it must not decide alone')
    (Row 9 'SP' @((At 'c2' 'leader' 'before-send:TpcAck')) @(1) `
        'participant applied C, ACK never sent: c1 re-sends, c2 answers from its log')
    (Row 10 'SP' @((At 'c1' 'leader' 'before-reply')) @(1) `
        'everything done, only the reply lost')
    (Row 11 'SP' @((At 'c1' 'backup' 'before-send:Accepted:C')) @(1) `
        'a backup dies mid-protocol and catches up after restart')
    (Row 12 'SP' @((At 'c1' 'leader' 'before-send:TpcCommit')) @(1) `
        'the whole coordinator cluster dies with C logged: only disk survives' 1 'kill-cluster:c1')
    (Row 13 'SP' @((At 'c1' 'leader' 'before-send:Accept:C'), (At 'c1' 'backups' 'before-send:Accept:A')) @(0, 1) `
        'the recoverer dies too: the new c1 leader halts proposing the recovery ABORT' 2 'disarm')
    (Row 14 'WC' @((At 'c1' 'leader' 'before-reply')) @(0, 1) `
        'overdrafting WRITE_CHECK, reply lost: the retry must not charge it (or its fee) twice')
    (Row 15 'AMG' @((At 'c1' 'leader' 'before-send:TpcCommit')) @(1) `
        'AMALGAMATE with C logged, TPC_COMMIT never sent: the absolute set survives recovery')
    # The row where c2 never prepared. In every row above where c1's 'P' is in doubt, c2 had
    # already voted YES, so a recovery that wrongly COMMITTED would still end consistent.
    (Row 16 'SP' @((At 'c2' 'leader' 'before-send:Accept:P'), (At 'c1' 'leader' 'before-send:Accept:A')) @(0, 1) `
        'c2 never prepares, c1 dies proposing its timeout ABORT: the next c1 leader must abort, not commit' 2)
)
# -Random draws from the rows with one victim and nothing to do after it dies.
$RandomPool = @($Matrix | Where-Object { $_.Deaths -eq 1 -and -not $_.After })

if ($List) {
    $Matrix | ForEach-Object {
        $arms = ($_.Arm | ForEach-Object { "$($_.Cluster) $($_.Role) @ $($_.Point)" }) -join ' + '
        [pscustomobject]@{ Row = $_.Id; Op = $_.Op; Armed = $arms; K = ($_.K -join ','); What = $_.What }
    } | Format-Table -AutoSize -Wrap | Out-String -Width 220 | Write-Host
    return
}

# ---- config --------------------------------------------------------------------------------

function Resolve-ProjectPath([string] $path) {
    if (Test-Path $path) { return (Resolve-Path $path).Path }
    $fromRoot = Join-Path $Root $path
    if (Test-Path $fromRoot) { return (Resolve-Path $fromRoot).Path }
    throw "not found: $path"
}

# The base config with its storage pointed at sqlite in data\crash-test: kill -9 against a
# store that dies with the process would test nothing, and the user's data stays untouched.
function New-TestConfig([string] $base, [string] $out) {
    $lines = foreach ($line in Get-Content $base) {
        if ($line -match '^(\s+)engine:\s*\S+') { "$($Matches[1])engine: sqlite" }
        elseif ($line -match '^(\s+)dir:\s*\S+') { "$($Matches[1])dir: ./data/crash-test" }
        else { $line }
    }
    New-Item -ItemType Directory -Force (Split-Path $out) | Out-Null
    Set-Content -Path $out -Value $lines -Encoding ascii
}

function Read-TestConfig([string] $path) {
    $nodes = @(); $ranges = @(); $sys = @{}
    foreach ($line in Get-Content $path) {
        $text = ($line -split '#', 2)[0]
        if ($text -match '^\s*-\s*\{\s*id:\s*n(\d+)\s*,\s*cluster:\s*(c\d+)\s*,\s*host:\s*([^,\s]+)\s*,\s*port:\s*(\d+)\s*,\s*admin:\s*(\d+)\s*\}') {
            $nodes += [pscustomobject]@{ Id = [int] $Matches[1]; Name = "n$($Matches[1])"; Cluster = $Matches[2]; HostName = $Matches[3]; Admin = [int] $Matches[5] }
        } elseif ($text -match '^\s*-\s*\{\s*lo:\s*(\d+)\s*,\s*hi:\s*(\d+)\s*,\s*cluster:\s*(c\d+)\s*\}') {
            $ranges += [pscustomobject]@{ Lo = [int] $Matches[1]; Hi = [int] $Matches[2]; Cluster = $Matches[3] }
        } elseif ($text -match '^\s+(accounts|initialSavings|initialChecking|penalty):\s*(-?\d+)') {
            $sys[$Matches[1]] = [long] $Matches[2]
        }
    }
    foreach ($k in 'accounts', 'initialSavings', 'initialChecking', 'penalty') {
        if (-not $sys.ContainsKey($k)) { throw "$path has no system.$k" }
    }
    return [pscustomobject]@{ Path = $path; Nodes = $nodes; Ranges = $ranges; System = $sys }
}

function Owner([int] $account) {
    foreach ($r in $Cfg.Ranges) { if ($account -ge $r.Lo -and $account -le $r.Hi) { return $r.Cluster } }
    throw "no cluster owns account $account"
}

function NodesOf([string] $cluster) { @($Cfg.Nodes | Where-Object { $_.Cluster -eq $cluster }) }

# ---- the nodes -----------------------------------------------------------------------------

# Node id -> process, for every replica.jar on this machine, with the config it runs.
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

function Invoke-Admin($n, [string] $method, [string] $path, [int] $timeoutSec = 10) {
    $r = Invoke-RestMethod -Method $method -Uri "http://$($n.HostName):$($n.Admin)$path" -TimeoutSec $timeoutSec
    if ($r -is [string] -and $r.TrimStart().StartsWith('{')) { return ($r | ConvertFrom-Json) }
    return $r
}

# /check, or $null if the node does not answer.
function Get-Check($n) {
    try { return Invoke-Admin $n 'GET' '/check' 15 } catch { return $null }
}

function Get-Balance($n, [int] $account) {
    $text = Invoke-Admin $n 'GET' "/print/balance?account=$account"
    if ($text -notmatch 'S=(-?\d+) C=(-?\d+)') { throw "$($n.Name) has no account $account`: $text" }
    return [pscustomobject]@{ S = [long] $Matches[1]; C = [long] $Matches[2] }
}

# Every node down is started again - with crash points on, so it can be a victim later.
function Start-Missing {
    # run-cluster.ps1 calls exit only to fail, so a success leaves LASTEXITCODE as it was.
    $global:LASTEXITCODE = 0
    & $RunCluster start -Config $Cfg.Path -CrashPoints -TimeoutSec $SettleSec
    if ($global:LASTEXITCODE -ne 0) { throw "run-cluster.ps1 start failed (exit $global:LASTEXITCODE)" }
}

# Settled: every node answers, each cluster's nodes agree on lastApplied and digest, nothing
# is in doubt and nothing is locked anywhere (I5), and each cluster has one leader. Returns
# the /check of every node, or throws with what had not settled.
function Wait-Settled([int] $timeoutSec = $SettleSec) {
    $deadline = (Get-Date).AddSeconds($timeoutSec)
    $why = 'not checked yet'
    while ($true) {
        $checks = @{}
        $why = $null
        foreach ($n in $Cfg.Nodes) {
            $c = Get-Check $n
            if (-not $c) { $why = "$($n.Name) does not answer /check"; break }
            $checks[$n.Name] = $c
        }
        if (-not $why) {
            foreach ($cl in ($Cfg.Nodes | ForEach-Object { $_.Cluster } | Sort-Object -Unique)) {
                $cs = @(NodesOf $cl | ForEach-Object { $checks[$_.Name] })
                $leaders = @($cs | Where-Object { $_.role -eq 'leader' })
                if ($leaders.Count -ne 1) { $why = "$cl has $($leaders.Count) leaders"; break }
                if (@($cs | ForEach-Object { $_.lastApplied } | Sort-Object -Unique).Count -ne 1) {
                    $why = "$cl lastApplied differs: " + (($cs | ForEach-Object { "$($_.node)=$($_.lastApplied)" }) -join ' '); break
                }
                if (@($cs | ForEach-Object { $_.digest } | Sort-Object -Unique).Count -ne 1) {
                    $why = "$cl replicas disagree on state: " + (($cs | ForEach-Object { "$($_.node)=$($_.digest)" }) -join ' '); break
                }
                $busy = @($cs | Where-Object { $_.inDoubt -ne 0 -or $_.locks -ne 0 })
                if ($busy.Count -gt 0) {
                    $why = "$cl not quiet: " + (($busy | ForEach-Object { "$($_.node) inDoubt=$($_.inDoubt) locks=$($_.locks)" }) -join ' '); break
                }
            }
        }
        if (-not $why) { return $checks }
        if ((Get-Date) -gt $deadline) { throw "did not settle in $timeoutSec s: $why" }
        Start-Sleep -Seconds 2
    }
}

# I1's two sides, from one node per cluster (settled, so any one will do).
function Get-Totals($checks) {
    $sum = 0L; $fees = 0L
    foreach ($cl in ($Cfg.Nodes | ForEach-Object { $_.Cluster } | Sort-Object -Unique)) {
        $c = $checks[(NodesOf $cl)[0].Name]
        $sum += [long] $c.sum; $fees += [long] $c.fees
    }
    return [pscustomobject]@{ Sum = $sum; Fees = $fees; Total = $sum + $fees }
}

function Find-Leader($checks, [string] $cluster) {
    $name = @(NodesOf $cluster | Where-Object { $checks[$_.Name].role -eq 'leader' })[0].Name
    return @($Cfg.Nodes | Where-Object { $_.Name -eq $name })[0]
}

# ---- the driver ----------------------------------------------------------------------------

# Runs the operations through driver.jar's prompt, one per line, and returns each one's
# outcome: COMMITTED, ABORTED_*, ..., or NO REPLY.
function Invoke-Driver([string[]] $ops, [string] $tag) {
    $in = Join-Path $RunDir "$tag.in.txt"
    $out = Join-Path $RunDir "$tag.driver.txt"
    $err = Join-Path $RunDir "$tag.driver.err.txt"
    Set-Content -Path $in -Value (@($ops) + 'quit') -Encoding ascii
    $javaArgs = @('-jar', "`"$DriverJar`"", '--config', "`"$($Cfg.Path)`"", '--client', "$ClientId")
    $p = Start-Process java -ArgumentList $javaArgs -WorkingDirectory $Root -NoNewWindow -PassThru `
        -RedirectStandardInput $in -RedirectStandardOutput $out -RedirectStandardError $err
    if (-not $p.WaitForExit(180000)) {
        Stop-Process -Id $p.Id -Force -ErrorAction SilentlyContinue
        throw "the driver did not finish in 180 s (see $out)"
    }
    $text = Get-Content $out -Raw
    $outcomes = @()
    foreach ($op in $ops) {
        $m = [regex]::Match($text, [regex]::Escape($op) + '\s+(NO REPLY|[A-Z_]+)')
        if (-not $m.Success) { throw "no outcome for $op in the driver's output (see $out)" }
        $outcomes += $m.Groups[1].Value
    }
    # The comma keeps a one-element array an array: PowerShell would unroll it to a string.
    return ,$outcomes
}

# ---- one round -----------------------------------------------------------------------------

# Accounts of round r, distinct from every other round's: c1 1000-1799, c2 4000-4799.
function Get-Accounts([int] $r) {
    [pscustomobject]@{ SpFrom = 1000 + $r; SpTo = 4000 + $r; AmgFrom = 1200 + $r; AmgTo = 4200 + $r
                       Check = 1400 + $r; LiveFrom = 1600 + $r; LiveTo = 4600 + $r }
}

function OpText($row, $a) {
    switch ($row.Op) {
        'SP'  { "SP($($a.SpFrom), $($a.SpTo), $Amount)" }
        'AMG' { "AMG($($a.AmgFrom), $($a.AmgTo))" }
        'WC'  { "WC($($a.Check), $CheckAmount)" }
    }
}

# How far the round's transaction got, read from the settled state: 0 (no trace) or 1 (all
# of it), the same on both clusters - anything else is a finding. Returns K, or Problem.
function Measure-K($row, $a, $checks) {
    $s0 = $Cfg.System.initialSavings; $c0 = $Cfg.System.initialChecking
    function Bal([int] $acct) { Get-Balance (Find-Leader $checks (Owner $acct)) $acct }
    function Side([string] $label, $b, $zero, $one) {
        if ($b.S -eq $zero[0] -and $b.C -eq $zero[1]) { return 0 }
        if ($b.S -eq $one[0] -and $b.C -eq $one[1]) { return 1 }
        return "$label is S=$($b.S) C=$($b.C): neither untouched ($($zero -join '/')) nor done once ($($one -join '/'))"
    }
    switch ($row.Op) {
        'SP' {
            $k1 = Side "N1=$($a.SpFrom)" (Bal $a.SpFrom) @($s0, $c0) @($s0, ($c0 - $Amount))
            $k2 = Side "N2=$($a.SpTo)" (Bal $a.SpTo) @($s0, $c0) @($s0, ($c0 + $Amount))
        }
        'AMG' {
            $k1 = Side "N1=$($a.AmgFrom)" (Bal $a.AmgFrom) @($s0, $c0) @(0, 0)
            $k2 = Side "N2=$($a.AmgTo)" (Bal $a.AmgTo) @($s0, $c0) @($s0, ($c0 + $s0 + $c0))
        }
        'WC' {
            $penalty = 0
            if ($s0 + $c0 -lt $CheckAmount) { $penalty = $Cfg.System.penalty }
            $k1 = Side "N=$($a.Check)" (Bal $a.Check) @($s0, $c0) @($s0, ($c0 - $CheckAmount - $penalty))
            $k2 = $k1
        }
    }
    if ($k1 -is [string]) { return @{ Problem = $k1 } }
    if ($k2 -is [string]) { return @{ Problem = $k2 } }
    if ($k1 -ne $k2) { return @{ Problem = "I4: c1's half moved k=$k1, c2's half k=$k2 - one cluster committed, the other did not" } }
    return @{ K = $k1 }
}

function Copy-Evidence([string] $tag, $names) {
    foreach ($name in $names) {
        foreach ($suffix in '.log', '.err.log') {
            $f = Join-Path $LogDir "$name$suffix"
            if (Test-Path $f) { Copy-Item $f (Join-Path $RunDir "$tag-$name$suffix") -Force }
        }
    }
}

function Invoke-Round([int] $r, $row) {
    $tag = 'round-{0:D3}-row{1}' -f $r, $row.Id
    $a = Get-Accounts $r
    $op = OpText $row $a
    $started = Get-Date
    $result = [ordered]@{ Round = $r; Row = $row.Id; Op = $op; Victims = ''; Answer = ''; K = ''; Result = ''; Detail = ''; Sec = 0 }

    Write-Host ''
    Write-Host ("== round {0}, row {1}: {2}" -f $r, $row.Id, $row.What)
    $checks = Wait-Settled
    $before = Get-Totals $checks
    if ($before.Total -ne $script:Expected.Total -or $before.Fees -ne $script:Expected.Fees) {
        throw "I1 before the round: total=$($before.Total) fees=$($before.Fees), expected total=$($script:Expected.Total) fees=$($script:Expected.Fees)"
    }

    # Arm. Victims are named now, from who leads at this moment.
    $armed = @()
    foreach ($spec in $row.Arm) {
        $leader = Find-Leader $checks $spec.Cluster
        $targets = switch ($spec.Role) {
            'leader'  { @($leader) }
            'backup'  { @(NodesOf $spec.Cluster | Where-Object { $_.Id -ne $leader.Id })[0] }
            'backups' { @(NodesOf $spec.Cluster | Where-Object { $_.Id -ne $leader.Id }) }
        }
        foreach ($t in @($targets)) {
            Invoke-Admin $t 'POST' "/crashpoint?name=$([uri]::EscapeDataString($spec.Point))&nth=1" | Out-Null
            $armed += [pscustomobject]@{ Node = $t; Point = $spec.Point }
            Write-Host "   armed $($t.Name) ($($spec.Cluster) $($spec.Role)) at $($spec.Point)"
        }
    }

    Write-Host "   driver: $op"
    $answer = (Invoke-Driver @($op) $tag)[0]
    $result.Answer = $answer
    Write-Host "   client was told: $answer"

    # Wait for the deaths. Every armed node that died must have died at its point.
    $deadline = (Get-Date).AddSeconds(60)
    do {
        $running = Get-NodeProcesses
        $dead = @($armed | Where-Object { -not $running.ContainsKey($_.Node.Id) })
        if ($dead.Count -ge $row.Deaths) { break }
        Start-Sleep -Seconds 1
    } while ((Get-Date) -lt $deadline)
    $running = Get-NodeProcesses
    $dead = @($armed | Where-Object { -not $running.ContainsKey($_.Node.Id) })
    $result.Victims = ($dead | ForEach-Object { "$($_.Node.Name)@$($_.Point -replace '^before-send:', '')" }) -join ' '
    Copy-Evidence $tag ($dead | ForEach-Object { $_.Node.Name })

    $unexpected = @($Cfg.Nodes | Where-Object { $id = $_.Id; -not $running.ContainsKey($id) -and @($dead | Where-Object { $_.Node.Id -eq $id }).Count -eq 0 })
    foreach ($d in $dead) {
        $errLog = Join-Path $RunDir "$tag-$($d.Node.Name).err.log"
        if (-not ((Test-Path $errLog) -and (Select-String -Path $errLog -SimpleMatch "CRASHPOINT $($d.Point)" -Quiet))) {
            $unexpected += $d.Node
        }
    }

    # Disarm whoever was armed and lived, so a point cannot fire in a later round.
    foreach ($x in $armed) {
        if ($running.ContainsKey($x.Node.Id)) {
            try { Invoke-Admin $x.Node 'DELETE' '/crashpoint' | Out-Null } catch { }
        }
    }

    if ($unexpected.Count -gt 0) {
        Copy-Evidence $tag ($unexpected | ForEach-Object { $_.Name })
        $result.Result = 'FAIL'
        $result.Detail = 'died without reaching its crash point: ' + (($unexpected | ForEach-Object { $_.Name } | Sort-Object -Unique) -join ' ')
    } elseif ($dead.Count -lt $row.Deaths) {
        $result.Result = 'INVALID'
        $result.Detail = "only $($dead.Count) of $($row.Deaths) crash point(s) fired: nothing was tested"
    }

    if ($row.After -like 'kill-cluster:*') {
        $cl = $row.After.Split(':')[1]
        foreach ($n in (NodesOf $cl)) {
            if ((Get-NodeProcesses).ContainsKey($n.Id)) {
                & $RunCluster stop -Config $Cfg.Path -Node $n.Id
            }
        }
        Write-Host "   stopped the rest of $($cl): the whole cluster restarts from disk"
    }

    Write-Host '   restarting the dead'
    Start-Missing
    $checks = Wait-Settled
    $after = Get-Totals $checks

    if (-not $result.Result) {
        $m = Measure-K $row $a $checks
        if ($m.Problem) {
            $result.Result = 'FAIL'; $result.Detail = $m.Problem
        } else {
            $k = $m.K
            $result.K = $k
            $script:Expected.Total -= $(if ($row.Op -eq 'WC') { $CheckAmount * $k } else { 0 })
            if ($row.Op -eq 'WC' -and $k -eq 1 -and ($Cfg.System.initialSavings + $Cfg.System.initialChecking) -lt $CheckAmount) {
                $script:Expected.Fees += $Cfg.System.penalty
            }
            $problems = @()
            if ($after.Total -ne $script:Expected.Total) { $problems += "I1: money+fees is $($after.Total), expected $($script:Expected.Total)" }
            if ($after.Fees -ne $script:Expected.Fees) { $problems += "fees are $($after.Fees), expected $($script:Expected.Fees)" }
            if ($row.K -notcontains $k) { $problems += "k=$k, but this row allows only $($row.K -join ' or ')" }
            if ($answer -eq 'COMMITTED' -and $k -ne 1) { $problems += 'the client was told COMMITTED, but nothing happened' }
            if ($answer -like 'ABORTED*' -and $k -ne 0) { $problems += "the client was told $answer, but it happened" }
            if ($answer -ne 'COMMITTED' -and $answer -ne 'NO REPLY' -and $answer -notlike 'ABORTED*') { $problems += "unexpected answer $answer" }
            if ($problems.Count -gt 0) {
                $result.Result = 'FAIL'; $result.Detail = $problems -join '; '
            }
        }
    }
    # Keep the running totals honest even after a failure, so later rounds report their own.
    $script:Expected.Total = $after.Total; $script:Expected.Fees = $after.Fees

    # Liveness: the system still commits after all that.
    if ($result.Result -ne 'FAIL') {
        $live = "SP($($a.LiveFrom), $($a.LiveTo), 1)"
        $liveAnswer = (Invoke-Driver @($live) "$tag-live")[0]
        if ($liveAnswer -ne 'COMMITTED') {
            $result.Result = 'FAIL'; $result.Detail = "liveness: $live was $liveAnswer"
        }
    }
    if (-not $result.Result) { $result.Result = 'PASS' }
    $result.Sec = [int] ((Get-Date) - $started).TotalSeconds
    $color = switch ($result.Result) { 'PASS' { 'Green' } 'INVALID' { 'Yellow' } default { 'Red' } }
    Write-Host ("   {0}  k={1}  {2}" -f $result.Result, $result.K, $result.Detail) -ForegroundColor $color
    return [pscustomobject]$result
}

# ---- main ----------------------------------------------------------------------------------

if ($Seed -lt 0) { $Seed = Get-Random -Maximum 100000 }
$plan = @()
if ($Random -gt 0) {
    $rng = New-Object System.Random $Seed
    for ($i = 0; $i -lt $Random; $i++) { $plan += $RandomPool[$rng.Next($RandomPool.Count)] }
} elseif ($Rows) {
    foreach ($id in $Rows) {
        $row = @($Matrix | Where-Object { $_.Id -eq $id })
        if ($row.Count -eq 0) { throw "no row $($id): see -List" }
        $plan += $row[0]
    }
} else {
    $plan = $Matrix
}

if ($Build) {
    Push-Location $Root
    try { & mvn -o -q install -DskipTests } finally { Pop-Location }
    if ($LASTEXITCODE -ne 0) { throw "build failed (exit code $LASTEXITCODE)" }
}
foreach ($jar in (Join-Path $Root 'replica\target\replica.jar'), $DriverJar) {
    if (-not (Test-Path $jar)) { throw "$jar not found - build first (or add -Build)" }
}

$RunDir = Join-Path $WorkDir (Get-Date -Format 'yyyyMMdd-HHmmss')
New-Item -ItemType Directory -Force $RunDir | Out-Null
$cfgPath = Join-Path $WorkDir 'cluster.yaml'
New-TestConfig (Resolve-ProjectPath $BaseConfig) $cfgPath
$Cfg = Read-TestConfig $cfgPath
$DataDir = Join-Path $Root 'data\crash-test'
# The last round number used on this data, so a -Resume run picks fresh accounts. Lives in
# the data dir, so a reset forgets it together with the accounts it protects.
$RoundFile = Join-Path $DataDir 'crash-test-rounds.txt'
$firstRound = 1
if ($Resume -and (Test-Path $RoundFile)) { $firstRound = [int] (Get-Content $RoundFile -TotalCount 1) + 1 }
if ($firstRound + $plan.Count - 1 -gt $MaxRounds) {
    throw "rounds $firstRound..$($firstRound + $plan.Count - 1) would run out of accounts (at most $MaxRounds per data set): run without -Resume to start fresh"
}

# The nodes use the same ports as any other cluster from the same base config.
$foreign = @((Get-NodeProcesses).Values | Where-Object { $_.CommandLine -notmatch [regex]::Escape($cfgPath) })
if ($foreign.Count -gt 0) {
    throw "replica.jar is already running from another config (pids $(($foreign | ForEach-Object { $_.ProcessId }) -join ', ')) - stop it first: .\scripts\run-cluster.ps1 stop"
}

$savedOptions = $env:JAVA_TOOL_OPTIONS
$env:JAVA_TOOL_OPTIONS = $JavaOptions
$results = @()
try {
    Write-Host "crash test: $($plan.Count) round(s), rows $(($plan | ForEach-Object { $_.Id }) -join ','), seed $Seed"
    Write-Host "  evidence: $RunDir"
    if (-not $Resume) {
        & $RunCluster reset -Config $Cfg.Path -Force
    }
    Start-Missing
    $t0 = Get-Totals (Wait-Settled)
    if ($t0.Fees -eq 0) {
        # A fee on the books from the start, so I1's fee term is never trivially zero.
        $setup = (Invoke-Driver @("WC(90, $CheckAmount)") 'setup')[0]
        if ($setup -ne 'COMMITTED') { throw "setup WC(90, $CheckAmount) was $setup" }
        $t0 = Get-Totals (Wait-Settled)
        $seeded = $Cfg.System.accounts * ($Cfg.System.initialSavings + $Cfg.System.initialChecking)
        if ($t0.Total -ne $seeded - $CheckAmount -or $t0.Fees -ne $Cfg.System.penalty) {
            throw "after setup: total=$($t0.Total) fees=$($t0.Fees), expected total=$($seeded - $CheckAmount) fees=$($Cfg.System.penalty)"
        }
    }
    # With -Resume this trusts what the last run left, which that run checked.
    $script:Expected = [pscustomobject]@{ Total = $t0.Total; Fees = $t0.Fees }
    Write-Host "  T0: money $($t0.Sum) + fees $($t0.Fees) = $($t0.Total)"

    $r = $firstRound - 1
    foreach ($row in $plan) {
        $r++
        Set-Content -Path $RoundFile -Value $r -Encoding ascii
        try {
            $res = Invoke-Round $r $row
        } catch {
            $res = [pscustomobject][ordered]@{ Round = $r; Row = $row.Id; Op = ''; Victims = ''; Answer = ''; K = ''
                Result = 'FAIL'; Detail = "harness: $($_.Exception.Message)"; Sec = 0 }
            Write-Host "   FAIL  $($res.Detail)" -ForegroundColor Red
            # Bring the cluster back to a known state before the next round, if it can be.
            try {
                Start-Missing
                $script:Expected = Get-Totals (Wait-Settled)
            } catch {
                Write-Host "   could not recover the cluster: $($_.Exception.Message)" -ForegroundColor Red
                $results += $res
                break
            }
        }
        $results += $res
        if ($res.Result -eq 'FAIL' -and $StopOnFail) { break }
    }
} finally {
    $env:JAVA_TOOL_OPTIONS = $savedOptions
    $table = $results | Format-Table Round, Row, Result, K, Answer, Victims, Sec, Detail -AutoSize -Wrap | Out-String -Width 240
    Write-Host $table
    Set-Content -Path (Join-Path $RunDir 'results.txt') -Value ("seed $Seed`r`n" + $table) -Encoding utf8
    if (-not $KeepRunning) { & $RunCluster stop -Config $Cfg.Path }
}

$fails = @($results | Where-Object { $_.Result -eq 'FAIL' }).Count
$invalid = @($results | Where-Object { $_.Result -eq 'INVALID' }).Count
Write-Host ("{0} passed, {1} failed, {2} invalid - evidence in {3}" -f
    @($results | Where-Object { $_.Result -eq 'PASS' }).Count, $fails, $invalid, $RunDir)
if ($fails -gt 0) { exit 1 }
if ($invalid -gt 0) { exit 2 }
exit 0
