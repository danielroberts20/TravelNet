# TravelNet power guard for the GPU PC.
# Runs as SYSTEM every 10 minutes and at startup (registered by install-power-guard.ps1). Independent of logon,
# WSL and SSH, so it can always turn the PC off. Starts in "shadow" mode: it only reports what it would do.
#
# The rule (the Python reference is guard_decision() in server/app/compute/power.py; both are checked against
# pc/guard_cases.json):
#   - a person signed in (a desktop session not owned by the automatic-logon account): never shut down;
#   - TravelNet asked for a shutdown after this boot: shut down;
#   - otherwise the deadline is the later of boot + hard limit (a TravelNet wake: the boot script's marker is from
#     this boot) or boot + grace (any other boot), and the lease's end.
# If TravelNet cannot be reached, the last lease it returned (cached) is used, and the limits still apply.

param([string]$ConfigPath = "C:\ProgramData\TravelNet\guard\power-guard.json")

$ErrorActionPreference = "Stop"
$GuardVersion = "4"
$GuardDir = Split-Path -Parent $ConfigPath
$LeaseCache = Join-Path $GuardDir "lease.json"
$StatePath = Join-Path $GuardDir "state.json"
$LogPath = Join-Path $GuardDir "power-guard.log"
$MarkerPath = "C:\ProgramData\TravelNet\wake\wake.json"

function Write-GuardLog([string]$Message) {
    $line = "{0} {1}" -f (Get-Date).ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ssZ"), $Message
    Add-Content -Path $LogPath -Value $line -Encoding UTF8
    $lines = @(Get-Content -Path $LogPath -ErrorAction SilentlyContinue)
    if ($lines.Count -gt 1000) { $lines[-1000..-1] | Set-Content -Path $LogPath -Encoding UTF8 }
}

function ConvertTo-Utc($Value) {
    if (-not $Value) { return $null }
    try { return ([DateTimeOffset]::Parse([string]$Value, [Globalization.CultureInfo]::InvariantCulture)).UtcDateTime }
    catch { return $null }
}

function Format-Utc($Value) {
    if ($null -eq $Value) { return $null }
    return $Value.ToString("yyyy-MM-ddTHH:mm:ssZ")
}

. (Join-Path $PSScriptRoot "guard-rule.ps1")   # Get-GuardDecision, the rule

function Get-PersonSessions([string]$AutoLogonUser) {
    # Desktop sessions (explorer.exe owners) other than the automatic-logon account, and whether each is locked
    # (LogonUI.exe runs in a session while its lock screen is up).
    $lockedIds = @(Get-CimInstance Win32_Process -Filter "Name='LogonUI.exe'" -ErrorAction SilentlyContinue | ForEach-Object { $_.SessionId })
    $byUser = @{}
    foreach ($p in @(Get-CimInstance Win32_Process -Filter "Name='explorer.exe'" -ErrorAction SilentlyContinue)) {
        try {
            $o = Invoke-CimMethod -InputObject $p -MethodName GetOwner
            if ($o.User -and ($o.User -ne $AutoLogonUser)) {
                $locked = $lockedIds -contains $p.SessionId
                if ($byUser.ContainsKey($o.User)) { $byUser[$o.User] = $byUser[$o.User] -and $locked } else { $byUser[$o.User] = $locked }
            }
        } catch { }
    }
    return ,@($byUser.Keys | ForEach-Object { @{ user = $_; locked = $byUser[$_] } })   # the comma keeps an empty list a list
}

function Get-NewSshLogins($State) {
    # Successful Windows OpenSSH logins since the last run. On the first run (no saved position) start from the newest
    # event and report nothing, so the log's history is never replayed as new logins.
    $logins = @()
    $last = [long]($State.last_ssh_record)
    if ($last -le 0) {
        try { $State.last_ssh_record = [long](Get-WinEvent -LogName "OpenSSH/Operational" -MaxEvents 1 -ErrorAction Stop).RecordId }
        catch { $State.last_ssh_record = 0 }
        return ,$logins
    }
    try {
        $events = @(Get-WinEvent -LogName "OpenSSH/Operational" -MaxEvents 1000 -ErrorAction Stop |
            Where-Object { $_.RecordId -gt $last } | Sort-Object RecordId)
    } catch { $events = @() }
    foreach ($e in $events) {
        $last = [Math]::Max($last, [long]$e.RecordId)
        if ($e.Message -match "Accepted \S+ for (\S+) from (\S+)") {
            $logins += @{ time = (Format-Utc $e.TimeCreated.ToUniversalTime()); user = $Matches[1]; address = $Matches[2] }
        }
    }
    $State.last_ssh_record = $last
    return ,$logins
}

try {
    $cfg = Get-Content -Path $ConfigPath -Raw | ConvertFrom-Json
    $state = if (Test-Path $StatePath) { Get-Content $StatePath -Raw | ConvertFrom-Json } else { [pscustomobject]@{ last_ssh_record = 0 } }
    if (-not ($state.PSObject.Properties.Name -contains "last_ssh_record")) { $state | Add-Member last_ssh_record 0 }

    $now = (Get-Date).ToUniversalTime()
    $boot = (Get-CimInstance Win32_OperatingSystem).LastBootUpTime.ToUniversalTime()
    $sessions = Get-PersonSessions $cfg.automatic_logon_user
    $markerAt = $null
    if (Test-Path $MarkerPath) { try { $markerAt = ConvertTo-Utc ((Get-Content $MarkerPath -Raw | ConvertFrom-Json).woken_at) } catch { } }

    $headers = @{ Authorization = "Bearer $($cfg.token)" }
    $lease = $null; $leaseSource = "none"
    try {
        $lease = Invoke-RestMethod -Uri "$($cfg.travelnet_url)/compute/lease" -Headers $headers -TimeoutSec 10
        $lease | ConvertTo-Json -Depth 4 | Set-Content -Path $LeaseCache -Encoding UTF8
        $leaseSource = "online"
    } catch {
        if (Test-Path $LeaseCache) { $lease = Get-Content $LeaseCache -Raw | ConvertFrom-Json; $leaseSource = "cache" }
    }
    $hard = if ($lease -and $lease.hard_limit_hours) { [double]$lease.hard_limit_hours } else { [double]$cfg.hard_limit_hours }
    $grace = if ($lease -and $lease.grace_minutes) { [double]$lease.grace_minutes } else { [double]$cfg.grace_minutes }
    $leaseUntil = if ($lease) { ConvertTo-Utc $lease.lease_until } else { $null }
    $requested = if ($lease) { ConvertTo-Utc $lease.shutdown_requested_at } else { $null }
    $awayMinutes = if ($lease -and $lease.away_minutes) { [double]$lease.away_minutes } elseif ($cfg.away_minutes) { [double]$cfg.away_minutes } else { 120 }
    $lockedSince = @{}
    if ($state.PSObject.Properties.Name -contains "locked_since" -and $state.locked_since) {
        foreach ($pr in $state.locked_since.PSObject.Properties) { $v = ConvertTo-Utc $pr.Value; if ($v) { $lockedSince[$pr.Name] = $v } }
    }
    $people = Select-PresentHumans -Now $now -Sessions $sessions -LockedSince $lockedSince -AwayMinutes $awayMinutes
    $humans = @($people.present)
    $sinceOut = @{}; foreach ($k in $people.locked_since.Keys) { $sinceOut[$k] = Format-Utc $people.locked_since[$k] }
    if ($state.PSObject.Properties.Name -contains "locked_since") { $state.locked_since = $sinceOut } else { $state | Add-Member locked_since $sinceOut }

    $d = Get-GuardDecision -Now $now -Boot $boot -Humans $humans -MarkerAt $markerAt -LeaseUntil $leaseUntil `
        -ShutdownRequestedAt $requested -HardLimitHours $hard -GraceMinutes $grace
    $wslUp = @(Get-Process -Name "wslservice", "vmmem", "vmmemWSL" -ErrorAction SilentlyContinue).Count -gt 0
    $logins = Get-NewSshLogins $state

    $mode = if ($cfg.mode -eq "live") { "live" } else { "shadow" }
    $body = @{
        guard_version = $GuardVersion; mode = $mode; boot_time = (Format-Utc $boot); situation = $d.situation
        reason = $d.reason; deadline = (Format-Utc $d.deadline); humans = @($humans); away = @($people.away); wsl_up = $wslUp
        action = $d.action; lease_source = $leaseSource; ssh_logins = @($logins)
    }
    Write-GuardLog ("mode={0} situation={1} reason={2} deadline={3} action={4} lease={5} humans={6}" -f `
        $mode, $d.situation, $d.reason, (Format-Utc $d.deadline), $d.action, $leaseSource, (($humans -join ",") + $(if ($people.away.Count) { " away=" + ($people.away -join ",") } else { "" })))
    try {
        Invoke-RestMethod -Method Post -Uri "$($cfg.travelnet_url)/compute/heartbeat" -Headers $headers `
            -ContentType "application/json" -Body ($body | ConvertTo-Json -Depth 4) -TimeoutSec 10 | Out-Null
    } catch { Write-GuardLog ("heartbeat failed: {0}" -f $_.Exception.Message) }
    $state | ConvertTo-Json | Set-Content -Path $StatePath -Encoding UTF8

    if (Test-GuardActs -Mode $mode -Decision $d) {
        Write-GuardLog ("shutting down: {0} (mode {1})" -f $d.reason, $mode)
        & shutdown.exe /s /t 60 /d p:0:0 /c ("TravelNet power guard: {0}" -f $d.reason)
    }
} catch {
    Write-GuardLog ("error: {0}" -f $_.Exception.Message)
    exit 1
}
