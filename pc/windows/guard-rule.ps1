# The power guard's rule. Same as guard_decision() in server/app/compute/power.py; both must pass
# pc/guard_cases.json (test-guard-cases.ps1 here, server/tests/test_compute_power.py in TravelNet).

function Get-GuardDecision($Now, $Boot, [string[]]$Humans, $MarkerAt, $LeaseUntil, $ShutdownRequestedAt,
                           [double]$HardLimitHours, [double]$GraceMinutes) {
    if ($Humans -and $Humans.Count -gt 0) {
        return @{ situation = "person_signed_in"; reason = "person_signed_in"; deadline = $null; action = "none" }
    }
    $woke = ($null -ne $MarkerAt) -and ($MarkerAt -ge $Boot)
    $situation = if ($woke) { "wake" } else { "not_a_wake" }
    if (($null -ne $ShutdownRequestedAt) -and ($ShutdownRequestedAt -ge $Boot)) {
        return @{ situation = $situation; reason = "shutdown_requested"; deadline = $ShutdownRequestedAt; action = "shutdown" }
    }
    if ($woke) { $deadline = $Boot.AddHours($HardLimitHours); $reason = "hard_limit" }
    else { $deadline = $Boot.AddMinutes($GraceMinutes); $reason = "grace" }
    if (($null -ne $LeaseUntil) -and ($LeaseUntil -gt $deadline)) { $deadline = $LeaseUntil; $reason = "lease" }
    $action = if ($Now -ge $deadline) { "shutdown" } else { "none" }
    return @{ situation = $situation; reason = $reason; deadline = $deadline; action = $action }
}


# Whether the guard turns the PC off. Live acts on every shutdown decision; shadow only reports its automatic decisions
# but still carries out a shutdown the owner asked for. Same as guard_acts() in server/app/compute/power.py; both must
# pass pc/act_cases.json.
function Test-GuardActs([string]$Mode, $Decision) {
    if ($Decision.action -ne "shutdown") { return $false }
    return ($Mode -eq "live") -or ($Decision.reason -eq "shutdown_requested")
}


# Who counts as present. A session locked for at least $AwayMinutes counts as away. Same as present_humans() in
# server/app/compute/power.py; both must pass pc/away_cases.json.
#   $Sessions: @(@{ user = "name"; locked = $true/$false }) without the automatic-logon account
#   $LockedSince: hashtable user -> UTC DateTime first seen locked (returned updated)
function Select-PresentHumans($Now, $Sessions, $LockedSince, [double]$AwayMinutes) {
    $present = @(); $away = @(); $since = @{}
    foreach ($s in @($Sessions)) {
        if (-not $s -or -not $s.user) { continue }   # PowerShell turns an empty list into $null: never a person
        $user = [string]$s.user
        if (-not $s.locked) { $present += $user; continue }
        $first = if ($LockedSince -and $LockedSince.ContainsKey($user) -and $LockedSince[$user]) { $LockedSince[$user] } else { $Now }
        $since[$user] = $first
        if (($Now - $first).TotalMinutes -ge $AwayMinutes) { $away += $user } else { $present += $user }
    }
    return @{ present = @($present | Sort-Object -Unique); away = @($away | Sort-Object -Unique); locked_since = $since }
}
