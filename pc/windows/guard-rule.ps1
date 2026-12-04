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

