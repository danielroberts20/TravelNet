# Checks Get-GuardDecision against the shared cases. Needs no admin rights:
#   powershell -NoProfile -ExecutionPolicy Bypass -File .\test-guard-cases.ps1 [-CasesPath ..\guard_cases.json]
param([string]$CasesPath = (Join-Path $PSScriptRoot "..\guard_cases.json"))
$ErrorActionPreference = "Stop"
. (Join-Path $PSScriptRoot "guard-rule.ps1")
function U($v) { if ($v) { ([DateTimeOffset]::Parse($v, [Globalization.CultureInfo]::InvariantCulture)).UtcDateTime } else { $null } }
function F($v) { if ($null -eq $v) { $null } else { $v.ToString("yyyy-MM-ddTHH:mm:ssZ") } }
$cases = (Get-Content $CasesPath -Raw | ConvertFrom-Json).cases
$failed = 0
foreach ($c in $cases) {
    $d = Get-GuardDecision -Now (U $c.now) -Boot (U $c.boot) -Humans @($c.humans) -MarkerAt (U $c.marker_at) `
        -LeaseUntil (U $c.lease_until) -ShutdownRequestedAt (U $c.shutdown_requested_at) `
        -HardLimitHours $c.hard_limit_hours -GraceMinutes $c.grace_minutes
    $got = "{0}|{1}|{2}|{3}" -f $d.situation, $d.reason, (F $d.deadline), $d.action
    $want = "{0}|{1}|{2}|{3}" -f $c.expect.situation, $c.expect.reason, $c.expect.deadline, $c.expect.action
    if ($got -ne $want) { $failed++; Write-Host ("FAIL {0}: got {1}, want {2}" -f $c.name, $got, $want) -ForegroundColor Red }
}
Write-Host ("{0} cases, {1} failed" -f $cases.Count, $failed)
if ($failed) { exit 1 }
