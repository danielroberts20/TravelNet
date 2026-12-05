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

$away = Get-Content (Join-Path (Split-Path $CasesPath) "away_cases.json") -Raw | ConvertFrom-Json
$aFailed = 0
foreach ($c in $away.cases) {
    $ls = @{}; foreach ($pr in $c.locked_since.PSObject.Properties) { $ls[$pr.Name] = U $pr.Value }
    $sessions = @($c.sessions | ForEach-Object { @{ user = $_.user; locked = [bool]$_.locked } })
    $r = Select-PresentHumans -Now (U $away.now) -Sessions $sessions -LockedSince $ls -AwayMinutes $away.away_minutes
    $gotSince = (@($r.locked_since.Keys | Sort-Object | ForEach-Object { "$_=" + (F $r.locked_since[$_]) }) -join ";")
    $wantSince = (@($c.expect.locked_since.PSObject.Properties | Sort-Object Name | ForEach-Object { $_.Name + "=" + $_.Value }) -join ";")
    $got = "{0}|{1}|{2}" -f (@($r.present) -join ","), (@($r.away) -join ","), $gotSince
    $want = "{0}|{1}|{2}" -f (@($c.expect.present) -join ","), (@($c.expect.away) -join ","), $wantSince
    if ($got -ne $want) { $aFailed++; Write-Host ("FAIL {0}: got {1}, want {2}" -f $c.name, $got, $want) -ForegroundColor Red }
}
Write-Host ("{0} away cases, {1} failed" -f $away.cases.Count, $aFailed)
$acts = Get-Content (Join-Path (Split-Path $CasesPath) "act_cases.json") -Raw | ConvertFrom-Json
$xFailed = 0
foreach ($c in $acts.cases) {
    $got = Test-GuardActs -Mode $c.mode -Decision @{ action = $c.action; reason = $c.reason }
    if ($got -ne [bool]$c.expect) { $xFailed++; Write-Host ("FAIL {0}: got {1}, want {2}" -f $c.name, $got, $c.expect) -ForegroundColor Red }
}
Write-Host ("{0} act cases, {1} failed" -f $acts.cases.Count, $xFailed)
if ($failed -or $aFailed -or $xFailed) { exit 1 }
