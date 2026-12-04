# Installs (or updates) the TravelNet power guard. Run in an ADMINISTRATOR PowerShell from the folder holding
# power-guard.ps1. Safe to run again: it replaces the script and the task and keeps the settings unless new ones are
# given. Example (first install, shadow mode):
#   .\install-power-guard.ps1 -TravelNetUrl http://<pi-lan-address>:8000 -Token <COMPUTE_API_TOKEN>
# Switch to live later:  .\install-power-guard.ps1 -Mode live
# Remove:                .\install-power-guard.ps1 -Uninstall

param(
    [string]$TravelNetUrl,
    [string]$Token,
    [ValidateSet("shadow", "live")][string]$Mode,
    [string]$AutoLogonUser = "Task",
    [double]$HardLimitHours = 24,
    [double]$GraceMinutes = 60,
    [switch]$Uninstall
)

$ErrorActionPreference = "Stop"
$TaskName = "TravelNet Power Guard"
$Root = "C:\ProgramData\TravelNet"
$GuardDir = Join-Path $Root "guard"
$WakeDir = Join-Path $Root "wake"
$ConfigPath = Join-Path $GuardDir "power-guard.json"

$principal = New-Object Security.Principal.WindowsPrincipal([Security.Principal.WindowsIdentity]::GetCurrent())
if (-not $principal.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)) {
    throw "Run this in an administrator PowerShell."
}

if ($Uninstall) {
    Unregister-ScheduledTask -TaskName $TaskName -Confirm:$false -ErrorAction SilentlyContinue
    Write-Host "Task removed. Files are left in $Root (delete the folder to remove them)."
    return
}

# Folders. guard\ (script, settings with the token, logs): SYSTEM and Administrators only.
# wake\ (the boot script's marker): also writable by the automatic-logon user, whose WSL session writes it.
New-Item -ItemType Directory -Force -Path $GuardDir, $WakeDir | Out-Null
& icacls $GuardDir /inheritance:r /grant:r "*S-1-5-18:(OI)(CI)F" "*S-1-5-32-544:(OI)(CI)F" | Out-Null
& icacls $WakeDir /inheritance:r /grant:r "*S-1-5-18:(OI)(CI)F" "*S-1-5-32-544:(OI)(CI)F" "${AutoLogonUser}:(OI)(CI)M" | Out-Null

foreach ($f in "power-guard.ps1", "guard-rule.ps1") {
    Copy-Item -Path (Join-Path $PSScriptRoot $f) -Destination (Join-Path $GuardDir $f) -Force
}

# Settings: keep what is there, apply what was given.
$cfg = if (Test-Path $ConfigPath) { Get-Content $ConfigPath -Raw | ConvertFrom-Json } else {
    [pscustomobject]@{ travelnet_url = ""; token = ""; mode = "shadow"; automatic_logon_user = $AutoLogonUser;
                       hard_limit_hours = $HardLimitHours; grace_minutes = $GraceMinutes } }
if ($TravelNetUrl) { $cfg.travelnet_url = $TravelNetUrl.TrimEnd("/") }
if ($Token) { $cfg.token = $Token }
if ($Mode) { $cfg.mode = $Mode }
if (-not $cfg.travelnet_url -or -not $cfg.token) { throw "First install needs -TravelNetUrl and -Token." }
$cfg | ConvertTo-Json | Set-Content -Path $ConfigPath -Encoding UTF8

# Task: SYSTEM, at startup (after 2 min) and every 10 min, one instance at a time, 5 min limit.
$action = New-ScheduledTaskAction -Execute "powershell.exe" `
    -Argument ("-NoProfile -NonInteractive -ExecutionPolicy Bypass -File `"{0}`"" -f (Join-Path $GuardDir "power-guard.ps1"))
$atStartup = New-ScheduledTaskTrigger -AtStartup
$atStartup.Delay = "PT2M"
$every10 = New-ScheduledTaskTrigger -Once -At (Get-Date).AddMinutes(1) -RepetitionInterval (New-TimeSpan -Minutes 10)
$taskPrincipal = New-ScheduledTaskPrincipal -UserId "SYSTEM" -LogonType ServiceAccount -RunLevel Highest
$settings = New-ScheduledTaskSettingsSet -StartWhenAvailable -MultipleInstances IgnoreNew `
    -ExecutionTimeLimit (New-TimeSpan -Minutes 5) -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries
Register-ScheduledTask -TaskName $TaskName -Action $action -Trigger $atStartup, $every10 -Principal $taskPrincipal `
    -Settings $settings -Force | Out-Null

Start-ScheduledTask -TaskName $TaskName
Write-Host ("Installed '{0}' in {1} mode. Log: {2}" -f $TaskName, $cfg.mode, (Join-Path $GuardDir "power-guard.log")) -ForegroundColor Green
