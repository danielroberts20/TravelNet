# Applies sshd_config.template (key only, one account, no forwarding). Run in an ADMINISTRATOR PowerShell, ideally
# over an existing SSH session: keep that session open and prove a NEW login works before closing it.
#   .\apply-sshd-config.ps1 -AdminUser <windows-admin-account>
# Roll back: copy the printed backup over C:\ProgramData\ssh\sshd_config and Restart-Service sshd.
param([Parameter(Mandatory)][string]$AdminUser)
$ErrorActionPreference = "Stop"
$target = "$env:ProgramData\ssh\sshd_config"
$candidate = "$env:ProgramData\ssh\sshd_config.candidate"
$backup = "$env:ProgramData\ssh\sshd_config.bak-{0}" -f (Get-Date -Format "yyyyMMdd-HHmmss")
$sshd = "$env:WINDIR\System32\OpenSSH\sshd.exe"

(Get-Content (Join-Path $PSScriptRoot "sshd_config.template") -Raw).Replace("__ADMIN_USER__", $AdminUser) |
    Set-Content -Path $candidate -Encoding ascii
& $sshd -t -f $candidate
if ($LASTEXITCODE -ne 0) { Remove-Item $candidate; throw "sshd -t rejected the new config; nothing changed." }

Copy-Item $target $backup
Move-Item $candidate $target -Force
& icacls $target /inheritance:r /grant "*S-1-5-18:F" /grant "*S-1-5-32-544:F" /grant "*S-1-5-11:R" | Out-Null
Restart-Service sshd
Write-Host ("Applied. Backup: {0}. Test a NEW login now, before closing this session." -f $backup) -ForegroundColor Green
