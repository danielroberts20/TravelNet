# Lets one machine open an administrator PowerShell on this PC over SSH (Windows OpenSSH, Tailscale only).
# Run in an ADMINISTRATOR PowerShell. Adds one public key, usable only from the given addresses. Safe to run again.
#   .\enable-remote-admin.ps1 -PublicKey "ssh-ed25519 AAAA... name" -AllowFrom "<pi-tailnet-ip>,<pi-lan-ip>"
param(
    [Parameter(Mandatory)][string]$PublicKey,
    [Parameter(Mandatory)][string]$AllowFrom
)
$ErrorActionPreference = "Stop"
$f = "$env:ProgramData\ssh\administrators_authorized_keys"
$comment = ($PublicKey -split "\s+")[-1]
$line = 'from="{0}" {1}' -f $AllowFrom, $PublicKey.Trim()
try {
    if (-not (Test-Path $f) -or -not (Select-String -Path $f -SimpleMatch $comment -Quiet)) {
        Add-Content -Path $f -Encoding ascii -Value $line
    }
    & icacls $f /inheritance:r /grant "*S-1-5-32-544:F" /grant "*S-1-5-18:F" | Out-Null
    New-ItemProperty -Path "HKLM:\SOFTWARE\OpenSSH" -Name DefaultShell `
        -Value "C:\Windows\System32\WindowsPowerShell\v1.0\powershell.exe" -PropertyType String -Force | Out-Null
    Restart-Service sshd
    Write-Host "DONE - remote admin access is enabled." -ForegroundColor Green
} catch {
    Write-Host ("FAILED: {0}" -f $_.Exception.Message) -ForegroundColor Red
}
