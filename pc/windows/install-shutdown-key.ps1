# Lets TravelNet shut this PC down over Windows OpenSSH when WSL is not running (for example after a Windows Update
# restart). Adds one public key that can ONLY run the shutdown command: whatever the client sends, sshd runs the forced
# command, with no shell, port forwarding, agent or terminal ("restrict"), and only from the given addresses.
# Run in an ADMINISTRATOR PowerShell. Safe to run again (the key's comment identifies its line, which is replaced).
#   .\install-shutdown-key.ps1 -PublicKey "ssh-ed25519 AAAA... travelnet-shutdown" -AllowFrom "<pi-tailnet-ip>,<pi-lan-ip>"
# TravelNet side: COMPUTE_WINDOWS_KEY_PATH (the private key), COMPUTE_WINDOWS_USERNAME (the administrator account in
# sshd's AllowUsers). Remove: delete the line ending in the key's comment from the file below.
param(
    [Parameter(Mandatory)][string]$PublicKey,
    [Parameter(Mandatory)][string]$AllowFrom
)
$ErrorActionPreference = "Stop"
$f = "$env:ProgramData\ssh\administrators_authorized_keys"
$key = $PublicKey.Trim()
$comment = ($key -split "\s+")[-1]
if ($comment -notmatch "shutdown") { throw "Give the key a comment containing 'shutdown' (e.g. travelnet-shutdown)" }
$line = 'restrict,from="{0}",command="C:\Windows\System32\shutdown.exe /s /f /t 0" {1}' -f $AllowFrom, $key
try {
    $kept = @()
    if (Test-Path $f) { $kept = @(Get-Content $f | Where-Object { $_ -and -not $_.TrimEnd().EndsWith(" $comment") }) }
    Set-Content -Path $f -Encoding ascii -Value (@($kept) + $line)
    & icacls $f /inheritance:r /grant "*S-1-5-32-544:F" /grant "*S-1-5-18:F" | Out-Null
    Restart-Service sshd
    Write-Host "DONE - the shutdown-only key is installed." -ForegroundColor Green
} catch {
    Write-Host ("FAILED: {0}" -f $_.Exception.Message) -ForegroundColor Red
}
