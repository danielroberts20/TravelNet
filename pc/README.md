# pc/ — scripts that run on the GPU PC

The optional GPU PC (Windows 11 with WSL2 Ubuntu) is woken by TravelNet for heavy jobs. These files are what runs on
it, kept here so they are reviewed and versioned. They are copied to the PC by hand (or over the admin SSH session);
nothing here runs on the Pi.

| File | Where it goes on the PC | What it does |
|---|---|---|
| `windows/power-guard.ps1`, `windows/guard-rule.ps1` | `C:\ProgramData\TravelNet\guard\` (by the installer) | The power guard: a SYSTEM task every 10 min that turns the PC off after 24 h from a TravelNet wake (or a lease's end), after 60 min from any other boot with nobody signed in, or when TravelNet asks. Never while a person is signed in. Reports to `POST /compute/heartbeat` |
| `windows/install-power-guard.ps1` | run from a copy of `windows\` | Creates the folders and permissions, writes the settings, registers the task. Also switches mode and uninstalls |
| `windows/test-guard-cases.ps1` | run from a copy of `pc\` | Checks the rule against `guard_cases.json` (no admin needed) |
| `windows/wsl-proxy.ps1` | `C:\scripts\wsl-proxy.ps1` | Port proxy to WSL at logon (2222, 8100, 5000; no longer 11434) |
| `windows/enable-remote-admin.ps1` | run once | Lets one key, from given addresses only, open an administrator PowerShell over Windows OpenSSH |
| `windows/sshd_config.template`, `windows/apply-sshd-config.ps1` | run once | Key-only, one-account Windows OpenSSH; checked with `sshd -t` before the restart |
| `wsl/run.sh` | `~/services/run.sh` in WSL | Boot script: on a recent TravelNet wake, writes the wake marker and starts Ollama; otherwise logs Windows off |
| `wsl/rebuild.sh` | `~/services/rebuild.sh` | Rebuilds the Ollama wrapper after a code change |
| `wsl/mlflow_runs.py` | `~/services/mlflow/` | Records jobs in the MLflow store and exports runs for the Pi (MLflow 3.19.0 in `~/services/.venv`) |
| `wsl/mlflow-ui.sh` | `~/services/mlflow/` | Browses the store on demand, on this machine only |
| `wsl/mlflow.env` | `~/services/mlflow/` (sourced from `~/.bashrc`) | Points hand-run experiments at the same store |
| `ml/` | nowhere: sent over SSH | The location models' training image. TravelNet builds it on the PC (`travelnet-ml:<hash>`) when a file here changes and runs it without a network (`server/app/compute/pc_job.py`) |
| `wsl/env_vars.example` | `~/.env_vars` | `TRAVELNET_URL` and `TRAVELNET_COMPUTE_TOKEN` for `run.sh` |
| `guard_cases.json` | – | Shared cases for the guard's rule; also tested in TravelNet (`server/tests/test_compute_power.py`) |

**Tailscale tray app.** Tailscale on the PC runs unattended (`tailscale up --unattended`), so it is connected before anyone
signs in. Do not start the tray app at logon (remove `Tailscale.lnk` from the all-users Startup folder, and check again
after a Tailscale update): its first connection after a boot restarts the engine, and the PC drops off the network for
up to half a minute. Opening it by hand from the Start menu can cause one such drop.

Private values (addresses, account names, the token) are not in this repo: they are in TravelNet's `.env` and the
internal docs page `operations/compute-pc.md`.

## Install (in this order)

Windows steps need an **administrator PowerShell** (at the PC, or over the admin SSH session). Copy the `pc` folder to
the PC first, for example to `C:\Users\Public\Documents\TravelNet\pc`.

1. **Token.** On the Pi, set `COMPUTE_API_TOKEN` in TravelNet's `server/.env` and rebuild TravelNet.

2. **WSL boot script.** In WSL as `compute`:

   ```bash
   cp /mnt/c/Users/Public/Documents/TravelNet/pc/wsl/run.sh /mnt/c/Users/Public/Documents/TravelNet/pc/wsl/rebuild.sh ~/services/ && chmod +x ~/services/run.sh ~/services/rebuild.sh
   ```

   Put `TRAVELNET_URL` and `TRAVELNET_COMPUTE_TOKEN` into `~/.env_vars` (see `wsl/env_vars.example`), remove
   `TRAVELNET_API_KEY` from it, and `chmod 600 ~/.env_vars`.

3. **Point the logon task at it** (administrator PowerShell):

   ```powershell
   Set-ScheduledTask -TaskName "Start WSL" -Action (New-ScheduledTaskAction -Execute "C:\Windows\System32\wsl.exe" -Argument '-e bash -c "/home/compute/services/run.sh; tail -f /dev/null"')
   ```

4. **Port proxy without 11434** (administrator PowerShell, from the copied `pc\windows` folder):

   ```powershell
   Copy-Item .\wsl-proxy.ps1 C:\scripts\wsl-proxy.ps1 -Force
   ```

5. **Power guard, shadow mode** (administrator PowerShell, from `pc\windows`):

   ```powershell
   .\install-power-guard.ps1 -TravelNetUrl http://<pi-lan-address>:8000 -Token <COMPUTE_API_TOKEN>
   ```

   Check it: `Get-Content C:\ProgramData\TravelNet\guard\power-guard.log -Tail 5`, and the Dashboard or
   `GET /compute/lease`. TravelNet pushes "Power guard (shadow): would shut down" when live mode would have acted.

6. **Live** (after the shadow period and a supervised drill):

   ```powershell
   .\install-power-guard.ps1 -Mode live
   ```

## Hardening (administrator PowerShell)

Firewall: the WSL ports from the tailnet only, and Windows OpenSSH from the tailnet only.

```powershell
foreach ($n in "WSL SSH","WSL Ollama","WSL Ollama Inbound","WSL Ollama Chat","WSL Ollama Chat Inbound","WSL MLFlow","WSL MLFlow Inbound") { Get-NetFirewallRule -DisplayName $n -ErrorAction SilentlyContinue | Remove-NetFirewallRule }
```

```powershell
New-NetFirewallRule -Name tn-wsl-tailnet -DisplayName "TravelNet WSL (tailnet only)" -Direction Inbound -Protocol TCP -LocalPort 2222,8100,5000 -RemoteAddress 100.64.0.0/10 -Action Allow
```

```powershell
Get-NetFirewallRule -DisplayName "OpenSSH SSH Server (sshd)" | Set-NetFirewallRule -RemoteAddress 100.64.0.0/10
```

Windows OpenSSH, key only and one account (keep the current session open and test a new login before closing it):

```powershell
.\apply-sshd-config.ps1 -AdminUser <windows-admin-account>
```

Lock an idle session after 15 minutes (so the power guard's away rule can see someone has left; it treats a session
locked for `COMPUTE_AWAY_MINUTES`, 120 by default, as away). This applies to every account; the automatic-logon
session and WSL keep running while locked:

```powershell
Set-ItemProperty "HKLM:\SOFTWARE\Microsoft\Windows\CurrentVersion\Policies\System" -Name InactivityTimeoutSecs -Value 900 -Type DWord
```

Fast startup off (also disables hibernation):

```powershell
powercfg /h off
```

More memory for WSL (as the automatic-logon user; applies after `wsl --shutdown` or the next boot): create
`%UserProfile%\.wslconfig` with

```ini
[wsl2]
memory=24GB
```

## Leases (keeping the PC on)

```bash
curl -X POST "$TRAVELNET_URL/compute/lease" -H "Authorization: Bearer $TRAVELNET_COMPUTE_TOKEN" -H "Content-Type: application/json" -d '{"hours": 48, "reason": "training run"}'
```

A long job can call this itself and renew it while it runs (the longest single lease is `COMPUTE_LEASE_MAX_HOURS`,
168 h by default). `DELETE /compute/lease` ends it; `GET /compute/lease` shows the state.

## Uninstall the guard

```powershell
.\install-power-guard.ps1 -Uninstall
```
