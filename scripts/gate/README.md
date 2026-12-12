# Watchdog SSH gate

`scripts/tn-watchdog-gate` limits what the Watchdog Pi's SSH key can do on the main Pi to a fixed
list of verbs (see the script's docstring). It uses a **new key**; the old key keeps working until
the new path is verified, so there is no lockout risk.

## Install (manual, in this order)

**G1. Main Pi: install the gate (root-owned so the Watchdog cannot edit it):**

    sudo install -m 755 -o root -g root /mnt/ssd/services/TravelNet/scripts/tn-watchdog-gate /usr/local/sbin/tn-watchdog-gate

**G2. Watchdog Pi: generate a dedicated key:**

    ssh-keygen -t ed25519 -N "" -C watchdog-gate -f ~/.ssh/watchdog_gate_id
    cat ~/.ssh/watchdog_gate_id.pub

**G3. Main Pi: append ONE line to `~/.ssh/authorized_keys` (user `dan`)**, using the public key from
G2 and the Watchdog Pi's LAN IP:

    command="/usr/local/sbin/tn-watchdog-gate",restrict,from="<WATCHDOG_LAN_IP>" ssh-ed25519 AAAA... watchdog-gate

**G4. Verify from the Watchdog Pi:**

    ssh -i ~/.ssh/watchdog_gate_id dan@<MAIN_PI_LAN_IP> status        # prints report + containers
    ssh -i ~/.ssh/watchdog_gate_id dan@<MAIN_PI_LAN_IP> ls            # must say "refused", exit 126
    ssh -i ~/.ssh/watchdog_gate_id dan@<MAIN_PI_LAN_IP> restart-container nope   # refused

Audit trail on the main Pi: `journalctl -t tn-watchdog-gate`.

**G1b (gate v2, read-only verbs `ping`, `check-prefect-serve`, `logs <container>`):** re-run the G1 install
command after pulling, so the installed copy has them. The Watchdog's SSH check, Prefect check and log mirror
use these when `SSH_TRANSPORT=gate`. If the Watchdog also checks SSH over Tailscale, add its tailnet address to
the `from=` list of the gate key line (`from="<LAN_IP>,<TAILNET_IP>"`), otherwise that path is refused.

**G1c (gate v3, read-only verb `probe`):** re-run the G1 install command after pulling. `probe` prints one JSON line of
independent facts (mounts, disk use, newest DB backup age, running containers) that the Watchdog compares with the host
monitor's report. Until it is re-installed, the Watchdog sees `probe` refused and simply skips the cross-check.
Check it with `ssh -i ~/.ssh/watchdog_gate_id dan@<MAIN_PI_LAN_IP> probe`.

**Later (after the Watchdog code uses the gate, Phase 5):** remove the old Watchdog key line from
`authorized_keys`. Until then the old key is still a full shell.

Re-run G1 after any change to the script (the installed copy is not a symlink on purpose).
