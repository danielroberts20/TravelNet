"""
Issue, list and revoke the per-device upload tokens for POST /v1/device-events (the iOS/watch app).

Run inside the API container, which has the database:

  docker exec travelnet python3 -m scripts.device_token issue "Dan's iPhone" --allow PHONE_ID --allow WATCH_ID
                                                                               # prints the token ONCE
  docker exec travelnet python3 -m scripts.device_token allow <token_id> <device_id>   # add a device later
  docker exec travelnet python3 -m scripts.device_token list                   # ids, labels, last seen, revoked
  docker exec travelnet python3 -m scripts.device_token revoke <token_id>

A token may upload only for the device ids given with --allow (the ids the app shows on its Devices screen, normally
the phone and its watch); an item for any other id is rejected as device_not_allowed. The plain token is shown once, on stdout only, and cannot be recovered: only its hash is stored. Put it in the
iPhone's Keychain (the app's Settings), then clear your terminal scrollback. It is never written to a log or a file by
this script. A revoked token stops working at once and its device stops being watched by the heartbeat alert.
Revoke by the id `list` shows, which is not secret.
"""
from __future__ import annotations

import argparse
import sys

from database.connection import get_conn
from database.device_events import tokens


def cmd_issue(label: str, allow: list[str], scope: str = tokens.DEVICE_EVENTS_SCOPE) -> int:
    with get_conn() as conn:
        tokens.init_schema(conn)
        try:
            token_id, token = tokens.issue_token(conn, label, allow, scope)
        except ValueError as e:
            print(f"Not issued: {e}", file=sys.stderr)
            return 2
    print(f"Issued token {token_id} for {label!r}, scope {scope}, allowed devices: {', '.join(sorted(set(allow))) or 'n/a'}. "
          "Copy it now; it will not be shown again.", file=sys.stderr)
    print(token)
    return 0


def cmd_list() -> int:
    with get_conn() as conn:
        tokens.init_schema(conn)
        rows = tokens.list_tokens(conn)
    if not rows:
        print("No device tokens.")
        return 0
    print(f"{'id':<10}{'label':<24}{'created':<22}{'last seen':<22}{'status':<28}allowed devices")
    for t in rows:
        status = f"revoked {t.revoked_at}" if t.revoked_at else "active"
        print(f"{t.token_id:<10}{t.label[:22]:<24}{t.created_at:<22}{(t.last_seen_at or 'never'):<22}{status:<28}"
              f"{', '.join(t.allowed_device_ids)}")
    return 0


def cmd_allow(token_id: str, device_id: str) -> int:
    with get_conn() as conn:
        tokens.init_schema(conn)
        try:
            ok = tokens.allow_device(conn, token_id, device_id)
        except ValueError as e:
            print(f"Not changed: {e}")
            return 2
    print(f"Token {token_id} may now upload for that device." if ok else f"Token {token_id} not found or revoked.")
    return 0 if ok else 1


def cmd_revoke(token_id: str) -> int:
    with get_conn() as conn:
        tokens.init_schema(conn)
        ok = tokens.revoke_token(conn, token_id)
    print(f"Token {token_id} revoked." if ok else f"Token {token_id} not found or already revoked.")
    return 0 if ok else 1


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("issue", help="create a token for a device and print it once")
    p.add_argument("label", help='a name for the device, e.g. "Dan\'s iPhone"')
    p.add_argument("--scope", default=tokens.DEVICE_EVENTS_SCOPE, choices=tokens.SCOPES,
                   help="device-events:write (the app, default) or spend-notes:write (the Shortcut; --allow not needed)")
    p.add_argument("--allow", action="append", default=[], metavar="DEVICE_ID",
                   help="a device id this token may upload for (repeat for the phone and the watch)")
    p = sub.add_parser("allow", help="let a live token upload for one more device id")
    p.add_argument("token_id")
    p.add_argument("device_id")
    sub.add_parser("list", help="show every token (never the secret)")
    p = sub.add_parser("revoke", help="stop a token working")
    p.add_argument("token_id")
    args = ap.parse_args(argv)
    if args.cmd == "issue":
        if args.scope == tokens.DEVICE_EVENTS_SCOPE and not args.allow:
            ap.error("--allow is required for a device-events token")
        return cmd_issue(args.label, args.allow, args.scope)
    if args.cmd == "allow":
        return cmd_allow(args.token_id, args.device_id)
    if args.cmd == "list":
        return cmd_list()
    return cmd_revoke(args.token_id)


if __name__ == "__main__":
    raise SystemExit(main())
