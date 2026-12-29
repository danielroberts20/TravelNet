"""
banking/cli.py
~~~~~~~~~~~~~~
Look at and configure bank API accounts from inside the API container:

    docker exec -it travelnet python -m banking.cli list
    docker exec -it travelnet python -m banking.cli discover
    docker exec -it travelnet python -m banking.cli set 3 --mode shadow
    docker exec -it travelnet python -m banking.cli set 3 --mode live --bank Revolut --source-label revolut \\
        --start-date 2027-01-01 --coverage-source revolut
    docker exec -it travelnet python -m banking.cli sync

`list` prints account settings and sync state only: no balances, amounts or transactions.

Set --coverage-source only once every account behind that source is live (for example all of Revolut's currency
accounts): from then on the daily summary stops looking at that source's uploads.
"""

import argparse
import sys
from datetime import date

from database.banking.accounts import MODES, validate_live
from database.connection import get_conn

_LIST_COLUMNS = ("id", "provider", "institution", "name", "currency", "account_type", "sandbox", "mode", "bank",
                 "source_label", "coverage_source", "start_date", "end_date", "synced_through", "consent_renewal_due",
                 "last_error")
_SETTABLE = ("mode", "bank", "source_label", "coverage_source", "start_date", "end_date")


def _print_rows(rows) -> None:
    if not rows:
        print("No bank accounts yet. Add a provider key to .env, then run: python -m banking.cli discover")
        return
    for r in rows:
        print(" | ".join(f"{c}={r[c]}" for c in _LIST_COLUMNS if r[c] not in (None, "")))


def cmd_list(conn, _args) -> int:
    _print_rows(conn.execute(f"SELECT {', '.join(_LIST_COLUMNS)} FROM bank_accounts ORDER BY provider, id").fetchall())
    return 0


def cmd_discover(conn, _args) -> int:
    from banking.registry import configured_providers
    from banking.sync import discover

    providers = configured_providers()
    if not providers:
        print("No bank API provider is configured (no key in .env).")
        return 1
    for name, provider in providers.items():
        seen, new = discover(conn, provider)
        print(f"{name}: {seen} accounts, {new} new")
    return cmd_list(conn, _args)


def cmd_set(conn, args) -> int:
    row = conn.execute("SELECT * FROM bank_accounts WHERE id = ?", (args.id,)).fetchone()
    if row is None:
        print(f"No bank account with id {args.id}")
        return 1
    changes = {}
    for field in _SETTABLE:
        value = getattr(args, field)
        if value is None:
            continue
        if value == "":
            changes[field] = None         # --field "" clears it
            continue
        if field in ("start_date", "end_date"):
            try:
                value = date.fromisoformat(value).isoformat()
            except ValueError:
                print(f"--{field.replace('_', '-')} must be YYYY-MM-DD")
                return 1
        changes[field] = value
    if not changes:
        print("Nothing to change")
        return 1

    merged = dict(row) | changes
    if merged["mode"] == "live":
        problems = validate_live(merged)
        if problems:
            print("Cannot go live: " + "; ".join(problems))
            return 1
    if "start_date" in changes and changes["start_date"] != row["start_date"]:
        changes["synced_through"] = None   # a new cutover starts the fetch window again from start_date
    with conn:
        conn.execute(
            f"UPDATE bank_accounts SET {', '.join(f'{k} = ?' for k in changes)} WHERE id = ?",
            (*changes.values(), args.id),
        )
    _print_rows(conn.execute(f"SELECT {', '.join(_LIST_COLUMNS)} FROM bank_accounts WHERE id = ?", (args.id,)).fetchall())
    return 0


def cmd_sync(_conn, _args) -> int:
    from banking.registry import configured_providers
    from banking.sync import sync_provider

    providers = configured_providers()
    if not providers:
        print("No bank API provider is configured (no key in .env).")
        return 1
    for name, provider in providers.items():
        conn = get_conn()
        try:
            result = sync_provider(conn, provider)
        finally:
            conn.close()
        if result.error:
            print(f"{name}: {result.error}")
        for a in result.accounts:
            state = f"error: {a.error}" if a.error else f"{a.written} written, synced through {a.synced_through}"
            print(f"{name} account {a.account_id} ({a.mode}): {a.fetched} fetched, {state}")
    return 0


def cmd_reconcile(conn, args) -> int:
    """Compare one account's API rows with the manual statement rows over a date range. Report only, unless --raise."""
    from banking.reconcile import load_sides, raise_flags, reconcile

    acct = conn.execute("SELECT * FROM bank_accounts WHERE id = ?", (args.id,)).fetchone()
    if acct is None:
        print(f"No bank account with id {args.id}")
        return 1
    acct = dict(acct)
    if args.source_label:
        acct["source_label"] = args.source_label     # report only: nothing is written to the account
    if not acct.get("source_label"):
        print("Set --source-label on the account first (it names the uploaded statement source)")
        return 1
    api, manual = load_sides(conn, acct, args.start, args.end)
    result = reconcile(api, manual)
    counts = result.counts()
    total = len(api) or 1
    print(f"account {args.id} {args.start}..{args.end}: {len(api)} API rows, {len(manual)} manual rows, "
          f"{counts['matched']} matched ({100 * counts['matched'] / total:.1f}% of API rows, {counts['matched_by_id']} by statement id)")
    for t in ("missing_in_manual", "missing_in_api", "amount_mismatch", "date_mismatch", "weak_match"):
        print(f"  {t}: {counts[t]}")
    for f in result.flags[: args.show]:
        print("  - " + f.title)
    if args.raise_flags:
        print(f"{raise_flags(result)} new item(s) added to the review queue")
    return 0


def cmd_rebase(conn, args) -> int:
    """Take the newest balance check as right, after a difference has been fixed or accepted."""
    from banking.balances import rebase

    if not rebase(conn, args.id):
        print(f"No balance check for account {args.id} yet")
        return 1
    print(f"Account {args.id}: later balance checks start from the newest one")
    return 0


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(prog="python -m banking.cli", description="Bank API accounts")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("list", help="show every account's settings and sync state")
    sub.add_parser("discover", help="fetch the account list from every configured provider")
    sub.add_parser("sync", help="run one sync now (the scheduled flow does the same)")
    r = sub.add_parser("reconcile", help="compare an account's API rows with its manual uploads (report only)")
    r.add_argument("id", type=int)
    r.add_argument("--from", dest="start", required=True, help="YYYY-MM-DD")
    r.add_argument("--to", dest="end", required=True, help="YYYY-MM-DD")
    r.add_argument("--source-label", dest="source_label", help="the uploaded statement source to compare with, if the account has none yet")
    r.add_argument("--show", type=int, default=20, help="how many flags to list (default 20)")
    r.add_argument("--raise", dest="raise_flags", action="store_true", help="also add the flags to the review queue")
    b = sub.add_parser("rebase", help="accept an account's newest balance check as right")
    b.add_argument("id", type=int)
    p = sub.add_parser("set", help="change an account's settings")
    p.add_argument("id", type=int)
    p.add_argument("--mode", choices=MODES)
    p.add_argument("--bank", help="transactions.bank for this account, e.g. Revolut")
    p.add_argument("--source-label", dest="source_label", help="transactions.source, e.g. revolut or a Wise account key")
    p.add_argument("--coverage-source", dest="coverage_source", help="upload_log source this account stands in for")
    p.add_argument("--start-date", dest="start_date", help="first date written to transactions (YYYY-MM-DD)")
    p.add_argument("--end-date", dest="end_date", help="last date the account has data (YYYY-MM-DD)")
    args = parser.parse_args(argv)

    conn = get_conn()
    try:
        return {"list": cmd_list, "discover": cmd_discover, "set": cmd_set, "sync": cmd_sync, "reconcile": cmd_reconcile,
                "rebase": cmd_rebase}[args.command](conn, args)
    finally:
        conn.close()


if __name__ == "__main__":
    sys.exit(main())
