"""
spend_notes/parse.py
~~~~~~~~~~~~~~~~~~~~
Read the amount, currency and merchant out of a bank notification. Only CommBank is known so far:

    "$19.10 spent at Coles (Acland Court). So far this month you've spent $131.21 on Groceries."

Anything else (Wise, Revolut: formats not seen yet) is 'unparsed': the raw text is stored and nothing else is guessed.
A notification that clearly is not a spend (top-up, refund, received) is 'not_a_spend' and is stored but never matched.
"""
from __future__ import annotations

import re
from typing import NamedTuple, Optional

_COMMBANK = re.compile(r"^\s*\$(?P<amount>[\d,]+(?:\.\d{1,2})?) spent at (?P<merchant>.+?)\.(?:\s|$)", re.S)
_NOT_SPEND = re.compile(r"\b(refund|refunded|received|top[- ]?up|topped up|added to|deposit|transfer(?:red)? (?:from|to)|"
                        r"salary|interest)\b", re.I)

BANK_CURRENCY = {"commbank": "AUD"}     # a bank whose notifications are always one currency


class Parsed(NamedTuple):
    status: str                      # 'parsed' | 'unparsed' | 'not_a_spend'
    amount: Optional[float] = None
    currency: Optional[str] = None
    merchant: Optional[str] = None


def parse_notification(bank: str, title: str, text: str) -> Parsed:
    bank = (bank or "").strip().lower()
    text = (text or "").strip()
    if bank == "commbank":
        m = _COMMBANK.match(text)
        if m:
            try:
                amount = float(m.group("amount").replace(",", ""))
            except ValueError:
                return Parsed("unparsed")
            return Parsed("parsed", amount, BANK_CURRENCY["commbank"], m.group("merchant").strip())
    if _NOT_SPEND.search(f"{title or ''} {text}"):
        return Parsed("not_a_spend")
    return Parsed("unparsed")
