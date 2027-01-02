"""
spend_notes/parse.py
~~~~~~~~~~~~~~~~~~~~
Read the amount, currency and merchant out of a bank notification. CommBank, Wise and Revolut are known:

    "$19.10 spent at Coles (Acland Court). So far this month you've spent $131.21 on Groceries."

Anything else (a format not seen yet, such as Wise's split-currency spend) is 'unparsed': the raw text is stored and nothing else is guessed.
A notification that clearly is not a spend (top-up, refund, received) is 'not_a_spend' and is stored but never matched.
"""
from __future__ import annotations

import re
from typing import NamedTuple, Optional

_COMMBANK = re.compile(r"^\s*\$(?P<amount>[\d,]+(?:\.\d{1,2})?) spent at (?P<merchant>.+?)\.(?:\s|$)", re.S)
# Wise: title "Card payment", body "9.80 AUD spent at Woolworths Supermarkets."
_WISE = re.compile(r"^\s*(?P<amount>[\d,]+(?:\.\d{1,2})?)\s+(?P<cur>[A-Z]{3}) spent at (?P<merchant>.+?)(?:\.\s+(?:That used|Want to)\b.*|\.?\s*)$", re.S)
# Revolut: the title is the merchant; body "<emoji> Paid A$4.50 at Woolworths" then "<emoji> AUD Balance: A$2.97"
_REVOLUT = re.compile(r"Paid\s+(?P<sym>[A-Z]{0,3}[$£€¥])?(?P<amount>[\d,]+(?:\.\d{1,2})?)\s+at\s+(?P<merchant>[^\n]+)")
_REVOLUT_BALANCE = re.compile(r"\b(?P<cur>[A-Z]{3}) Balance\b")
_SYMBOL_CURRENCY = {"A$": "AUD", "AU$": "AUD", "NZ$": "NZD", "C$": "CAD", "CA$": "CAD", "US$": "USD",
                    "£": "GBP", "€": "EUR", "¥": "JPY"}
_NOT_SPEND = re.compile(r"\b(refund|refunded|received|top[- ]?up|topped up|added to|deposit|"
                        r"transfer(?:red)? (?:from|to|of)|in your account|salary|interest)\b", re.I)

# CommBank incoming payment: "You've been paid $588.48 into your account ending 2275." (the apostrophe may be curly)
_COMMBANK_CREDIT = re.compile(r"^\s*You.ve been paid \$(?P<amount>[\d,]+(?:\.\d{1,2})?) into your account")

BANK_CURRENCY = {"commbank": "AUD"}     # a bank whose notifications are always one currency


class Parsed(NamedTuple):
    status: str                      # 'parsed' | 'unparsed' | 'not_a_spend'
    amount: Optional[float] = None
    currency: Optional[str] = None
    merchant: Optional[str] = None
    direction: str = "spend"         # 'spend' (money out) or 'credit' (money in)


def _num(v: str) -> float:
    return float(v.replace(",", ""))


def parse_notification(bank: str, title: str, text: str) -> Parsed:
    bank = (bank or "").strip().lower()
    text = (text or "").strip()
    if bank == "commbank":
        c = _COMMBANK_CREDIT.match(text)
        if c:
            return Parsed("parsed", _num(c.group("amount")), BANK_CURRENCY["commbank"], None, "credit")
        m = _COMMBANK.match(text)
        if m:
            try:
                amount = float(m.group("amount").replace(",", ""))
            except ValueError:
                return Parsed("unparsed")
            return Parsed("parsed", amount, BANK_CURRENCY["commbank"], m.group("merchant").strip())
    if bank == "wise":
        m = _WISE.match(text)
        if m:
            return Parsed("parsed", _num(m.group("amount")), m.group("cur"), m.group("merchant").strip())
    if bank == "revolut":
        m = _REVOLUT.search(text)
        if m:
            bal = _REVOLUT_BALANCE.search(text)
            cur = _SYMBOL_CURRENCY.get(m.group("sym") or "") or (bal.group("cur") if bal else None)
            return Parsed("parsed", _num(m.group("amount")), cur, m.group("merchant").strip())
    if _NOT_SPEND.search(f"{title or ''} {text}"):
        return Parsed("not_a_spend")
    return Parsed("unparsed")
