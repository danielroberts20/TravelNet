"""
automation/describe.py
~~~~~~~~~~~~~~~~~~~~~~
Turn a decoded shortcut into an outline: one plain-English step per action, nested by control flow.

Every step comes in two versions:

* **public**: generated phrases, variable names, Data Jar key names and TravelNet route paths only. **No literal text
  the owner typed** (prompts, notification text, menu titles, comments, URLs other than API paths) ever reaches it.
* **internal**: the same, with literals, after `Scanner.redact` has removed anything secret.

Unknown action identifiers produce a generic step and a review reason, so a new kind of action is noticed rather than
silently mis-described.
"""
from __future__ import annotations

import re

from .scan import Scanner

OBJ = "￼"   # the placeholder the Shortcuts app puts where a variable sits inside text

# An API path on TravelNet (the public docs already list them): safe to show.
_ROUTE = re.compile(r"^/(?:upload|public|metadata|database|compute|internal|journal|places|photos)(?:/[a-z0-9_\-{}]+)*/?$")
_NAME = re.compile(r"^[A-Za-z_][\w .\-]{0,40}$")
_SAFE_LITERALS = {"Bearer ", "Bearer", "Authorization", "Content-Type", "application/json", "GET", "POST", "PUT",
                  "DELETE", "PATCH", "true", "false"}

APPS = {
    "dk.simonbs.DataJar": "Data Jar",
    "com.ifunography.HealthExport": "Health Auto Export",
    "io.tailscale.ipn.ios": "Tailscale",
    "com.apple.journal": "Journal",
    "dk.simonbs.Scriptable": "Scriptable",
    "com.apple.mobilenotes": "Notes",
}

_SPECIAL_VARS = {"ExtensionInput": "Shortcut Input", "CurrentDate": "Current Date", "Clipboard": "Clipboard",
                 "Ask": "Ask Each Time", "DeviceDetails": "Device Details", "Input": "Input"}


class Describer:
    def __init__(self, scanner: Scanner):
        self.scanner = scanner
        self.review: set[str] = set()
        self.endpoints: set[str] = set()
        self.apps: set[str] = set()
        self.datajar_keys: set[str] = set()
        self.literal_count = 0

    # ── values ────────────────────────────────────────────────────────────────────────────────────

    def _name_ok(self, s: str) -> bool:
        return bool(_NAME.match(s or "")) and not self.scanner.kinds(s)

    def _var(self, att: dict, mode: str) -> str:
        t = att.get("Type")
        if t == "Variable":
            name = att.get("VariableName") or "variable"
        elif t == "ActionOutput":
            name = att.get("OutputName") or "result"
        else:
            name = _SPECIAL_VARS.get(t, t or "value")
        if mode == "public" and not self._name_ok(name):
            name = "variable"
        for agg in att.get("Aggrandizements") or []:
            if agg.get("PropertyName"):
                prop = agg["PropertyName"]
                name += "." + (prop if mode == "internal" or self._name_ok(prop) else "property")
            elif agg.get("DictionaryKey"):
                key = agg["DictionaryKey"]
                name += f"[{key}]" if mode == "internal" or self._name_ok(key) else "[key]"
        return f"⟨{name}⟩"

    def _literal(self, s: str, mode: str) -> str:
        if s == "":
            return ""
        self.literal_count += 1
        if mode == "internal":
            return self.scanner.redact(s)
        if s.strip() in _SAFE_LITERALS or re.fullmatch(r"-?\d+(\.\d+)?", s.strip()):
            return s
        path = s.split("?", 1)[0]
        if _ROUTE.match(path):
            return path
        return "…"

    def text(self, value, mode: str) -> str:
        """Render any Shortcuts parameter value as short text."""
        if value is None:
            return ""
        if isinstance(value, bool):
            return "yes" if value else "no"
        if isinstance(value, (int, float)):
            return str(value)
        if isinstance(value, str):
            return self._literal(value, mode)
        if isinstance(value, list):
            return ", ".join(t for t in (self.text(v, mode) for v in value) if t)
        if not isinstance(value, dict):
            return ""
        kind = value.get("WFSerializationType")
        inner = value.get("Value")
        if kind == "WFTextTokenString" and isinstance(inner, dict):
            return self._token_string(inner, mode)
        if kind == "WFTextTokenAttachment" and isinstance(inner, dict):
            return self._var(inner, mode)
        if kind == "WFDictionaryFieldValue" and isinstance(inner, dict):
            return self._dictionary(inner.get("WFDictionaryFieldValueItems") or [], mode)
        if kind in ("WFNumberSubstitutableState", "WFQuantityFieldValue"):
            return self.text(inner if not isinstance(inner, dict) else inner.get("Magnitude"), mode)
        if kind == "WFContentPredicateTableTemplate":
            return "a filter"
        if isinstance(inner, (str, int, float, dict, list)):
            return self.text(inner, mode)
        if isinstance(value.get("Variable"), dict):          # {"Type": "Variable", "Variable": attachment}
            return self.text(value["Variable"], mode)
        if "VariableName" in value or "Type" in value:
            return self._var(value, mode)
        return ""

    def _token_string(self, inner: dict, mode: str) -> str:
        s = inner.get("string", "")
        atts = inner.get("attachmentsByRange") or {}
        ranges = []
        for key, att in atts.items():
            m = re.match(r"\{(\d+),\s*(\d+)\}", key)
            if m:
                ranges.append((int(m.group(1)), int(m.group(2)), att))
        ranges.sort(key=lambda r: r[0])
        out, pos = [], 0
        for start, length, att in ranges:
            out.append(self._literal(s[pos:start], mode))
            out.append(self._var(att, mode))
            pos = start + max(length, 1)
        out.append(self._literal(s[pos:], mode))
        text = "".join(out)
        if mode == "public":
            text = re.sub(r"(…\s*)+", "…", text)
        return text

    def _dictionary(self, items: list, mode: str) -> str:
        parts = []
        for item in items:
            key = self.text(item.get("WFKey"), "internal")
            if mode == "public" and not self._name_ok(key):
                key = "…"
            parts.append(f"{key}: {self.text(item.get('WFValue'), mode) or '…'}")
        return "{" + ", ".join(parts) + "}"

    # ── actions ───────────────────────────────────────────────────────────────────────────────────

    def phrase(self, ident: str, p: dict, mode: str) -> str:
        t = lambda key: self.text(p.get(key), mode)   # noqa: E731
        short = ident.removeprefix("is.workflow.actions.")

        if short == "downloadurl":
            method = p.get("WFHTTPMethod", "GET")
            url = t("WFURL")
            path = re.search(r"(/[a-z][\w\-/{}]*)$", url or "")
            if path and _ROUTE.match(path.group(1)):
                self.endpoints.add(f"{method} {path.group(1)}")
            body = p.get("WFHTTPBodyType")
            extra = ""
            if body == "JSON" and p.get("WFJSONValues"):
                extra = f" with JSON {self.text(p['WFJSONValues'], mode)}"
            elif body == "Form" and p.get("WFFormValues"):
                extra = f" with form {self.text(p['WFFormValues'], mode)}"
            elif body == "File":
                extra = " with a file body"
            return f"Send a {method} request to `{url}`{extra}"
        if ident == "dk.simonbs.DataJar.GetValueIntent":
            key = self.text(p.get("keyPath"), "internal")
            self.datajar_keys.add(key)
            shown = key if mode == "internal" or self._name_ok(key) else "a key"
            return f"Get `{shown}` from Data Jar"
        if ident == "dk.simonbs.DataJar.SetValueIntent":
            key = self.text(p.get("keyPath"), "internal")
            self.datajar_keys.add(key)
            shown = key if mode == "internal" or self._name_ok(key) else "a key"
            return f"Save {t('values') or 'a value'} to `{shown}` in Data Jar"

        simple = {
            "comment": lambda: f"Comment: {t('WFCommentActionText')}" if mode == "internal" else "A comment",
            "setvariable": lambda: f"Set variable {self._vname(p, mode)} to {t('WFInput') or 'the previous result'}",
            "appendvariable": lambda: f"Add {t('WFInput') or 'the previous result'} to variable {self._vname(p, mode)}",
            "getvariable": lambda: f"Get {t('WFVariable')}",
            "gettext": lambda: f"Text: {t('WFTextActionText')}",
            "number": lambda: f"Number {t('WFNumberActionNumber')}",
            "date": lambda: f"Date {t('WFDateActionDate') or p.get('WFDateActionMode', 'now')}",
            "ask": lambda: f"Ask for {str(p.get('WFInputType', 'text')).lower()}"
                           + (f": {t('WFAskActionPrompt')}" if mode == "internal" and p.get("WFAskActionPrompt") else ""),
            "alert": lambda: "Show an alert" + (f": {t('WFAlertActionMessage')}" if mode == "internal" else ""),
            "notification": lambda: "Show a notification" + (
                f": {t('WFNotificationActionTitle')} {t('WFNotificationActionBody')}".rstrip()
                if mode == "internal" else ""),
            "exit": lambda: "Stop this shortcut",
            "output": lambda: f"Stop and output {t('WFOutput') or 'the result'}",
            "dictionary": lambda: f"Dictionary {t('WFItems')}",
            "list": lambda: f"List of {len((p.get('WFItems') or []))} items" if mode == "public" else f"List: {t('WFItems')}",
            "getvalueforkey": lambda: f"Get the value for `{self._key(p, mode)}` in {t('WFInput') or 'the dictionary'}",
            "getitemfromlist": lambda: f"Get {str(p.get('WFItemSpecifier', 'first item')).lower()} from {t('WFInput') or 'the list'}",
            "count": lambda: f"Count {str(p.get('WFCountType', 'items')).lower()} in {t('Input') or 'the input'}",
            "math": lambda: f"Calculate {t('WFInput')} {p.get('WFMathOperation', '+')} {t('WFMathOperand')}",
            "round": lambda: f"Round {t('WFInput')}",
            "statistics": lambda: f"{p.get('WFStatisticsOperation', 'Average')} of {t('Input') or 'the input'}",
            "format.date": lambda: f"Format {t('WFDate') or 'the date'}"
                                   + (f" as {p.get('WFDateFormatStyle')}" if p.get("WFDateFormatStyle") else ""),
            "format.filesize": lambda: f"Format the file size of {t('WFFileSize')}",
            "adjustdate": lambda: f"{p.get('WFAdjustOperation', 'Add')} {t('WFDuration')} to {t('WFDate') or 'the date'}",
            "gettimebetweendates": lambda: f"Time between {t('WFInput')} and {t('WFTimeUntilFromDate') or 'now'}"
                                           f" in {str(p.get('WFTimeUntilUnit', 'minutes')).lower()}",
            "detect.date": lambda: f"Get dates from {t('WFInput')}",
            "detect.dictionary": lambda: f"Get a dictionary from {t('WFInput')}",
            "detect.number": lambda: f"Get numbers from {t('WFInput')}",
            "detect.text": lambda: f"Get text from {t('WFInput')}",
            "text.combine": lambda: f"Combine {t('text')}",
            "text.split": lambda: f"Split {t('text')}",
            "text.replace": lambda: f"Replace text in {t('WFInput')}"
                                    + (f" ({t('WFReplaceTextFind')} → {t('WFReplaceTextReplace')})" if mode == "internal" else ""),
            "getrichtextfrommarkdown": lambda: f"Make rich text from Markdown {t('WFInput')}",
            "properties.images": lambda: f"Get {p.get('WFContentItemPropertyName', 'details')} of image {t('WFInput')}",
            "properties.locations": lambda: f"Get {p.get('WFContentItemPropertyName', 'details')} of location {t('WFInput')}",
            "properties.weather.conditions": lambda: f"Get {p.get('WFContentItemPropertyName', 'details')} of the weather",
            "weather.currentconditions": lambda: "Get the current weather",
            "getcurrentlocation": lambda: "Get the current location",
            "location": lambda: "A location" if mode == "public" else f"Location {t('WFLocation')}",
            "getbatterylevel": lambda: "Get the battery level",
            "getdevicedetails": lambda: f"Get the device's {str(p.get('WFDeviceDetail', 'details')).lower()}",
            "getwifi": lambda: "Get network details" + (f" ({p.get('WFNetworkDetailsNetwork')})" if p.get("WFNetworkDetailsNetwork") else ""),
            "filter.photos": lambda: "Find photos"
                                     + (f", newest {t('WFContentItemLimitNumber')}" if p.get("WFContentItemLimitEnabled") else ""),
            "filter.files": lambda: "Filter files",
            "file": lambda: "Get a file" if mode == "public" else f"Get the file {t('WFFile')}",
            "file.getfoldercontents": lambda: "Get the contents of a folder",
            "documentpicker.save": lambda: "Save a file",
            "previewdocument": lambda: f"Show {t('WFInput') or 'the result'}",
            "setclipboard": lambda: f"Copy {t('WFInput') or 'the result'} to the clipboard",
            "openurl": lambda: f"Open {t('WFInput')}",
            "makezip": lambda: f"Make a zip of {t('WFInput')}",
            "unzip": lambda: f"Unzip {t('WFArchive')}",
            "image.convert": lambda: f"Convert image {t('WFInput')}",
            "choosefromlist": lambda: f"Choose from {t('WFInput') or 'a list'}",
            "vpn.set": lambda: "Change the VPN",
        }
        if short in simple:
            return simple[short]()

        app = self._app(ident)
        if app:
            action = ident.rsplit(".", 1)[-1].removesuffix("Intent")
            words = re.sub(r"(?<!^)(?=[A-Z])", " ", action).lower()
            return f"{app}: {words}"
        self.review.add(f"unknown action {ident}")
        return f"Action `{ident}`"

    def _vname(self, p: dict, mode: str) -> str:
        name = p.get("WFVariableName") or "variable"
        return f"⟨{name if mode == 'internal' or self._name_ok(name) else 'variable'}⟩"

    def _key(self, p: dict, mode: str) -> str:
        key = self.text(p.get("WFDictionaryKey"), "internal")
        return key if mode == "internal" or self._name_ok(key) else "a key"

    def _app(self, ident: str) -> str | None:
        for prefix, name in APPS.items():
            if ident.startswith(prefix + "."):
                self.apps.add(name)
                return name
        if not ident.startswith("is.workflow.actions."):
            app = ident.rsplit(".", 2)[0]
            self.apps.add(app)
            return app
        return None

    # ── control flow ──────────────────────────────────────────────────────────────────────────────

    def _control(self, short: str, p: dict, mode: str, index: int):
        """(kind, text) for control-flow actions: kind is start, middle or end; None for other actions."""
        flow = p.get("WFControlFlowMode")
        if short not in ("conditional", "choosefrommenu", "repeat.each", "repeat.count") or flow is None:
            return None
        if short == "conditional":
            if flow == 0:
                return "start", "If " + self._conditions(p, mode)
            return ("middle", "Otherwise") if flow == 1 else ("end", "End if")
        if short == "choosefrommenu":
            if flow == 0:
                n = len(p.get("WFMenuItems") or [])
                prompt = self.text(p.get("WFMenuPrompt"), mode) if mode == "internal" else ""
                return "start", f"Choose from a menu of {n}" + (f": {prompt}" if prompt else "")
            if flow == 1:
                title = self.text(p.get("WFMenuItemTitle"), mode) if mode == "internal" else ""
                return "middle", f"Option {index}" + (f": {title}" if title else "")
            return "end", "End menu"
        if short == "repeat.each":
            return ("start", f"Repeat with each item in {self.text(p.get('WFInput'), mode) or 'the list'}") if flow == 0 \
                else ("end", "End repeat")
        return ("start", f"Repeat {self.text(p.get('WFRepeatCount'), mode) or 'n'} times") if flow == 0 \
            else ("end", "End repeat")

    def _conditions(self, p: dict, mode: str) -> str:
        """The test of an If: the classic single condition, or the newer list (all / any of several)."""
        block = p.get("WFConditions")
        templates = (block or {}).get("Value", {}).get("WFActionParameterFilterTemplates") if isinstance(block, dict) else None
        if templates:
            joiner = " and " if block["Value"].get("WFActionParameterFilterPrefix", 1) == 1 else " or "
            return joiner.join(f"{self.text(t.get('WFInput'), mode) or 'the input'} {self._condition(t, mode)}"
                               for t in templates)
        return f"{self.text(p.get('WFInput'), mode) or 'the input'} {self._condition(p, mode)}"

    def _condition(self, p: dict, mode: str) -> str:
        codes = {0: "is less than", 1: "is at most", 2: "is greater than", 3: "is at least", 4: "is",
                 5: "is not", 8: "begins with", 9: "ends with", 99: "contains", 999: "does not contain",
                 100: "has any value", 101: "does not have any value", 1003: "is between"}
        cond = codes.get(p.get("WFCondition"), "matches a condition")
        value = p.get("WFConditionalActionString", p.get("WFNumberValue"))
        if value is None or cond in ("has any value", "does not have any value"):
            return cond
        shown = self.text(value, mode)
        return f"{cond} {shown}" if shown else cond

    def outline(self, actions: list[dict], mode: str) -> list[dict]:
        """A tree of steps: {"text": str, "children": [...], "branches": [{"label", "children"}]}."""
        root: list[dict] = []
        stack: list[tuple[dict, list]] = []          # (block step, current children list)
        menu_index: list[int] = []
        current = root
        for action in actions:
            ident = action.get("WFWorkflowActionIdentifier", "")
            p = action.get("WFWorkflowActionParameters") or {}
            short = ident.removeprefix("is.workflow.actions.")
            control = self._control(short, p, mode, (menu_index[-1] + 1) if menu_index else 1)
            if control is None:
                current.append({"text": self.phrase(ident, p, mode)})
                continue
            kind, text = control
            if kind == "start":
                block = {"text": text, "block": short, "branches": [{"label": None, "children": []}]}
                current.append(block)
                stack.append((block, current))
                menu_index.append(0)
                current = block["branches"][0]["children"]
            elif kind == "middle" and stack:
                block = stack[-1][0]
                if short == "choosefrommenu":
                    menu_index[-1] += 1
                    if not block["branches"][0]["children"] and block["branches"][0]["label"] is None:
                        block["branches"].pop(0)
                block["branches"].append({"label": text, "children": []})
                current = block["branches"][-1]["children"]
            elif kind == "end" and stack:
                block, parent = stack.pop()
                menu_index.pop()
                current = parent
            else:
                self.review.add("unbalanced control flow")
                current.append({"text": text})
        if stack:
            self.review.add("unbalanced control flow")
        return root


def count_steps(tree: list[dict]) -> int:
    n = 0
    for step in tree:
        n += 1
        for b in step.get("branches", []):
            n += count_steps(b["children"])
    return n
