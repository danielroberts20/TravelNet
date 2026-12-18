"""
automation/flows.py
~~~~~~~~~~~~~~~~~~~
Describe every Prefect deployment from the source code, without importing it (no side effects, no Prefect).

Sources, all under the app folder:

* `deployments.py`: FLOW_REGISTRY (deployment name -> flow function) and the imports that say where each lives;
* `config/schedules.py`: SCHEDULE_CONFIGS (cron or None, description) and FIXED_TIMEZONES;
* the flow's module: the `@flow(...)` decorator (name, hooks), docstring, parameters, and the body.

The body becomes a tree of steps (calls in order, with if / for / while / try / with nesting). A call is labelled with
the first docstring line of the called function when it is defined in the same module or imported from the app.
Tables read and written come from the SQL in the module's string literals; settings from `settings.x` and the
`config.general` names the module imports; alerts from the notification helpers it calls.
"""
from __future__ import annotations

import ast
import re
from pathlib import Path


def _resolve_pin(tz: str | None) -> str | None:
    """The "home" pin shows as the home timezone of the current period; IANA names stay as written."""
    if not tz:
        return tz
    from database.periods.accessor import resolve_timezone
    return resolve_timezone(tz)

_SKIP_CALLS = {
    "print", "len", "dict", "list", "str", "int", "float", "bool", "isinstance", "range", "sorted", "min", "max",
    "set", "tuple", "enumerate", "zip", "sum", "any", "all", "round", "abs", "repr", "getattr", "setattr", "hasattr",
    "get_run_logger", "super", "iter", "next", "open", "format", "map", "filter", "type", "vars", "id",
}
_SKIP_PREFIXES = ("log.", "logger.", "logging.", "self.", "time.", "json.", "datetime.", "math.", "re.", "os.path.",
                  "Path(", "pathlib.")
_NOTIFY = re.compile(r"(?:^|\.)(send_notification|error_notification|notify_[a-z_]+|ping_healthcheck|CronJobMailer|"
                     r"send_email|push_[a-z_]*notification|notify_and_wait)$")
_READ = re.compile(r"\b(?:FROM|JOIN)\s+([a-z_][a-z0-9_]*)", re.I)
_WRITE = re.compile(r"\b(?:INSERT(?:\s+OR\s+\w+)?\s+INTO|REPLACE\s+INTO|UPDATE|DELETE\s+FROM)\s+([a-z_][a-z0-9_]*)", re.I)
_SQL_KEYWORD = re.compile(r"\b(?:SELECT|INSERT|UPDATE|DELETE|REPLACE)\b")
_NOT_TABLES = {"sqlite_master", "pragma_table_info", "json_each", "select", "set", "where", "values", "excluded"}
MAX_LABEL = 90


def _literal(node):
    try:
        return ast.literal_eval(node)
    except Exception:
        return None


def _unparse(node, limit: int = MAX_LABEL) -> str:
    try:
        text = ast.unparse(node)
    except Exception:
        return "…"
    text = " ".join(text.split())
    return text if len(text) <= limit else text[: limit - 1] + "…"


def _first_line(doc: str | None) -> str:
    if not doc:
        return ""
    for line in doc.strip().splitlines():
        if line.strip():
            return line.strip()
    return ""


class _Module:
    """One parsed source file, with its functions and its `from x import y` names."""

    def __init__(self, path: Path, app_root: Path):
        self.path = path
        self.rel = path.relative_to(app_root).as_posix()
        self.tree = ast.parse(path.read_text(encoding="utf-8"))
        self.functions = {n.name: n for n in ast.walk(self.tree) if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))}
        self.imports: dict[str, tuple[str, str]] = {}      # local name -> (module, name)
        for node in self.tree.body:
            if isinstance(node, ast.ImportFrom) and node.module:
                for alias in node.names:
                    self.imports[alias.asname or alias.name] = (node.module, alias.name)

    def sql_strings(self) -> list[str]:
        """String literals that look like SQL (upper-case keywords, as this codebase writes them); docstrings excluded."""
        docs = set()
        for node in ast.walk(self.tree):
            if isinstance(node, (ast.Module, ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)) and node.body:
                first = node.body[0]
                if isinstance(first, ast.Expr) and isinstance(first.value, ast.Constant):
                    docs.add(id(first.value))
        out = []
        for n in ast.walk(self.tree):
            if isinstance(n, ast.Constant) and isinstance(n.value, str) and id(n) not in docs \
                    and _SQL_KEYWORD.search(n.value):
                out.append(n.value)
        return out


class FlowReader:
    def __init__(self, app_root: Path | str):
        self.root = Path(app_root)
        self._modules: dict[str, _Module | None] = {}

    def module(self, dotted: str) -> _Module | None:
        if dotted not in self._modules:
            base = self.root.joinpath(*dotted.split("."))
            path = base.with_suffix(".py") if base.with_suffix(".py").exists() else base / "__init__.py"
            self._modules[dotted] = _Module(path, self.root) if path.exists() else None
        return self._modules[dotted]

    # ── registry and schedules ────────────────────────────────────────────────────────────────────

    def registry(self) -> dict[str, tuple[str, str]]:
        """deployment name -> (module, function name)."""
        mod = self.module("deployments")
        if mod is None:
            return {}
        out = {}
        for node in ast.walk(mod.tree):
            if isinstance(node, ast.Assign) and any(isinstance(t, ast.Name) and t.id == "FLOW_REGISTRY"
                                                    for t in node.targets) and isinstance(node.value, ast.Dict):
                for k, v in zip(node.value.keys, node.value.values):
                    name = _literal(k)
                    if isinstance(name, str) and isinstance(v, ast.Name) and v.id in mod.imports:
                        out[name] = mod.imports[v.id]
        return out

    def schedules(self) -> tuple[dict[str, dict], dict[str, str]]:
        mod = self.module("config.schedules")
        configs: dict[str, dict] = {}
        fixed: dict[str, str] = {}
        if mod is None:
            return configs, fixed
        for node in ast.walk(mod.tree):
            if not isinstance(node, ast.Assign) or not isinstance(node.value, ast.Dict):
                continue
            target = next((t.id for t in node.targets if isinstance(t, ast.Name)), None)
            if target == "SCHEDULE_CONFIGS":
                for k, v in zip(node.value.keys, node.value.values):
                    name = _literal(k)
                    if not isinstance(name, str) or not isinstance(v, ast.Tuple) or len(v.elts) < 2:
                        continue
                    cron_node, desc_node = v.elts[0], v.elts[1]
                    cron = _literal(cron_node)
                    if cron is None and not (isinstance(cron_node, ast.Constant) and cron_node.value is None):
                        cron = self._fstring(cron_node)
                    configs[name] = {"cron": cron, "description": _literal(desc_node) or _unparse(desc_node)}
            elif target == "TICKER_SCHEDULES":
                # Jobs run by the worker's ticker (UTC), not Prefect: their deployment is manual-only, but the
                # real schedule is the ticker's.
                for k, v in zip(node.value.keys, node.value.values):
                    name = _literal(k)
                    if isinstance(name, str) and isinstance(v, ast.Tuple) and v.elts and name in configs:
                        configs[name]["cron"] = _literal(v.elts[0])
                        configs[name]["ticker"] = True
            elif target == "FIXED_TIMEZONES":
                for k, v in zip(node.value.keys, node.value.values):
                    name, tz = _literal(k), _literal(v)
                    if isinstance(name, str) and isinstance(tz, str):
                        fixed[name] = tz
        return configs, fixed

    @staticmethod
    def _fstring(node) -> str:
        if isinstance(node, ast.JoinedStr):
            parts = []
            for v in node.values:
                if isinstance(v, ast.Constant):
                    parts.append(str(v.value))
                elif isinstance(v, ast.FormattedValue):
                    parts.append("{" + _unparse(v.value) + "}")
            return "".join(parts)
        return _unparse(node)

    # ── one flow ──────────────────────────────────────────────────────────────────────────────────

    def describe(self, deployment: str, module: str, function: str, schedule: dict | None,
                 fixed_tz: str | None) -> dict:
        mod = self.module(module)
        review: list[str] = []
        if mod is None or function not in mod.functions:
            return {"kind": "flow", "slug": deployment, "name": deployment, "module": module.replace(".", "/") + ".py",
                    "function": function, "schedule": schedule, "review": ["flow source not found"]}
        fn = mod.functions[function]
        deco = self._flow_decorator(fn)
        doc = ast.get_docstring(fn) or ast.get_docstring(mod.tree) or ""
        summary = _first_line(ast.get_docstring(fn)) or (schedule or {}).get("description") or _first_line(doc)
        if not summary:
            review.append("no description (no docstring and no schedule description)")
        steps = self._block(fn.body, mod, depth=0, seen={function})
        strings = mod.sql_strings()
        tables_read = sorted({t.lower() for s in strings for t in _READ.findall(s)} - _NOT_TABLES)
        tables_written = sorted({t.lower() for s in strings for t in _WRITE.findall(s)} - _NOT_TABLES)
        calls = {_unparse(n.func) for n in ast.walk(mod.tree) if isinstance(n, ast.Call)}
        settings_used = sorted({n.attr for n in ast.walk(mod.tree) if isinstance(n, ast.Attribute)
                                and isinstance(n.value, ast.Name) and n.value.id == "settings"})
        config_used = sorted({name for name, (src, _) in mod.imports.items() if src == "config.general" and name.isupper()}
                             | {n.attr for n in ast.walk(mod.tree) if isinstance(n, ast.Attribute)
                                and isinstance(n.value, ast.Name) and n.value.id == "cfg" and n.attr.isupper()})
        alerts = sorted({c.rsplit(".", 1)[-1] for c in calls if _NOTIFY.search(c)})
        return {
            "kind": "flow",
            "slug": deployment,
            "name": deco.get("name") or deployment,
            "module": mod.rel,
            "function": function,
            "schedule": schedule,
            "fixed_timezone": _resolve_pin(fixed_tz),
            "docstring": doc.strip(),
            "summary": summary,
            "parameters": self._parameters(fn),
            "hooks": deco.get("hooks", {}),
            "steps": steps,
            "tables_read": tables_read,
            "tables_written": tables_written,
            "settings": settings_used,
            "config": config_used,
            "alerts": alerts,
            "review": review,
        }

    @staticmethod
    def _flow_decorator(fn) -> dict:
        for d in fn.decorator_list:
            call = d if isinstance(d, ast.Call) else None
            target = call.func if call else d
            if _unparse(target) not in ("flow", "prefect.flow"):
                continue
            out: dict = {"hooks": {}}
            for kw in (call.keywords if call else []):
                if kw.arg == "name":
                    out["name"] = _literal(kw.value)
                elif kw.arg and kw.arg.startswith("on_"):
                    out["hooks"][kw.arg] = [_unparse(e) for e in getattr(kw.value, "elts", [kw.value])]
            return out
        return {"hooks": {}}

    @staticmethod
    def _parameters(fn) -> list[dict]:
        args = fn.args
        positional = args.posonlyargs + args.args
        defaults = [None] * (len(positional) - len(args.defaults)) + list(args.defaults)
        out = [{"name": a.arg, "type": _unparse(a.annotation) if a.annotation else None,
                "default": _unparse(d) if d is not None else None} for a, d in zip(positional, defaults)]
        out += [{"name": a.arg, "type": _unparse(a.annotation) if a.annotation else None,
                 "default": _unparse(d) if d is not None else None} for a, d in zip(args.kwonlyargs, args.kw_defaults)]
        return [p for p in out if p["name"] not in ("self", "cls")]

    # ── body ──────────────────────────────────────────────────────────────────────────────────────

    def _label(self, call: ast.Call, mod: _Module, seen: set) -> tuple[str, list] | None:
        name = _unparse(call.func, 60)
        if name in _SKIP_CALLS or name.startswith(_SKIP_PREFIXES) or name.split(".")[0] in _SKIP_CALLS:
            return None
        if name.endswith((".append", ".extend", ".update", ".get", ".items", ".keys", ".values", ".pop", ".add",
                          ".strip", ".split", ".join", ".lower", ".upper", ".format", ".replace", ".startswith",
                          ".endswith", ".isoformat", ".strftime", ".fetchone", ".fetchall", ".close", ".commit",
                          ".cursor", ".total_seconds", ".exists", ".read_text", ".write_text", ".mkdir")):
            return None
        doc = ""
        base = name.split(".")[-1]
        target = mod.functions.get(name)
        if target is None and name in mod.imports:
            src_mod, src_name = mod.imports[name]
            other = self.module(src_mod) if not src_mod.startswith(("prefect", "fastapi")) else None
            target = other.functions.get(src_name) if other else None
        if target is not None:
            doc = _first_line(ast.get_docstring(target))
        label = f"`{name}()`" + (f": {doc}" if doc else "")
        return (label[:MAX_LABEL * 2], [base])

    def _calls_in(self, node, mod: _Module, seen: set) -> list[dict]:
        steps = []
        for call in [n for n in ast.walk(node) if isinstance(n, ast.Call)][:4]:
            lab = self._label(call, mod, seen)
            if lab:
                steps.append({"text": lab[0]})
        return steps

    def _block(self, body: list, mod: _Module, depth: int, seen: set) -> list[dict]:
        steps: list[dict] = []
        for stmt in body:
            if isinstance(stmt, ast.Expr) and isinstance(stmt.value, ast.Constant):
                continue                                           # docstring
            if isinstance(stmt, ast.If):
                branches = [{"label": None, "children": self._block(stmt.body, mod, depth + 1, seen)}]
                if stmt.orelse:
                    branches.append({"label": "Otherwise", "children": self._block(stmt.orelse, mod, depth + 1, seen)})
                steps.append({"text": f"If `{_unparse(stmt.test)}`", "block": "if", "branches": branches})
            elif isinstance(stmt, (ast.For, ast.AsyncFor)):
                steps.append({"text": f"For each `{_unparse(stmt.target)}` in `{_unparse(stmt.iter)}`",
                              "block": "for", "branches": [{"label": None,
                                                            "children": self._block(stmt.body, mod, depth + 1, seen)}]})
            elif isinstance(stmt, ast.While):
                steps.append({"text": f"While `{_unparse(stmt.test)}`", "block": "while",
                              "branches": [{"label": None, "children": self._block(stmt.body, mod, depth + 1, seen)}]})
            elif isinstance(stmt, ast.Try) or type(stmt).__name__ == "TryStar":
                branches = [{"label": None, "children": self._block(stmt.body, mod, depth + 1, seen)}]
                for h in stmt.handlers:
                    branches.append({"label": f"On {_unparse(h.type) if h.type else 'any error'}",
                                     "children": self._block(h.body, mod, depth + 1, seen)})
                if stmt.finalbody:
                    branches.append({"label": "Finally", "children": self._block(stmt.finalbody, mod, depth + 1, seen)})
                steps.append({"text": "Try", "block": "try", "branches": branches})
            elif isinstance(stmt, (ast.With, ast.AsyncWith)):
                inner = self._block(stmt.body, mod, depth + 1, seen)
                ctx = ", ".join(_unparse(i.context_expr, 50) for i in stmt.items)
                steps.append({"text": f"With `{ctx}`", "block": "with", "branches": [{"label": None, "children": inner}]})
            elif isinstance(stmt, ast.Return):
                calls = self._calls_in(stmt, mod, seen) if stmt.value is not None else []
                steps.extend(calls)
                steps.append({"text": "Return" + (f" `{_unparse(stmt.value, 60)}`" if stmt.value is not None else ""),
                              "end": True})
            elif isinstance(stmt, ast.Raise):
                steps.append({"text": f"Raise `{_unparse(stmt.exc, 60)}`" if stmt.exc else "Re-raise", "end": True})
            elif isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef, ast.Import, ast.ImportFrom,
                                   ast.Pass, ast.Global, ast.Nonlocal)):
                continue
            else:
                steps.extend(self._calls_in(stmt, mod, seen))
        return steps

    # ── everything ────────────────────────────────────────────────────────────────────────────────

    def all_flows(self) -> list[dict]:
        configs, fixed = self.schedules()
        items = []
        for deployment, (module, function) in sorted(self.registry().items()):
            items.append(self.describe(deployment, module, function, configs.get(deployment), fixed.get(deployment)))
        for name in sorted(set(configs) - set(self.registry())):
            items.append({"kind": "flow", "slug": name, "name": name, "schedule": configs[name],
                          "review": ["scheduled but not in FLOW_REGISTRY"]})
        return items
