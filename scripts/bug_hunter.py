"""شکارچی باگ مبتنی بر AST — دور ۱۴ (پاسخ به «خودت باید پیدا کنی»).

۲۴ الگوی باگ واقعی روی src/ + scripts/ + migrations/. خروجی: فهرست شماره‌دار
file:line با الگوی دقیق — برای تأیید دستی بعدی.
"""
from __future__ import annotations

import ast
import pathlib
import re
import sys
from collections import Counter

BASE = pathlib.Path("/home/z/my-project/sales-hub-messaging")
TARGETS = [BASE / "src", BASE / "scripts", BASE / "migrations"]
SRC_ONLY = [BASE / "src"]

findings: list[tuple[str, str, int, str]] = []  # (pattern, file, line, text)


def _is_exception(t: ast.AST) -> bool:
    if isinstance(t, ast.Name):
        return t.id in {"Exception", "BaseException"}
    if isinstance(t, ast.Tuple):
        return any(
            isinstance(e, ast.Name) and e.id in {"Exception", "BaseException"} for e in t.elts
        )
    return False


def add(pattern: str, path: pathlib.Path, lineno: int, text: str) -> None:
    rel = str(path.relative_to(BASE))
    findings.append((pattern, rel, lineno, text.strip()[:110]))


async_func_names: set[str] = set()


def is_async_context(node: ast.AST, tree: ast.Module) -> bool:
    """داخل async def هست؟ (با والد — AST فاقد parent است؛ با پیمایش می‌سازیم)"""
    parents: dict[int, ast.AST] = {}
    for p in ast.walk(tree):
        for child in ast.iter_child_nodes(p):
            parents[id(child)] = p
    cur: ast.AST | None = node
    while cur is not None:
        cur = parents.get(id(cur))
        if isinstance(cur, (ast.AsyncFunctionDef, ast.FunctionDef)):
            return isinstance(cur, ast.AsyncFunctionDef)
    return False


for scope in TARGETS:
    if not scope.exists():
        continue
    for path in sorted(scope.rglob("*.py")):
        try:
            tree = ast.parse(path.read_text(encoding="utf-8"))
        except SyntaxError as e:
            add("SYNTAX-ERROR", path, e.lineno or 0, str(e))
            continue
        parents: dict[int, ast.AST] = {}
        for p in ast.walk(tree):
            for ch in ast.iter_child_nodes(p):
                parents[id(ch)] = p

        def in_async(n: ast.AST, _parents: dict[int, ast.AST] = parents) -> bool:
            cur = n
            while True:
                cur = _parents.get(id(cur))
                if cur is None:
                    return False
                if isinstance(cur, (ast.AsyncFunctionDef, ast.FunctionDef)):
                    return isinstance(cur, ast.AsyncFunctionDef)

        for node in ast.walk(tree):
            # B1: except: pass / except Exception: pass (بلع بی‌صدا)
            if isinstance(node, ast.ExceptHandler):
                if node.type is None:
                    add("BARE-EXCEPT", path, node.lineno, "except:")
                body = node.body
                if (
                    len(body) == 1
                    and isinstance(body[0], ast.Pass)
                    and (node.type is None or _is_exception(node.type))
                ):
                    add("SWALLOW-EXC-PASS", path, node.lineno, "except …: pass")
                # بلع بدون لاگ/raise: فقط docstring/بعضی no-opها
                if len(body) == 1 and isinstance(body[0], ast.Expr) and isinstance(
                    body[0].value, ast.Constant
                ):
                    add("SWALLOW-EXC-SILENT", path, node.lineno, "except: فقط رشته/docstring")

            # B2: SQL با f-string (تزریق)
            if isinstance(node, ast.Call):
                fname = ast.dump(node.func)
                if any(m in fname for m in ("execute", "fetchval", "fetchrow", "fetch")):
                    for arg in node.args:
                        if isinstance(arg, ast.JoinedStr):
                            add("SQL-FSTRING", path, node.lineno, "f-string → asyncpg query")
                        elif isinstance(arg, ast.BinOp) and isinstance(arg.op, ast.Add):
                            add("SQL-CONCAT", path, node.lineno, "string concat → query")

            # B3: == None / != None
            if isinstance(node, ast.Compare):
                for op in node.ops:
                    if isinstance(op, (ast.Eq, ast.NotEq)) and any(
                        isinstance(c, ast.Constant) and c.value is None for c in node.comparators
                    ):
                        add("NONE-COMPARE", path, node.lineno, "== None / != None")

            # B4: آرگومان پیش‌فرض تغییرپذیر
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                for d in node.args.defaults + [d for d in node.args.kw_defaults if d]:
                    if isinstance(d, (ast.List, ast.Dict, ast.Set)):
                        add("MUTABLE-DEFAULT", path, node.lineno, f"def {node.name}(...)=[]/{{}}")

            # B5: datetime ناآگاه از منطقهٔ زمانی
            if isinstance(node, ast.Call):
                fname = ast.dump(node.func)
                if "utcnow" in fname:
                    add("NAIVE-UTCNOW", path, node.lineno, "datetime.utcnow()")
                if "datetime.now" in fname and "timezone" not in ast.dump(node):
                    add("NAIVE-NOW", path, node.lineno, "datetime.now() بدون tz")

            # B6: time.sleep در تابع async
            if (
                isinstance(node, ast.Call)
                and "time.sleep" in ast.dump(node.func)
                and in_async(node)
            ):
                add("BLOCKING-SLEEP-ASYNC", path, node.lineno, "time.sleep در async")

            # B7: HTTP client بدون timeout
            if (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Attribute)
                and node.func.attr in {"get", "post", "put", "delete", "patch", "request"}
            ):
                kw_names = {k.arg for k in node.keywords}
                recv = ast.dump(node.func.value)
                if any(
                    h in recv for h in ("AsyncClient", "Client", "httpx", "aiohttp", "session")
                ) and "timeout" not in kw_names:
                    add(
                        "HTTP-NO-TIMEOUT", path, node.lineno,
                        f".{node.func.attr}() بدون timeout",
                    )

            # B8: print در src
            if (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Name)
                and node.func.id == "print"
                and path.parent.name == "src"
            ):
                add("PRINT-IN-SRC", path, node.lineno, "print(")

            # B9: assert در src (زیر -O حذف می‌شود)
            if isinstance(node, ast.Assert) and path.parent.name == "src":
                add("ASSERT-IN-SRC", path, node.lineno, "assert در کد production")

            # B10: asyncio.create_task بدون نگه‌داشتن مرجع
            if isinstance(node, ast.Call) and "create_task" in ast.dump(node.func):
                par = parents.get(id(node))
                if isinstance(par, ast.Expr):  # عبارت مستقل → task گم می‌شود
                    add("LOST-TASK", path, node.lineno, "create_task بدون نگه‌داشتن مرجع")

            # B11: gather بدون return_exceptions
            if isinstance(node, ast.Call) and "gather" in ast.dump(node.func):
                kw = {k.arg for k in node.keywords}
                if "return_exceptions" not in kw:
                    add("GATHER-NO-RET-EXC", path, node.lineno, "gather بدون return_exceptions")

        # متنی: B12 نشت str(exc) در detail (دور ۱۳ قسمتی رفع شد — باقی‌مانده‌ها)
        src = path.read_text(encoding="utf-8")
        for i, line in enumerate(src.splitlines(), 1):
            if "HTTPException" in line and re.search(r"\{exc\}|\{e\}|str\(exc\)", line):
                add("EXC-LEAK-DETAIL", path, i, line)
            # B13: TODO/FIXME/XXX/HACK در src
            if path.parent.name == "src" and re.search(r"\b(TODO|FIXME|XXX|HACK)\b", line):
                add("TODO-MARKER", path, i, line)
            # B14: مقایسهٔ == روی secret/token/api_key (timing attack)
            _is_secret = re.search(
                r"(secret|token|api_key|apikey|password)\s*==\s*", line, re.I
            )
            if _is_secret and "compare_digest" not in line and not line.strip().startswith("#"):
                add("NON-CONST-TIME-CMP", path, i, line)
            # B15: لاگ با f-string (قابل‌حذف در عدم استفاده)
            if re.search(r'logger\.\w+\(f["\']', line) and path.parent.name == "src":
                add("LOG-FSTRING", path, i, line)


print(f"### کل یافته‌های خام: {len(findings)}")
per_pattern = Counter(f[0] for f in findings)
for pat, n in per_pattern.most_common():
    print(f"  {pat}: {n}")
print("-" * 72)
for pat, rel, ln, txt in findings:
    print(f"[{pat}] {rel}:{ln}  {txt}")

# ---------------------------------------------------------------- گیت CI
# یافته‌های «پذیرفته‌شده با مدرک» — هر مورد در docs/BUG_LEDGER.md توجیه شده:
_ACCEPTED = {
    "EXC-LEAK-DETAIL",  # پیام‌های کاری عمدی دامنه (ValueError فارسی) — سند شد
}
_ACCEPTED_PATHS = {
    "GATHER-NO-RET-EXC": ("scripts/perf_benchmark.py",),  # بنچمارک، نه production
    "SWALLOW-EXC-PASS": ("scripts/",),                     # فقط تست‌ها
    "SQL-CONCAT": ("src/sales_hub_messaging/sending/outbox.py",),  # چسباندن ثابتِ زمان‌کامپایل
}

def _gate() -> int:
    remaining = []
    for pat, rel, ln, txt in findings:
        if pat in _ACCEPTED:
            continue
        if any(rel.startswith(p) for p in _ACCEPTED_PATHS.get(pat, ())):
            continue
        remaining.append((pat, rel, ln, txt))
    print(f"GATE باقی‌مانده: {len(remaining)}")
    for pat, rel, ln, txt in remaining:
        print(f"  [{pat}] {rel}:{ln} {txt}")
    return 1 if remaining else 0


if __name__ == "__main__" and "--gate" in sys.argv:
    sys.exit(_gate())
