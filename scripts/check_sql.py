"""Offline SQL syntax check (no database needed): parses schema.sql and every literal SQL string
passed to asyncpg calls, using PostgreSQL's real parser (pglast). Does NOT check table/column names."""
import ast
import pathlib
import re
import sys

import pglast

ROOT = pathlib.Path(__file__).resolve().parents[1]
CALLS = {"execute", "executemany", "fetch", "fetchrow", "fetchval"}
bad = 0


def flat(node):
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    if isinstance(node, ast.JoinedStr):  # f-string: replace expressions with a placeholder column list
        return "".join(v.value if isinstance(v, ast.Constant) else "a=1" for v in node.values)
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
        l, r = flat(node.left), flat(node.right)
        return l + r if l is not None and r is not None else None
    return None


try:
    pglast.parse_sql((ROOT / "app/schema.sql").read_text())
    print("schema.sql OK")
except Exception as e:
    bad += 1
    print("schema.sql FAIL", e)

n = 0
for f in sorted((ROOT / "app").rglob("*.py")):
    for node in ast.walk(ast.parse(f.read_text())):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr in CALLS and node.args:
            sql = flat(node.args[0])
            if sql is None or not re.match(r"\s*(SELECT|INSERT|UPDATE|DELETE|WITH)", sql, re.I):
                continue
            n += 1
            try:
                pglast.parse_sql(sql)
            except Exception as e:
                bad += 1
                print(f"FAIL {f.name}:{node.lineno}: {e}\n   {sql[:160]}")
print(f"{n} statements parsed, {bad} failures")
sys.exit(1 if bad else 0)
