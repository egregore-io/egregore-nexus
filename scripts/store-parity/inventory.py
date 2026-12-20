"""Read Gateway source only. Usage: python inventory.py /path/to/egregore-nexus"""
import re
import argparse
from collections import defaultdict
from pathlib import Path

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("root", type=Path)
root = parser.parse_args().root / "gateway/src"
tables = dict(line.split() for line in Path(__file__).with_name("tables.txt").read_text().splitlines())
hits = {t: defaultdict(lambda: defaultdict(set)) for t in tables}
migration = "server/store/migrations.ts"
sql = re.compile(
    r"\b(?:(?P<ddl>CREATE\s+TABLE(?:\s+IF\s+NOT\s+EXISTS)?)|"
    r"(?P<write>DELETE\s+FROM|(?:INSERT(?:\s+OR\s+\w+)?|REPLACE)\s+INTO|UPDATE(?:\s+OR\s+\w+)?)|"
    r"(?P<read>FROM|JOIN))\s+[\"\[]?(?P<table>\w+|\$\{\w+\})"
)
orm = dict(re.findall(r'export const (\w+)\s*=\s*sqliteTable\(\s*"(\w+)"',
                      (root / "drizzle/schema.gen.ts").read_text()))
for path in sorted(root.rglob("*")):
    rel = path.relative_to(root).as_posix()
    if path.suffix not in {".ts", ".tsx", ".js", ".mjs", ".mts"} or re.search(
        r"(?:^|/)(?:__mocks__|__tests__|fixtures|tests?)/|\.(?:test|spec|stories|case|support)\.", rel
    ):
        continue
    src = path.read_text()
    src = re.sub(r"(?m)^\s*//[^\n]*|/\*[\s\S]*?\*/", lambda m: "\n" * m[0].count("\n"), src)
    file = rel.removeprefix("server/") if rel.startswith("server/") else "../" + rel
    for m in sql.finditer(src):
        names = [m["table"]]
        line = src.count("\n", 0, m.start()) + 1
        tag = ""
        if names == ["${table}"] and rel == "server/hooks/processingStore.ts":
            choices = re.findall(r'const table = side \? "(\w+)" : "(\w+)"', src[:m.start()])
            names = choices[-1] if choices else []
            tag = "*"
        if m["ddl"] and not re.match(r"\s*\(", src[m.end():]):
            continue
        kind = "DDL" if m["ddl"] else "W" if m["write"] else "R"
        if rel == migration and kind != "DDL":
            trigger = src[src.rfind("`", 0, m.start()) + 1:m.start()].startswith("CREATE TRIGGER")
            kind = ("T" if trigger else "M") + kind
        for name in names:
            if name in hits:
                hits[name][kind][file + tag].add(line)
    if "@drizzle/schema.gen" in src:
        for m in re.finditer(r"\.(from|\w*Join|insert|delete|update)\(\s*(\w+)\b", src):
            name = orm.get(m[2])
            if name in hits:
                kind = "OR" if m[1] == "from" or m[1].endswith("Join") else "OW"
                hits[name][kind][file].add(src.count("\n", 0, m.start()) + 1)

def refs(files):
    return " ".join(f"`{f.rstrip('*')}:{min(lines)}{'*' if f.endswith('*') else ''}`" for f, lines in files.items())

print("Static candidates in production Gateway source, paths relative to `gateway/src/server/`. "
      "First matching line per file and role. DDL is CREATE TABLE. R covers FROM/JOIN, W covers "
      "INSERT/UPDATE/DELETE/REPLACE. `*` marks both processing table alternatives. "
      "M is migration SQL, T is trigger SQL. O marks Drizzle name matches on the separate ReadDb "
      "and does not establish Gateway store access. — means no match. Uppercase SQL and direct "
      "Drizzle calls only. Reads implicit in upserts and constraints, other computed SQL, indirect calls, aliases and runtime reachability require review.")
print()
print("| Table | Plan target | DDL | R | W | Other roles |")
print("|---|---|---|---|---|---|")
for name, roles in hits.items():
    cells = [refs(roles[k]) or "—" for k in ("DDL", "R", "W")]
    other = " ".join(f"{k} {refs(roles[k])}" for k in ("MR", "MW", "TR", "TW", "OR", "OW") if roles[k])
    print("| " + " | ".join([f"`{name}`", tables[name], *cells, other or "—"]) + " |")
