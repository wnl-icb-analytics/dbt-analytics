"""Read Snowflake metadata only. Unresolved objects never qualify for reuse."""

import json
import re

from selection_plan import CLOCK, digest

FEEDS = {"LSACM", "LSDEPLCM", "LSDRPLCM", "LSPLCM"}
SLAM_SOURCES = ["DATA_LAKE.SDL." + feed for feed in sorted(FEEDS)]
IDENT = re.compile(r'(?:"[\w -]+"|[A-Za-z_]\w*)')
DIRECT = re.compile(r'(?i:\bfrom\s+)("[\w -]+"\."[\w -]+"\."[\w -]+")\s*;?\s*$')


def normalise(name):
    parts = name.split(".")
    if len(parts) != 3 or not all(IDENT.fullmatch(p) for p in parts):
        return None
    return ".".join(p if p.startswith('"') else f'"{p.upper()}"' for p in parts)


def tokens(cursor, names, size=100):
    """Batch literal arguments. Unavailable tables invalidate only their batch."""
    names = sorted(set(names))
    result = {}
    for start in range(0, len(names), size):
        batch = names[start:start + size]
        if not all(normalise(name) for name in batch):
            raise ValueError("Unexpected identifier")
        fields = [f"system$last_change_commit_time('{name}')" for name in batch]
        try:
            row = cursor.execute("select " + ", ".join(fields)).fetchone()
            result.update({name: str(v) for name, v in zip(batch, row, strict=True) if v is not None})
        except Exception:
            if size > 10 and len(batch) > 10:
                result.update(tokens(cursor, batch, size=10))
            else:
                print("Table version batch unavailable. Retaining the affected models.")
    return result


def metadata(cursor, relations):
    """Snowflake tokens cover tables and the underlying data of views.

    Generated DATA_LAKE views are recreated each morning. Track the direct
    physical object and the view's SQL separately where we can resolve both.
    """
    names = {k: normalise(n) for k, n in relations.items() if n}
    definitions = {}
    if any(n and n.startswith('"DATA_LAKE".') and k.startswith("source.")
           for k, n in names.items()):
        cursor.execute("show views in database DATA_LAKE")
        cols = [c[0].lower() for c in cursor.description]
        for row in cursor.fetchall():
            name = f'"DATA_LAKE"."{row[cols.index("schema_name")]}"."{row[cols.index("name")]}"'
            definitions[name] = row[cols.index("text")]
    physical = {}
    for key, name in names.items():
        if not name:
            continue
        if name in definitions:
            sql = definitions[name]
            if not sql or CLOCK.search(sql):
                continue
            match = DIRECT.search(sql)
            clauses = re.findall(r'\b(from|join|select)\b', re.sub(r'"[^"]*"', '', sql), re.I)
            if match and len(clauses) == 2:
                name = match[1]
        physical[key] = name
    changes = tokens(cursor, physical.values())
    return {k: digest([names[k], table, changes[table], definitions.get(names[k])])
            for k, table in physical.items() if table in changes}


def no_new_rows(result):
    entries = [r for r in result["results"] if r["feed"].upper() in FEEDS]
    return (len(entries) == len(FEEDS) and {r["feed"].upper() for r in entries} == FEEDS
            and all(r["status"] == "incremental" and type(r["inserted"]) is int
                    and r["inserted"] == 0 for r in entries))


def refresh_sdl(cursor, tmp):
    # The loader advances tokens even on empty inserts. Keep the versions
    # immediately before it ran and require an explicit zero for every feed.
    sources = {"source.wnl_analytics.sdl_wnl." + name.split(".")[-1]: name for name in SLAM_SOURCES}
    try:
        before = metadata(cursor, sources)
    except Exception:
        before = {}
    for proc in ("DATA_LAKE.SDL.SP_META_REFRESH_ALL()", "DATA_LAKE.SDL.SP_INCREMENTAL_LOAD_ALL()"):
        print(f"CALL {proc}")
        result = cursor.execute(f"CALL {proc}").fetchone()[0]
    try:
        if len(before) == 4 and no_new_rows(json.loads(result) if isinstance(result, str) else result):
            (tmp / "slam-load.json").write_text(json.dumps(before))
    except Exception:
        print("No verified SLAM load report. Retaining SLAM.")
