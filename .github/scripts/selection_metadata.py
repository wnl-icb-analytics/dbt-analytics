"""Read change evidence and run the existing SDL refresh procedures."""

import json
import re

from selection_plan import CLOCK, FEEDS, digest

SDL = "source.wnl_analytics.sdl_wnl."
LOAD_FEEDS = FEEDS | {"COMOPL", "MH", "REF", "AMB"}
REGISTRY = SDL + "META_FILE_REGISTRY"
SOURCE_VIEWS = ("source.wnl_analytics.csds.", "source.wnl_analytics.epd_primary_care.")
IDENT = re.compile(r'(?:"[\w -]+"|[A-Za-z_]\w*)')
READ_TIMEOUT_SECONDS = 15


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
            row = cursor.execute("select " + ", ".join(fields), timeout=READ_TIMEOUT_SECONDS).fetchone()
            result.update({name: str(v) for name, v in zip(batch, row, strict=True) if v is not None})
        except Exception:
            if size > 10 and len(batch) > 10:
                result.update(tokens(cursor, batch, size=10))
            else:
                print("Table version batch unavailable. Retaining the affected models.")
    return result


def metadata(cursor, relations):
    """Track underlying commits and the SQL of regenerated source views."""
    names = {k: normalise(n) for k, n in relations.items() if n and k != REGISTRY}
    versions = tokens(cursor, [n for n in names.values() if n])
    if not versions:
        return {}
    result = {k: digest([n, versions[n]]) for k, n in names.items() if n in versions}
    if any(k.startswith(SOURCE_VIEWS) for k in names):
        cursor.execute("""
            select table_schema, table_name, view_definition from data_lake.information_schema.views
            where table_schema in ('CSDS', 'EPD_PRIMARY_CARE')
        """, timeout=READ_TIMEOUT_SECONDS)
        definitions = {f'"DATA_LAKE"."{schema}"."{name}"': sql for schema, name, sql in cursor.fetchall()}
        for key, name in names.items():
            if key.startswith(SOURCE_VIEWS):
                sql = definitions.get(name)
                if not sql or CLOCK.search(sql) or key not in result:
                    result.pop(key, None)
                else:
                    result[key] = digest([result[key], sql])
    if any(SDL + f in relations for f in LOAD_FEEDS):
        # Registry refreshes rewrite LAST_REFRESHED_AT for every file. Check
        # the fields the staging macros use, separately for each feed.
        cursor.execute("""
            with registry as (
                select upper(feed) as name,
                    hash_agg(feed, file_id, batch_id, original_file_name, created_datetime) as files
                from data_lake.sdl.meta_file_registry
                group by upper(feed)
            )
            select t.table_name, t.created, t.last_ddl, t.row_count, r.files
            from data_lake.information_schema.tables t
            join registry r on t.table_name = r.name
            where t.table_schema = 'SDL' and t.table_type = 'BASE TABLE'
        """, timeout=READ_TIMEOUT_SECONDS)
        evidence = {row[0]: digest(row) for row in cursor.fetchall() if None not in row}
        for feed in LOAD_FEEDS:
            key = SDL + feed
            if key in result:
                if feed not in evidence or names[key] != normalise("DATA_LAKE.SDL." + feed):
                    del result[key]
                else:
                    result[key] = [result[key], evidence[feed]]
        if normalise(relations.get(REGISTRY) or "") == normalise("DATA_LAKE.SDL.META_FILE_REGISTRY"):
            # Only the allowlisted feed models can use this registry fingerprint.
            result[REGISTRY] = digest(relations[REGISTRY])
    return result


def feed_results(report):
    try:
        rows = (json.loads(report) if isinstance(report, str) else report)["results"]
    except (ValueError, KeyError, TypeError):
        return {}
    if not isinstance(rows, list) or not all(isinstance(r, dict) and isinstance(r.get("feed"), str) for r in rows):
        return {}
    return {feed: matches[0] for feed in LOAD_FEEDS
            if len(matches := [r for r in rows if r["feed"].upper() == feed]) == 1}


def summarise_load(refresh, report):
    """Report only known feeds, fixed statuses and aggregate insert counts."""
    refreshed, loaded = feed_results(refresh), feed_results(report)
    empty = set()
    for feed in sorted(LOAD_FEEDS):
        meta = refreshed.get(feed, {})
        status = "ok" if meta.get("run_id") and not meta.get("error") else "unverified"
        if meta.get("status") == "error" or meta.get("error"):
            status = "error"
        row = loaded.get(feed, {})
        load = row.get("status")
        if load not in ("incremental", "rebuilt", "error"):
            load = "unverified"
        count = row.get("inserted")
        detail = ""
        if load == "incremental" and type(count) is int and count >= 0:
            detail = f" inserted={count}"
            if status == "ok" and count == 0:
                empty.add(feed)
        print(f"{feed} refresh={status} load={load}{detail}")
    return empty


def optional_metadata(cursor, sources):
    try:
        return metadata(cursor, sources)
    except Exception:
        print("SDL metadata unavailable. Retaining SDL models.")
        return {}


def refresh_sdl(cursor, tmp):
    # Capture versions immediately before the INSERTs, including manual changes
    # made since the last job. Never suppress a failed procedure call.
    refresh = cursor.execute("CALL DATA_LAKE.SDL.SP_META_REFRESH_ALL()").fetchone()[0]
    sources = {SDL + feed: "DATA_LAKE.SDL." + feed for feed in LOAD_FEEDS}
    before = optional_metadata(cursor, sources)
    report = cursor.execute("CALL DATA_LAKE.SDL.SP_INCREMENTAL_LOAD_ALL()").fetchone()[0]
    # Only the loader's own empty inserts can explain a changed commit token.
    after = optional_metadata(cursor, sources) if before else {}
    try:
        empty = summarise_load(refresh, report)
        verified = {}
        for feed in empty:
            key = SDL + feed
            if key in before and key in after and before[key][1] == after[key][1]:
                verified[key] = {"before": before[key], "after": after[key]}
        print(f"{len(verified)} monitored SDL feeds confirmed empty.")
        (tmp / "sdl-load.json").write_text(json.dumps(verified))
    except Exception:
        print("No verified SDL load report. Retaining SDL models.")
