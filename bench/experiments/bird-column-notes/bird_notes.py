"""Load only BIRD's official column descriptions into a fresh case store."""

import csv
import hashlib
import io
import os
from dataclasses import replace
from functools import lru_cache
from pathlib import PurePosixPath
from zipfile import ZipFile


@lru_cache(maxsize=1)
def load_notes(archive, expected_digest):
    catalog = {}
    digest = hashlib.sha256()
    with ZipFile(archive) as source:
        for name in sorted(source.namelist()):
            path = PurePosixPath(name)
            if len(path.parts) != 4 or not path.match("dev_databases/*/database_description/*.csv"):
                continue
            raw = source.read(name)
            digest.update(name.encode() + b"\0" + hashlib.sha256(raw).digest())
            try:
                text = raw.decode("utf-8-sig")
            except UnicodeDecodeError:
                text = raw.decode("cp1252")
            notes = {}
            for row in csv.DictReader(io.StringIO(text, newline="")):
                column = row["original_column_name"].strip()
                description = (row["column_description"] or "").strip()
                if description:
                    if column in notes:
                        raise ValueError(f"Duplicate column: {name}/{column}")
                    notes[column] = description
            tables = catalog.setdefault(path.parts[1], {})
            if notes:
                tables[path.stem] = notes
    if digest.hexdigest() != expected_digest:
        raise ValueError("BIRD description CSV files differ from the pinned release")
    return catalog


async def seed_column_notes(ctx, db, digest):
    from lang2sql.tools.save_column_notes import SaveColumnNotes

    tables = load_notes(os.environ["BIRD_DESCRIPTION_ZIP"], digest)[db]
    admin_ctx = replace(ctx, identity=replace(ctx.identity, is_admin=True))
    tool = SaveColumnNotes()
    for table, notes in tables.items():
        result = await tool.run({"table": table, "notes": notes}, admin_ctx)
        if result.is_error:
            raise ValueError(f"Cannot seed BIRD notes for {db}/{table}: {result.content}")
    return sum(map(len, tables.values()))
