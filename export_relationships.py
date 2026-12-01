#!/usr/bin/env python3
"""Write the schema relationship docs for a published build.

Usage: export_relationships.py <dest dir> <web root url> <build>
Writes into <dest dir>:
  schema.dbml               tables, columns and Ref lines; paste into dbdiagram.io for an ER diagram
  relationships.json        every SQL link as {from, to, note}
  SCHEMA.md                 per table: key, what each ID column joins to, and what joins to it
  source_relationships.yaml how the SDE's JSONL source files link (copied from the repo)
  llms.txt                  index of the above and the downloads for LLMs, linking via <web root url>/latest
The SQL links come from the info={'ref': ...} annotations in tableloader/tables.py."""
import json
import os
import shutil
import sys

from sqlalchemy.dialects import sqlite

from tableloader.tables import metadataCreator

HERE = os.path.dirname(os.path.abspath(__file__))


def links(metadata):
    """[(table, column, 'table.column' target, note or None)] in table order."""
    return [(t.name, c.name, c.info['ref'], c.info.get('note'))
            for t in sorted(metadata.tables.values(), key=lambda t: t.name.lower())
            for c in t.columns if 'ref' in c.info]


def _q(s):
    return "'" + s.replace('\\', '\\\\').replace("'", "\\'") + "'"


def dbml(metadata):
    out = []
    for t in sorted(metadata.tables.values(), key=lambda t: t.name.lower()):
        out.append(f'Table "{t.name}" {{')
        pks = list(t.primary_key.columns)
        for c in t.columns:
            typ = str(c.type.compile(dialect=sqlite.dialect()))
            typ = f'"{typ}"' if ' ' in typ else typ
            settings = (['pk'] if c.primary_key and len(pks) == 1 else []) + \
                       ([f'note: {_q(c.info["note"])}'] if 'note' in c.info else [])
            out.append(f'  "{c.name}" {typ}' + (f' [{", ".join(settings)}]' if settings else ''))
        if len(pks) > 1:  # DBML allows one column-level pk; composite keys go in an index
            out += ['  indexes {', '    (' + ', '.join(f'"{c.name}"' for c in pks) + ') [pk]', '  }']
        out.append('}\n')
    out += [f'Ref: "{t}"."{c}" > "{rt}"."{rc}"' for t, c, ref, _ in links(metadata) for rt, rc in [ref.split('.')]]
    return '\n'.join(out) + '\n'


def schema_md(metadata, build):
    ls = links(metadata)
    incoming = {}
    for t, c, ref, _ in ls:
        incoming.setdefault(ref.split('.')[0], []).append(f'{t}.{c}')
    out = [f'# SDE SQL schema: how the tables join (build {build})', '',
           'Every table in the Fuzzwork SDE conversion, its primary key, and what its ID columns join to.',
           'The databases have no foreign keys; these links are documentation only. Column names can',
           'mislead, so read the notes. A column not listed under "Joins to" has no single target table.',
           'IDs that point at nothing do occur: CCP\'s data has a few dangling references.', '']
    for t in sorted(metadata.tables.values(), key=lambda t: t.name.lower()):
        pk = ', '.join(c.name for c in t.primary_key.columns) or '(none)'
        out += [f'## {t.name}', '', f'Key: `{pk}`', '']
        mine = [(c, ref, note) for tt, c, ref, note in ls if tt == t.name]
        if mine:
            out.append('Joins to:')
            out += [f'- `{t.name}.{c}` → `{ref}`' + (f' ({note})' if note else '') for c, ref, note in mine]
            out.append('')
        if t.name in incoming:
            out.append('Referenced by: ' + ', '.join(f'`{x}`' for x in incoming[t.name]))
            out.append('')
    return '\n'.join(out)


def llms_txt(root, build):
    base = f'{root}/latest'
    return f'''# Fuzzwork EVE Online SDE conversions

> CCP's EVE Online Static Data Export (build {build}) converted to SQLite, MySQL, PostgreSQL and MSSQL.
> The databases declare no foreign keys; the files below describe how the tables and source files link.

## Schema
- [SCHEMA.md]({base}/SCHEMA.md): every table, its key, what each ID column joins to and what joins to it
- [relationships.json]({base}/relationships.json): the same links, machine-readable, as {{from, to, note}}
- [schema.dbml]({base}/schema.dbml): tables and links in DBML; paste into dbdiagram.io for an ER diagram
- [source_relationships.yaml]({base}/source_relationships.yaml): how CCP's JSONL source files (sde.evetech.net) link to each other

## Downloads
- [SQLite]({root}/latest-sqlite.db.gz)
- [MySQL]({root}/latest-mysql.sql.gz)
- [PostgreSQL]({root}/latest-postgres.pgdump)
- [PostgreSQL, tables in an evesde schema]({root}/latest-postgresschema.pgdump)
- [MSSQL backup]({root}/latest-mssql.bak)
- [CSV, one file per table]({base}/csv/)
'''


def main(dest, root, build):
    m = metadataCreator(None)
    os.makedirs(dest, exist_ok=True)
    files = {
        'schema.dbml': dbml(m),
        'relationships.json': json.dumps(
            [{'from': f'{t}.{c}', 'to': ref, **({'note': note} if note else {})} for t, c, ref, note in links(m)],
            indent=1) + '\n',
        'SCHEMA.md': schema_md(m, build),
        'llms.txt': llms_txt(root.rstrip('/'), build),
    }
    for name, text in files.items():
        with open(os.path.join(dest, name), 'w') as fh:
            fh.write(text)
    shutil.copy(os.path.join(HERE, 'source_relationships.yaml'), dest)


if __name__ == '__main__':
    if len(sys.argv) != 4:
        sys.exit(__doc__)
    main(*sys.argv[1:])
