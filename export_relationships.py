#!/usr/bin/env python3
"""Write the schema relationship docs for a published build.

Usage: export_relationships.py <dest dir> <web root url> <build>
Writes into <dest dir>:
  schema.dbml               tables, columns and Ref lines; paste into dbdiagram.io for an ER diagram
  relationships.json        every SQL link as {from, to, note}
  SCHEMA.md                 per table: key, what each ID column joins to, and what joins to it
  source_relationships.yaml how the SDE's JSONL source files link (copied from the repo)
  llms.txt                  index of the above and the downloads for LLMs, linking via <web root url>/latest
The SQL links come from the info={'ref': ...} annotations in tableloader/tables.py.

export_relationships.py --repo-docs regenerates docs/SCHEMA.md: the same links as Mermaid diagrams,
one per area, which GitHub renders. Run it after changing a ref in tables.py."""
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


# Areas for the repo's docs/SCHEMA.md diagrams, by table-name prefix (the lowercase run at the start).
# A table whose prefix isn't listed lands in "Other".
AREAS = {
    'Items and types': ['inv', 'type', 'compressible', 'dynamic', 'metenox', 'sovereignty'],
    'Dogma and effects': ['dgm', 'dbuff', 'apl', 'link', 'proximity', 'sys', 'fighter'],
    'Industry and planetary': ['industry', 'ind', 'ram', 'planet'],
    'Map': ['map'],
    'Characters, skills and factions': ['chr', 'cert', 'skill', 'expert'],
    'NPC corporations, agents, stations and missions': ['crp', 'agt', 'npc', 'sta', 'mst', 'epic', 'dungeon', 'dungeons', 'freelance'],
    'Warfare and campaigns': ['war', 'mil', 'mercenary'],
    'Ship tree and SKINs': ['ship', 'skin', 'skins', 'skinr'],
    'Graphics, translations and misc': ['eve', 'graphic', 'trn', 'translation', 'acct', 'ntf', 'sde'],
}
DOCS_FILE = os.path.join(HERE, 'docs', 'SCHEMA.md')


def area_of(table):
    import re
    prefix = re.match(r'[a-z]+', table).group(0)
    return next((a for a, ps in AREAS.items() if prefix in ps), 'Other')


def _mtype(c):
    # base type only: Mermaid's attribute grammar can't take NUMERIC(19, 4)
    return str(c.type.compile(dialect=sqlite.dialect())).split('(')[0].replace(' ', '_')


def mermaid_md(metadata):
    """docs/SCHEMA.md: one Mermaid erDiagram per area, which GitHub renders."""
    ls = links(metadata)
    by_area = {a: [] for a in [*AREAS, 'Other']}
    for t in sorted(metadata.tables.values(), key=lambda t: t.name.lower()):
        by_area[area_of(t.name)].append(t)
    by_area = {a: ts for a, ts in by_area.items() if ts}
    out = ['# SDE SQL schema diagrams', '',
           '<!-- Generated by `export_relationships.py --repo-docs` from the info={\'ref\': ...} annotations in',
           '     tableloader/tables.py. Do not edit by hand; tests/test_relationships.py checks it is current. -->', '',
           'How the tables in the Fuzzwork SDE conversion join, one diagram per area. The databases have no',
           'foreign keys: these links are documentation only. Each table shows only its key (PK) and link (FK)',
           'columns; a table from another area appears as an empty box. Quoted text on a column is a note',
           'about what it really holds. Every column is in `schema.dbml`, and `SCHEMA.md` lists the links as',
           'text, both published with each build.', '']
    out += [f'- [{a}](#{a.lower().replace(",", "").replace(" ", "-")})' for a in by_area] + ['']
    for area, tables in by_area.items():
        out += [f'## {area}', '', '```mermaid', 'erDiagram']
        for t in tables:
            refs = {c: (ref, note) for tt, c, ref, note in ls if tt == t.name}
            cols = [c for c in t.columns if c.primary_key or c.name in refs]
            if not cols:
                out.append(f'    {t.name} {{ }}')
                continue
            out.append(f'    {t.name} {{')
            for c in cols:
                keys = ', '.join(k for k, on in (('PK', c.primary_key), ('FK', c.name in refs)) if on)
                note = refs.get(c.name, (None, None))[1]
                out.append(f'        {_mtype(c)} {c.name} {keys}' + (f' "{note}"' if note else ''))
            out.append('    }')
        for t in tables:
            pks = [c.name for c in t.primary_key.columns]
            for tt, c, ref, _ in ls:
                if tt == t.name:
                    rt = ref.split('.')[0]
                    card = '|o--||' if pks == [c] else '}o--||'  # sole PK = 1:1 extension
                    out.append(f'    {t.name} {card} {rt} : "{c}"')
        out += ['```', '']
    return '\n'.join(out)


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
    if sys.argv[1:] == ['--repo-docs']:
        os.makedirs(os.path.dirname(DOCS_FILE), exist_ok=True)
        with open(DOCS_FILE, 'w') as fh:
            fh.write(mermaid_md(metadataCreator(None)))
    elif len(sys.argv) == 4:
        main(*sys.argv[1:])
    else:
        sys.exit(__doc__)
