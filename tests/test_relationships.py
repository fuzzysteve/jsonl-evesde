"""source_relationships.yaml and the info={'ref': ...} annotations in tables.py stay consistent.

The structural checks always run. The check against real SDE files (check_relationships.py, which
run-conversion.sh also runs after each fetch) runs only when SDE_SOURCE points at a directory of
*.jsonl files, e.g. SDE_SOURCE=/opt/sde/files."""
import os

import pytest

import check_relationships as cr
from tableloader.tables import metadataCreator

REL = cr.load_relationships()


def test_yaml_targets_are_file_keys():
    bad = [f'{f}.{p} -> {t}' for f, p, link in cr.all_links(REL) for t in cr.targets(link)
           if t.split('.')[0] not in REL or REL[t.split('.')[0]]['key'] != t.split('.')[1]]
    assert not bad


def test_tables_refs_point_at_real_columns():
    m = metadataCreator(None)
    bad = []
    for t in m.sorted_tables:
        for c in t.columns:
            if 'ref' in c.info:
                rt, rc = c.info['ref'].split('.')
                if rt not in m.tables or rc not in m.tables[rt].c:
                    bad.append(f'{t.name}.{c.name} -> {c.info["ref"]}')
    assert not bad


def test_check_catches_renames(tmp_path):
    (tmp_path / 'groups.jsonl').write_text('{"groupID": 5}\n')
    (tmp_path / 'types.jsonl').write_text('{"typeID": 1, "typeGroupID": 5}\n')
    rel = {'groups': {'key': 'groupID'}, 'types': {'key': 'typeID', 'links': {'groupID': 'groups.groupID'}}}
    assert cr.problems(str(tmp_path), rel) == [
        'path gone from the source: types.groupID',
        'new ID field, add it to links or not_links: types.typeGroupID',
    ]


SRC = os.environ.get('SDE_SOURCE')


@pytest.mark.skipif(not (SRC and os.path.isdir(SRC)), reason='set SDE_SOURCE to a directory of SDE *.jsonl files')
def test_matches_real_sde():
    assert cr.problems(SRC) == []


def test_export_writes_consistent_docs(tmp_path):
    import json
    import re
    import export_relationships

    export_relationships.main(str(tmp_path), 'https://example.invalid/dump/', '1234')
    refs = [(t.name, c.name, c.info['ref']) for t in metadataCreator(None).sorted_tables
            for c in t.columns if 'ref' in c.info]

    rel = json.loads((tmp_path / 'relationships.json').read_text())
    assert len(rel) == len(refs)
    assert {'from': 'sysWideEffects.solarSystemID', 'to': 'invTypes.typeID',
            'note': 'holds a typeID despite the column name'} in rel

    dbml = (tmp_path / 'schema.dbml').read_text()
    declared = {}
    for m in re.finditer(r'^Table "(\w+)" \{\n(.*?)^\}', dbml, re.M | re.S):
        declared[m.group(1)] = set(re.findall(r'^  "(\w+)" ', m.group(2), re.M))
    found = re.findall(r'^Ref: "(\w+)"\."(\w+)" > "(\w+)"\."(\w+)"$', dbml, re.M)
    assert len(found) == len(refs)
    assert all(c in declared[t] and rc in declared[rt] for t, c, rt, rc in found)
    assert '    ("agentID", "typeID") [pk]' in dbml           # composite key as an index

    md = (tmp_path / 'SCHEMA.md').read_text()
    assert '(build 1234)' in md
    assert '- `sysWideEffects.solarSystemID` → `invTypes.typeID` (holds a typeID despite the column name)' in md

    llms = (tmp_path / 'llms.txt').read_text()
    assert '(https://example.invalid/dump/latest/SCHEMA.md)' in llms
    assert '(https://example.invalid/dump/latest-sqlite.db.gz)' in llms
    assert (tmp_path / 'source_relationships.yaml').read_text() == open(cr.REL_FILE).read()


def test_repo_mermaid_docs_are_current():
    import export_relationships as er
    with open(er.DOCS_FILE) as fh:
        assert fh.read() == er.mermaid_md(metadataCreator(None)), \
            'docs/SCHEMA.md is stale: run .venv/bin/python export_relationships.py --repo-docs'


def test_every_table_has_a_diagram_area():
    import export_relationships as er
    assert [t for t in metadataCreator(None).tables if er.area_of(t) == 'Other'] == [], \
        'add the new table prefix to AREAS in export_relationships.py'
