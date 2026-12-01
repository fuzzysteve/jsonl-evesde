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
