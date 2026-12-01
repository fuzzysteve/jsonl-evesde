#!/usr/bin/env python3
"""Check source_relationships.yaml against a directory of SDE *.jsonl files.

Usage: check_relationships.py <sde dir>
Prints one line per problem and exits 1 if there are any: files added or removed, a changed
key field, a linked path gone from the data, a link none of whose values match its target,
or a new ID-looking field listed under neither links nor not_links."""
import json
import os
import sys

import yaml

REL_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'source_relationships.yaml')


def load_relationships():
    with open(REL_FILE) as fh:
        return yaml.safe_load(fh)


def targets(link):
    ref = link['ref'] if isinstance(link, dict) else link
    return ref if isinstance(ref, list) else [ref]


def all_links(rel):
    for f, e in rel.items():
        if 'key_ref' in e:
            yield f, e['key'], e['key_ref']
        for path, link in (e.get('links') or {}).items():
            yield f, path, link


def _walk(v, path, out):
    if isinstance(v, bool):
        return
    if isinstance(v, (int, float)):
        if isinstance(v, int) or v.is_integer():
            out.setdefault(path, set()).add(int(v))
    elif isinstance(v, dict):
        for k, x in v.items():
            _walk(x, f'{path}.{k}' if path else k, out)
    elif isinstance(v, list):
        for x in v:
            _walk(x, path + '[]', out)


def scan(src):
    """{file: (first field of its records, {integer path: set of values})}"""
    out = {}
    for name in sorted(os.listdir(src)):
        if name.endswith('.jsonl') and not name.startswith('_'):
            pk, paths = None, {}
            with open(os.path.join(src, name)) as fh:
                for line in fh:
                    r = json.loads(line)
                    pk = pk or next(iter(r))
                    _walk(r, '', paths)
            out[name[:-6]] = (pk, paths)
    return out


def problems(src, rel=None):
    rel = rel or load_relationships()
    source = scan(src)
    out = [f'file not in source_relationships.yaml: {f}' for f in sorted(set(source) - set(rel))]
    out += [f'file gone from the SDE: {f}' for f in sorted(set(rel) - set(source))]
    out += [f'key changed: {f} is keyed by {source[f][0]}, not {e["key"]}'
            for f, e in rel.items() if f in source and source[f][0] != e['key']]
    keys = {f: paths.get(pk, set()) for f, (pk, paths) in source.items()}
    for f, path, link in all_links(rel):
        if f not in source:
            continue
        values = source[f][1].get(path)
        if values is None:
            out.append(f'path gone from the source: {f}.{path}')
            continue
        pool = set().union(*(keys.get(t.split('.')[0], set()) for t in targets(link)))
        if not (values - {0}) & pool:  # every value dangling = wrong target, not CCP's usual stray IDs
            out.append(f'no value matches the target: {f}.{path} -> {", ".join(targets(link))}')
    for f, (pk, paths) in source.items():
        e = rel.get(f, {})
        known = {pk} | set(e.get('links') or {}) | set(e.get('not_links') or {})
        out += [f'new ID field, add it to links or not_links: {f}.{p}' for p in sorted(paths)
                if p not in known and (p.lower().endswith('id') or p.endswith('ids[]'))]
    return out


if __name__ == '__main__':
    if len(sys.argv) != 2:
        sys.exit(__doc__)
    found = problems(sys.argv[1])
    for p in found:
        print(p)
    sys.exit(1 if found else 0)
