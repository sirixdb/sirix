#!/usr/bin/env python3
"""The mark of docs/ENCODING_GAP.md: the same values as Parquet columns in their best encoding.

parquet_mark.py <objects, one per line> <records> [--columns N]
parquet_mark.py --events <SH1 event file>

Every path is a column; an array gives its path one value for each element. A path with values of
several types gives one column for each type. A number with a point is a whole number and a scale, a time
is a whole number, when every value of the column comes back from that. For each column every encoding that
Parquet has for its type is written alone, plain and with Zstandard level 3, and the smallest counts. The bytes are those of the column
chunk, without the file's metadata. H0 is the entropy of the values of a column, each taken alone, with the
different values themselves counted once in their smallest plain-less form ("dictionary").
What is not counted, because Parquet does not store it: node keys, links, which record a missing field belongs to
beyond one presence bit per record, revisions, older versions.
"""
import collections, datetime, io, json, math, re, sys
import pyarrow as pa
import pyarrow.parquet as pq

TIME = re.compile(r'\d{4}-\d\d-\d\d(?:[T ]\d\d:\d\d:\d\d(?:\.\d{3})?Z?)?$')

class Decimal(str):
    pass

def walk(value, path, out):
    if isinstance(value, dict):
        if not value:
            out[path + '{}'].append(True)
        for k, v in value.items():
            walk(v, path + '/' + k, out)
    elif isinstance(value, list):
        out[path + '#n'].append(len(value))
        for v in value:
            walk(v, path + '[]', out)
    elif value is None:
        out[path + '#null'].append(True)
    elif isinstance(value, bool):
        out[path + '#bool'].append(value)
    elif isinstance(value, Decimal):
        out[path + '#dec'].append(value)
    elif isinstance(value, int):
        out[path + '#int'].append(value)
    else:
        out[path + '#text'].append(value)

def size(array, encodings):
    best = {}
    for codec in ('NONE', 'ZSTD'):
        least = None
        for enc in encodings:
            sink = io.BytesIO()
            kw = dict(compression=codec, write_statistics=False, data_page_size=1 << 20)
            if codec == 'ZSTD': kw['compression_level'] = 3
            if enc == 'DICT':
                kw['use_dictionary'] = True; kw['dictionary_pagesize_limit'] = 1 << 28
            else:
                kw['use_dictionary'] = False; kw['column_encoding'] = {'c': enc}
            pq.write_table(pa.table({'c': array}), sink, **kw)
            meta = pq.read_metadata(io.BytesIO(sink.getvalue()))
            n = sum(meta.row_group(g).column(0).total_compressed_size for g in range(meta.num_row_groups))
            if least is None or n < least[0]: least = (n, enc)
        best[codec] = least
    return best

def times(values):
    if not all(TIME.match(v) for v in values): return None
    if len({(len(v), v[10:11], v[-1:] == 'Z') for v in values}) != 1: return None
    try:
        if len(values[0]) == 10:
            return [datetime.date.fromisoformat(v).toordinal() for v in values]
        return [int((datetime.datetime.fromisoformat(v.rstrip('Z')) - datetime.datetime(1970, 1, 1)) / datetime.timedelta(milliseconds=1)) // (1 if '.' in v else 1000) for v in values]
    except ValueError:
        return None

def column(name, values):
    INT = ['PLAIN', 'DICT', 'DELTA_BINARY_PACKED', 'BYTE_STREAM_SPLIT']
    TEXT = ['PLAIN', 'DICT', 'DELTA_LENGTH_BYTE_ARRAY', 'DELTA_BYTE_ARRAY']
    kind = name.rsplit('#', 1)[-1] if '#' in name else 'bool'
    extra = 0
    if kind in ('null', 'bool') or name.endswith('{}'):
        return kind, size(pa.array([bool(v) for v in values]), ['PLAIN', 'RLE'])
    if kind == 'dec':
        scales = [len(v) - v.index('.') - 1 if '.' in v else None for v in values]
        plain = all(s is not None for s in scales) and all('e' not in v and 'E' not in v for v in values)
        if plain:
            whole = [int(v.replace('.', '')) for v in values]
            low = min(whole) - 1    # stands for a zero with a sign, whose value a whole number loses
            whole = [low if w == 0 and v.startswith('-') else w for v, w in zip(values, whole)]
            if all(-2**63 <= w < 2**63 for w in whole):
                a = size(pa.array(whole, pa.int64()), INT)
                if len(set(scales)) > 1:
                    b = size(pa.array(scales, pa.int32()), INT[:3])
                    a = {c: (a[c][0] + b[c][0], a[c][1]) for c in a}
                return 'decimal', a
        return 'number text', size(pa.array(values), TEXT)
    if kind in ('int', 'n'):
        if all(-2**63 <= v < 2**63 for v in values):
            t = pa.int32() if all(-2**31 <= v < 2**31 for v in values) else pa.int64()
            return 'int', size(pa.array(values, t), INT)
        return 'number text', size(pa.array([str(v) for v in values]), TEXT)
    t = times(values)
    if t is not None:
        return 'time', size(pa.array(t, pa.int64()), INT)
    return 'text', size(pa.array([v.encode('utf-8', 'surrogatepass') for v in values], pa.binary()), TEXT)

def entropy(values):
    c = collections.Counter(values); n = len(values)
    return sum(-k * math.log2(k / n) for k in c.values()) / 8, len(c)

def report(columns, records, show):
    total = collections.Counter(); per = []
    kinds = collections.defaultdict(lambda: [0, 0, 0])
    for name, values in columns.items():
        if not values: continue
        kind, best = column(name, values)
        h, distinct = entropy(values)
        presence = records / 8 if len(values) != records and '[]' not in name else 0
        if presence:   # one bit per record, at its entropy
            p = min(len(values), records) / records
            presence = records * (-p * math.log2(p) - (1 - p) * math.log2(1 - p)) / 8 if 0 < p < 1 else 0
        n, z = best['NONE'][0], best['ZSTD'][0]
        total['plain'] += n; total['zstd'] += z; total['presence'] += presence
        k = kinds[kind]; k[0] += 1; k[1] += n; k[2] += z
        per.append((z, n, name, kind, len(values), distinct, best['NONE'][1], best['ZSTD'][1], h))
    print(f"columns {len(per)}, best encoding {total['plain']:,} B, with zstd {total['zstd']:,} B, presence (entropy) {int(total['presence']):,} B")
    for k, v in sorted(kinds.items(), key=lambda e: -e[1][2]):
        print(f"  {k:12s} {v[0]:5d} columns {v[1]:13,} {v[2]:13,}")
    for z, n, name, kind, count, distinct, e1, e2, h in sorted(per, reverse=True)[:show]:
        print(f"  {name[:60]:60s} {kind:8s} {count:9,} values {distinct:9,} different {n:12,} {e1:24s} zstd {z:12,} {e2:24s} H0 codes {int(h):11,}")

def main():
    show = 25
    if '--columns' in sys.argv:
        i = sys.argv.index('--columns'); show = int(sys.argv[i + 1]); del sys.argv[i:i + 2]
    columns = collections.defaultdict(list)
    n = 0
    source, limit = (sys.argv[2], None) if sys.argv[1] == '--events' else (sys.argv[1], int(sys.argv[2]))
    with open(source, encoding='utf-8', errors='replace') as f:
        for line in f:
            if limit is not None and n == limit: break
            n += 1
            walk(json.loads(line, parse_float=Decimal, strict=False), '', columns)
    print(source.rsplit('/', 1)[-1], 'records', n)
    report(columns, n, show)

main()
