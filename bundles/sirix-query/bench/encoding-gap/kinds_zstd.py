"""Zstandard over every page kind of a store, from the page images of GapCensus: alone, and with a dictionary for
each kind that is trained with every seventh page. A page is compressed only where that saves 20 %.

usage: kinds_zstd.py <directory with .pages files>"""
import os, sys
from concurrent.futures import ProcessPoolExecutor
import zstandard as z
D = sys.argv[1]
def pages(name):
    with open(f'{D}/{name}', 'rb') as f:
        while head := f.read(4):
            yield f.read(int.from_bytes(head, 'big'))
def kind(name):
    sample, total = [], 0
    for i, p in enumerate(pages(name)):
        if i % 7 == 3 and total < 6 << 20:
            sample += [p[k:k + 4096] for k in range(0, min(len(p), 1 << 16), 4096)]
            total += min(len(p), 1 << 16)
    try:
        t = z.train_dictionary(min(64 << 10, max(1024, total // 20)), sample, level=3); t.precompute_compress(level=3)
    except z.ZstdError:
        t = None
    plain = z.ZstdCompressor(level=3, write_content_size=False)
    withd = z.ZstdCompressor(level=3, dict_data=t, write_content_size=False, write_dict_id=False) if t else plain
    r = [0] * 7
    for p in pages(name):
        n = len(p); a = len(plain.compress(p)) + 6; b = len(withd.compress(p)) + 10
        r[0] += 1; r[1] += n; r[2] += a if a * 5 <= n * 4 else n; r[3] += b if b * 5 <= n * 4 else n
        r[4] += a * 5 <= n * 4; r[5] += b * 5 <= n * 4
    r[6] = len(t.as_bytes()) if t else 0
    return name, r
names = sorted((n for n in os.listdir(D) if n.endswith('.pages')), key=lambda n: -os.path.getsize(f'{D}/{n}'))
print('kind\tpages\tbytes\tzstd\tzstd+dict\tpages\tpages dict\tdictionary')
with ProcessPoolExecutor(4) as pool:
    for n, r in pool.map(kind, [n for n in names if os.path.getsize(f'{D}/{n}') > 40_000]):
        print(n[:-6], *r, sep='\t')
