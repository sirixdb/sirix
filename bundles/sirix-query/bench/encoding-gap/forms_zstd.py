"""Zstandard over the bodies that GapForms wrote: alone and with a trained dictionary, with the 20 % rule of a page.

usage: forms_zstd.py <results directory> [form ...]
The dictionary is trained on every eighth part of up to 2,000 pages of the first commit and counted with its bytes.
"""
import csv, os, sys
from concurrent.futures import ThreadPoolExecutor
import zstandard as z

directory = sys.argv[1]
threads = len([f for f in os.listdir(directory) if f.startswith('plain.')])
FORMS = sys.argv[2:] or ['plain', 'fsst-page', 'fsst-resource', 'fsst-path', 'fsst-path-entries', 'simple', 'packed',
                         'packed-fsst-path']
rows = [list(csv.reader(open(f'{directory}/pages.{t}.csv'))) for t in range(threads)]
LEVEL = 3
# Train with the pages below this page key only, which is what a load has seen when it writes its first pages.
FIRST = int(os.environ.get('FIRST', '0'))
DICTIONARY_BYTES = 64 << 10
ENVELOPE = 10   # codec, length and number of the dictionary


def bodies(form, t):
    with open(f'{directory}/{form}.{t}', 'rb') as f:
        while head := f.read(4):
            yield f.read(int.from_bytes(head, 'big'))


def classes(n):
    return next((c for c in (128, 512, 1 << 10, 2 << 10, 4 << 10, 16 << 10, 64 << 10) if n < c), 1 << 30)


def one(form, t, trained):
    plain = z.ZstdCompressor(level=LEVEL, write_content_size=False)
    withd = z.ZstdCompressor(level=LEVEL, dict_data=trained, write_content_size=False, write_dict_id=False) if trained else plain
    out = {}
    for row, body in zip(rows[t], bodies(form, t)):
        n = len(body)
        a = len(plain.compress(body)) + ENVELOPE
        b = len(withd.compress(body)) + ENVELOPE if trained else a
        s = out.setdefault((classes(n), int(row[1]) > 1), [0] * 8)
        s[0] += 1; s[1] += n; s[2] += a if a * 5 <= n * 4 else n; s[3] += b if b * 5 <= n * 4 else n
        s[4] += min(a, n); s[5] += min(b, n); s[6] += a * 5 <= n * 4; s[7] += b * 5 <= n * 4
    return out


def form(form):
    sample = []
    total = 0
    for t in range(threads):
        for i, body in enumerate(bodies(form, t)):
            if int(rows[t][i][1]) <= 1 and (int(rows[t][i][0]) < FIRST if FIRST else i % 7 == 3) and total < 100 * DICTIONARY_BYTES:
                part = body[:64 << 10]
                # Pieces of 4 KiB, or a page of 200 KiB would count as one sample
                sample += [part[k:k + 4096] for k in range(0, len(part), 4096)]
                total += len(part)
    try:
        trained = z.train_dictionary(DICTIONARY_BYTES, sample, level=LEVEL)
        trained.precompute_compress(level=LEVEL)
    except z.ZstdError:
        trained = None
    with ThreadPoolExecutor(4) as pool:
        parts = list(pool.map(lambda t: one(form, t, trained), range(threads)))
    out = {}
    for part in parts:
        for key, s in part.items():
            out[key] = [x + y for x, y in zip(out.get(key, [0] * 8), s)]
    return out, len(trained.as_bytes()) if trained else 0


print('form\tcommits\tpages below\tpages\tbytes\tzstd, 20 % rule\tzstd+dict, 20 % rule\tzstd\tzstd+dict\tpages zstd\tpages dict')
for name in FORMS:
    out, dictionary = form(name)
    total = [0] * 8
    for key in sorted(out):
        s = out[key]
        total = [x + y for x, y in zip(total, s)]
        if os.environ.get('SIZES') and key[1]:
            print(name, 'later' if key[1] else 'load', key[0] if key[0] < 1 << 30 else 'more', *s, sep='\t')
    later = [sum(s[i] for k, s in out.items() if k[1]) for i in range(8)]
    print(name, 'later', 'all', *later, sep='\t')
    print(name, 'all', 'all', *total, sep='\t', end=f'\tdictionary {dictionary}\n', flush=True)
