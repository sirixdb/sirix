#!/usr/bin/env python3
"""What the bytes of the parent pages of record pages are, from the page images GapCensus writes.

parents.py <parents-of-record-pages.pages> ...

Reads the reference block of FMT-228 and says how many bytes are checksums, keys and fragment lists, what checksums
of four bytes would leave, what is left when the checksum of an older fragment stands in the page behind it, and what
is left when a page holds only the references that differ from an earlier complete page of the same parent."""
import struct
import sys
from collections import deque


def references(image):
    at = 3                                        # kind, version, flags
    delegate = image[at]
    at += 1
    if delegate == 0:                             # four slots: count, block, offsets
        count = image[at]
        at += 1
        slots = list(range(count))
    else:
        size = struct.unpack_from('>h', image, at)[0]
        if not 0 <= size <= 128:
            size = struct.unpack_from('<h', image, at)[0]
        at += 2
        bits = int.from_bytes(image[at:at + size], 'little')
        at += size
        slots = [i for i in range(size * 8) if bits >> i & 1]

    def number():
        nonlocal at
        value = shift = 0
        while True:
            b = image[at]
            at += 1
            value |= (b & 127) << shift
            shift += 7
            if b < 128:
                return value

    head = at
    base = number() * 8
    form = image[at]
    at += 1
    out = {}
    hashes = fragments = keys = older = 0
    for slot in slots:
        start = at
        a = number()
        assert not a & 4, 'a reference without a regular key'
        keys += at - start
        key = base - (a & ~7)
        if a & 2:
            at += 8
            hashes += 8
        if a & 1:
            begin = at
            nf = number()
            assert not nf & 1
            for _ in range(nf >> 1):
                older += 1
                number()
                number()
                if a & 2:
                    at += 8
                    hashes += 8
            fragments += at - begin - (8 * (nf >> 1) if a & 2 else 0)
        out[slot] = (key, at - start, (nf >> 1) if a & 1 else 0)
    if delegate == 0:
        at += 2 * len(slots)
    return out, hashes, fragments, keys, older, at, form


for name in sys.argv[1:]:
    data = open(name, 'rb').read()
    at = 0
    total = dict.fromkeys(('pages', 'bytes', 'references', 'older fragments', 'checksums', 'fragment lists', 'keys', 'rest',
                           'with checksums of 4 bytes', 'older checksums elsewhere', 'behind a complete page', 'complete pages',
                           'references that differ'), 0)
    last = deque(maxlen=48)
    complete = deque(maxlen=48)
    while at < len(data):
        n = struct.unpack_from('>i', data, at)[0]
        image = data[at + 4:at + 4 + n]
        at += 4 + n
        refs, hashes, fragments, keys, older, end, _ = references(image)
        assert n - 8 <= end <= n, (n, end, image[:8].hex())
        def nearest(pages):
            best = {}
            for old in pages:
                same = {s for s, r in refs.items() if s in old and old[s][0] == r[0]}
                if len(same) > len(best):
                    best = same
            return [r for s, r in refs.items() if s not in best]

        changed = nearest(last)
        last.append(refs)
        # A checksum of an older fragment stands once in the page that was written behind that fragment.
        total['older checksums elsewhere'] += n - 8 * older + 8 * sum(r[2] for r in changed)
        behind = nearest(complete)
        size = 16 + sum(2 + r[1] for r in behind)
        if size * 8 > n:
            complete.append(refs)
            total['complete pages'] += 1
            size = n
        total['behind a complete page'] += size
        total['pages'] += 1
        total['bytes'] += n
        total['references'] += len(refs)
        total['older fragments'] += older
        total['checksums'] += hashes
        total['fragment lists'] += fragments
        total['keys'] += keys
        total['rest'] += n - hashes - fragments - keys
        total['with checksums of 4 bytes'] += n - hashes // 2
        total['references that differ'] += len(changed)
    print(name)
    for key, value in total.items():
        print(f'  {key:28s}{value:14,d}')
