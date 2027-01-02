#!/usr/bin/env python3
"""OPS-101 and NATIVE-503: an x64 image is compiled for the processor's CRC32C instruction.

usage: cpu_features.py FILE...

GraalVM writes the processor features an image requires into the image as text: the start-up
check of an executable names them, and so does the crash report of every image. On x64 CLMUL must
be among them. Without it the builder compiles java.util.zip.CRC32C as a table loop, silently and
with equal results. An arm64 image has its own list and needs no option, so none is asked of it.
"""

from pathlib import Path
import re
import sys

REQUIRED_X64 = ('SSE4_2', 'CLMUL')
# Both lists begin with what every processor of the architecture has, in the order of GraalVM's enums.
X64_LIST = re.compile(rb'CX8, CMOV, FXSR, MMX, SSE, SSE2(?:, [A-Z0-9_]+)*')
ARM64_LIST = re.compile(rb'FP, ASIMD(?:, [A-Z0-9_]+)*')


def missing_cpu_features(content, name):
    """What the image in these bytes lacks; an image without a readable list is a finding too."""
    lists = X64_LIST.findall(content)
    if not lists:
        if not ARM64_LIST.search(content):
            yield f'{name} names no required processor features, so it cannot be checked for {", ".join(REQUIRED_X64)}'
        return
    for feature in REQUIRED_X64:
        # Whole names: AVX512_VPCLMULQDQ does not stand for CLMUL.
        if not all(feature.encode() in found.split(b', ') for found in lists):
            yield (f'{name} is compiled without {feature}: java.util.zip.CRC32C runs as a table loop '
                   f'(x64 images need -H:CPUFeatures=CLMUL)')


def main(arguments):
    if not arguments:
        print(__doc__, file=sys.stderr)
        return 2
    findings = [finding for file in arguments
                for finding in missing_cpu_features(Path(file).read_bytes(), Path(file).name)]
    for finding in findings:
        print(finding, file=sys.stderr)
    return 1 if findings else 0


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
