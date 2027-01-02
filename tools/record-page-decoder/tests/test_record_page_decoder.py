"""The decoder that was written from FMT-250 to FMT-259 and FMT-292 to FMT-297 alone: images made by hand, and stores of the engine.

The images are part of this directory, so the first test needs nothing. The second one needs generated corpus members
(docs/VERIFICATION.md) and runs when FORMAT_CORPUS names their directory. Each runs as a process of its own: this
decoder and tools/format-reader both have a module "regions", and neither may see the other's.
"""
import os
import re
import subprocess
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
DECODER = os.path.dirname(HERE)


def run(*command: str) -> str:
    done = subprocess.run([sys.executable, "-B", *command], env=dict(os.environ, PYTHONPATH=DECODER),
                          stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, check=False)
    if done.returncode != 0:
        raise AssertionError(done.stdout[-4000:])
    return done.stdout


class RecordPageDecoderTest(unittest.TestCase):
    def test_images_written_by_hand(self):
        said = run(os.path.join(HERE, "by_hand.py"))
        self.assertGreater(int(re.fullmatch(r"(\d+) checks hold\s*", said)[1]), 2_000)

    @unittest.skipUnless(os.environ.get("FORMAT_CORPUS"), "FORMAT_CORPUS names no directory of members")
    def test_stores_of_the_engine_as_the_other_reader_reads_them(self):
        said = run(os.path.join(DECODER, "compare.py"), os.environ["FORMAT_CORPUS"])
        members = re.search(r"(\d+) of (\d+) members equal", said)
        self.assertEqual(members[1], members[2], said)


if __name__ == "__main__":
    unittest.main()
