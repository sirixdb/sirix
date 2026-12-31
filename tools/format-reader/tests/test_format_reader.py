"""The bytes of a stored resource, read from the specification and not with the engine.

The store is the one FMT-403 keeps as an earlier writer left it. Its description, not this reader,
says what its three revisions hold. Set FORMAT_CORPUS to the directory of generated corpus members
to compare those too.
"""
import io
import json
import os
from pathlib import Path
import struct
import sys
import tempfile
import unittest
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import corpus  # noqa: E402
import files  # noqa: E402
import reader  # noqa: E402
from account import Account  # noqa: E402
from tree import Resource  # noqa: E402
from wire import FormatError  # noqa: E402
from xxh3 import crc32c, xxh3_64  # noqa: E402

ARCHIVE = ROOT / 'bundles/sirix-core/src/test/resources/format/compat-1-0-store.zip'
DOCUMENTS = [
    '[{"name":"first","from":1,"to":100},{"name":"second","from":2,"to":200}]',
    '[{"name":"revised","from":1,"to":100},{"name":"second","from":2,"to":200}]',
    '[{"name":"third","from":1,"to":100},{"name":"second","from":2,"to":200}]',
]
ROOT_COPIES = (4096, 8192)
FIRST_PAGE = 12288


class StoreTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.database = Path(directory.name)
        with zipfile.ZipFile(ARCHIVE) as archive:
            archive.extractall(self.database)
        self.directory = self.database / 'resources/fixture'
        self.data = self.directory / 'data/sirix.data'
        self.revisions = self.directory / 'data/sirix.revisions'

    def documents(self):
        resource = Resource(str(self.directory))
        return [resource.document(v) for v in range(1, resource.store.count)]

    def flip(self, file, offset, bit=1):
        raw = bytearray(file.read_bytes())
        raw[offset] ^= bit
        file.write_bytes(raw)

    # @Verifies("FMT-102")
    # @Verifies("FMT-103")
    # @Verifies("FMT-201")
    def test_every_revision_reads_as_described(self):
        self.assertEqual(DOCUMENTS, self.documents())

    # @Verifies("FMT-101")
    # @Verifies("FMT-103")
    def test_every_page_is_named_by_a_revision_and_every_other_byte_is_zero(self):
        account = Account(Resource(str(self.directory)))
        self.assertEqual([], account.unread)
        self.assertEqual(0, account.unpublished)
        used = sum((4 + size + 7) // 8 * 8 for _, size in Resource(str(self.directory)).store.frames())
        self.assertEqual(account.spare['behind the last frame'], self.data.stat().st_size - FIRST_PAGE - used)

    # @Verifies("FMT-101")
    def test_a_byte_that_no_rule_names_is_reported(self):
        self.flip(self.data, self.data.stat().st_size - 1)
        with self.assertRaisesRegex(FormatError, 'no rule names'):
            Account(Resource(str(self.directory)))

    # @Verifies("FMT-201")
    def test_a_changed_byte_of_any_page_is_refused(self):
        whole = self.data.read_bytes()
        for at, size in Resource(str(self.directory)).store.frames():
            for offset in (at + 4, at + 4 + size // 2, at + 3 + size):
                with self.subTest(page=at, offset=offset):
                    self.data.write_bytes(whole)
                    self.flip(self.data, offset)
                    with self.assertRaises(FormatError):
                        Account(Resource(str(self.directory)))

    # @Verifies("FMT-107")
    def test_one_damaged_root_copy_is_replaced_by_the_other(self):
        for copy in ROOT_COPIES:
            with self.subTest(copy=copy):
                self.flip(self.data, copy + 4)
                resource = Resource(str(self.directory))
                self.assertEqual(DOCUMENTS[2], resource.document(3))
                self.assertIn(f'root copy at {copy}', resource.store.notes[0])
                self.flip(self.data, copy + 4)

    # @Verifies("FMT-107")
    def test_two_damaged_root_copies_are_refused(self):
        for copy in ROOT_COPIES:
            self.flip(self.data, copy + 4)
        with self.assertRaisesRegex(FormatError, 'both root copies'):
            Resource(str(self.directory))

    # @Verifies("FMT-104")
    def test_a_damaged_revision_record_is_taken_from_the_copy_beside_the_root(self):
        self.flip(self.revisions, 4096 + 32 * 2)
        resource = Resource(str(self.directory))
        self.assertEqual(DOCUMENTS[1], resource.document(2))
        self.assertIn('revision 2', resource.store.notes[0])

    # @Verifies("CONF-114")
    def test_a_changed_bit_of_a_text_file_is_refused(self):
        files.database_settings(str(self.database))
        kinds = files.resource_files(str(self.directory))
        self.assertEqual(2, kinds['update-operations/diffFromRevNtoRevN.json'])
        for name in ('ressetting.obj', 'indexes/1.xml'):
            path = self.directory / name
            for offset in range(0, path.stat().st_size, 7):
                with self.subTest(file=name, offset=offset):
                    self.flip(path, offset)
                    with self.assertRaises(FormatError):
                        files.resource_files(str(self.directory))
                    self.flip(path, offset)

    def test_a_file_that_no_rule_names_is_reported(self):
        (self.directory / 'data/other').write_bytes(b'')
        with self.assertRaisesRegex(FormatError, 'data/other'):
            files.resource_files(str(self.directory))

    def test_the_command_prints_documents_and_answers_with_its_exit_status(self):
        out = io.StringIO()
        self.assertEqual(0, reader.main([str(self.directory), '--revision', '3'], out))
        self.assertEqual(json.loads(DOCUMENTS[2]), json.loads(out.getvalue()))
        self.assertEqual(0, reader.main([str(self.directory), '--account'], out))
        self.flip(self.data, struct.unpack('<q', self.revisions.read_bytes()[4096 + 96:4096 + 104])[0] + 4)
        self.assertEqual(2, reader.main([str(self.directory)], out))


class ChecksumTest(unittest.TestCase):
    """Published vectors: the empty input of XXH3-64, and the check value of CRC-32C."""

    # @Verifies("FMT-106")
    def test_published_values(self):
        self.assertEqual(0x2D06800538D394C2, xxh3_64(b''))
        self.assertEqual(0xE3069283, crc32c(b'123456789'))


@unittest.skipUnless(os.environ.get('FORMAT_CORPUS'), 'FORMAT_CORPUS names no generated corpus')
class CorpusTest(unittest.TestCase):
    # @Verifies("FMT-208")
    def test_every_revision_of_every_member_equals_the_recorded_one(self):
        directory = os.environ['FORMAT_CORPUS']
        for member in sorted(os.listdir(directory)):
            with self.subTest(member=member):
                equal, revisions, unread = corpus.compare(directory, member)
                self.assertEqual((revisions, []), (equal, unread))


if __name__ == '__main__':
    unittest.main()
