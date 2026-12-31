"""Forms of the columns of a record page, from bytes written by hand by FMT-254 to FMT-259.

No member of the corpus holds these forms, or it holds them only where two readings give the same.
"""
from pathlib import Path
import struct
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import leaf  # noqa: E402
import regions  # noqa: E402
from wire import Cursor, FormatError  # noqa: E402


def uvarint(v):
    out = bytearray()
    while v > 127:
        out.append(v & 127 | 128)
        v >>= 7
    return bytes(out + bytes([v]))


def svarint(v):
    return uvarint(v << 1 if v >= 0 else -v * 2 - 1)


def lane(values, width):
    bits = sum(v << i * width for i, v in enumerate(values))
    return bits.to_bytes((len(values) * width + 7) // 8, 'little')


def i32(*values):
    return struct.pack(f'<{len(values)}i', *values)


def i64(*values):
    return struct.pack(f'<{len(values)}q', *values)


class NumberColumnTest(unittest.TestCase):
    TAGS = i32(2, 7, 9, 0, 3, 3, 2)

    def head(self, encoding, low, high):
        return bytes([encoding, 1]) + i32(5) + i64(low, high) + self.TAGS

    # @Verifies("FMT-258")
    def test_one_lane_of_distances_goes_over_all_tags(self):
        raw = (self.head(4, 10, 30) + i64(10, 29, 12, 30) + bytes([1, 5]) + uvarint(5) + i64(10)
               + lane([0, 2, 1, 19, 20], 5))
        column = regions.numbers(raw, None)
        self.assertEqual(column.values, [10, 12, 11, 29, 30])
        self.assertEqual(column.tags, {7: (0, 3), 9: (3, 2)})

    # @Verifies("FMT-258")
    def test_the_steps_go_on_from_the_last_value_of_a_tag_to_the_first_of_the_next(self):
        # 10, 12, 14, 13, 12: the steps 2, 2, -1, -1 differ by 0, -3, 0.
        raw = (self.head(5, 10, 14) + i64(10, 12, 14, 13) + bytes([1, 3]) + uvarint(5) + i64(10, 2)
               + lane([0, 5, 0], 3))
        self.assertEqual(regions.numbers(raw, None).values, [10, 12, 14, 13, 12])

    # @Verifies("FMT-258")
    def test_a_lane_of_another_length_is_refused(self):
        raw = (self.head(4, 10, 30) + i64(10, 29, 12, 30) + bytes([1, 5]) + uvarint(3) + i64(10)
               + lane([0, 2, 1], 5))
        with self.assertRaises(FormatError):
            regions.numbers(raw, None)


class TextColumnTest(unittest.TestCase):
    # @Verifies("FMT-259")
    def test_left_out_tags_follow_a_number_of_tags_with_its_highest_bit_set(self):
        head = bytes([0, 1]) + i32(3) + bytes([1]) + i32(1 - (1 << 31), 7, 0, 3, 2)
        raw = head + i32(2, 8, 11) + i32(1, -2) + b'abc' + lane([1, 0, 1], 1)
        column = regions.strings(raw)
        self.assertEqual(column.values, [(b'bc', True), (b'a', False), (b'bc', True)])
        self.assertEqual(column.tags, {7: (0, 3)})

    # @Verifies("FMT-259")
    def test_a_dictionary_with_a_size_below_zero_is_refused(self):
        raw = bytes([0, 1]) + i32(1) + bytes([1]) + i32(1, 7, 0, 1, -1) + i32(4) + lane([0], 1)
        with self.assertRaises(FormatError):
            regions.strings(raw)

    # @Verifies("FMT-259")
    def test_numbers_of_a_global_dictionary_have_their_lengths_and_no_bytes(self):
        raw = (bytes([2, 1, 0]) + uvarint(1) + uvarint(0) + svarint(7) + uvarint(3) + uvarint(2 << 3 | 3 << 1)
               + uvarint(300) + uvarint(9) + uvarint(1) + lane([9, 2], 4) + struct.pack('<2h', 500, -3)
               + lane([0, 1, 1], 1))
        first, second = regions.Numbered(300, 9, 500), regions.Numbered(300, 2, -3)
        self.assertEqual(regions.strings(raw).values, [first, second, second])

    # @Verifies("FMT-259")
    def test_times_stand_plain_or_in_a_dictionary_and_before_1970(self):
        # Tag 7: days with a dictionary. Tag 8: seconds, plain. Tag 9: a text with a dictionary of one.
        raw = (bytes([2, 1, 1]) + uvarint(3) + uvarint(1)
               + svarint(7) + uvarint(3) + uvarint(2 << 3 | 7) + uvarint(1) + svarint(-719528) + uvarint(20)
               + svarint(1) + uvarint(2) + uvarint(7) + uvarint(2 | 4) + svarint(-1) + uvarint(17)
               + svarint(1) + uvarint(1) + uvarint(1 << 3) + svarint(-2)
               + lane([719528 + 1, 719162], 20) + lane([0, 86400], 17) + b'\x01x' + lane([0, 1, 0, 0], 1))
        values = [text for text, _ in regions.strings(raw).values]
        self.assertEqual(values, [b'1970-01-02', b'1968-12-31', b'1970-01-02',
                                  b'1969-12-31 23:59:59', b'1970-01-01 23:59:59', b'x'])


class RegionTableTest(unittest.TestCase):
    # @Verifies("FMT-257")
    def test_a_region_of_an_unknown_kind_is_stepped_over(self):
        raw = (i32(3) + bytes([200, 0]) + i32(3) + b'abc' + bytes([4, 0]) + i32(2) + b'de'
               + bytes([12, 3]) + i32(900) + i32(4) + b'\xff\xff\xff\xff' + b'!')
        c = Cursor(raw)
        self.assertEqual(regions.region_table(c), {4: b'de'})
        self.assertEqual(c.left(), 1)

    # @Verifies("FMT-257")
    def test_a_known_kind_that_stands_twice_is_refused(self):
        with self.assertRaises(FormatError):
            regions.region_table(Cursor(i32(2) + (bytes([4, 0]) + i32(1) + b'x') * 2))


class KeyColumnTest(unittest.TestCase):
    KEYS = [100, 101, 102, 104, 105]

    def read(self, form, rest):
        return leaf.key_column(bytes([form, 0, 5]) + rest, self.KEYS)

    # @Verifies("FMT-254")
    def test_every_form(self):
        big = struct.pack('>q', 98)
        self.assertEqual(self.read(0x01, b''), [None] * 5)
        self.assertEqual(self.read(0x02, big), [98] * 5)
        self.assertEqual(self.read(0x04, big), [98, 99, 100, 101, 102])
        self.assertEqual(self.read(0x04, struct.pack('>q', -1)), [None, 0, 1, 2, 3])  # Only a key of -1 means none.
        steps = svarint(99) + svarint(-98) + svarint(-1)
        self.assertEqual(self.read(0x08, bytes([0b01010]) + steps), [98, 98, 0, 0, None])
        self.assertEqual(self.read(0x28, uvarint(4) + bytes([0, 1, 1, 1, 0, 1, 1, 2]) + steps[:-1]),
                         [98, 98, 0, 0, 0])
        codes = lane([0, 1, 2, 3, 2], 2)
        self.assertEqual(self.read(0x10, svarint(-3) + codes + svarint(5)), [None, 98, 98, 109, 109])
        self.assertEqual(self.read(0x30, svarint(1) + uvarint(2) + bytes([1, 4, 0, 1])), [101, 102, 103, 105, None])

    # @Verifies("FMT-254")
    def test_what_is_no_column_is_refused(self):
        for form, rest in ((0x01, b'x'), (0x00, b''), (0x20, b''), (0x28, uvarint(1) + bytes([1, 4])),
                           (0x30, svarint(1) + uvarint(1) + bytes([4, 5]))):
            with self.subTest(form=form), self.assertRaises(FormatError):
                self.read(form, rest)
        with self.assertRaises(FormatError):
            leaf.key_column(bytes([1, 0, 4]), self.KEYS)


class PathColumnTest(unittest.TestCase):
    SLOTS = (bytes([0b1011]) + bytes(127))

    # @Verifies("FMT-255")
    def test_every_form(self):
        rest = struct.pack('<H', 3) + self.SLOTS
        self.assertEqual(leaf.path_column(bytes([2]) + i32(5, 9) + rest + bytes([1, 0, 1])), {0: 9, 1: 5, 3: 9})
        runs = uvarint(2) + svarint(1) + uvarint(2) + svarint(-1) + uvarint(1)
        self.assertEqual(leaf.path_column(bytes([0, 4, 3]) + i32(5) + bytes([0, 4, 7]) + rest + runs),
                         {0: 9, 1: 12, 3: 9})
        steps = struct.pack('<3H', 2, 7, 600)  # 5 + 2, then 4 less, then 300 more.
        with self.assertRaises(FormatError):  # The smallest path is 3 and not 5.
            leaf.path_column(bytes([0, 9, 3]) + i32(5) + steps + rest + bytes([0, 1, 2]))
        self.assertEqual(leaf.path_column(bytes([0, 9, 3]) + i32(1) + struct.pack('<3H', 4, 7, 600) + rest
                                          + bytes([0, 1, 2])), {0: 5, 1: 1, 3: 301})


class ValueSectionTest(unittest.TestCase):
    """Three texts under one tag. The middle one has an exception and still counts."""

    def page(self):
        page = leaf.Leaf.__new__(leaf.Leaf)
        page.slots = [0, 1, 2]
        texts = i32(1, 1, 1, 1) + b'abcd'
        page.regions = {regions.STRING: bytes([1, 1]) + i32(4) + bytes([2]) + i32(1, 7, 0, 4, 4) + texts
                        + lane([0, 1, 2, 3], 2)}
        return page

    # @Verifies("FMT-256")
    def test_a_record_with_an_exception_for_its_place_counts_under_its_tag(self):
        section = bytes([0x01 | 0x02 | 0x04 | 0x08]) + svarint(1) + svarint(3) + bytes([0x80])
        section += svarint(1) + svarint(2) + svarint(3) + svarint(1) + svarint(1) + svarint(300)
        c = Cursor(section)
        got = self.page()._values(c, [50, 50, 50], {0: 7, 1: 7, 2: 7})
        self.assertEqual(c.left(), 0)
        self.assertEqual({i: value for i, (_, value) in got.items()},
                         {0: (b'a', False), 1: (b'd', False), 2: (b'c', False)})
        self.assertEqual(got[2][0], 0x80)

    # @Verifies("FMT-256")
    def test_a_record_whose_tag_has_no_value_is_refused(self):
        with self.assertRaises(FormatError):
            self.page()._values(Cursor(bytes([1])), [50, 50, 50], {0: 7, 1: 8, 2: 7})


if __name__ == '__main__':
    unittest.main()
