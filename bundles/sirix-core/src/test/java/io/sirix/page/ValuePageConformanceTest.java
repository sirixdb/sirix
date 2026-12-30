/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.exception.UnsupportedFormatVersionException;
import io.sirix.node.ByteArrayBytesIn;
import io.sirix.page.ValuePageImages.SubTrie;
import io.sirix.page.interfaces.Page;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.TreeMap;

import static io.sirix.page.ReferenceBlockImages.reference;
import static io.sirix.page.ValuePageImages.decode;
import static io.sirix.page.ValuePageImages.encode;
import static io.sirix.page.ValuePageImages.image;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** FMT-274: the stored form of the value page, against images written by hand from its table. */
@Verifies("FMT-274")
@DisplayName("The value page")
final class ValuePageConformanceTest {

  private static final long HASH_A = 0x0102030405060708L;
  private static final long HASH_B = 0x1112131415161718L;

  /** Sub-trie 0 with key 4096, largest key 1, height 0. */
  private static final String SYMBOL_TABLES_ONLY =
      "180000" + "0100" + "01" + "8004" + "03" + "02" + "0102030405060708" + "01" + "00";

  /** Sub-trie 1 with key 4096, largest key 1025, which stands on record page 1, height 1. */
  private static final String VALUES_ONLY =
      "180000" + "0100" + "02" + "8004" + "03" + "02" + "0102030405060708" + "8108" + "01";

  /** Sub-trie 0 as above; sub-trie 1 with key 8192, largest key 300, height 0. */
  private static final String BOTH = "180000" + "0100" + "03" + "8008" + "03" + "8220" + "0102030405060708" + "02"
      + "1112131415161718" + "01" + "00" + "ac02" + "00";

  private static byte[] bytes(final String hex) {
    return HexFormat.of().parseHex(hex);
  }

  private static TreeMap<Integer, SubTrie> subTries(final long largestKey, final int height) {
    final TreeMap<Integer, SubTrie> subTries = new TreeMap<>();
    subTries.put(1, new SubTrie(reference(4096, HASH_A), largestKey, height));
    return subTries;
  }

  private static void assertSubTrie(final ValuePage page, final int number, final long key, final long hash,
      final long largestKey, final int height) {
    final PageReference root = page.getSubTrieReference(number);
    assertNotNull(root);
    assertEquals(key, root.getKey());
    assertEquals(hash, root.getHashAsLong());
    assertEquals(largestKey, page.getLargestKey(number));
    assertEquals(height, page.getHeight(number));
  }

  private static void assertAbsent(final ValuePage page, final int number) {
    assertNull(page.getSubTrieReference(number));
    assertEquals(0, page.getLargestKey(number));
    assertEquals(0, page.getHeight(number));
  }

  private static void assertRefused(final String reason, final byte[] image) {
    final String message = assertThrows(IllegalStateException.class, () -> decode(image), reason).getMessage();
    assertTrue(message.contains(reason), message);
  }

  @Test
  @DisplayName("the bytes of a page with either sub-trie and with both are those of the table")
  void theImagesArePinned() throws IOException {
    final ValuePage tables = decode(bytes(SYMBOL_TABLES_ONLY));
    assertSubTrie(tables, ValuePage.SYMBOL_TABLES, 4096, HASH_A, 1, 0);
    assertAbsent(tables, ValuePage.PROJECTION_VALUES);
    assertEquals(1, tables.getReferences().size());
    assertEquals(1, ValuePage.latestSymbolTable(tables));
    assertTrue(!ValuePage.hasProjectionValues(tables));
    assertArrayEquals(bytes(SYMBOL_TABLES_ONLY), encode(tables));

    final ValuePage values = decode(bytes(VALUES_ONLY));
    assertAbsent(values, ValuePage.SYMBOL_TABLES);
    assertSubTrie(values, ValuePage.PROJECTION_VALUES, 4096, HASH_A, 1025, 1);
    assertEquals(0, ValuePage.latestSymbolTable(values));
    assertTrue(ValuePage.hasProjectionValues(values));
    assertArrayEquals(bytes(VALUES_ONLY), encode(values));

    final ValuePage both = decode(bytes(BOTH));
    assertSubTrie(both, ValuePage.SYMBOL_TABLES, 4096, HASH_A, 1, 0);
    assertSubTrie(both, ValuePage.PROJECTION_VALUES, 8192, HASH_B, 300, 0);
    assertEquals(List.of(4096L, 8192L), both.getReferences().stream().map(PageReference::getKey).toList());
    assertArrayEquals(bytes(BOTH), encode(both));
  }

  @Test
  @DisplayName("a page without a sub-trie is not stored and is refused")
  void anEmptyPageIsRefused() {
    final ValuePage empty = new ValuePage();
    assertThrows(IllegalStateException.class, () -> encode(empty));
    assertRefused("it has no sub-trie", bytes("1800000000"));
    assertNull(new ValuePage().getSubTrieReference(0));
    assertEquals(0, ValuePage.latestSymbolTable(null));
    assertTrue(!ValuePage.hasProjectionValues(null));
  }

  @Test
  @DisplayName("each number from 2 to the last one of a longest bitmap is refused by name before a reference is read")
  void everyUnknownSubTrieIsRefusedByName() {
    final byte[] rest = bytes("8004" + "03" + "02" + "0102030405060708" + "0100");
    for (final int number : new int[] {2, 3, 7, 8, 15, 16, 255, 1024, Short.MAX_VALUE * 8 - 1}) {
      final int length = number / 8 + 1;
      final byte[] image = new byte[5 + length + rest.length];
      image[0] = 24;
      image[3] = (byte) length;
      image[4] = (byte) (length >>> 8);
      image[5] = 1;
      image[5 + number / 8] |= (byte) (1 << number % 8);
      System.arraycopy(rest, 0, image, 5 + length, rest.length);
      final ByteArrayBytesIn source = new ByteArrayBytesIn(image);
      final PagePersister persister = new PagePersister();
      final String message = assertThrows(IllegalStateException.class,
          () -> persister.deserializePage(ValuePageImages.CONFIG, source, SerializationType.DATA)).getMessage();
      assertTrue(message.contains("Unknown sub-trie " + number + " of a value page; this version knows 0, the symbol"
          + " tables, and 1, the values of projections"), message);
      assertEquals(5 + length, source.position(), "no reference is read");
    }
    for (final int number : new int[] {-1, 2, 3, Integer.MAX_VALUE}) {
      final String message =
          assertThrows(IllegalArgumentException.class, () -> ValuePage.requireSubTrie(number)).getMessage();
      assertTrue(message.startsWith("Unknown sub-trie " + number + " "), message);
    }
    ValuePage.requireSubTrie(0);
    ValuePage.requireSubTrie(1);
  }

  @Test
  @DisplayName("a bitmap whose last byte is zero is refused")
  void aBitmapIsAsShortAsPossible() {
    final byte[] image = bytes(SYMBOL_TABLES_ONLY.replaceFirst("^180000010001", "18000002000100"));
    assertRefused("the last of its 2 bytes is zero", image);
  }

  @Test
  @DisplayName("a largest key is 1 to 2^63 - 1, in a varint of minimal length")
  void aLargestKeyHasLimits() throws IOException {
    for (final long key : new long[] {1, 127, 128, 1023, Long.MAX_VALUE}) {
      assertEquals(key, decode(image(subTries(key, 0))).getLargestKey(1));
    }
    assertRefused("the largest key of sub-trie 1 is 0", image(subTries(0, 0)));
    final byte[] head = Arrays.copyOf(bytes(VALUES_ONLY), bytes(VALUES_ONLY).length - 3);
    assertRefused("not a varint of minimal length", withTail(head, 0x81, 0x00, 0x00));
    assertRefused("not a varint of minimal length", withTail(head, 0x80, 0x00, 0x00));
    // 2^63 in ten octets, and a ninth octet that says another one follows.
    assertRefused("more than 63 bits", withTail(head, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 1, 0));
    assertRefused("more than 63 bits", withTail(head, 255, 255, 255, 255, 255, 255, 255, 255, 255, 0, 0));
  }

  private static byte[] withTail(final byte[] head, final int... tail) {
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    out.writeBytes(head);
    for (final int octet : tail) {
      out.write(octet);
    }
    return out.toByteArray();
  }

  @Test
  @DisplayName("a sub-trie has at most the levels that the record page of its largest key needs")
  void aHeightHasALimit() throws IOException {
    // 1024 records on a record page and 1024 references on an indirect page: each level adds ten bits.
    long firstKeyOfALevel = 1024;
    for (int needed = 1; needed <= 6; needed++, firstKeyOfALevel <<= 10) {
      final int limit = needed;
      assertEquals(needed, decode(image(subTries(firstKeyOfALevel, needed))).getHeight(1));
      assertEquals(needed - 1, decode(image(subTries(firstKeyOfALevel - 1, needed - 1))).getHeight(1));
      assertRefused("sub-trie 1 has " + limit + " levels", image(subTries(firstKeyOfALevel - 1, limit)));
      assertEquals(0, decode(image(subTries(firstKeyOfALevel, 0))).getHeight(1), "a key can be ahead of its record");
    }
    assertEquals(6, decode(image(subTries(Long.MAX_VALUE, 6))).getHeight(1));
    assertRefused("sub-trie 1 has 7 levels", image(subTries(Long.MAX_VALUE, 7)));
    assertRefused("sub-trie 1 has 255 levels", image(subTries(Long.MAX_VALUE, 255)));
  }

  @Test
  @DisplayName("a sub-trie without a stored root is refused")
  void aRootMustBeStored() {
    final TreeMap<Integer, SubTrie> subTries = new TreeMap<>();
    subTries.put(0, new SubTrie(reference(4096, HASH_A), 1, 0));
    subTries.put(1, new SubTrie(new PageReference(), 1, 0));
    assertRefused("sub-trie 1 has no stored root", image(subTries));
    for (final long nowhere : new long[] {-8, 0}) {
      subTries.put(1, new SubTrie(reference(nowhere, HASH_B), 1, 0));
      assertRefused("sub-trie 1 has no stored root", image(subTries));
    }
  }

  @Test
  @DisplayName("a flag that is not assigned and bytes behind the last field are refused")
  void nothingElseStandsInThePage() {
    for (int flag = 1; flag < 0x80; flag <<= 1) {
      final byte[] image = bytes(BOTH);
      image[2] = (byte) flag;
      assertThrows(IllegalStateException.class, () -> decode(image), "flag " + flag);
    }
    assertRefused("1 bytes stand behind its last field", withTail(bytes(BOTH), 0));
    final byte[] version = bytes(BOTH);
    version[1] = 1;
    assertThrows(UnsupportedFormatVersionException.class, () -> decode(version));
  }

  @Test
  @DisplayName("an image that was cut is refused at every length")
  void aCutImageIsRefused() {
    for (final String hex : List.of(SYMBOL_TABLES_ONLY, VALUES_ONLY, BOTH)) {
      final byte[] whole = bytes(hex);
      for (int length = 1; length < whole.length; length++) {
        final byte[] cut = Arrays.copyOf(whole, length);
        final RuntimeException refusal = assertThrows(RuntimeException.class, () -> decode(cut), "length " + length);
        assertTrue(refusal instanceof IllegalStateException || refusal instanceof IndexOutOfBoundsException,
            refusal.toString());
      }
    }
    assertRefused("it ends before its last field", Arrays.copyOf(bytes(BOTH), bytes(BOTH).length - 1));
    assertRefused("it ends before its last field", Arrays.copyOf(bytes(BOTH), bytes(BOTH).length - 2));
  }

  @Test
  @DisplayName("every change of one byte is refused, or it is another page within the limits, stored in its only form")
  void aChangedByteNeverMakesAPageOutsideTheLimits() throws IOException {
    int refused = 0;
    int accepted = 0;
    for (final String hex : List.of(SYMBOL_TABLES_ONLY, VALUES_ONLY, BOTH)) {
      final byte[] whole = bytes(hex);
      for (int at = 1; at < whole.length; at++) {
        for (int value = 0; value < 256; value++) {
          if (value == (whole[at] & 0xFF)) {
            continue;
          }
          final byte[] changed = whole.clone();
          changed[at] = (byte) value;
          final ValuePage page;
          try {
            page = decode(changed);
          } catch (final IllegalStateException | IndexOutOfBoundsException | UnsupportedFormatVersionException _) {
            refused++;
            continue;
          }
          accepted++;
          assertTrue(!page.getReferences().isEmpty());
          for (int number = 0; number < 2; number++) {
            final boolean present = page.getSubTrieReference(number) != null;
            assertEquals(present, page.getLargestKey(number) > 0);
            assertTrue(page.getHeight(number) <= 6);
            assertTrue(page.getHeight(number) == 0 || page.getLargestKey(number) >= 1L << 10 * page.getHeight(number));
          }
          assertArrayEquals(changed, encode(page), "byte " + at + " as " + value);
        }
      }
    }
    assertTrue(refused > 0 && accepted > 0, refused + " refused, " + accepted + " accepted");
  }

  @Test
  @DisplayName("the copy of a writer shares nothing with the stored page")
  void aCopyIsPrivate() throws IOException {
    final ValuePage stored = decode(bytes(BOTH));
    final ValuePage copy = new ValuePage(stored);
    assertArrayEquals(bytes(BOTH), encode(copy));
    assertNotSame(stored.getSubTrieReference(0), copy.getSubTrieReference(0));
    copy.getSubTrieReference(0).setKey(1 << 20);
    copy.growSubTrie(1, reference(1 << 21, HASH_A));
    assertEquals(1, copy.incrementAndGetHeight(1));
    assertArrayEquals(bytes(BOTH), encode(stored));
    // A height that the largest key cannot need is not written either.
    assertThrows(IllegalStateException.class, () -> encode(copy));
    final ValuePage tablesOnly = decode(bytes(SYMBOL_TABLES_ONLY));
    final PageReference root = reference(1 << 21, HASH_A);
    assertThrows(IllegalStateException.class, () -> tablesOnly.growSubTrie(1, root));
  }

  @Test
  @DisplayName("the page kind of the value page is 24 and its references are not made on demand")
  void thePageKindIsTwentyFour() throws IOException {
    assertEquals(24, PageKind.VALUE_PAGE.getID());
    final Page page = decode(bytes(BOTH));
    assertEquals(PageKind.VALUE_PAGE, PageKind.getKind(page.getClass()));
    assertThrows(UnsupportedOperationException.class, () -> page.getOrCreateReference(0));
    final PageReference reference = new PageReference();
    assertThrows(UnsupportedOperationException.class, () -> page.setOrCreateReference(0, reference));
  }
}
