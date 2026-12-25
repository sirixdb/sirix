/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot.page;

import io.sirix.cache.Allocators;
import io.sirix.index.IndexType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.reflect.InvocationTargetException;
import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-313: whether the opaque value of an entry is byte for byte the one a put brings. A put into a
 * leaf the transaction log does not own asks this before it copies anything, so the answer decides
 * whether the leaf is stored again.
 *
 * <p>
 * The comparison reads the slot eight bytes at a time and then the remaining tail, so the lengths
 * below straddle every boundary of that walk, and each case differs from the stored value in one
 * byte: the first, the last byte of a whole stride, and every position of the tail. The oracle is
 * {@link Arrays#equals(byte[], byte[])} over the bytes the leaf hands back through
 * {@link HOTLeafPage#copyStoredValue}, which reads the slot by one bulk copy instead.
 * </p>
 */
@Verifies("TXN-313")
final class HOTLeafValueEqualsTest {

  private static final long PAGE_KEY = 4711;

  private HOTLeafPage leaf;

  @BeforeEach
  void emptyLeaf() {
    Allocators.getInstance().init(1L << 30);
    leaf = new HOTLeafPage(PAGE_KEY, 1, IndexType.PROJECTION);
  }

  @AfterEach
  void closeLeaf() {
    leaf.close();
  }

  /**
   * {@link HOTLeafPage}{@code .valueEquals}, called by name: the test sources of this change have to
   * compile without it as well, or its fail-before proof (CONV-308) could not run.
   */
  private boolean valueEquals(final int index, final byte[] value) {
    try {
      return (boolean) HOTLeafPage.class.getMethod("valueEquals", int.class, byte[].class).invoke(leaf, index, value);
    } catch (final InvocationTargetException failure) {
      if (failure.getCause() instanceof RuntimeException cause) {
        throw cause;
      }
      throw new AssertionError(failure.getCause());
    } catch (final ReflectiveOperationException e) {
      throw new AssertionError(e);
    }
  }

  /** A value of {@code length} bytes, none of them equal, so a shifted comparison cannot match. */
  private static byte[] value(final int length) {
    final byte[] value = new byte[length];
    for (int index = 0; index < length; index++) {
      value[index] = (byte) (index + 1);
    }
    return value;
  }

  private static byte[] key(final int id) {
    return new byte[] {(byte) id};
  }

  /** Store {@code value} under its own key and return that key's slot. */
  private int store(final byte[] value) {
    final byte[] key = key(value.length);
    assertTrue(leaf.put(key, value), "the fixture entry must fit");
    final int index = leaf.findEntry(key);
    assertTrue(index >= 0, "the fixture entry must be found again");
    assertTrue(Arrays.equals(value, leaf.copyStoredValue(index)), "the fixture entry must hold the value it was given");
    return index;
  }

  @ParameterizedTest(name = "a value of {0} bytes equals itself")
  @ValueSource(ints = {0, 1, 7, 8, 9, 15, 16, 17, 24, 31})
  void aValueEqualsAnEqualArray(final int length) {
    final byte[] stored = value(length);
    final int index = store(stored);
    assertTrue(valueEquals(index, stored), "the array the entry was stored from");
    assertTrue(valueEquals(index, value(length)), "an equal array of the same bytes");
  }

  @ParameterizedTest(name = "a value of {0} bytes differs in each of its positions")
  @ValueSource(ints = {1, 7, 8, 9, 15, 16, 17, 24, 31})
  void aValueThatDiffersInOnePositionIsNotEqual(final int length) {
    final int index = store(value(length));
    for (int position = 0; position < length; position++) {
      final byte[] probe = value(length);
      probe[position] ^= (byte) 0x80;
      assertFalse(valueEquals(index, probe), "position " + position + " of " + length);
      assertFalse(Arrays.equals(probe, leaf.copyStoredValue(index)), "the oracle disagrees at position " + position);
    }
  }

  @ParameterizedTest(name = "a value of {0} bytes is not equal to a longer or a shorter one")
  @ValueSource(ints = {0, 1, 8, 9, 16})
  void aValueOfAnotherLengthIsNotEqual(final int length) {
    final int index = store(value(length));
    assertFalse(valueEquals(index, value(length + 1)), "one byte longer");
    assertFalse(valueEquals(index, value(length + 8)), "one stride longer");
    if (length > 0) {
      assertFalse(valueEquals(index, value(length - 1)), "one byte shorter");
    }
  }

  @Test
  @DisplayName("an empty value equals only an empty array")
  void anEmptyValueEqualsOnlyAnEmptyArray() {
    final int index = store(new byte[0]);
    assertTrue(valueEquals(index, new byte[0]), "the tombstone of an opaque slot");
    assertFalse(valueEquals(index, new byte[] {0}), "a single zero byte is not the empty value");
  }

  @Test
  @DisplayName("the comparison checks its arguments")
  void theComparisonChecksItsArguments() {
    final int index = store(value(8));
    assertThrows(NullPointerException.class, () -> valueEquals(index, null));
    assertThrows(IndexOutOfBoundsException.class, () -> valueEquals(leaf.getEntryCount(), value(8)));
    assertThrows(IndexOutOfBoundsException.class, () -> valueEquals(-1, value(8)));
  }
}
