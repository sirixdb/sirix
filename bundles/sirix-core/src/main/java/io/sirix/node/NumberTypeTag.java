/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.node;

import io.sirix.exception.SirixIOException;

/**
 * The one number type tag table of the 1.0 format (FMT-219).
 *
 * <p>
 * Every number payload starts with one of these tag bytes, in the record codec
 * ({@link NodeKind#serializeNumber}) and in the slotted-heap image of every record kind that
 * carries a number ({@code NUMBER_VALUE}, {@code OBJECT_NAMED_NUMBER}). Every writer and every
 * reader of a number tag uses these constants; none keeps a numbering of its own. The table is
 * frozen at 1.0: a value is never renumbered or reused.
 *
 * <table>
 * <caption>Number type tags</caption>
 * <tr>
 * <th>Tag</th>
 * <th>Type</th>
 * </tr>
 * <tr>
 * <td>0</td>
 * <td>{@code Double}</td>
 * </tr>
 * <tr>
 * <td>1</td>
 * <td>{@code Float}</td>
 * </tr>
 * <tr>
 * <td>2</td>
 * <td>{@code Integer}</td>
 * </tr>
 * <tr>
 * <td>3</td>
 * <td>{@code Long}</td>
 * </tr>
 * <tr>
 * <td>4</td>
 * <td>{@code BigInteger}</td>
 * </tr>
 * <tr>
 * <td>5</td>
 * <td>{@code BigDecimal}</td>
 * </tr>
 * <tr>
 * <td>0x7F</td>
 * <td>not a number type: the overflow descriptor of {@code OBJECT_NAMED_NUMBER}</td>
 * </tr>
 * </table>
 */
public final class NumberTypeTag {

  /** {@code Double}: 8 bytes, little-endian IEEE 754 binary64. */
  public static final byte DOUBLE = 0;

  /** {@code Float}: 4 bytes, little-endian IEEE 754 binary32. */
  public static final byte FLOAT = 1;

  /** {@code Integer}: zigzag varint. */
  public static final byte INTEGER = 2;

  /** {@code Long}: zigzag varint. */
  public static final byte LONG = 3;

  /** {@code BigInteger}: length-prefixed big-endian two's complement. */
  public static final byte BIG_INTEGER = 4;

  /** {@code BigDecimal}: unscaled {@code BigInteger} and scale. */
  public static final byte BIG_DECIMAL = 5;

  /**
   * Not a number type. Legal only in the slotted-heap image of {@code OBJECT_NAMED_NUMBER}, where it
   * says the record's number lives in the same-key overflow page. A decoder that materializes the
   * number refuses it; a page-local scan of that kind, such as {@code ColumnarPageExtractor}, reports
   * it as a null row instead, because the overflow page is not its to read.
   */
  public static final byte OVERFLOW_DESCRIPTOR = 0x7F;

  /** Whether a number with this tag stores the length of its bytes in front of them. */
  public static boolean hasLength(final byte tag) {
    return tag == BIG_INTEGER || tag == BIG_DECIMAL;
  }

  private NumberTypeTag() {
    throw new AssertionError("constants only");
  }

  /**
   * The refusal of a number payload whose tag is not in the table (FMT-207, FMT-219). Built only on
   * the error path, so decoders stay allocation-free for every valid tag.
   *
   * @param tag the tag byte read from the payload
   * @return the exception to throw, naming the tag as an unsigned value
   */
  public static SirixIOException unknownTag(final byte tag) {
    return new SirixIOException("Unknown number type tag " + (tag & 0xFF) + " (FMT-219)");
  }
}
