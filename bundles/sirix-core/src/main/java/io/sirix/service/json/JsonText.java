/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.service.json;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.StreamReadConstraints;
import com.google.gson.Strictness;
import com.google.gson.stream.JsonReader;
import java.io.IOException;
import java.io.PushbackReader;
import java.io.Reader;

/** What every import of JSON takes for a document beside the grammar of RFC 8259 (TXN-922). */
public final class JsonText {

  /** The most arrays and objects that may be open at once. */
  public static final int MAX_DEPTH = 255;

  /** The most characters of one number, its sign and exponent included. */
  public static final int MAX_NUMBER_LENGTH = 1023;

  /** Ignored once, in front of a document. */
  public static final char BYTE_ORDER_MARK = '\uFEFF';

  private JsonText() {
    throw new AssertionError("no instances");
  }

  /**
   * Makes a reader strict, whatever it was: an import takes JSON and nothing else.
   *
   * @param reader the reader of an import, before its first token is asked for
   * @return {@code reader}
   */
  public static JsonReader strict(final JsonReader reader) {
    reader.setStrictness(Strictness.STRICT);
    reader.setNestingLimit(MAX_DEPTH);
    return reader;
  }

  /**
   * A factory of Jackson parsers that take what every import takes; its parsers still read one value
   * after the other.
   */
  public static JsonFactory jacksonFactory() {
    return JsonFactory.builder()
                      .streamReadConstraints(StreamReadConstraints.builder()
                                                                  .maxNameLength(Integer.MAX_VALUE)
                                                                  .maxStringLength(Integer.MAX_VALUE)
                                                                  .maxNestingDepth(MAX_DEPTH)
                                                                  .maxNumberLength(MAX_NUMBER_LENGTH)
                                                                  .build())
                      .build();
  }

  /**
   * A reader of the same text without the byte order mark in front of it.
   *
   * @param input the text from its first character on
   * @return the text behind the mark, or the whole text if it has none
   * @throws IOException if {@code input} cannot be read
   */
  public static Reader withoutByteOrderMark(final Reader input) throws IOException {
    final PushbackReader text = new PushbackReader(input, 1);
    final int first = text.read();
    if (first >= 0 && first != BYTE_ORDER_MARK) {
      text.unread(first);
    }
    return text;
  }
}
