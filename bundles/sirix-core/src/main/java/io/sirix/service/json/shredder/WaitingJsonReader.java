/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.service.json.shredder;

import com.google.gson.stream.JsonReader;
import io.sirix.access.trx.node.InternalNodeTrx;
import org.jspecify.annotations.Nullable;

import java.io.IOException;
import java.io.Reader;

import static java.util.Objects.requireNonNull;

/**
 * A {@link JsonReader} for input that can keep a load waiting, a network connection for example.
 *
 * <p>
 * A load is one change, and a close waits for a change (TXN-506). While this reader waits for the
 * next block of its input it lets a close go first, so a stalled connection holds up no close. The
 * load then fails with an {@link IllegalStateException} as soon as the input goes on. Input that is
 * in memory or in a file needs no such reader.
 * </p>
 */
public final class WaitingJsonReader extends JsonReader {

  private final Input input;

  /**
   * Reads JSON from an input.
   *
   * @param input the input, which this reader closes
   */
  public WaitingJsonReader(final Reader input) {
    this(new Input(requireNonNull(input)));
  }

  private WaitingJsonReader(final Input input) {
    super(input);
    this.input = input;
  }

  /** Names the transaction whose change waits for this input from now on. */
  public void loadInto(final InternalNodeTrx<?> writer) {
    input.writer = requireNonNull(writer);
  }

  /** Asks for whole blocks only, since the parser has a buffer of its own. */
  private static final class Input extends Reader {

    private final Reader source;
    private @Nullable InternalNodeTrx<?> writer;

    private Input(final Reader source) {
      this.source = source;
    }

    @Override
    public int read(final char[] buffer, final int offset, final int length) throws IOException {
      final InternalNodeTrx<?> loading = writer;
      if (loading == null || !loading.pauseChange()) {
        return source.read(buffer, offset, length);
      }
      try {
        return source.read(buffer, offset, length);
      } finally {
        loading.resumeChange();
      }
    }

    @Override
    public void close() throws IOException {
      source.close();
    }
  }
}
