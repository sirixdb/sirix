package io.sirix.transfer;

import io.sirix.exception.SirixRuntimeException;
import org.jspecify.annotations.Nullable;

/**
 * An import refuses a damaged, cut off or unknown export; the message names the place (FMT-601).
 */
public final class ExportRefusedException extends SirixRuntimeException {

  private static final long serialVersionUID = 1L;

  private final long firstLine;
  private final long lastLine;

  ExportRefusedException(final String message, final long firstLine, final long lastLine,
      final @Nullable Throwable cause) {
    super(message, cause);
    this.firstLine = firstLine;
    this.lastLine = lastLine;
  }

  /** The first line the refusal is about, counted from 1. */
  public long firstLine() {
    return firstLine;
  }

  /** The last line the refusal is about. */
  public long lastLine() {
    return lastLine;
  }
}
