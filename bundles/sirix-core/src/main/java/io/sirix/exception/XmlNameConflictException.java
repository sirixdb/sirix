package io.sirix.exception;

import java.io.Serial;

/** An XML name would conflict with another name or namespace binding in its start tag. */
public final class XmlNameConflictException extends SirixUsageException {
  @Serial
  private static final long serialVersionUID = 1L;

  public XmlNameConflictException(final String message) {
    super(message);
  }
}
