package io.sirix.exception;

import java.io.Serial;

/** A value or name was given that no store can hold exactly; nothing was changed (TXN-921). */
public class UnstorableValueException extends SirixUsageException {

  @Serial
  private static final long serialVersionUID = 1L;

  /**
   * Constructor.
   *
   * @param message what cannot be stored, and why
   */
  public UnstorableValueException(final String message) {
    super(message);
  }
}
