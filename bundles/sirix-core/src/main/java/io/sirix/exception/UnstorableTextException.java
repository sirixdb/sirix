/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.exception;

/**
 * A text or name that has no exact stored form, such as one with half a surrogate pair. Nothing was
 * stored.
 */
public final class UnstorableTextException extends UnstorableValueException {

  /**
   * @param message the char and its index in the text
   */
  public UnstorableTextException(final String message) {
    super(message);
  }
}
