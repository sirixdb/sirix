package io.sirix.service.validtime;

import io.sirix.exception.SirixRuntimeException;

/** A valid-time split was refused; {@link #getCode()} says why (VTP-603). */
public final class ValidTimeSplitException extends SirixRuntimeException {
  private static final long serialVersionUID = 1L;

  private final ValidTimeSplitError code;

  ValidTimeSplitException(final ValidTimeSplitError code, final String reason) {
    super(code.name() + ": " + reason);
    this.code = code;
  }

  public ValidTimeSplitError getCode() {
    return code;
  }
}
