package io.sirix.exception;

/**
 * An edit that would give an XML document a second root element, and is refused for that
 * (JAPI-304).
 *
 * <p>
 * It names this one cause, so a caller can tell a refused edit, which is a fault of the request,
 * from any other illegal state.
 * </p>
 */
public final class SecondRootElementException extends IllegalStateException {
  private static final long serialVersionUID = 1L;

  /** @param message says which edit was refused */
  public SecondRootElementException(final String message) {
    super(message);
  }
}
