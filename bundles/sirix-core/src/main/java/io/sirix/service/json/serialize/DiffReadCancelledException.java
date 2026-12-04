package io.sirix.service.json.serialize;

/** The client has closed the connection of a diff read (REST-310). */
public final class DiffReadCancelledException extends RuntimeException {
  public DiffReadCancelledException() {
    super("Diff read cancelled", null, false, false);
  }
}
