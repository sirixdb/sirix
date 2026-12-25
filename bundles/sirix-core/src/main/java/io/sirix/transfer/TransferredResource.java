package io.sirix.transfer;

import static java.util.Objects.requireNonNull;

/**
 * A resource an export wrote or an import created.
 *
 * @param name the name of the resource
 * @param newestRevision its newest revision
 */
public record TransferredResource(String name, int newestRevision) {

  public TransferredResource {
    requireNonNull(name);
  }
}
