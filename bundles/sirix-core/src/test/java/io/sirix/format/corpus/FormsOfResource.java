/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.format.corpus;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Objects;
import java.util.SortedSet;

/** The forms that a store holds (FMT-406), for tests of other packages that have to know what their store exercised. */
public final class FormsOfResource {

  private FormsOfResource() {}

  /**
   * @param resource the directory of a closed resource
   * @return the names of all forms its pages hold, as in the inventory of the corpus
   */
  public static SortedSet<String> of(final Path resource) throws IOException {
    return StoredForms.of(DeclaredForms.ofRunningEngine(), Objects.requireNonNull(resource));
  }
}
