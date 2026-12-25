package io.sirix.access.trx.node;

import io.sirix.access.User;
import org.jspecify.annotations.Nullable;

import java.time.Instant;

import static java.util.Objects.requireNonNull;

/**
 * The commit metadata of an imported revision (FMT-603): it is committed as its source was.
 *
 * @param committed the effective commit timestamp
 * @param author the user who committed, or {@code null} when the commit recorded none
 * @param message the commit message, or {@code null} when the commit recorded none
 * @param reverted whether the commit published a revert (FMT-209)
 */
public record ImportedCommit(Instant committed, @Nullable User author, @Nullable String message, boolean reverted) {

  public ImportedCommit {
    requireNonNull(committed);
  }
}
