package io.sirix.diff.algorithm.fmse.json;

import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.diff.algorithm.JsonImportDiff;
import io.sirix.diff.algorithm.fmse.TreeMatcher;
import io.sirix.diff.algorithm.fmse.TreeSnapshot;
import io.sirix.exception.SirixUsageException;
import io.sirix.service.FailedLoad;
import org.jspecify.annotations.Nullable;

import static java.util.Objects.requireNonNull;

/**
 * Imports a new version of a JSON document as an edit script. It uses the same matching and the
 * same script as the XML import.
 */
public final class JsonFMSE implements JsonImportDiff, AutoCloseable {

  private static final String NAME = "Fast Matching / Edit Script (JSON)";

  /** The transaction to commit, once there is one. */
  private @Nullable JsonNodeTrx wtx;

  /** Set once {@link #diff} completes without throwing; gates the commit in {@link #close}. */
  private boolean diffSucceeded;

  private JsonFMSE() {}

  /**
   * Creates a new JsonFMSE instance.
   *
   * @return a new instance
   */
  public static JsonFMSE createInstance() {
    return new JsonFMSE();
  }

  @Override
  public void diff(final JsonNodeTrx wtx, final JsonNodeReadOnlyTrx rtx) {
    this.wtx = requireNonNull(wtx);
    requireNonNull(rtx);
    if (wtx.getKind() != rtx.getKind()) {
      throw new SirixUsageException("The import starts on two nodes of different kinds:", wtx.getKind().name(), "and",
          rtx.getKind().name());
    }
    final TreeSnapshot oldTree = TreeSnapshot.of(wtx, new JsonNodeContent(wtx));
    final TreeSnapshot newTree = TreeSnapshot.of(rtx, new JsonNodeContent(rtx));
    final var script = new JsonEditScript(oldTree, newTree, TreeMatcher.match(oldTree, newTree), wtx, rtx);
    final long mutationSequence = wtx.getMutationSequence();
    try {
      script.apply();
    } catch (final RuntimeException | Error failure) {
      FailedLoad.forbidCommit(wtx, mutationSequence, failure);
      throw failure;
    }
    diffSucceeded = true;
  }

  @Override
  public String getName() {
    return NAME;
  }

  @Override
  public void close() {
    // Commit only a fully-applied edit script; a diff() that threw partway must roll back rather
    // than durably persist a half-applied revision (try-with-resources always calls close()).
    if (wtx != null) {
      if (diffSucceeded) {
        wtx.commit();
      } else {
        wtx.rollback();
      }
    }
  }
}
