package io.sirix.service.json;

import io.sirix.api.json.JsonResourceSession;
import io.sirix.diff.service.JsonFMSEImport;
import io.sirix.exception.CommitOutcomeUnknownException;
import io.sirix.exception.SirixIOException;
import io.sirix.exception.SirixUsageException;

import java.io.IOException;

import static java.util.Objects.requireNonNull;

/**
 * Stores a complete new version of a JSON document and tells what changed (JAPI-118).
 *
 * <pre>{@code
 * String changes = JsonNewVersion.store(session, "{\"id\":1,\"price\":95}");
 * // {"database":"shop","resource":"orders","old-revision":1,"new-revision":2,
 * // "diffs":[{"update":{"nodeKey":3,"path":"/price","type":"number","value":95}}]}
 * }</pre>
 *
 * <p>
 * Use it when a file, a form or another system hands over the whole document. If the program knows
 * which field to change, a write transaction is cheaper: this call reads both documents completely.
 */
public final class JsonNewVersion {

  private JsonNewVersion() {
    throw new AssertionError("no instances");
  }

  /**
   * Commits {@code document} as the next revision and returns the difference to the revision before.
   *
   * <p>
   * A field that keeps its name and its JSON type keeps its node, so its history goes on. Array
   * elements are matched by what they contain. A document without changes is committed too; its
   * difference is empty.
   *
   * @param session a session on the resource; it stays open, and it must have no open write
   *        transaction
   * @param document the complete new document, exactly one JSON value
   * @return the difference as JSON text, in the format of {@link BasicJsonDiff}
   * @throws SirixUsageException if {@code document} is not exactly one JSON value, or nested more
   *         than 255 levels deep; nothing is stored
   * @throws SirixIOException if the document cannot be staged, and nothing is stored; or if the
   *         revision is stored and the difference cannot be read, and the message names the revision
   * @throws CommitOutcomeUnknownException if the commit may or may not have become durable; every
   *         later write to the resource is refused until the database is reopened. Do not repeat the
   *         call before {@link JsonResourceSession#resolveCommitOutcome} has answered
   */
  public static String store(final JsonResourceSession session, final String document) {
    requireNonNull(session, "session");
    requireNonNull(document, "document");
    if (!JsonFMSEImport.isOneJsonValue(document)) {
      throw new SirixUsageException("The new version must be exactly one JSON value, for example {\"price\":95},",
          "nested at most 255 levels deep. A path or a URL is not accepted.");
    }
    final int revision;
    try {
      revision = new JsonFMSEImport().importNewVersion(session, document);
    } catch (final IOException failure) {
      throw new SirixIOException(failure);
    }
    final String database = session.getResourceConfig().getResource().getParent().getParent().getFileName().toString();
    try {
      return new BasicJsonDiff(database).generateDiff(session, revision - 1, revision);
    } catch (final RuntimeException failure) {
      // The caller has to learn that the document is stored: a second call would store it again.
      throw new SirixIOException(
          "The document is stored as revision " + revision + " of resource '" + session.getResourceConfig().getName()
              + "', but its difference to revision " + (revision - 1) + " could not be read. Do not store it again.",
          failure);
    }
  }
}
