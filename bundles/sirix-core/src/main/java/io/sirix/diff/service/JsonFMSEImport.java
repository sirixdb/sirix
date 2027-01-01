package io.sirix.diff.service;

import com.google.gson.Strictness;
import com.google.gson.stream.JsonReader;
import com.google.gson.stream.JsonToken;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.MutationGate;
import io.sirix.access.PrivateStagingDatabase;
import io.sirix.access.ResourceAccessScope;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.CommittedWriter;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.diff.algorithm.fmse.json.JsonFMSE;
import io.sirix.exception.SirixIOException;
import io.sirix.service.InsertPosition;
import io.sirix.service.json.shredder.JsonShredder;

import java.io.IOException;
import java.io.StringReader;
import java.nio.file.Path;
import java.util.function.Consumer;

import static java.util.Objects.requireNonNull;

/**
 * JSON import using the FMSE algorithm. Shreds the new JSON revision into a temporary SirixDB
 * resource, then diffs it against the old revision using {@link JsonFMSE}.
 */
public final class JsonFMSEImport {

  /**
   * Shred new JSON revision as a temporal resource.
   *
   * @param resNewRev path to the new JSON file
   * @param newRev path for the temporary SirixDB database
   * @throws SirixIOException if sirix fails to shred the file
   */
  public void shredder(final Path resNewRev, final Path newRev) {
    requireNonNull(resNewRev, "resNewRev");
    try (final JsonReader reader = JsonShredder.createFileReader(resNewRev)) {
      shredder(reader, newRev);
    } catch (final IOException failure) {
      throw new SirixIOException(failure);
    }
  }

  /** Shred caller-owned JSON content into a temporary database; does not close the reader. */
  public void shredder(final JsonReader reader, final Path newRev) {
    requireNonNull(reader, "reader");
    requireNonNull(newRev, "newRev");
    final var conf = new DatabaseConfiguration(newRev);
    Databases.removeDatabase(newRev);
    Databases.createJsonDatabase(conf);

    try (final var db = Databases.openJsonDatabase(newRev)) {
      db.createResource(
          new ResourceConfiguration.Builder(StagedDatabase.RESOURCE).buildPathSummary(true).useDeweyIDs(true).build());
      try (final var resMgr = db.beginResourceSession(StagedDatabase.RESOURCE); final var wtx = resMgr.beginNodeTrx()) {
        final var shredder =
            new JsonShredder.Builder(wtx, reader, InsertPosition.AS_FIRST_CHILD).commitAfterwards().build();
        shredder.call();
      }
    } catch (final RuntimeException failure) {
      throw StagedDatabase.settle(newRev, failure);
    }
  }

  /**
   * Compares {@code document} with the newest revision of {@code target} and commits the edits that
   * turn one into the other as exactly one revision (JAPI-118). The call fails only if that revision
   * is not stored or its commit has an unknown outcome (JAPI-310, rule 6).
   *
   * @param target the session of the resource; stays open
   * @param document one JSON value, see {@link #isOneJsonValue}
   * @return the number of the new revision; the document was compared with the one before it
   * @throws IOException if the document cannot be staged beside the resource
   */
  public int importNewVersion(final JsonResourceSession target, final String document) throws IOException {
    requireNonNull(target, "target");
    requireNonNull(document, "document");
    return importNewVersion(target, staged -> {
      try (final JsonReader reader = JsonShredder.createStringReader(document)) {
        shredder(reader, staged);
      } catch (final IOException failure) {
        throw new SirixIOException(failure);
      }
    });
  }

  private static int importNewVersion(final JsonResourceSession target, final Consumer<Path> shredding)
      throws IOException {
    final ResourceConfiguration resource = target.getResourceConfig();
    final Path databasePath = resource.getResource().getParent().getParent();
    // The database must not be replaced or removed while its directory holds the staged document.
    try (final var _ = MutationGate.acquireResource(databasePath, resource.getName())) {
      ResourceAccessScope.checkWrite(target);
      // Closed in finally through release: cleanup must not hide a stored revision (TXN-307).
      @SuppressWarnings("java:S2095")
      final var staging = new PrivateStagingDatabase(databasePath);
      try {
        return staging.scope().call(() -> {
          shredding.accept(staging.database());
          return importStaged(target, staging.database());
        });
      } finally {
        // Not in the header above: a revision that is stored must not be hidden by a failed removal.
        StagedDatabase.release(staging::close);
      }
    }
  }

  private static int importStaged(final JsonResourceSession target, final Path staged) {
    try (final var staging = new StagedDatabase<>(Databases.openJsonDatabase(staged))) {
      final var reader = staging.session().beginNodeReadOnlyTrx();
      final JsonNodeTrx writer = target.beginNodeTrx();
      try {
        try (final var diff = JsonFMSE.createInstance()) {
          diff.diff(writer, reader); // committed when diff is closed
        }
        return CommittedWriter.close(writer);
      } catch (final RuntimeException | Error failure) {
        discard(writer, failure);
        throw failure;
      }
    }
  }

  /**
   * Ends the transaction of an import that failed. A commit that failed leaves its changes in the
   * transaction, and {@code close} refuses those: the transaction would stay open, and with it the
   * resource closed to every later writer.
   */
  private static void discard(final JsonNodeTrx writer, final Throwable failure) {
    try (writer) {
      writer.rollback();
    } catch (final RuntimeException | Error cleanupFailure) {
      failure.addSuppressed(cleanupFailure);
    }
  }

  /** Whether {@code text} is exactly one JSON value under RFC 8259. Builds no second copy of it. */
  public static boolean isOneJsonValue(final String text) {
    try (final JsonReader reader = new JsonReader(new StringReader(text))) {
      reader.setStrictness(Strictness.STRICT);
      reader.skipValue(); // throws if there is no value
      return reader.peek() == JsonToken.END_DOCUMENT && !hasControlCharacterInString(text);
    } catch (final IOException | IllegalStateException _) {
      return false;
    }
  }

  /**
   * The one rule the reader does not check when it skips a string. {@code text} is JSON otherwise.
   */
  private static boolean hasControlCharacterInString(final String text) {
    boolean inString = false;
    for (int i = 0; i < text.length(); i++) {
      final char character = text.charAt(i);
      if (character == '"') {
        inString = !inString;
      } else if (inString && character == '\\') {
        i++; // the escaped character, which may be a quote
      } else if (inString && character < ' ') {
        return true;
      }
    }
    return false;
  }

  /**
   * Import JSON data: diff the old SirixDB resource against a new JSON file.
   *
   * @param resOldRev path to the existing SirixDB database (old revision)
   * @param resNewRev path to the new JSON file
   */
  public void jsonDataImport(final Path resOldRev, final Path resNewRev) {
    requireNonNull(resOldRev, "resOldRev");
    requireNonNull(resNewRev, "resNewRev");
    try (final var database = Databases.openJsonDatabase(resOldRev);
        final var session = database.beginResourceSession(StagedDatabase.RESOURCE)) {
      importNewVersion(session, staged -> shredder(resNewRev, staged));
    } catch (final IOException failure) {
      throw new SirixIOException(failure);
    }
  }
}
