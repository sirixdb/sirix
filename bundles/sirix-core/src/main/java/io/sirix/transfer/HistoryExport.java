package io.sirix.transfer;

import io.sirix.access.DatabaseType;
import io.sirix.access.Databases;
import io.sirix.access.User;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.Database;
import io.sirix.api.ResourceSession;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.exception.SirixRevisionPrunedException;
import io.sirix.exception.SirixUsageException;
import io.sirix.index.IndexDef;
import io.sirix.index.aggregate.DerivedIndexMaintainer;
import io.sirix.service.json.replay.JsonReplayPathRecord;
import io.sirix.service.json.replay.JsonReplayRecord;
import io.sirix.service.json.replay.JsonRevisionChanges;
import io.sirix.settings.Constants;
import org.jspecify.annotations.Nullable;

import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HexFormat;
import java.util.List;

import static java.util.Objects.requireNonNull;

/**
 * Writes the whole history of a JSON database, or of one resource of it, as documented text that
 * needs no SirixDB to be read (FMT-701, FMT-702). {@link HistoryImport} reads it.
 *
 * <pre>{@code
 * try (var database = Databases.openJsonDatabase(path); var out = Files.newOutputStream(file, CREATE_NEW)) {
 *   new HistoryExport(database).write(out);
 * }
 * }</pre>
 *
 * <p>
 * The export takes the revisions that are committed when it reaches a resource. Writers may go on
 * beside it.
 */
public final class HistoryExport {

  static final int FORM_VERSION = 1;

  private static final HexFormat HEX = HexFormat.of();
  private static final char REPLACEMENT_CHARACTER = '\uFFFD';

  private final Database<? extends ResourceSession<?, ?>> database;
  private @Nullable String resource;
  private boolean plaintextAllowed;

  /**
   * @param database the open database to export
   */
  public HistoryExport(final Database<? extends ResourceSession<?, ?>> database) {
    this.database = requireNonNull(database);
  }

  /**
   * Export one resource only.
   *
   * @param name its name
   * @return this export
   */
  public HistoryExport resource(final String name) {
    resource = requireNonNull(name);
    return this;
  }

  /**
   * Allow the export of resources that are stored encrypted. Their content is readable in the export.
   *
   * @return this export
   */
  public HistoryExport allowPlaintext() {
    plaintextAllowed = true;
    return this;
  }

  /**
   * Write the export. The stream is buffered here, and it stays open. When this method fails, what it
   * has written is no export: it has no end line, and an import refuses it.
   *
   * @param out takes the export
   * @return the exported resources, in the order of their names
   * @throws SirixUsageException if the database or a resource cannot be exported (FMT-702)
   * @throws IOException if the stream fails
   */
  public List<TransferredResource> write(final OutputStream out) throws IOException {
    requireNonNull(out);
    if (database.getDatabaseConfig().getDatabaseType() != DatabaseType.JSON) {
      throw new SirixUsageException("The export covers JSON databases only, and " + database.getName() + " is XML");
    }
    final List<String> names = resource == null
        ? resourceNames()
        : List.of(resource);
    if (resource != null && !database.existsResource(resource)) {
      throw new SirixUsageException("Resource " + resource + " does not exist");
    }
    final var lines = new ExportLines(out);
    final List<TransferredResource> exported = new ArrayList<>(names.size());
    // A handle of its own: the sessions of the given one are shared with everybody who uses it.
    try (var own = Databases.openJsonDatabase(database.getDatabaseConfig().getDatabaseFile())) {
      boolean first = true;
      for (final String name : names) {
        try (var session = own.beginResourceSession(name)) {
          final int newest = session.getMostRecentRevisionNumber();
          requireExportable(session, name, newest);
          if (first) {
            header(lines);
            first = false;
          }
          new ResourceLines(session, newest, lines).write(name);
          exported.add(new TransferredResource(name, newest));
        }
      }
      if (first) {
        header(lines);
      }
      lines.finish();
    } catch (final UncheckedIOException e) {
      throw e.getCause();
    }
    return exported;
  }

  private static void header(final ExportLines lines) throws IOException {
    lines.line("sirixExport").value(FORM_VERSION).member("databaseType").value(DatabaseType.JSON.name()).end();
  }

  private List<String> resourceNames() {
    final List<String> names = new ArrayList<>();
    for (final Path path : database.listResources()) {
      final String name = path.getFileName().toString();
      if (!DerivedIndexMaintainer.isDerivedResourceName(name)) {
        names.add(name);
      }
    }
    Collections.sort(names);
    return names;
  }

  private void requireExportable(final JsonResourceSession session, final String name, final int newest) {
    if (!plaintextAllowed && ExportedSettings.isEncrypted(session.getResourceConfig())) {
      throw new SirixUsageException(
          "Resource " + name + " is encrypted, and an export is plaintext: allow plaintext to export it");
    }
    for (int revision = 0; revision <= newest; revision++) {
      try (var rtx = session.beginNodeReadOnlyTrx(revision)) {
        if (hasVectorIndex(rtx.getStorageEngineReader())) {
          throw new SirixUsageException("Resource " + name + " has a vector index in revision " + revision
              + ", which the content does not determine");
        }
      } catch (final SirixRevisionPrunedException pruned) {
        throw new SirixUsageException("Resource " + name + " has no complete history: the oldest revision after the "
            + "pruned ones is " + oldestAfter(session, revision));
      }
    }
  }

  /** A vector index has a page and no entry in the catalogue of definitions. */
  private static boolean hasVectorIndex(final StorageEngineReader reader) {
    return reader.getActualRevisionRootPage().getVectorPageReference().getKey() != Constants.NULL_ID_LONG;
  }

  /** The newest revision is never pruned, so there is one. */
  private static int oldestAfter(final JsonResourceSession session, final int pruned) {
    for (int revision = pruned + 1;; revision++) {
      try (var _ = session.beginNodeReadOnlyTrx(revision)) {
        return revision;
      } catch (final SirixRevisionPrunedException alsoPruned) {
        // Look at the next one.
      }
    }
  }

  private static List<IndexDef> definitions(final JsonResourceSession session, final int revision) {
    return session.getRtxIndexController(revision).getIndexes().getIndexDefsInOrder();
  }

  /** Writes the lines of one resource. */
  private static final class ResourceLines {
    private final JsonResourceSession session;
    private final int newest;
    private final ExportLines lines;
    private final boolean withPathSummary;
    private final boolean withHashes;
    private final boolean withDeweyIDs;
    private List<String> indexes = List.of();

    ResourceLines(final JsonResourceSession session, final int newest, final ExportLines lines) {
      this.session = session;
      this.newest = newest;
      this.lines = lines;
      withPathSummary = session.getResourceConfig().withPathSummary;
      withDeweyIDs = session.getResourceConfig().areDeweyIDsStored;
      // Without stored hashes a node computes one when it is asked, and so does its copy.
      withHashes = session.getResourceConfig().hashType != HashType.NONE;
    }

    void write(final String name) throws IOException {
      lines.line("resource").value(name).member("settings");
      ExportedSettings.write(session.getResourceConfig(), lines);
      lines.member("revisions", newest).end();
      // The session is the export's own: closing it closes the last reader, and what a failure leaves.
      JsonNodeReadOnlyTrx before = session.beginNodeReadOnlyTrx(0);
      writeRevision(before);
      lines.check();
      for (int revision = 1; revision <= newest; revision++) {
        final JsonNodeReadOnlyTrx after = session.beginNodeReadOnlyTrx(revision);
        writeRevision(after);
        writeChanges(before, after, revision);
        lines.check();
        before.close();
        before = after;
      }
    }

    private void writeRevision(final JsonNodeReadOnlyTrx rtx) throws IOException {
      final int revision = rtx.getRevisionNumber();
      final var root = rtx.getStorageEngineReader().getActualRevisionRootPage();
      lines.line("revision").value(revision).member("committed").value(rtx.getRevisionTimestamp().toString());
      final var credentials = root.getCommitCredentials();
      final User author = credentials.getUser();
      if (author != null) {
        lines.member("author").beginObject();
        lines.member("name").value(author.getName()).member("id").value(author.getId().toString());
        lines.endObject();
      }
      final String message = credentials.getMessage();
      if (message != null) {
        lines.member("message").value(message);
      }
      if (revision > 0 && root.getLastRevertRevision() == revision) {
        lines.member("reverted").value(true);
      }
      lines.member("maxNodeKey", rtx.getMaxNodeKey());
      if (withPathSummary) {
        lines.member("maxPathKey", rtx.getStorageEngineReader().getPathSummaryPage(root).getMaxNodeKey(0));
      }
      lines.end();
      final List<String> texts = ExportedIndexes.texts(definitions(session, revision));
      if (!texts.equals(indexes)) {
        ExportedIndexes.write(texts, lines);
        indexes = texts;
      }
    }

    private void writeChanges(final JsonNodeReadOnlyTrx before, final JsonNodeReadOnlyTrx after, final int revision) {
      final var changes = new JsonRevisionChanges(before, after, revision == 1);
      if (withPathSummary) {
        changes.paths((key, path) -> {
          try {
            writePath(key, path);
          } catch (final IOException e) {
            throw new UncheckedIOException(e);
          }
        });
      }
      changes.nodes((key, node) -> {
        try {
          writeNode(key, node, after);
        } catch (final IOException e) {
          throw new UncheckedIOException(e);
        }
      });
      if (session.getResourceConfig().storeNodeHistory()) {
        changes.histories((key, old, current) -> {
          try {
            writeHistory(key, old, current);
          } catch (final IOException e) {
            throw new UncheckedIOException(e);
          }
        });
      }
      changes.keptNames((key, name) -> {
        try {
          writeKeptName(key, name);
        } catch (final IOException e) {
          throw new UncheckedIOException(e);
        }
      });
    }

    private void writeKeptName(final long key, final @Nullable String name) throws IOException {
      if (name == null) {
        lines.line("releasedName").value(key).end();
      } else {
        lines.line("keptName").value(key).member("name").value(name).end();
      }
    }

    private void writePath(final long key, final @Nullable JsonReplayPathRecord path) throws IOException {
      if (path == null) {
        lines.line("removedPath").value(key).end();
        return;
      }
      lines.line("path").value(key).member("kind").value(NodeKinds.pathName(path.kind()));
      writeName(path.name(), path.nameKey());
      writeLinks(path.parent(), path.left(), path.right(), path.firstChild(), path.lastChild());
      lines.memberUnless("children", path.childCount(), 0)
           .memberUnless("descendants", path.descendantCount(), 0)
           .memberUnless("level", path.level(), 0)
           .memberUnless("references", path.references(), 0);
      if (path.nameRepeated()) {
        lines.member("nameRepeated").value(true);
      }
      lines.memberUnless("previous", path.previousRevision(), -1)
           .memberUnless("modified", path.lastModifiedRevision(), -1)
           .end();
    }

    private void writeName(final @Nullable String name, final int nameKey) throws IOException {
      if (name != null) {
        lines.member("name").value(name).member("nameKey", nameKey);
      }
    }

    private void writeLinks(final long parent, final long left, final long right, final long firstChild,
        final long lastChild) throws IOException {
      lines.memberUnless("parent", parent, -1)
           .memberUnless("left", left, -1)
           .memberUnless("right", right, -1)
           .memberUnless("first", firstChild, -1)
           .memberUnless("last", lastChild, -1);
    }

    private void writeNode(final long key, final @Nullable JsonReplayRecord node, final JsonNodeReadOnlyTrx rtx)
        throws IOException {
      if (node == null) {
        lines.line("removed").value(key).end();
        return;
      }
      lines.line("node").value(key).member("kind").value(NodeKinds.name(node.kind()));
      writeName(node.name(), node.nameKey());
      writeLinks(node.parent(), node.left(), node.right(), node.firstChild(), node.lastChild());
      lines.memberUnless("children", node.childCount(), 0)
           .memberUnless("descendants", node.descendantCount(), 0)
           .memberUnless("path", node.pathKey(), -1)
           .memberUnless("previous", node.previousRevision(), -1)
           .memberUnless("modified", node.lastModifiedRevision(), -1);
      if (withHashes && node.hash() != 0) {
        lines.member("hash").value(HEX.toHexDigits(node.hash()));
      }
      if (withDeweyIDs && node.deweyID() != null) {
        lines.member("dewey").value(node.deweyID().toString());
      }
      if (node.stringValue() != null) {
        requireText(node.stringValue(), key, rtx);
        lines.member("value").value(node.stringValue());
      } else if (node.numberValue() != null) {
        NumberKinds.write(node.numberValue(), lines);
      } else if ("boolean".equals(NodeKinds.name(node.kind()))) {
        lines.member("value").value(node.booleanValue());
      }
      lines.end();
    }

    /** Bytes that are no UTF-8 would be read as replacement characters and silently change. */
    private static void requireText(final String value, final long key, final JsonNodeReadOnlyTrx rtx) {
      if (value.indexOf(REPLACEMENT_CHARACTER) >= 0
          && !Arrays.equals(value.getBytes(StandardCharsets.UTF_8), rtx.getValueBytes())) {
        throw new IllegalStateException(
            "The string of node " + key + " in revision " + rtx.getRevisionNumber() + " is no UTF-8");
      }
    }

    private void writeHistory(final long key, final int[] old, final int @Nullable [] current) throws IOException {
      if (current == null) {
        lines.line("removedHistory").value(key).end();
        return;
      }
      final int mismatch = Arrays.mismatch(old, current);
      final int kept = mismatch < 0
          ? current.length
          : mismatch;
      lines.line("history").value(key).member("keep", kept).member("add").beginArray();
      for (int index = kept; index < current.length; index++) {
        lines.value(current[index]);
      }
      lines.endArray().end();
    }
  }
}
