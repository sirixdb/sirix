package io.sirix.transfer;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.DatabaseType;
import io.sirix.access.Databases;
import io.sirix.access.DatabasesInternals;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.InternalJsonNodeTrx;
import io.sirix.api.Database;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.exception.SirixUsageException;
import org.jspecify.annotations.Nullable;

import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import static java.util.Objects.requireNonNull;

/**
 * Creates resources from an export of {@link HistoryExport}, with every revision, its commit
 * metadata and its node keys (FMT-603, FMT-604).
 *
 * <pre>{@code
 * try (var in = Files.newInputStream(file)) {
 *   new HistoryImport(in).into(path);
 * }
 * }</pre>
 *
 * <p>
 * An import is complete or it leaves nothing: when it fails, every resource and the database it
 * created are removed.
 */
public final class HistoryImport {

  private final ImportLines lines;
  private @Nullable String newName;
  private boolean used;
  private boolean complete;

  /**
   * @param in the export; it is buffered here, and it stays open
   */
  public HistoryImport(final InputStream in) {
    lines = new ImportLines(in);
  }

  /**
   * Give the only resource of the export another name.
   *
   * @param name the name of the new resource
   * @return this import
   */
  public HistoryImport resourceName(final String name) {
    newName = requireNonNull(name);
    return this;
  }

  /**
   * Import into the database at a location, which is created if there is none.
   *
   * @param location the directory of the database
   * @return the created resources, in the order of the export
   * @throws ExportRefusedException if the export is damaged, cut off or not valid
   * @throws SirixUsageException if a resource exists
   * @throws IOException if the stream fails
   */
  public List<TransferredResource> into(final Path location) throws IOException {
    requireNonNull(location);
    readHeader();
    final boolean create = !Databases.existsDatabase(location);
    if (create && !Databases.createJsonDatabase(new DatabaseConfiguration(location))) {
      throw new SirixUsageException("No database can be created at " + location);
    }
    // Closed in reverse: a database that this import created goes after it is closed.
    try (Closeable _ = () -> removeUnlessComplete(create, location);
        var database = Databases.openJsonDatabase(location)) {
      return readResources(database);
    }
  }

  private void removeUnlessComplete(final boolean created, final Path location) {
    if (created && !complete) {
      Databases.removeDatabase(location);
    }
  }

  /**
   * Import into an open database.
   *
   * @param database the database
   * @return the created resources, in the order of the export
   * @throws ExportRefusedException if the export is damaged, cut off or not valid
   * @throws SirixUsageException if a resource exists
   * @throws IOException if the stream fails
   */
  public List<TransferredResource> into(final Database<JsonResourceSession> database) throws IOException {
    requireNonNull(database);
    readHeader();
    return readResources(database);
  }

  private void readHeader() throws IOException {
    if (used) {
      throw new IllegalStateException("This import has read its export");
    }
    used = true;
    lines.next();
    if (!"sirixExport".equals(lines.kind())) {
      throw lines.refuse("This is no export of SirixDB", null);
    }
    final long version = lines.integer();
    if (version != HistoryExport.FORM_VERSION) {
      throw lines.refuse("The export has form version " + version + ", and this version of SirixDB reads version "
          + HistoryExport.FORM_VERSION, null);
    }
    lines.required("databaseType");
    final String type = lines.string();
    if (!DatabaseType.JSON.name().equals(type)) {
      throw lines.refuse("The export is one of a database of type " + type + ", and only JSON is supported", null);
    }
    lines.endLine();
    lines.next();
  }

  private List<TransferredResource> readResources(final Database<JsonResourceSession> database) throws IOException {
    final List<TransferredResource> created = new ArrayList<>();
    final List<String> unfinished = new ArrayList<>();
    try (Closeable _ = () -> unfinished.forEach(database::removeResource)) {
      while ("resource".equals(lines.kind())) {
        created.add(readResource(database, unfinished));
      }
      if (!"end".equals(lines.kind())) {
        throw lines.refuse("A line of kind \"" + lines.kind() + "\" is not allowed here", null);
      }
      if (newName != null && created.isEmpty()) {
        throw new SirixUsageException("The export has no resource to name " + newName);
      }
      unfinished.clear();
      complete = true;
      return created;
    } catch (final UncheckedIOException wrapped) {
      throw wrapped.getCause();
    }
  }

  private TransferredResource readResource(final Database<JsonResourceSession> database, final List<String> unfinished)
      throws IOException {
    final String exportedName = lines.string();
    if (newName != null && !unfinished.isEmpty()) {
      throw new SirixUsageException("The export has more than one resource, so it cannot be named " + newName);
    }
    final String name = newName == null
        ? exportedName
        : newName;
    lines.place(exportedName, -1);
    if (database.existsResource(name)) {
      throw new SirixUsageException("Resource " + name + " exists");
    }
    final Path directory = database.getDatabaseConfig()
                                   .getDatabaseFile()
                                   .resolve(DatabaseConfiguration.DatabasePaths.DATA.getFile())
                                   .resolve(ResourceConfiguration.canonicalResourceName(name));
    lines.required("settings");
    final ResourceConfiguration config = ExportedSettings.read(lines, name, directory);
    final int newest = lines.requiredInt("revisions", 0);
    lines.endLine();
    lines.next();

    final RevisionLines bootstrap = revision(exportedName, 0, config);
    requireNoContent(bootstrap);
    if (!DatabasesInternals.createImportedResource(database, config, bootstrap.commit())) {
      throw new SirixUsageException("Resource " + name + " cannot be created");
    }
    unfinished.add(name);
    try (var session = database.beginResourceSession(name)) {
      importRevisions((InternalJsonNodeTrx) session.beginNodeTrx(), exportedName, newest, config,
          bootstrap.commit().committed());
    }
    return new TransferredResource(name, newest);
  }

  private void importRevisions(final InternalJsonNodeTrx transaction, final String resource, final int newest,
      final ResourceConfiguration config, final Instant created) throws IOException {
    // A refused revision is half written, and only an abort closes a transaction that holds changes.
    try (Closeable _ = transaction::abort) {
      Instant before = created;
      for (int number = 1; number <= newest; number++) {
        final RevisionLines revision = revision(resource, number, config);
        before = requireLater(revision, before);
        commit(transaction, revision);
      }
    }
  }

  private RevisionLines revision(final String resource, final int number, final ResourceConfiguration config)
      throws IOException {
    if (!"revision".equals(lines.kind())) {
      throw lines.refuse("Expected revision " + number, null);
    }
    lines.place(resource, number);
    return new RevisionLines(lines, number, config);
  }

  private void requireNoContent(final RevisionLines bootstrap) {
    if (bootstrap.definitions() != null || bootstrap.maxNodeKey() != 0) {
      throw lines.refuse("Revision 0 is the empty resource and has no content", null);
    }
    requireEndOfRevision();
  }

  private void requireEndOfRevision() {
    switch (lines.kind()) {
      case "revision", "resource", "end" -> {
        if (!lines.isAfterCheck()) {
          throw lines.refuse("The revision before this line does not end with a check", null);
        }
      }
      default -> throw lines.refuse("A line of kind \"" + lines.kind() + "\" is not allowed here", null);
    }
  }

  private Instant requireLater(final RevisionLines revision, final Instant before) {
    final Instant committed = revision.commit().committed();
    if (!committed.isAfter(before)) {
      throw lines.range("Revision " + revision.revision() + " was committed at " + committed
          + ", which is not later than the revision before it at " + before, null);
    }
    return committed;
  }

  private void commit(final InternalJsonNodeTrx transaction, final RevisionLines revision) {
    try {
      transaction.importRevision(revision);
    } catch (final IllegalStateException | IllegalArgumentException | ArithmeticException e) {
      throw lines.range("Revision " + revision.revision() + " cannot be imported: " + e.getMessage(), e);
    }
    requireEndOfRevision();
  }
}
