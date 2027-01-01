package io.sirix.query.json;

import com.google.gson.stream.JsonReader;
import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.DocumentException;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.Stream;
import io.brackit.query.jdm.json.Object;
import io.brackit.query.jsonitem.AbstractJsonItemCollection;
import io.brackit.query.jsonitem.object.ArrayObject;
import io.brackit.query.node.stream.ArrayStream;
import io.brackit.query.sequence.ItemSequence;
import io.brackit.query.util.io.URIHandler;
import io.sirix.access.MutationGate;
import io.sirix.api.Database;
import io.sirix.query.DocumentFailures;
import io.sirix.query.FailedLookupCleanup;
import io.sirix.query.MutationAuthorization;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.exception.SirixException;
import io.sirix.query.RevisionOrigin;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.json.shredder.WaitingJsonReader;
import io.sirix.utils.Utf8;
import org.jspecify.annotations.Nullable;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static java.util.Objects.requireNonNull;

/**
 * Standard {@link JsonDBCollection} implementation backed by a Sirix {@link Database}.
 *
 * <p>
 * {@link JsonDBCollection} is an interface so cross-cutting concerns (e.g. the REST layer's
 * per-request authorization, see {@code AuthCheckingJsonDBCollection}) can be layered on by
 * composition/delegation rather than by subclassing this class. equals/hashCode key on the database
 * only, so a delegating wrapper over the same database compares equal to the original.
 */
public final class JsonDBCollectionImpl extends AbstractJsonItemCollection<JsonDBItem> implements JsonDBCollection {

  /**
   * ID sequence.
   */
  private static final AtomicInteger ID_SEQUENCE = new AtomicInteger();

  /**
   * Sirix database.
   */
  private final Database<JsonResourceSession> database;

  /**
   * Unique ID.
   */
  private final int id;

  private JsonDBStore jsonDbStore;

  /**
   * Constructor.
   *
   * @param name collection name
   * @param database Sirix {@link Database} reference
   */
  public JsonDBCollectionImpl(final String name, final Database<JsonResourceSession> database) {
    super(requireNonNull(name));
    this.database = requireNonNull(database);
    id = ID_SEQUENCE.incrementAndGet();
  }

  /**
   * Constructor.
   *
   * @param name collection name
   * @param database Sirix {@link Database} reference
   */
  public JsonDBCollectionImpl(final String name, final Database<JsonResourceSession> database,
      final JsonDBStore jsonDBStore) {
    super(requireNonNull(name));
    this.database = requireNonNull(database);
    id = ID_SEQUENCE.incrementAndGet();
    this.jsonDbStore = requireNonNull(jsonDBStore);
  }

  @Override
  public JsonDBCollection setJsonDBStore(final JsonDBStore jsonDBStore) {
    this.jsonDbStore = jsonDBStore;
    return this;
  }

  /**
   * Get the JsonDBStore for this collection.
   *
   * @return the JsonDBStore, or null if not set
   */
  public JsonDBStore getJsonDBStore() {
    return jsonDbStore;
  }

  @Override
  public boolean equals(final java.lang.Object other) {
    if (this == other) {
      return true;
    }

    if (!(other instanceof JsonDBCollection coll)) {
      return false;
    }

    return database.equals(coll.getDatabase());
  }

  @Override
  public int hashCode() {
    return database.hashCode();
  }

  /**
   * Get the unique ID.
   *
   * @return unique ID
   */
  public int getID() {
    return id;
  }

  /**
   * Get the underlying Sirix {@link Database}.
   *
   * @return Sirix {@link Database}
   */
  public Database<JsonResourceSession> getDatabase() {
    return database;
  }

  @Override
  public JsonDBItem getDocument(Instant pointInTime) {
    return getDocumentInternal(name, pointInTime);
  }

  @Override
  public JsonDBItem getDocument(String name, Instant pointInTime) {
    return getDocumentInternal(name, pointInTime);
  }

  /**
   * Resolve a JSON range against one committed ceiling. The database owns the borrowed session. Each
   * returned document owns its reader. A revision that holds no document contributes no item, so a
   * range of such revisions yields the empty sequence. {@code null} reports that no revision exists
   * at {@code from}. No reader escapes an unsuccessful range.
   */
  @Override
  public @Nullable Sequence openRevisions(final String resourceName, final Instant from, final Instant to) {
    requireNonNull(resourceName);
    if (requireNonNull(to).isBefore(requireNonNull(from))) {
      throw new IllegalArgumentException("The end instant precedes the start instant: " + from + " > " + to);
    }
    final JsonResourceSession session = database.beginResourceSession(resourceName);
    final int ceiling = session.getMostRecentRevisionNumber();
    final int first = session.getRevisionNumber(from, ceiling);
    if (first == 0) {
      return null;
    }
    final int last = session.getRevisionNumber(to, ceiling);
    final JsonDBItem[] documents = new JsonDBItem[last - first + 1];
    int opened = 0;
    try {
      for (int revision = first; revision <= last; revision++) {
        final JsonDBItem document = openDocument(session, revision, true);
        if (document != null) {
          documents[opened++] = document;
        }
      }
      return new ItemSequence(opened == documents.length
          ? documents
          : Arrays.copyOf(documents, opened));
    } catch (final RuntimeException | Error failure) {
      for (int i = 0; i < opened; i++) {
        final JsonDBItem document = documents[i];
        FailedLookupCleanup.closeAfter(failure,
            () -> ThreadSafeJsonReadOnlyTrx.releaseOwner(document.getTrxUnpositioned()));
      }
      throw failure;
    }
  }

  private JsonDBItem getDocumentInternal(final String resName, final Instant pointInTime) {
    // Borrowed-session ownership is defined by Database.beginResourceSession: close only our trx.
    final JsonResourceSession resource = database.beginResourceSession(resName);
    // The engine selects the floor revision; getItem owns the reader, including empty revision 0.
    return getItem(RevisionOrigin.of(resource.beginNodeReadOnlyTrx(pointInTime), true));
  }

  private JsonDBItem getDocumentInternal(final String resName, final int revision) {
    final JsonResourceSession resource = database.beginResourceSession(resName);
    return openDocument(resource, revision == -1
        ? implicitRevision(resource)
        : revision, revision != -1);
  }

  @Override
  public void delete() {
    jsonDbStore.drop(getName(), database.getDatabaseConfig().getDatabaseFile());
  }

  @Override
  public void remove(final long documentID) {
    if (documentID >= 0) {
      final String resource = database.getResourceName((int) documentID);
      if (resource != null) {
        database.removeResource(resource);
      }
    }
  }

  @Override
  public JsonDBItem getDocument(final int revision) {
    final List<Path> resources = database.listResources();
    if (resources.size() > 1) {
      throw new DocumentException("More than one document stored in database/collection!");
    }
    final String resourceName = resources.get(0).getFileName().toString();
    final JsonResourceSession resourceSession = database.beginResourceSession(resourceName);
    final int version = revision == -1
        ? implicitRevision(resourceSession)
        : revision;
    try {
      return openDocument(resourceSession, version, revision != -1);
    } catch (final SirixException e) {
      throw DocumentFailures.of(e);
    }
  }

  /**
   * QRY-801: the revision a selection that names none reads, from this collection's store.
   *
   * <p>
   * A refusal reaches the caller unchanged. The session this lookup opened stays on the database
   * handle that owns its lifetime, as {@link Database#beginResourceSession(String)} defines.
   * </p>
   */
  private int implicitRevision(final JsonResourceSession session) {
    final JsonDBStore store = jsonDbStore;
    return store == null
        ? session.getMostRecentRevisionNumber()
        : store.implicitRevisions().revision(session);
  }

  /**
   * The document of {@code revision}, or none when the resource held none then.
   *
   * <p>
   * QRY-801: revision 0 is the internal empty state a resource is created with, so no reader is
   * opened for it. A reader that cannot be opened leaves nothing behind (TXN-205), and the borrowed
   * session stays open for everybody else who uses it.
   * </p>
   *
   * @param requested whether the query asked for that revision (QRY-814)
   */
  private @Nullable JsonDBItem openDocument(final JsonResourceSession session, final int revision,
      final boolean requested) {
    if (revision == 0) {
      return null;
    }
    return getItem(RevisionOrigin.of(session.beginNodeReadOnlyTrx(revision), requested));
  }

  private JsonDBItem getItem(final JsonNodeReadOnlyTrx rtx) {
    final JsonDBItem item;
    try {
      final JsonNodeReadOnlyTrx proxy = new ThreadSafeJsonReadOnlyTrx(rtx);
      item = proxy.moveToFirstChild()
          ? (JsonDBItem) JsonItemFactory.INSTANCE.getSequence(proxy, this)
          : null;
    } catch (final RuntimeException | Error failure) {
      FailedLookupCleanup.closeAfter(failure, rtx::close);
      throw failure;
    }
    if (item == null) {
      rtx.close();
    }
    return item;
  }

  public JsonDBItem add(final String resourceName, final JsonReader reader, final Object options) {
    final String resolvedName;
    final Options resourceOptions = OptionsFactory.createOptions(options, jsonDbStore.options());
    synchronized (database.getDatabaseConfig()) {
      resolvedName = database.existsResource(resourceName)
          ? resourceName + "1"
          : resourceName;
    }
    return createAndWriteResource(resolvedName, reader, resourceOptions, false);
  }

  @Override
  public void importResource(final String resourceName, final @Nullable JsonReader reader, final Object options) {
    final Options resourceOptions = OptionsFactory.createOptions(requireNonNull(options), jsonDbStore.options());
    final JsonDBItem result = createAndWriteResource(resourceName, reader, resourceOptions, true);
    if (result != null) {
      ThreadSafeJsonReadOnlyTrx.releaseOwner(result.getTrxUnpositioned());
    }
  }

  @Override
  public void addAll(final List<JsonReader> readers, final Object options) {
    requireNonNull(readers);
    requireNonNull(options);
    for (final JsonReader reader : readers) {
      requireNonNull(reader);
    }
    final Options resourceOptions = OptionsFactory.createOptions(options, jsonDbStore.options());
    addUnderFreeNames(readers, resourceOptions);
  }

  @Override
  public void addAllFromUris(final List<String> uris, final Object options) {
    requireNonNull(uris);
    requireNonNull(options);
    for (final String uri : uris) {
      requireNonNull(uri);
    }
    final Options resourceOptions = OptionsFactory.createOptions(options, jsonDbStore.options());
    // Acquire every source before writing any, as creating a database from URIs does: a source that
    // cannot be read must not leave the earlier ones half-loaded into the existing database.
    final List<JsonReader> readers = new ArrayList<>(uris.size());
    try {
      for (final String uri : uris) {
        readers.add(new WaitingJsonReader(Utf8.reader(URIHandler.getInputStream(uri))));
      }
      addUnderFreeNames(readers, resourceOptions);
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    } finally {
      for (final JsonReader reader : readers) {
        try {
          reader.close();
        } catch (final IOException ignored) {
          // Best-effort cleanup must release the remaining inputs and preserve the load failure.
        }
      }
    }
  }

  /** Write each reader into a new resource under the next free automatic name (#1478). */
  private void addUnderFreeNames(final List<JsonReader> readers, final Options resourceOptions) {
    final int[] next = {database.listResources().size()};
    for (final JsonReader reader : readers) {
      final JsonDBItem result = writeUnderFreeName(next, reader, resourceOptions, true);
      if (result != null) {
        ThreadSafeJsonReadOnlyTrx.releaseOwner(result.getTrxUnpositioned());
      }
    }
  }

  /**
   * Write {@code reader} into a new resource named {@code resource<n>} for the first free
   * {@code n >= next[0]}, advancing {@code next[0]} past it (#1478). A name is claimed by creating
   * it, which fails for a name that already exists - even one another caller created a moment ago -
   * so an automatic name never writes into an existing resource. Claiming and writing happen under
   * the name's resource hold, which orders them with a replacement.
   */
  private JsonDBItem writeUnderFreeName(final int[] next, final JsonReader reader, final Options resourceOptions,
      final boolean bulkImport) {
    while (true) {
      final String candidate = "resource" + next[0]++;
      try (var gate = MutationGate.acquireResource(databaseDirectory(), candidate)) {
        MutationAuthorization.requireStore(name, candidate, false);
        if (database.createResource(ResourceConfigurations.create(candidate, resourceOptions))) {
          return writeResource(candidate, reader, resourceOptions, bulkImport);
        }
        if (!database.existsResource(candidate)) {
          throw new DocumentException("Could not create resource '%s'", candidate);
        }
      }
    }
  }

  private JsonDBItem createAndWriteResource(final String resourceName, final @Nullable JsonReader reader,
      final Options resourceOptions, final boolean bulkImport) {
    try (var gate = MutationGate.acquireResource(databaseDirectory(), resourceName)) {
      prepareResource(resourceName, resourceOptions);
      return writeResource(resourceName, reader, resourceOptions, bulkImport);
    }
  }

  /**
   * Create-if-absent for one resource, atomic against another caller racing the same name.
   *
   * <p>
   * The resource's own gate hold spans the existence test, the authorization decision that follows
   * from it and the creation, so a loser of the race cannot act on a stale "absent": it re-reads
   * existence inside the gate, and when {@code createResource} reports the resource already there it
   * is authorized again as a write, which needs MODIFY. Neither a silent overwrite nor a skipped
   * check is reachable. Callers racing <em>different</em> resources of this database take different
   * holds and never wait on each other.
   * </p>
   */
  private void prepareResource(final String resourceName, final Options resourceOptions) {
    MutationAuthorization.requireStore(name, resourceName, database.existsResource(resourceName));
    if (!database.createResource(ResourceConfigurations.create(resourceName, resourceOptions))) {
      MutationAuthorization.requireStore(name, resourceName, true);
    }
  }

  /** The database directory, so a resource hold can be keyed within it. */
  private Path databaseDirectory() {
    return database.getDatabaseConfig().getDatabaseFile();
  }

  private JsonDBItem writeResource(final String resName, final @Nullable JsonReader reader,
      final Options resourceOptions, final boolean bulkImport) {
    final JsonResourceSession resourceSession = database.beginResourceSession(resName);
    try (final JsonNodeTrx wtx = bulkImport
        ? jsonDbStore.beginImportTrx(resourceSession)
        : resourceSession.beginNodeTrx()) {
      if (reader != null) {
        wtx.insertSubtreeAsFirstChild(reader, JsonNodeTrx.Commit.NO);
      }
      CreationIndexes.createBeforeCommit(resourceOptions, resourceSession, wtx, name);
      wtx.commit(resourceOptions.commitMessage(), resourceOptions.commitTimestamp());
    } catch (final Exception e) {
      resourceSession.close();
      throw e;
    }
    // The write is committed: from here on this is a lookup, which never closes the session (QRY-801).
    return getItem(resourceSession.beginNodeReadOnlyTrx());
  }

  public JsonDBItem add(final String resourceName, final JsonReader reader) {
    return add(resourceName, reader, new ArrayObject(new QNm[0], new Sequence[0]));
  }

  @Override
  public void close() {
    jsonDbStore.removeDatabase(database);
    database.close();
  }

  @Override
  public long getDocumentCount() {
    return database.listResources().size();
  }

  @Override
  public JsonDBItem getDocument() {
    return getDocument(-1);
  }

  @Override
  public JsonDBItem getDocument(final String name, final int revision) {
    return getDocumentInternal(name, revision);
  }

  @Override
  public JsonDBItem getDocument(final String name) {
    return getDocument(name, -1);
  }

  @Override
  public Stream<JsonDBItem> getDocuments() {
    final List<Path> resources = database.listResources();
    final List<JsonDBItem> documents = new ArrayList<>(resources.size());
    try {
      for (final Path resourcePath : resources) {
        final JsonResourceSession resource = database.beginResourceSession(resourcePath.getFileName().toString());
        // A refusal of the resolver reaches the caller unchanged; only a failed open is translated.
        final int version = implicitRevision(resource);
        final JsonDBItem item;
        try {
          item = openDocument(resource, version, false);
        } catch (final SirixException e) {
          throw DocumentFailures.of(e);
        }
        if (item != null) {
          documents.add(item);
        }
      }
    } catch (final RuntimeException | Error failure) {
      for (final JsonDBItem document : documents) {
        FailedLookupCleanup.closeAfter(failure,
            () -> ThreadSafeJsonReadOnlyTrx.releaseOwner(document.getTrxUnpositioned()));
      }
      throw failure;
    }

    return new ArrayStream<>(documents.toArray(new JsonDBItem[0]));
  }

  @Override
  public JsonDBItem add(final String json) {
    requireNonNull(json);

    return add(JsonShredder.createStringReader(json), new ArrayObject(new QNm[0], new Sequence[0]));
  }

  private JsonDBItem add(final JsonReader reader, final Object options) {
    final Options resourceOptions = OptionsFactory.createOptions(options, jsonDbStore.options());
    return writeUnderFreeName(new int[] {database.listResources().size() + 1}, reader, resourceOptions, false);
  }

  @Override
  public JsonDBItem add(final Path file) {
    requireNonNull(file);

    try (final JsonReader reader = JsonShredder.createFileReader(file)) {
      return add(reader, new ArrayObject(new QNm[0], new Sequence[0]));
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

}
