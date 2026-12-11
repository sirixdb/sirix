package io.sirix.query.node;

import io.brackit.query.jdm.DocumentException;
import io.brackit.query.jdm.Stream;
import io.brackit.query.jdm.node.AbstractTemporalNode;
import io.brackit.query.node.AbstractNodeCollection;
import io.brackit.query.node.parser.CollectionParser;
import io.brackit.query.node.parser.NodeSubtreeHandler;
import io.brackit.query.node.parser.NodeSubtreeParser;
import io.brackit.query.node.stream.ArrayStream;
import org.jspecify.annotations.Nullable;
import io.sirix.query.ImplicitRevisionResolver;
import io.sirix.access.Databases;
import io.sirix.access.MutationGate;
import io.sirix.api.Database;
import io.sirix.query.MutationAuthorization;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.exception.SirixException;
import io.sirix.exception.SirixIOException;
import io.sirix.service.InsertPosition;
import io.sirix.utils.LogWrapper;
import org.slf4j.LoggerFactory;

import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static java.util.Objects.requireNonNull;

/**
 * Standard {@link XmlDBCollection} implementation backed by a Sirix {@link Database}.
 *
 * <p>
 * {@link XmlDBCollection} is an interface so cross-cutting concerns (e.g. the REST layer's
 * per-request authorization, see {@code AuthCheckingXmlDBCollection}) can be layered on by
 * composition/delegation rather than by subclassing this class. equals/hashCode key on the database
 * only, so a delegating wrapper over the same database compares equal to the original.
 *
 * @author Johannes Lichtenberger
 */
public final class XmlDBCollectionImpl extends AbstractNodeCollection<AbstractTemporalNode<XmlDBNode>>
    implements XmlDBCollection {

  /**
   * Logger.
   */
  private static final LogWrapper LOG_WRAPPER = new LogWrapper(LoggerFactory.getLogger(XmlDBCollectionImpl.class));

  /**
   * ID sequence.
   */
  private static final AtomicInteger ID_SEQUENCE = new AtomicInteger();

  /**
   * {@link Database} instance.
   */
  private final Database<XmlResourceSession> database;

  private final XmlResourceOptions resourceOptions;

  /**
   * Unique ID.
   */
  private final int id;

  /**
   * "Caches" document nodes.
   */
  private final Map<DocumentData, XmlDBNode> documentDataToXmlDBNodes;

  /**
   * "Caches" document nodes.
   */
  private final Map<InstantDocumentData, XmlDBNode> instantDocumentDataToXmlDBNodes;

  /** QRY-801: the revision a selection that names none reads; the store's resolver. */
  private final ImplicitRevisionResolver implicitRevisions;

  /**
   * Construct a collection with resource defaults from {@link BasicXmlDBStore#newBuilder()}.
   *
   * @param name collection name
   * @param database Sirix {@link Database} reference
   */
  public XmlDBCollectionImpl(final String name, final Database<XmlResourceSession> database) {
    this(name, database, BasicXmlDBStore.newBuilder().resourceOptions(), ImplicitRevisionResolver.MOST_RECENT);
  }

  XmlDBCollectionImpl(final String name, final Database<XmlResourceSession> database,
      final XmlResourceOptions resourceOptions, final ImplicitRevisionResolver implicitRevisions) {
    super(requireNonNull(name));
    this.database = requireNonNull(database);
    this.resourceOptions = requireNonNull(resourceOptions);
    this.implicitRevisions = requireNonNull(implicitRevisions);
    id = ID_SEQUENCE.incrementAndGet();
    documentDataToXmlDBNodes = new HashMap<>();
    instantDocumentDataToXmlDBNodes = new HashMap<>();
  }

  @Override
  public boolean equals(final @Nullable Object other) {
    if (this == other)
      return true;

    if (!(other instanceof final XmlDBCollection coll))
      return false;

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
  public Database<XmlResourceSession> getDatabase() {
    return database;
  }

  @Override
  public XmlDBNode getDocument(Instant pointInTime) {
    final List<Path> resources = database.listResources();
    if (resources.size() > 1) {
      throw new DocumentException("More than one document stored in database/collection!");
    }

    try {
      final var resourceName = resources.get(0).getFileName().toString();
      return getDocumentInternal(resourceName, pointInTime);
    } catch (final SirixException e) {
      throw new DocumentException(e.getCause());
    }
  }

  @Override
  public XmlDBNode getDocument(String name, Instant pointInTime) {
    return getDocumentInternal(name, pointInTime);
  }

  private XmlDBNode getDocumentInternal(final String resName, final Instant pointInTime) {
    final XmlDBNode cached = instantDocumentDataToXmlDBNodes.get(new InstantDocumentData(resName, pointInTime));
    if (cached != null) {
      return cached;
    }
    final XmlResourceSession resource = database.beginResourceSession(resName);
    final String canonicalName = resource.getResourceConfig().getName();
    return instantDocumentDataToXmlDBNodes.computeIfAbsent(new InstantDocumentData(canonicalName, pointInTime),
        unused -> {
          XmlNodeReadOnlyTrx trx = null;
          try {
            trx = resource.beginNodeReadOnlyTrx(pointInTime);

            if (trx.getRevisionNumber() == 0) {
              // Revision 0 is the internal empty state, before the first committed document.
              trx.close();
              return null;
            }

            return new XmlDBNode(new ThreadSafeXmlReadOnlyTrx(trx), this);
          } catch (final Exception e) {
            if (trx != null) {
              trx.close();
            }
            throw e;
          }
        });
  }

  private XmlDBNode getDocumentInternal(final String resName, final int revision) {
    if (revision == -1) {
      final XmlResourceSession session = database.beginResourceSession(resName);
      final int resolved = implicitRevision(resName, session);
      if (resolved == 0) {
        // Revision 0 is the internal empty state, before the first committed document.
        releaseUnusedResourceSession(session);
        return null;
      }
      return createXmlDBNode(resolved, session);
    }
    final XmlDBNode cached = documentDataToXmlDBNodes.get(new DocumentData(resName, revision));
    if (cached != null) {
      return cached;
    }
    final XmlResourceSession resource = database.beginResourceSession(resName);
    return documentDataToXmlDBNodes.computeIfAbsent(new DocumentData(resource.getResourceConfig().getName(), revision),
        unused -> createXmlDBNode(revision, resource));
  }

  @Override
  public void delete() {
    try {
      final Path databaseFile = database.getDatabaseConfig().getDatabaseFile();
      database.close();
      Databases.removeDatabase(databaseFile);
    } catch (final SirixIOException e) {
      throw new DocumentException(e.getCause());
    }
  }

  @Override
  public void remove(final long documentID) {
    if (documentID >= 0) {
      final String resourceName = database.getResourceName((int) documentID);
      if (resourceName != null) {
        releaseResourceSession(resourceName);
        database.removeResource(resourceName);
      }
    }
  }

  @Override
  public void releaseResourceSession(final String resourceName) {
    closeResourceSession(database.beginResourceSession(requireNonNull(resourceName)));
  }

  /**
   * Releases a session this lookup opened and found nothing to read through.
   *
   * <p>
   * The database hands out one session per resource, so the same object may already serve another
   * reader - a cached document of this collection, a selection at an explicit revision, or a
   * writer. Every such holder keeps a transaction open on it, so an open transaction means the
   * session is still in use and is kept; with none, this lookup was its only user and closing it
   * costs nothing but the reopen a later selection does anyway.
   * </p>
   */
  private void releaseUnusedResourceSession(final XmlResourceSession resource) {
    if (resource.activeTrxCount() == 0) {
      closeResourceSession(resource);
    }
  }

  private void closeResourceSession(final XmlResourceSession resource) {
    final String canonicalName = resource.getResourceConfig().getName();
    documentDataToXmlDBNodes.keySet().removeIf(documentData -> documentData.name.equals(canonicalName));
    instantDocumentDataToXmlDBNodes.keySet().removeIf(documentData -> documentData.name.equals(canonicalName));
    resource.close();
  }

  @Override
  public XmlDBNode getDocument(final int revision) {
    final List<Path> resources = database.listResources();
    if (resources.size() > 1) {
      throw new DocumentException("More than one document stored in database/collection!");
    }
    try {
      final var resourceName = resources.get(0).getFileName().toString();
      return getDocumentInternal(resourceName, revision);
    } catch (final SirixException e) {
      throw new DocumentException(e.getCause());
    }
  }

  /**
   * QRY-801: the revision a selection that names none reads.
   *
   * <p>
   * A refusal releases the session this lookup opened for the question under the same rule as an
   * answer of no document, see {@link #releaseUnusedResourceSession(XmlResourceSession)}, and
   * reaches the caller unchanged.
   * </p>
   */
  private int implicitRevision(final String resourceName, final XmlResourceSession session) {
    try {
      return implicitRevisions.revision(getName(), resourceName, session);
    } catch (final RuntimeException e) {
      releaseUnusedResourceSession(session);
      throw e;
    }
  }

  private XmlDBNode createXmlDBNode(final int revision, final XmlResourceSession resourceSession) {
    try {
      final int version = revision == -1
          ? resourceSession.getMostRecentRevisionNumber()
          : revision;
      final XmlNodeReadOnlyTrx rtx = resourceSession.beginNodeReadOnlyTrx(version);
      return new XmlDBNode(new ThreadSafeXmlReadOnlyTrx(rtx), this);
    } catch (final Exception e) {
      closeResourceSession(resourceSession);
      throw e;
    }
  }

  public XmlDBNode add(final String resourceName, NodeSubtreeParser parser) {
    return add(resourceName, parser, null, null);
  }

  public XmlDBNode add(final String resourceName, final NodeSubtreeParser parser, final String commitMessage,
      final Instant commitTimestamp) {
    try {
      return createResource(parser, resourceName, resourceOptions, commitMessage, commitTimestamp, false);
    } catch (final SirixException e) {
      LOG_WRAPPER.error(e.getMessage(), e);
      return null;
    }
  }

  @Override
  public void importResource(final String resourceName, final NodeSubtreeParser parser, final String commitMessage,
      final Instant commitTimestamp) {
    importResource(resourceName, parser, XmlStoreOptions.ofCommit(commitMessage, commitTimestamp));
  }

  @Override
  public void importResource(final String resourceName, final NodeSubtreeParser parser, final XmlStoreOptions options) {
    createResource(requireNonNull(parser), resourceName, resourceOptions.with(options), options.commitMessage(),
        options.commitTimestamp(), true).getTrx().close();
  }

  @Override
  public XmlDBNode add(NodeSubtreeParser parser) throws DocumentException {
    try {
      return writeUnderFreeName(new int[] {database.listResources().size() + 1}, parser, resourceOptions, false);
    } catch (final SirixException e) {
      LOG_WRAPPER.error(e.getMessage(), e);
      return null;
    }
  }

  /** Store each parser's document as a new resource under the next free automatic name (#1478). */
  @Override
  public void addAll(final List<NodeSubtreeParser> parsers) {
    addAll(parsers, XmlStoreOptions.none());
  }

  @Override
  public void addAll(final List<NodeSubtreeParser> parsers, final XmlStoreOptions options) {
    requireNonNull(parsers);
    for (final NodeSubtreeParser parser : parsers) {
      requireNonNull(parser);
    }
    final XmlResourceOptions created = resourceOptions.with(options);
    final int[] next = {database.listResources().size() + 1};
    for (final NodeSubtreeParser parser : parsers) {
      writeUnderFreeName(next, parser, created, true).getTrx().close();
    }
  }

  /**
   * Store {@code parser}'s document as a new resource named {@code resource<n>} for the first free
   * {@code n >= next[0]}, advancing {@code next[0]} past it (#1478). A name is claimed by creating
   * it, which fails for a name that already exists - even one another caller created a moment ago -
   * so an automatic name never writes into an existing resource.
   */
  private XmlDBNode writeUnderFreeName(final int[] next, final NodeSubtreeParser parser,
      final XmlResourceOptions created, final boolean bulkImport) {
    while (true) {
      final String candidate = "resource" + next[0]++;
      try (var gate = MutationGate.acquireResource(database.getDatabaseConfig().getDatabaseFile(), candidate)) {
        MutationAuthorization.requireStore(getName(), candidate, false);
        if (database.createResource(created.create(candidate, null))) {
          return writeResource(parser, candidate, null, null, bulkImport);
        }
        if (!database.existsResource(candidate)) {
          throw new DocumentException("Could not create resource '%s'", candidate);
        }
      }
    }
  }

  private void prepareResource(final String resourceName, final XmlResourceOptions created,
      final Instant commitTimestamp) {
    MutationAuthorization.requireStore(getName(), resourceName, database.existsResource(resourceName));
    if (!database.createResource(created.create(resourceName, commitTimestamp))) {
      MutationAuthorization.requireStore(getName(), resourceName, true);
    }
  }

  private XmlDBNode createResource(final NodeSubtreeParser parser, final String resourceName,
      final XmlResourceOptions created, final String commitMessage, final Instant commitTimestamp,
      final boolean bulkImport) {
    try (var gate = MutationGate.acquireResource(database.getDatabaseConfig().getDatabaseFile(), resourceName)) {
      prepareResource(resourceName, created, commitTimestamp);
      return writeResource(parser, resourceName, commitMessage, commitTimestamp, bulkImport);
    }
  }

  private XmlDBNode writeResource(NodeSubtreeParser parser, final String resourceName, final String commitMessage,
      final Instant commitTimestamp, final boolean bulkImport) {
    final XmlResourceSession resource = database.beginResourceSession(resourceName);
    final XmlNodeTrx wtx;
    try {
      wtx = bulkImport
          ? resourceOptions.beginImportTrx(resource)
          : resource.beginNodeTrx();
    } catch (final Exception e) {
      closeResourceSession(resource);
      throw e;
    }

    try {
      final NodeSubtreeHandler handler =
          new SubtreeBuilder(this, wtx, InsertPosition.AS_FIRST_CHILD, Collections.emptyList());

      // Make sure the CollectionParser is used.
      if (!(parser instanceof CollectionParser)) {
        parser = new CollectionParser(parser);
      }

      parser.parse(handler);

      wtx.commit(commitMessage, commitTimestamp);

      // Historical caches must use revision-specific readers, never the mutable writer.
      return new XmlDBNode(wtx, this);
    } catch (final Exception e) {
      wtx.close();
      closeResourceSession(resource);
      throw e;
    }
  }

  @Override
  public void close() {
    database.close();
  }

  @Override
  public long getDocumentCount() {
    return database.listResources().size();
  }

  @Override
  public XmlDBNode getDocument() {
    return getDocument(-1);
  }

  @Override
  public XmlDBNode getDocument(final String name, final int revision) {
    return getDocumentInternal(name, revision);
  }

  @Override
  public XmlDBNode getDocument(final String name) {
    return getDocument(name, -1);
  }

  @Override
  public Stream<XmlDBNode> getDocuments() {
    final List<Path> resources = database.listResources();
    final List<XmlDBNode> documents = new ArrayList<>(resources.size());

    resources.forEach(resourcePath -> {
      final String resourceName = resourcePath.getFileName().toString();
      final XmlResourceSession resource = database.beginResourceSession(resourceName);
      final int resolved = implicitRevision(resourceName, resource);
      // Revision 0 is the internal empty state: the resource held no document then.
      if (resolved == 0) {
        releaseUnusedResourceSession(resource);
        return;
      }
      try {
        documents.add(new XmlDBNode(resource.beginNodeReadOnlyTrx(resolved), this));
      } catch (final SirixException e) {
        closeResourceSession(resource);
        throw new DocumentException(e.getCause());
      } catch (final Exception e) {
        closeResourceSession(resource);
        throw e;
      }
    });

    return new ArrayStream<>(documents.toArray(new XmlDBNode[0]));
  }

  private record DocumentData(String name, int revision) {
  }

  private record InstantDocumentData(String name, Instant revision) {
  }
}
