package io.sirix.access.trx.node;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.page.NodeStorageEngineReader;
import io.sirix.api.Database;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.cache.IndexLogKey;
import io.sirix.index.IndexType;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.settings.Constants;
import io.sirix.settings.StringCompressionType;
import io.sirix.settings.VersioningType;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/**
 * A store with one container whose children fill several record pages, as JSON or as XML: what the
 * tests of cursor movement (JAPI-105, JAPI-121) move over. The JSON document is an array of numbers
 * and strings, the XML document an element with one element per child, each around a text.
 */
public final class CursorStore implements AutoCloseable {

  /** The two kinds of document a cursor reads. */
  public enum Format {
    JSON, XML
  }

  /** Node keys per record page. */
  public static final int PAGE_SPAN = 1 << Constants.NDP_NODE_COUNT_EXPONENT;

  private static final String RESOURCE = "cursors";

  private final Format format;
  private final Database<?> database;
  private final ResourceSession<? extends NodeReadOnlyTrx, ? extends NodeTrx> session;
  private final long databaseId;

  private CursorStore(final Format format, final Database<?> database,
      final ResourceSession<? extends NodeReadOnlyTrx, ? extends NodeTrx> session) {
    this.format = format;
    this.database = database;
    this.session = session;
    this.databaseId = session.getResourceConfig().getDatabaseId();
  }

  /** Create a store and commit a document with the given number of children as revision 1. */
  public static CursorStore create(final Path directory, final Format format, final VersioningType versioning,
      final int children) {
    return create(directory, format, versioning, children, false);
  }

  /** As above, with or without DeweyIDs. */
  public static CursorStore create(final Path directory, final Format format, final VersioningType versioning,
      final int children, final boolean deweyIds) {
    return create(directory, format, versioning, children, deweyIds, StringCompressionType.NONE);
  }

  /** As above, with strings compressed or not. */
  public static CursorStore create(final Path directory, final Format format, final VersioningType versioning,
      final int children, final boolean deweyIds, final StringCompressionType compression) {
    final Path file = directory.resolve(format.name().toLowerCase(Locale.ROOT));
    final ResourceConfiguration config = ResourceConfiguration.newBuilder(RESOURCE)
                                                              .versioningApproach(versioning)
                                                              .maxNumberOfRevisionsToRestore(3)
                                                              .useDeweyIDs(deweyIds)
                                                              .stringCompressionType(compression)
                                                              .build();
    final StringBuilder document = new StringBuilder(children * 12);
    if (format == Format.JSON) {
      for (int i = 0; i < children; i++) {
        document.append(i == 0
            ? '['
            : ',');
        if (i % 3 == 0) {
          document.append('"').append(textOf(i)).append('"');
        } else {
          document.append(i);
        }
      }
      return ofJson(file, config, document.append(']').toString());
    }
    document.append("<r>");
    for (int i = 0; i < children; i++) {
      document.append("<e>").append(textOf(i)).append("</e>");
    }
    return ofXml(file, config, document.append("</r>").toString());
  }

  /** A store with an XML document of the caller's, with strings compressed in their pages or not. */
  public static CursorStore createXml(final Path directory, final VersioningType versioning,
      final StringCompressionType strings, final String document) {
    return ofXml(directory.resolve("document"), documentConfig(versioning, strings), document);
  }

  private static ResourceConfiguration documentConfig(final VersioningType versioning,
      final StringCompressionType strings) {
    return ResourceConfiguration.newBuilder(RESOURCE)
                                .versioningApproach(versioning)
                                .maxNumberOfRevisionsToRestore(3)
                                .stringCompressionType(strings)
                                .build();
  }

  private static CursorStore ofXml(final Path file, final ResourceConfiguration config, final String document) {
    Databases.createXmlDatabase(new DatabaseConfiguration(file));
    final Database<XmlResourceSession> database = Databases.openXmlDatabase(file);
    database.createResource(config);
    final XmlResourceSession session = database.beginResourceSession(RESOURCE);
    try (XmlNodeTrx writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(document));
    }
    return new CursorStore(Format.XML, database, session);
  }

  /** A store with a JSON document of the caller's. */
  public static CursorStore createJson(final Path directory, final VersioningType versioning, final String document) {
    return createJson(directory, versioning, StringCompressionType.NONE, document);
  }

  /** As above, with strings compressed in their pages or not. */
  public static CursorStore createJson(final Path directory, final VersioningType versioning,
      final StringCompressionType strings, final String document) {
    return ofJson(directory.resolve("document"), documentConfig(versioning, strings), document);
  }

  private static CursorStore ofJson(final Path file, final ResourceConfiguration config, final String document) {
    Databases.createJsonDatabase(new DatabaseConfiguration(file));
    final Database<JsonResourceSession> database = Databases.openJsonDatabase(file);
    database.createResource(config);
    final JsonResourceSession session = database.beginResourceSession(RESOURCE);
    try (JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document));
    }
    return new CursorStore(Format.JSON, database, session);
  }

  public static String textOf(final int child) {
    return "text " + child;
  }

  /** A text like many others and long enough that a store which compresses strings compresses it. */
  public static String longTextOf(final int child) {
    return "tenant/region/common-prefix/common-prefix/common-prefix/metric/" + child + "/common-suffix";
  }

  public Format format() {
    return format;
  }

  /** A storage engine reader of the latest revision without a cursor: it has read no record yet. */
  public NodeStorageEngineReader engineReader() {
    return (NodeStorageEngineReader) session.beginStorageEngineReader();
  }

  /** A read-only cursor on the latest revision. */
  public NodeCursor reader() {
    return (NodeCursor) session.beginNodeReadOnlyTrx();
  }

  public NodeCursor reader(final int revision) {
    return (NodeCursor) session.beginNodeReadOnlyTrx(revision);
  }

  /** A write cursor; {@link #transaction} is its other face. */
  public NodeCursor writer() {
    return (NodeCursor) session.beginNodeTrx();
  }

  /** A write cursor whose transaction flushes by itself after that many changes. */
  public NodeCursor writerFlushingEvery(final int changes) {
    return (NodeCursor) session.beginNodeTrx(changes, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH);
  }

  /** The transaction behind a cursor. */
  public static NodeReadOnlyTrx transaction(final NodeCursor cursor) {
    return (NodeReadOnlyTrx) cursor;
  }

  public static void commit(final NodeCursor writer) {
    ((NodeTrx) writer).commit();
  }

  /** Remove the node a write cursor stands on, with its descendants. */
  public void remove(final NodeCursor writer) {
    if (format == Format.JSON) {
      ((JsonNodeTrx) writer).remove();
    } else {
      ((XmlNodeTrx) writer).remove();
    }
  }

  public int latestRevision() {
    return session.getMostRecentRevisionNumber();
  }

  public long databaseId() {
    return databaseId;
  }

  /** Every node key the latest revision holds, in document order of the container's children. */
  public long[] keys() {
    final NodeCursor reader = reader();
    try (NodeReadOnlyTrx transaction = transaction(reader)) {
      final List<Long> keys = new ArrayList<>();
      reader.moveToDocumentRoot();
      while (reader.hasFirstChild() || reader.hasRightSibling() || reader.getNodeKey() != 0) {
        keys.add(reader.getNodeKey());
        if (reader.moveToFirstChild()) {
          continue;
        }
        while (!reader.hasRightSibling() && reader.moveToParent()) {
          if (reader.getNodeKey() == 0) {
            return toArray(keys);
          }
        }
        reader.moveToRightSibling();
      }
      return toArray(keys);
    }
  }

  private static long[] toArray(final List<Long> keys) {
    return keys.stream().mapToLong(Long::longValue).toArray();
  }

  /** Change the value of a leaf in a write transaction whose cursor may stand anywhere. */
  public void setText(final NodeCursor writer, final long leafKey, final String text) {
    if (!writer.moveTo(leafKey)) {
      throw new IllegalStateException("no leaf " + leafKey);
    }
    if (format == Format.JSON) {
      ((JsonNodeTrx) writer).setStringValue(text);
    } else {
      ((XmlNodeTrx) writer).setValue(text);
    }
  }

  /**
   * Insert a child with a text behind another child of the container. The cursor stands on the leaf
   * that holds the text afterwards.
   */
  public void insertTextAfter(final NodeCursor writer, final long childKey, final String text) {
    if (!writer.moveTo(childKey)) {
      throw new IllegalStateException("no child " + childKey);
    }
    if (format == Format.JSON) {
      ((JsonNodeTrx) writer).insertStringValueAsRightSibling(text);
    } else {
      ((XmlNodeTrx) writer).insertElementAsRightSibling(new QNm("e")).insertTextAsFirstChild(text);
    }
  }

  /** Whether the record a cursor stands on is a leaf that {@link #setText} can change. */
  public boolean onTextLeaf(final NodeCursor cursor) {
    return format == Format.JSON
        ? ((JsonNodeReadOnlyTrx) cursor).isStringValue()
        : ((XmlNodeReadOnlyTrx) cursor).isText();
  }

  /** Everything a caller can read about the record a cursor stands on. */
  public List<Object> recordAt(final NodeCursor cursor) {
    final List<Object> fieldValues = new ArrayList<>(8);
    fieldValues.add(cursor.getNodeKey());
    fieldValues.add(cursor.getKind());
    fieldValues.add(cursor.getParentKey());
    fieldValues.add(cursor.getLeftSiblingKey());
    fieldValues.add(cursor.getRightSiblingKey());
    fieldValues.add(cursor.getFirstChildKey());
    if (cursor instanceof JsonNodeReadOnlyTrx json) {
      if (json.isStringValue()) {
        fieldValues.add(json.getValue());
      } else if (json.isNumberValue()) {
        fieldValues.add(json.getNumberValue());
      }
    } else if (cursor instanceof XmlNodeReadOnlyTrx xml) {
      fieldValues.add(xml.isText()
          ? xml.getValue()
          : String.valueOf(xml.getName()));
    }
    return fieldValues;
  }

  /**
   * The page a fresh reader of the same revision finds for a key: the instance every reader of that
   * revision shares while it is cached. No guard is left on it.
   */
  public KeyValueLeafPage pageOf(final NodeCursor cursor, final long nodeKey) {
    try (NodeReadOnlyTrx probe = transaction(reader(transaction(cursor).getRevisionNumber()))) {
      final var engine = (NodeStorageEngineReader) probe.getStorageEngineReader();
      return (KeyValueLeafPage) engine.getRecordPage(new IndexLogKey(IndexType.DOCUMENT,
          nodeKey >> Constants.NDP_NODE_COUNT_EXPONENT, -1, engine.getRevisionNumber())).page();
    }
  }

  /** Drop everything the buffer manager caches for this store, as an invalidation does. */
  public void evictEverything() {
    Databases.clearCachesForDatabase(databaseId());
  }

  /** Close the session under whatever cursors are open on it; closing the store later is fine. */
  public void closeSession() {
    session.close();
  }

  @Override
  public void close() {
    session.close();
    Databases.clearCachesForDatabase(databaseId);
    database.close();
  }
}
