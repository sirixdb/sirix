/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node;

import io.brackit.query.jdm.Type;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.Database;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.axis.DescendantAxis;
import io.sirix.axis.IncludeSelf;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.IndexType;
import io.sirix.index.cas.CASFilter;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.io.StorageType;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.settings.VersioningType;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.stream.Stream;

/**
 * A resource whose first revision holds one large subtree between two small neighbours, and the
 * changes that take the subtree away. The texts have no order, so consecutive records go to
 * different leaves of a CAS index.
 */
public final class RemovalStore implements AutoCloseable {

  /** The name for which the power-loss harness puts the files of a crash together. */
  public static final String RESOURCE = "powerloss-resource";

  private static final int TEXT = 90;

  /** The large subtree is one member of an object, or one element. */
  public enum Change {
    REMOVE, REPLACE
  }

  public record Kind(boolean xml, HashType hashes, VersioningType versioning, boolean indexes, boolean deweyIds) {
  }

  /**
   * What one revision holds: every node, and what every index gives for it, in the order of the
   * index.
   */
  public record Content(List<String> nodes, List<String> indexed) {
  }

  private final Kind kind;
  private final Database<? extends ResourceSession<?, ?>> database;
  private final ResourceSession<?, ?> session;

  private RemovalStore(final Path path, final Kind kind) {
    this.kind = kind;
    if (kind.xml) {
      final var opened = Databases.openXmlDatabase(path);
      database = opened;
      session = opened.beginResourceSession(RESOURCE);
    } else {
      final var opened = Databases.openJsonDatabase(path);
      database = opened;
      session = opened.beginResourceSession(RESOURCE);
    }
  }

  /** Opens a store with nothing of it in a cache. */
  public static RemovalStore open(final Path path, final Kind kind) {
    Databases.clearGlobalCaches();
    return new RemovalStore(path, kind);
  }

  /**
   * Creates the store and commits its first revision, with the indexes that {@code kind} asks for.
   */
  public static void create(final Path path, final Kind kind, final int records) {
    final ResourceConfiguration resource = ResourceConfiguration.newBuilder(RESOURCE)
                                                                .storageType(StorageType.FILE_CHANNEL)
                                                                .hashType(kind.hashes)
                                                                .useDeweyIDs(kind.deweyIds)
                                                                .versioningApproach(kind.versioning)
                                                                .build();
    if (kind.xml) {
      Databases.createXmlDatabase(new DatabaseConfiguration(path));
    } else {
      Databases.createJsonDatabase(new DatabaseConfiguration(path));
    }
    try (final var database = kind.xml
        ? Databases.openXmlDatabase(path)
        : Databases.openJsonDatabase(path)) {
      database.createResource(resource);
    }
    try (final RemovalStore store = open(path, kind)) {
      if (kind.xml) {
        final XmlResourceSession xml = (XmlResourceSession) store.session;
        try (final XmlNodeTrx wtx = xml.beginNodeTrx()) {
          wtx.insertSubtreeAsFirstChild(XmlShredder.createStringReader(xml(records)), XmlNodeTrx.Commit.No);
          if (kind.indexes) {
            xml.getWtxIndexController(wtx.getRevisionNumber()).createIndexes(definitions(IndexDef.DbType.XML), wtx);
          }
          wtx.commit();
        }
      } else {
        final JsonResourceSession json = (JsonResourceSession) store.session;
        try (final JsonNodeTrx wtx = json.beginNodeTrx()) {
          wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json(records)), JsonNodeTrx.Commit.NO);
          if (kind.indexes) {
            json.getWtxIndexController(wtx.getRevisionNumber()).createIndexes(definitions(IndexDef.DbType.JSON), wtx);
          }
          wtx.commit();
        }
      }
    }
  }

  private static Set<IndexDef> definitions(final IndexDef.DbType type) {
    return definitions(type, List.of(IndexType.CAS, IndexType.PATH, IndexType.NAME));
  }

  private static Set<IndexDef> definitions(final IndexDef.DbType type, final List<IndexType> indexes) {
    final Set<IndexDef> definitions = new LinkedHashSet<>();
    for (final IndexType index : indexes) {
      definitions.add(switch (index) {
        case CAS -> IndexDefs.createCASIdxDef(false, Type.STR, Set.of(), 0, type);
        case PATH -> IndexDefs.createPathIdxDef(Set.of(), 0, type);
        case NAME -> IndexDefs.createNameIdxDef(0, type);
        default -> throw new IllegalArgumentException("Not created here: " + index);
      });
    }
    return definitions;
  }

  /** Creates indexes over everything the transaction holds, in this order, without a commit. */
  public void createIndexes(final NodeTrx trx, final List<IndexType> indexes) {
    if (trx instanceof final XmlNodeTrx wtx) {
      ((XmlResourceSession) session).getWtxIndexController(wtx.getRevisionNumber())
                                    .createIndexes(definitions(IndexDef.DbType.XML, indexes), wtx);
    } else {
      final JsonNodeTrx wtx = (JsonNodeTrx) trx;
      ((JsonResourceSession) session).getWtxIndexController(wtx.getRevisionNumber())
                                     .createIndexes(definitions(IndexDef.DbType.JSON, indexes), wtx);
    }
  }

  private static String json(final int records) {
    final Random random = new Random(records);
    final StringBuilder text =
        new StringBuilder(records * (TEXT + 30)).append("{\"before\":{\"t\":\"first\"},\"big\":[");
    for (int record = 0; record < records; record++) {
      text.append(record == 0
          ? "{"
          : ",{").append("\"id\":").append(record).append(",\"t\":\"");
      appendText(text, random);
      text.append("\"}");
    }
    return text.append("],\"after\":{\"t\":\"last\"}}").toString();
  }

  private static String xml(final int records) {
    final Random random = new Random(records);
    final StringBuilder text = new StringBuilder(records * (TEXT + 30)).append("<r><before>first</before><big>");
    for (int record = 0; record < records; record++) {
      text.append("<e id=\"").append(record).append("\"><t>");
      appendText(text, random);
      text.append("</t></e>");
    }
    return text.append("</big><after>last</after></r>").toString();
  }

  private static void appendText(final StringBuilder text, final Random random) {
    for (int i = 0; i < TEXT; i++) {
      text.append((char) ('a' + random.nextInt(26)));
    }
  }

  public NodeTrx begin(final AfterCommitState mode) {
    return kind.xml
        ? ((XmlResourceSession) session).beginNodeTrx(mode)
        : ((JsonResourceSession) session).beginNodeTrx(mode);
  }

  /** Takes the large subtree away, without a commit. */
  public void change(final NodeTrx trx, final Change change) {
    if (trx instanceof final XmlNodeTrx wtx) {
      toBig(wtx);
      if (change == Change.REMOVE) {
        wtx.remove();
      } else {
        wtx.replaceNode(XmlShredder.createStringReader("<small>new</small>"));
      }
    } else {
      final JsonNodeTrx wtx = (JsonNodeTrx) trx;
      toBig(wtx);
      if (change == Change.REMOVE) {
        wtx.remove();
      } else {
        wtx.replaceObjectRecordValue(new StringValue("new"));
      }
    }
  }

  private static void toBig(final NodeCursor wtx) {
    wtx.moveToDocumentRoot();
    wtx.moveToFirstChild();
    wtx.moveToFirstChild();
    wtx.moveToRightSibling();
  }

  /** What a transaction reads before its commit. */
  public Content content(final NodeTrx trx) {
    return new Content(nodes((NodeReadOnlyTrx & NodeCursor) trx),
        indexed(session.getWtxIndexController(trx.getRevisionNumber()), trx.getStorageEngineWriter()));
  }

  public Content content(final int revision) {
    try (final NodeReadOnlyTrx rtx = kind.xml
        ? ((XmlResourceSession) session).beginNodeReadOnlyTrx(revision)
        : ((JsonResourceSession) session).beginNodeReadOnlyTrx(revision)) {
      return new Content(nodes((NodeReadOnlyTrx & NodeCursor) rtx),
          indexed(session.getRtxIndexController(revision), rtx.getStorageEngineReader()));
    }
  }

  public int newestRevision() {
    return session.getMostRecentRevisionNumber();
  }

  private static <T extends NodeReadOnlyTrx & NodeCursor> List<String> nodes(final T rtx) {
    final List<String> nodes = new ArrayList<>();
    rtx.moveToDocumentRoot();
    for (final var axis = new DescendantAxis(rtx, IncludeSelf.YES); axis.hasNext();) {
      nodes.add(axis.nextLong() + " " + rtx.getKind() + " " + rtx.getDescendantCount() + " " + rtx.getChildCount() + " "
          + rtx.getHash());
    }
    return nodes;
  }

  private static List<String> indexed(final IndexController<?, ?> controller, final StorageEngineReader reader) {
    final List<String> indexed = new ArrayList<>();
    final Collection<IndexDef> definitions = controller.getIndexes().getIndexDefs();
    for (final IndexDef definition : definitions) {
      final Iterator<NodeReferences> hits = switch (definition.getType()) {
        case CAS -> controller.openCASIndex(reader, definition, (CASFilter) null);
        case PATH -> controller.openPathIndex(reader, definition, null);
        case NAME -> controller.openNameIndex(reader, definition, controller.createNameFilter(Set.of()));
        default -> throw new IllegalStateException("Not created here: " + definition);
      };
      while (hits.hasNext()) {
        indexed.add(definition.getType() + " " + hits.next().getNodeKeys());
      }
    }
    return indexed;
  }

  /**
   * The bytes of the data file up to the last one that is not zero: the file grows in large steps.
   */
  public static long usedBytes(final Path path) {
    try (final Stream<Path> files = Files.walk(path)) {
      long used = 0;
      for (final Path file : files.filter(file -> file.getFileName().toString().equals("sirix.data")).toList()) {
        final byte[] bytes = Files.readAllBytes(file);
        int length = bytes.length;
        while (length > 0 && bytes[length - 1] == 0) {
          length--;
        }
        used += length;
      }
      return used;
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /** The entries that one kind of index gave. */
  public static long entries(final Content content, final IndexType type) {
    return content.indexed.stream().filter(entry -> entry.startsWith(type + " ")).count();
  }

  @Override
  public void close() {
    session.close();
    database.close();
  }
}
