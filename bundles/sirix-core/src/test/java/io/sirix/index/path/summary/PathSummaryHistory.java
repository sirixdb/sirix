package io.sirix.index.path.summary;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.Database;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.axis.DescendantAxis;
import io.sirix.index.path.summary.PathSummaryEditScriptPropertyTest.Op;
import io.sirix.index.path.summary.PathSummaryEditScriptPropertyTest.Position;
import io.sirix.index.path.summary.PathSummaryEditScriptPropertyTest.Records;
import io.sirix.index.path.summary.PathSummaryEditScriptPropertyTest.Step;
import io.sirix.node.NodeKind;
import io.sirix.page.NamePage;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.settings.VersioningType;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-911 for a whole history: one resource, one session, many commits, and after each commit the
 * path summary of every revision so far.
 *
 * <p>
 * The model is a list with one plain map per revision: path text and kind of each named record to
 * the number of records that have it, counted by a walk over the document right before and after
 * the commit. The walk reads names and kinds only and never a path node, so a summary cannot vouch
 * for itself. After each commit the summary of each revision, opened in the process that wrote it,
 * must equal its map, and every link of it must resolve ({@link PathSummaryOracle}); at the end the
 * same holds after the resource is closed and opened again with empty caches.
 */
final class PathSummaryHistory {

  private static final String RESOURCE = "resource";

  /** Two of the names share a hash code, and two differ in their namespace only. */
  private static final QNm[] ELEMENT_NAMES =
      {new QNm("a"), new QNm("b"), new QNm("urn:n0", "n0", "a"), new QNm("Aa"), new QNm("BB")};

  /** Names the steps give records: a dictionary must hold none of them that no record has. */
  private static final List<String> NAMES_OF_STEPS =
      List.of("a", "b", "x", "y", "z", "p", "q", "n0", "n1", "n2", "urn:n0", "k0", "k1", "k2", "Aa", "BB");

  private static final List<NodeKind> XML_DICTIONARIES =
      List.of(NodeKind.ELEMENT, NodeKind.ATTRIBUTE, NodeKind.NAMESPACE, NodeKind.PROCESSING_INSTRUCTION);

  private static final List<NodeKind> JSON_DICTIONARIES = List.of(NodeKind.OBJECT_NAMED_OBJECT);

  /**
   * How a history is stored and read.
   *
   * @param versioning how record pages are versioned
   * @param window how many revisions a record page is restored from at most
   * @param hashes whether rolling hashes are kept
   * @param statistics whether the summary keeps value statistics (JSON only)
   * @param autoCommit after how many changes the writer flushes or commits by itself, 0 for never
   * @param afterAutoCommit what it does then
   * @param readEveryCommit whether all revisions are read after each commit; otherwise only once at
   *        the end, so that no reader has filled a cache while the history was written
   * @param readEveryStep whether the writer's own summary is read after each step. Reading resolves
   *        the name of every path node, so a history that never does it is another history to the
   *        writer. Together with {@code readEveryCommit} the committed revisions are read after each
   *        step, too, while the writer holds changes
   */
  record Setting(VersioningType versioning, int window, boolean hashes, boolean statistics, int autoCommit,
      AfterCommitState afterAutoCommit, boolean readEveryCommit, boolean readEveryStep) {
  }

  /** What the two document models do differently. */
  private interface Model<S extends ResourceSession<R, W>, R extends NodeReadOnlyTrx & NodeCursor, W extends NodeTrx & NodeCursor> {
    void insert(W writer, String document);

    boolean apply(S session, W writer, Step step);
  }

  private PathSummaryHistory() {}

  /**
   * Run a history over an XML document.
   *
   * @param setting how it is stored and read
   * @param document the document of the first revision
   * @param steps the steps after it
   */
  static void runXml(final Setting setting, final String document, final List<Step> steps) {
    final Path directory = PathSummaryEditScriptPropertyTest.temporaryDirectory();
    try {
      Databases.createXmlDatabase(new DatabaseConfiguration(directory));
      new Run<XmlResourceSession, XmlNodeReadOnlyTrx, XmlNodeTrx>(setting, document, steps, new XmlModel()).run(
          () -> Databases.openXmlDatabase(directory));
    } finally {
      PathSummaryEditScriptPropertyTest.discard(directory);
    }
  }

  /** The JSON twin of {@link #runXml}. */
  static void runJson(final Setting setting, final String document, final List<Step> steps) {
    final Path directory = PathSummaryEditScriptPropertyTest.temporaryDirectory();
    try {
      Databases.createJsonDatabase(new DatabaseConfiguration(directory));
      new Run<JsonResourceSession, JsonNodeReadOnlyTrx, JsonNodeTrx>(setting, document, steps, new JsonModel()).run(
          () -> Databases.openJsonDatabase(directory));
    } finally {
      PathSummaryEditScriptPropertyTest.discard(directory);
    }
  }

  private interface Opener<S extends ResourceSession<?, ?>> {
    Database<S> open();
  }

  private static final class Run<S extends ResourceSession<R, W>, R extends NodeReadOnlyTrx & NodeCursor, W extends NodeTrx & NodeCursor> {
    private final Setting setting;
    private final String document;
    private final List<Step> steps;
    private final Model<S, R, W> model;

    /** The paths of each committed revision; revision r is at index r - 1. */
    private final List<Map<String, Long>> revisions = new ArrayList<>();

    /** Summaries that stay open while the history goes on. */
    private final List<PathSummaryReader> held = new ArrayList<>();

    Run(final Setting setting, final String document, final List<Step> steps, final Model<S, R, W> model) {
      this.setting = setting;
      this.document = document;
      this.steps = steps;
      this.model = model;
    }

    void run(final Opener<S> opener) {
      final String history = setting + " " + steps + " on " + document;
      try (final Database<S> database = opener.open()) {
        database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                     .versioningApproach(setting.versioning())
                                                     .buildPathSummary(true)
                                                     .buildPathStatistics(setting.statistics())
                                                     .maxNumberOfRevisionsToRestore(setting.window())
                                                     .hashType(setting.hashes()
                                                         ? HashType.ROLLING
                                                         : HashType.NONE)
                                                     .build());
        write(database, history);
      }
      Databases.getGlobalBufferManager().clearAllCaches();
      try (final Database<S> database = opener.open(); final S session = database.beginResourceSession(RESOURCE)) {
        checkEveryRevision(session, "after the reopen of " + history);
      }
    }

    private void write(final Database<S> database, final String history) {
      S session = database.beginResourceSession(RESOURCE);
      W writer = begin(session);
      try {
        model.insert(writer, document);
        addCommittedRevisions(session);
        commit(session, writer, "after the first commit of " + history);
        for (int i = 0; i < steps.size(); i++) {
          final Step step = steps.get(i);
          final String context = "after step " + i + " " + step + " of " + history;
          switch (step.op()) {
            case FLUSH -> writer.getStorageEngineWriter().asyncFlushStorageEpoch();
            case COMMIT -> commit(session, writer, context);
            case REVERT -> writer.revertTo(1 + step.target() % revisions.size());
            case ROLLBACK -> writer.rollback();
            case REOPEN -> {
              commit(session, writer, context);
              checkAndCloseHeldSummaries(context);
              writer.close();
              session.close();
              session = database.beginResourceSession(RESOURCE);
              writer = begin(session);
            }
            default -> model.apply(session, writer, step);
          }
          addCommittedRevisions(session);
          if (setting.readEveryStep()) {
            checkSummary(writer, writer.getPathSummary(), walk(writer), context);
            if (setting.readEveryCommit()) {
              checkEveryRevision(session, context);
            }
          }
        }
        commit(session, writer, "after the last commit of " + history);
        checkEveryRevision(session, "in the writing process, " + history);
        checkAndCloseHeldSummaries("at the end of " + history);
      } catch (final RuntimeException | Error failure) {
        PathSummaryEditScriptPropertyTest.release(writer, session, failure);
        throw failure;
      }
      writer.close();
      session.close();
    }

    private W begin(final S session) {
      return setting.autoCommit() == 0
          ? session.beginNodeTrx()
          : session.beginNodeTrx(setting.autoCommit(), setting.afterAutoCommit());
    }

    /** The paths of the revisions committed since, some of them by the writer itself. */
    private void addCommittedRevisions(final S session) {
      for (int revision = revisions.size() + 1; revision <= session.getMostRecentRevisionNumber(); revision++) {
        try (final R reader = session.beginNodeReadOnlyTrx(revision)) {
          revisions.add(walk(reader));
        }
      }
    }

    private void commit(final S session, final W writer, final String context) {
      final Map<String, Long> paths = walk(writer);
      final int before = session.getMostRecentRevisionNumber();
      writer.commit();
      addCommittedRevisions(session);
      assertTrue(revisions.size() > before, context + ": no new revision");
      assertEquals(paths, revisions.getLast(), context + ": the committed document's paths");
      if (setting.readEveryCommit()) {
        held.add(session.openPathSummary(revisions.size()));
        checkEveryRevision(session, context);
      }
    }

    /** A summary opened right after its commit still answers the same after all later commits. */
    private void checkAndCloseHeldSummaries(final String context) {
      for (final PathSummaryReader summary : held) {
        final int revision = summary.getRevisionNumber();
        assertEquals(revisions.get(revision - 1), countsOf(summary), "revision " + revision + " held open, " + context);
        summary.close();
      }
      held.clear();
    }

    private void checkEveryRevision(final S session, final String context) {
      for (int revision = 1; revision <= revisions.size(); revision++) {
        final String where = "revision " + revision + " " + context;
        try (final PathSummaryReader summary = session.openPathSummary(revision);
            final R reader = session.beginNodeReadOnlyTrx(revision)) {
          final Map<String, Long> expected = revisions.get(revision - 1);
          assertEquals(expected, walk(reader), where + ": the document's own paths");
          checkSummary(reader, summary, expected, where);
        }
      }
    }

    private static <T extends NodeReadOnlyTrx & NodeCursor> void checkSummary(final T trx,
        final PathSummaryReader summary, final Map<String, Long> expected, final String context) {
      assertEquals(expected, countsOf(summary), context + ": reference counts by path");
      PathSummaryOracle.assertConsistent(trx, summary, true, context);
      assertNameCounts(trx, context);
    }
  }

  /** Each name dictionary counts a name as often as the document's records have it (clause 6). */
  private static <T extends NodeReadOnlyTrx & NodeCursor> void assertNameCounts(final T trx, final String context) {
    final Map<NodeKind, Map<String, Long>> occurrences = new EnumMap<>(NodeKind.class);
    for (final NodeKind dictionary : trx instanceof XmlNodeReadOnlyTrx
        ? XML_DICTIONARIES
        : JSON_DICTIONARIES) {
      occurrences.put(dictionary, new HashMap<>());
    }
    trx.moveToDocumentRoot();
    countNames(trx, occurrences);
    trx.moveToDocumentRoot();
    final StorageEngineReader reader = trx.getStorageEngineReader();
    final NamePage page = reader.getNamePage(reader.getActualRevisionRootPage());
    occurrences.forEach((dictionary, names) -> {
      final Set<String> candidates = new TreeSet<>(names.keySet());
      candidates.addAll(NAMES_OF_STEPS);
      for (final String name : candidates) {
        final int key = page.keyForName(name, dictionary, reader);
        assertEquals(names.getOrDefault(name, 0L).longValue(), page.getCount(key, dictionary, reader),
            context + ": occurrences of '" + name + "' in the dictionary of " + dictionary);
      }
    });
  }

  private static <T extends NodeReadOnlyTrx & NodeCursor> void countNames(final T trx,
      final Map<NodeKind, Map<String, Long>> occurrences) {
    final long key = trx.getNodeKey();
    countNamesOfRecord(trx, occurrences);
    if (trx.getKind() == NodeKind.ELEMENT && trx instanceof XmlNodeReadOnlyTrx xml) {
      for (int i = 0, n = xml.getNamespaceCount(); i < n; i++) {
        assertTrue(xml.moveToNamespace(i));
        countNamesOfRecord(trx, occurrences);
        assertTrue(trx.moveTo(key));
      }
      for (int i = 0, n = xml.getAttributeCount(); i < n; i++) {
        assertTrue(xml.moveToAttribute(i));
        countNamesOfRecord(trx, occurrences);
        assertTrue(trx.moveTo(key));
      }
    }
    if (trx.moveToFirstChild()) {
      do {
        countNames(trx, occurrences);
      } while (trx.moveToRightSibling());
      assertTrue(trx.moveTo(key));
    }
  }

  private static <T extends NodeReadOnlyTrx & NodeCursor> void countNamesOfRecord(final T trx,
      final Map<NodeKind, Map<String, Long>> occurrences) {
    final NodeKind kind = trx.getKind();
    if (kind.isFusedAnyNamed()) {
      occurrences.get(NodeKind.OBJECT_NAMED_OBJECT).merge(trx.getName().getLocalName(), 1L, Long::sum);
    } else if (trx instanceof XmlNodeReadOnlyTrx xml && occurrences.containsKey(kind)) {
      final StorageEngineReader reader = trx.getStorageEngineReader();
      countName(reader, xml.getPrefixKey(), kind, kind, occurrences);
      countName(reader, xml.getLocalNameKey(), kind, kind, occurrences);
      countName(reader, xml.getURIKey(), NodeKind.NAMESPACE, kind, occurrences);
    }
  }

  /** -1 stands for no name; every other key leads to a name. */
  private static void countName(final StorageEngineReader reader, final int key, final NodeKind dictionary,
      final NodeKind recordKind, final Map<NodeKind, Map<String, Long>> occurrences) {
    if (key != -1) {
      final String name = reader.getName(key, dictionary);
      assertNotNull(name, "the name of a " + recordKind + " at " + key);
      occurrences.get(dictionary).merge(name, 1L, Long::sum);
    }
  }

  // ------------------------------------------------------------------ the model

  /** Each path of the document's named records and how many records have it, from a plain walk. */
  static <T extends NodeReadOnlyTrx & NodeCursor> Map<String, Long> walk(final T trx) {
    final Map<String, Long> paths = new TreeMap<>();
    trx.moveToDocumentRoot();
    if (trx.moveToFirstChild()) {
      do {
        walk(trx, "", paths);
      } while (trx.moveToRightSibling());
    }
    trx.moveToDocumentRoot();
    return paths;
  }

  private static <T extends NodeReadOnlyTrx & NodeCursor> void walk(final T trx, final String parent,
      final Map<String, Long> paths) {
    final long key = trx.getNodeKey();
    final NodeKind kind = trx.getKind();
    String path = parent;
    if (kind == NodeKind.ELEMENT || kind == NodeKind.PROCESSING_INSTRUCTION) {
      path = count(parent, kind, trx.getName(), paths);
    } else if (kind.isFusedAnyNamed()) {
      path = count(parent, NodeKind.OBJECT_NAMED_OBJECT, trx.getName(), paths);
    }
    if (kind == NodeKind.ARRAY || kind == NodeKind.OBJECT_NAMED_ARRAY) {
      path = count(path, NodeKind.ARRAY, PathSummaryWriter.ARRAY_PATH_QNM, paths);
    }
    if (kind == NodeKind.ELEMENT && trx instanceof XmlNodeReadOnlyTrx xml) {
      for (int i = 0, n = xml.getNamespaceCount(); i < n; i++) {
        assertTrue(xml.moveToNamespace(i));
        count(path, NodeKind.NAMESPACE, trx.getName(), paths);
        assertTrue(trx.moveTo(key));
      }
      for (int i = 0, n = xml.getAttributeCount(); i < n; i++) {
        assertTrue(xml.moveToAttribute(i));
        count(path, NodeKind.ATTRIBUTE, trx.getName(), paths);
        assertTrue(trx.moveTo(key));
      }
    }
    if (trx.moveToFirstChild()) {
      do {
        walk(trx, path, paths);
      } while (trx.moveToRightSibling());
      assertTrue(trx.moveTo(key));
    }
  }

  private static String count(final String parent, final NodeKind kind, final QNm name, final Map<String, Long> paths) {
    final String path = step(parent, kind, name);
    paths.merge(path, 1L, Long::sum);
    return path;
  }

  private static String step(final String parent, final NodeKind kind, final QNm name) {
    return parent + '/' + kind + " {" + name.getNamespaceURI() + '}' + name.getLocalName();
  }

  /** The same map as {@link #walk}, read from a path summary by its links. */
  private static Map<String, Long> countsOf(final PathSummaryReader summary) {
    final Map<String, Long> paths = new TreeMap<>();
    final Map<Long, String> texts = new TreeMap<>();
    texts.put(0L, "");
    summary.moveToDocumentRoot();
    for (final DescendantAxis axis = new DescendantAxis(summary); axis.hasNext();) {
      final long key = axis.nextLong();
      final String text = step(texts.get(summary.getParentKey()), summary.getPathKind(), summary.getName());
      texts.put(key, text);
      paths.merge(text, summary.getReferences(), (first, second) -> -1L);
    }
    summary.moveToDocumentRoot();
    return paths;
  }

  // ------------------------------------------------------------------ steps that read a revision

  private static int sourceRevision(final ResourceSession<?, ?> session, final Step step) {
    return 1 + step.value() % session.getMostRecentRevisionNumber();
  }

  private static final class XmlModel implements Model<XmlResourceSession, XmlNodeReadOnlyTrx, XmlNodeTrx> {
    @Override
    public void insert(final XmlNodeTrx writer, final String document) {
      writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(document), XmlNodeTrx.Commit.No);
    }

    @Override
    public boolean apply(final XmlResourceSession session, final XmlNodeTrx writer, final Step step) {
      if (step.op() == Op.UPDATE) {
        return update(writer, new Records(writer), step);
      }
      if (step.op() != Op.COPY && step.op() != Op.REPLACE) {
        return PathSummaryEditScriptPropertyTest.applyXml(writer, step, ELEMENT_NAMES);
      }
      try (final XmlNodeReadOnlyTrx source = session.beginNodeReadOnlyTrx(sourceRevision(session, step))) {
        // Texts are left out: next to another text they would merge.
        final Records sources = new Records(source);
        final Records records = new Records(writer);
        return step.op() == Op.COPY
            ? copy(writer, records, source, sources, step)
            : replace(writer, records, source, sources, step);
      }
    }

    private static boolean update(final XmlNodeTrx writer, final Records records, final Step step) {
      final int updated = records.firstFitting(step.target(), index -> switch (records.kind(index)) {
        case TEXT, COMMENT, ATTRIBUTE, PROCESSING_INSTRUCTION -> true;
        default -> false;
      });
      if (updated < 0) {
        return false;
      }
      assertTrue(writer.moveTo(records.key(updated)));
      writer.setValue("u" + step.value());
      return true;
    }

    private static boolean copy(final XmlNodeTrx writer, final Records records, final XmlNodeReadOnlyTrx source,
        final Records sources, final Step step) {
      final Position position = Position.values()[step.position() % Position.values().length];
      final int copied = sources.firstFitting(step.target(), index -> index > 0 && isNamedStructural(sources, index));
      final int anchor = records.firstFitting(step.anchor(), index -> position == Position.FIRST_CHILD
          ? records.kind(index) == NodeKind.ELEMENT
          : index > 0 && PathSummaryEditScriptPropertyTest.isStructural(records.kind(index)));
      if (copied < 0 || anchor < 0) {
        return false;
      }
      assertTrue(source.moveTo(sources.key(copied)));
      assertTrue(writer.moveTo(records.key(anchor)));
      switch (position) {
        case FIRST_CHILD -> writer.copySubtreeAsFirstChild(source);
        case RIGHT_SIBLING -> writer.copySubtreeAsRightSibling(source);
        case LEFT_SIBLING -> writer.copySubtreeAsLeftSibling(source);
      }
      return true;
    }

    private static boolean replace(final XmlNodeTrx writer, final Records records, final XmlNodeReadOnlyTrx source,
        final Records sources, final Step step) {
      final int replaced = records.firstFitting(step.anchor(),
          index -> index > 0 && (isNamedStructural(records, index) || records.kind(index) == NodeKind.ATTRIBUTE));
      if (replaced < 0) {
        return false;
      }
      final long key = records.key(replaced);
      final boolean attribute = records.kind(replaced) == NodeKind.ATTRIBUTE;
      final int copied = sources.firstFitting(step.target(), index -> attribute
          ? sources.kind(index) == NodeKind.ATTRIBUTE
          : index > 0 && isNamedStructural(sources, index));
      if (copied < 0) {
        return false;
      }
      assertTrue(source.moveTo(sources.key(copied)));
      assertTrue(writer.moveTo(key));
      if (attribute && !writer.getName().equals(source.getName())) {
        assertTrue(writer.moveTo(records.parents.get(key)));
        if (PathSummaryEditScriptPropertyTest.hasAttribute(writer, source.getName())) {
          return false;
        }
        assertTrue(writer.moveTo(key));
      }
      writer.replaceNode(source);
      return true;
    }

    private static boolean isNamedStructural(final Records records, final int index) {
      final NodeKind kind = records.kind(index);
      return kind == NodeKind.ELEMENT || kind == NodeKind.PROCESSING_INSTRUCTION;
    }
  }

  private static final class JsonModel implements Model<JsonResourceSession, JsonNodeReadOnlyTrx, JsonNodeTrx> {
    @Override
    public void insert(final JsonNodeTrx writer, final String document) {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document), JsonNodeTrx.Commit.NO);
    }

    @Override
    public boolean apply(final JsonResourceSession session, final JsonNodeTrx writer, final Step step) {
      return switch (step.op()) {
        case COPY -> {
          try (final JsonNodeReadOnlyTrx source = session.beginNodeReadOnlyTrx(sourceRevision(session, step))) {
            yield copy(writer, new Records(writer), source, new Records(source), step);
          }
        }
        case REPLACE -> {
          final Records records = new Records(writer);
          final int replaced = records.firstFitting(step.anchor(),
              index -> PathSummaryEditScriptPropertyTest.isMember(records.kind(index)));
          if (replaced < 0) {
            yield false;
          }
          assertTrue(writer.moveTo(records.key(replaced)));
          writer.replaceObjectRecordValue(PathSummaryEditScriptPropertyTest.memberValue(step.value()));
          yield true;
        }
        case UPDATE -> update(writer, new Records(writer), step);
        default -> PathSummaryEditScriptPropertyTest.applyJson(writer, step);
      };
    }

    private static boolean update(final JsonNodeTrx writer, final Records records, final Step step) {
      final int updated = records.firstFitting(step.target(), index -> switch (records.kind(index)) {
        case OBJECT_NAMED_STRING, STRING_VALUE, OBJECT_NAMED_NUMBER, NUMBER_VALUE, OBJECT_NAMED_BOOLEAN,
            BOOLEAN_VALUE ->
          true;
        default -> false;
      });
      if (updated < 0) {
        return false;
      }
      assertTrue(writer.moveTo(records.key(updated)));
      switch (records.kind(updated)) {
        case OBJECT_NAMED_STRING, STRING_VALUE -> writer.setStringValue("u" + step.value());
        case OBJECT_NAMED_NUMBER, NUMBER_VALUE -> writer.setNumberValue(step.value());
        default -> writer.setBooleanValue(step.value() % 2 == 0);
      }
      return true;
    }

    private static boolean copy(final JsonNodeTrx writer, final Records records, final JsonNodeReadOnlyTrx source,
        final Records sources, final Step step) {
      final Position position = Position.values()[step.position() % Position.values().length];
      final int copied = sources.firstFitting(step.target(), index -> index > 0);
      if (copied < 0) {
        return false;
      }
      assertTrue(source.moveTo(sources.key(copied)));
      final boolean member = PathSummaryEditScriptPropertyTest.isMember(sources.kind(copied));
      final String name = member
          ? source.getName().getLocalName()
          : null;
      final int anchor = records.firstFitting(step.anchor(),
          index -> PathSummaryEditScriptPropertyTest.fitsJson(records, index, position, member)
              && !(member && PathSummaryEditScriptPropertyTest.hasMember(writer,
                  PathSummaryEditScriptPropertyTest.objectOf(records, index, position), name)));
      if (anchor < 0) {
        return false;
      }
      assertTrue(writer.moveTo(records.key(anchor)));
      switch (position) {
        case FIRST_CHILD -> writer.copySubtreeAsFirstChild(source);
        case RIGHT_SIBLING -> writer.copySubtreeAsRightSibling(source);
        case LEFT_SIBLING -> writer.copySubtreeAsLeftSibling(source);
      }
      return true;
    }
  }
}
