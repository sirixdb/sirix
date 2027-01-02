/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.path.summary;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.Database;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.io.StorageType;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import io.brackit.query.atomic.QNm;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.Tuple;
import net.jqwik.api.lifecycle.AfterProperty;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * TXN-404 for the path summary: a truncation gives revision numbers out again, and the summary of
 * every revision counts the records of the revision that has the number now.
 *
 * <p>
 * The model is a list of rows with names; a revision's summary must hold each name with the number
 * of rows that have it. A history commits, reverts and truncates in one process, by the call of a
 * transaction or by that of a storage writer, and asks for the summaries of any revisions in
 * between, so that some are in memory when their revision goes. In the end every revision is asked
 * in that process and again after the store has been opened anew.
 */
@Verifies("TXN-404")
class PathSummaryAfterTruncationPropertyTest {

  private static final String RESOURCE = "resource";

  private static final int NAMES = 4;

  private enum Op {
    INSERT, REMOVE, ROLLBACK, REVERT, TRUNCATE, TRUNCATE_BY_WRITER, ASK
  }

  /** {@code pick} chooses the names of a row, the row or the revision. */
  record Step(Op op, int pick) {
  }

  record Store(boolean json, VersioningType versioning, StorageType storage, AfterCommitState afterCommit) {
  }

  @AfterProperty
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  @Property(tries = 120)
  void theSummaryOfEveryRevisionCountsWhatItsNumberNamesNow(@ForAll("stores") final Store store,
      @ForAll("steps") final List<Step> steps) throws IOException {
    final Path directory = Files.createTempDirectory("sirix-summary-truncation");
    try {
      new History(directory.resolve("db"), store).run(steps);
    } finally {
      delete(directory);
    }
  }

  @Provide
  Arbitrary<Store> stores() {
    return Combinators.combine(Arbitraries.of(true, false), Arbitraries.of(VersioningType.values()),
        Arbitraries.of(StorageType.FILE_CHANNEL, StorageType.MEMORY_MAPPED),
        Arbitraries.of(AfterCommitState.KEEP_OPEN, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH)).as(Store::new);
  }

  @Provide
  Arbitrary<List<Step>> steps() {
    final Arbitrary<Op> ops =
        Arbitraries.frequency(Tuple.of(6, Op.INSERT), Tuple.of(2, Op.REMOVE), Tuple.of(1, Op.ROLLBACK),
            Tuple.of(1, Op.REVERT), Tuple.of(2, Op.TRUNCATE), Tuple.of(2, Op.TRUNCATE_BY_WRITER), Tuple.of(4, Op.ASK));
    return Combinators.combine(ops, Arbitraries.integers().between(0, 255))
                      .as(Step::new)
                      .list()
                      .ofMinSize(4)
                      .ofMaxSize(24);
  }

  private static void delete(final Path directory) throws IOException {
    try (final Stream<Path> files = Files.walk(directory)) {
      files.sorted((left, right) -> right.compareTo(left)).forEach(file -> {
        try {
          Files.delete(file);
        } catch (final IOException failure) {
          throw new UncheckedIOException(failure);
        }
      });
    }
  }

  /** One resource and what every revision of it has to hold. */
  private static final class History {

    private final Path database;

    private final Store store;

    private final Map<Integer, List<List<String>>> revisions = new TreeMap<>();

    private List<List<String>> rows = new ArrayList<>();

    History(final Path database, final Store store) {
      this.database = database;
      this.store = store;
    }

    void run(final List<Step> steps) {
      create();
      try (final Database<? extends ResourceSession<?, ?>> opened = open();
          final ResourceSession<?, ?> session = opened.beginResourceSession(RESOURCE)) {
        try (final NodeTrx writer = begin(session)) {
          insertRoot(writer);
          commit(session, writer);
        }
        for (int i = 0; i < steps.size(); i++) {
          apply(session, steps.get(i));
          final int newest = session.getMostRecentRevisionNumber();
          assertEquals(revisions.size(), newest, "newest revision after step " + i + " of " + steps);
        }
        askAll(session, "in the process of " + steps);
      }
      Databases.clearGlobalCaches();
      try (final Database<? extends ResourceSession<?, ?>> opened = open();
          final ResourceSession<?, ?> session = opened.beginResourceSession(RESOURCE)) {
        askAll(session, "opened again after " + steps);
      }
    }

    private void apply(final ResourceSession<?, ?> session, final Step step) {
      final int revision = 1 + step.pick() % revisions.size();
      switch (step.op()) {
        case INSERT -> {
          try (final NodeTrx writer = begin(session)) {
            insertRow(writer, step.pick());
            commit(session, writer);
          }
        }
        case REMOVE -> {
          if (!rows.isEmpty()) {
            try (final NodeTrx writer = begin(session)) {
              removeRow(writer, step.pick() % rows.size());
              commit(session, writer);
            }
          }
        }
        case ROLLBACK -> {
          final List<List<String>> before = new ArrayList<>(rows);
          try (final NodeTrx writer = begin(session)) {
            insertRow(writer, step.pick());
            writer.rollback();
          }
          rows = before;
        }
        case REVERT -> {
          try (final NodeTrx writer = begin(session)) {
            writer.revertTo(revision);
            rows = new ArrayList<>(revisions.get(revision));
            commit(session, writer);
          }
        }
        case TRUNCATE -> {
          try (final NodeTrx writer = begin(session)) {
            writer.truncateTo(revision);
          }
          drop(revision);
        }
        case TRUNCATE_BY_WRITER -> {
          try (final StorageEngineWriter writer = session.beginStorageEngineWriter()) {
            writer.truncateTo(revision);
          }
          drop(revision);
        }
        case ASK -> ask(session, revision, step.toString());
      }
    }

    private void drop(final int target) {
      revisions.keySet().removeIf(revision -> revision > target);
      rows = new ArrayList<>(revisions.get(target));
    }

    private void commit(final ResourceSession<?, ?> session, final NodeTrx writer) {
      writer.commit();
      revisions.put(session.getMostRecentRevisionNumber(), new ArrayList<>(rows));
    }

    private void askAll(final ResourceSession<?, ?> session, final String context) {
      for (final int revision : revisions.keySet()) {
        ask(session, revision, context);
      }
    }

    private void ask(final ResourceSession<?, ?> session, final int revision, final String context) {
      final Map<String, Long> expected = new TreeMap<>();
      revisions.get(revision).forEach(row -> row.forEach(name -> expected.merge(name, 1L, Long::sum)));
      final Map<String, Long> counted = new TreeMap<>();
      try (final PathSummaryReader summary = session.openPathSummary(revision)) {
        PathSummaryOracle.assertLinksResolve(summary, true, "revision " + revision + " " + context);
        PathSummaryOracle.snapshot(summary)
                         .values()
                         .stream()
                         .filter(entry -> entry.name() != null && entry.name().getLocalName().startsWith("name"))
                         .forEach(
                             entry -> counted.merge(entry.name().getLocalName(), (long) entry.references(), Long::sum));
      }
      assertEquals(expected, counted, "names of revision " + revision + " " + context);
    }

    private void create() {
      final ResourceConfiguration configuration = ResourceConfiguration.newBuilder(RESOURCE)
                                                                       .storageType(store.storage())
                                                                       .versioningApproach(store.versioning())
                                                                       .maxNumberOfRevisionsToRestore(3)
                                                                       .buildPathSummary(true)
                                                                       .storeChildCount(true)
                                                                       .build();
      if (store.json()) {
        Databases.createJsonDatabase(new DatabaseConfiguration(database));
      } else {
        Databases.createXmlDatabase(new DatabaseConfiguration(database));
      }
      try (final Database<? extends ResourceSession<?, ?>> opened = open()) {
        opened.createResource(configuration);
      }
    }

    private Database<? extends ResourceSession<?, ?>> open() {
      return store.json()
          ? Databases.openJsonDatabase(database)
          : Databases.openXmlDatabase(database);
    }

    private NodeTrx begin(final ResourceSession<?, ?> session) {
      return switch (session) {
        case final JsonResourceSession json -> json.beginNodeTrx(store.afterCommit());
        case final XmlResourceSession xml -> xml.beginNodeTrx(store.afterCommit());
        default -> throw new AssertionError(session);
      };
    }

    private static void insertRoot(final NodeTrx writer) {
      if (writer instanceof final JsonNodeTrx json) {
        json.insertArrayAsFirstChild();
      } else {
        ((XmlNodeTrx) writer).insertElementAsFirstChild(new QNm("rows"));
      }
    }

    /** A new first row with one name for every bit of {@code pick}, or with one name if none is set. */
    private void insertRow(final NodeTrx writer, final int pick) {
      final List<String> names = new ArrayList<>(NAMES);
      for (int name = 0; name < NAMES; name++) {
        if ((pick & 1 << name) != 0) {
          names.add("name" + name);
        }
      }
      if (names.isEmpty()) {
        names.add("name0");
      }
      toRoot(writer);
      if (writer instanceof final JsonNodeTrx json) {
        json.insertObjectAsFirstChild();
        final long row = json.getNodeKey();
        for (final String name : names) {
          json.moveTo(row);
          json.insertObjectRecordAsFirstChild(name, new StringValue("value"));
        }
      } else {
        final XmlNodeTrx xml = (XmlNodeTrx) writer;
        xml.insertElementAsFirstChild(new QNm("row"));
        final long row = xml.getNodeKey();
        for (final String name : names) {
          xml.moveTo(row);
          xml.insertElementAsFirstChild(new QNm(name));
        }
      }
      rows.addFirst(names);
    }

    private void removeRow(final NodeTrx writer, final int index) {
      final NodeCursor cursor = toRoot(writer);
      cursor.moveToFirstChild();
      for (int i = 0; i < index; i++) {
        cursor.moveToRightSibling();
      }
      if (writer instanceof final JsonNodeTrx json) {
        json.remove();
      } else {
        ((XmlNodeTrx) writer).remove();
      }
      rows.remove(index);
    }

    private static NodeCursor toRoot(final NodeTrx writer) {
      final NodeCursor cursor = (NodeCursor) writer;
      cursor.moveToDocumentRoot();
      cursor.moveToFirstChild();
      return cursor;
    }
  }
}
