/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.crash;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.axis.AbstractTemporalAxis;
import io.sirix.axis.IncludeSelf;
import io.sirix.axis.temporal.AllTimeAxis;
import io.sirix.axis.temporal.FirstAxis;
import io.sirix.axis.temporal.FutureAxis;
import io.sirix.axis.temporal.LastAxis;
import io.sirix.axis.temporal.NextAxis;
import io.sirix.axis.temporal.PastAxis;
import io.sirix.axis.temporal.PreviousAxis;
import io.sirix.backup.BackupManager;
import io.sirix.crash.ModelDocument.Node;
import io.sirix.crash.ModelHistory.Epochs;
import io.sirix.crash.ModelHistory.Revision;
import io.sirix.crash.ModelHistory.Values;
import io.sirix.crash.ModelHistoryConformanceTest.Form;
import io.sirix.diff.DiffDepth;
import io.sirix.diff.DiffFactory;
import io.sirix.diff.DiffFactory.DiffOptimized;
import io.sirix.diff.DiffFactory.DiffType;
import io.sirix.diff.DiffObserver;
import io.sirix.index.IndexType;
import io.sirix.io.StorageType;
import io.sirix.page.ForcedForms;
import io.sirix.page.PageKind;
import io.sirix.page.PageReference;
import io.sirix.page.interfaces.PageFragmentKey;
import io.sirix.service.json.BasicJsonDiff;
import io.sirix.settings.Constants;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-273 for what is done with a store whose pages have both forms in one chain of fragments: every kind of change, then the
 * history of each node, the differences of two revisions, indexes that are built from such pages, and a backup. The model says what
 * must come out.
 *
 * <p>
 * {@code sirix.rowform.histories} and {@code sirix.rowform.firstSeed} as in {@link ModelHistoryConformanceTest}.
 */
@Verifies("FMT-273")
@Isolated
final class MixedFormOperationsConformanceTest {

  private static final String RESOURCE = "resource";
  private static final int HISTORIES = 2 * Integer.getInteger("sirix.rowform.histories", 1);
  private static final long FIRST_SEED = Long.getLong("sirix.rowform.firstSeed", 1);
  private static final int ROUNDS = 3;
  private static final int CHANGES_OF_A_FLUSH = 5;
  /** What the log of a history says for each kind of change that every setting must have, and for two that depend on the seed. */
  private static final List<String> OPERATIONS = List.of("update ", "whole row ", "insert ", "remove ", "move ", "truncate to ", "revert to ");
  private static final List<String> MORE_OPERATIONS = List.of("remove OBJECT ", "rename ", "rollback", "spill");

  private static final Map<String, Integer> COUNTED = new TreeMap<>();

  @TempDir
  Path directory;

  @AfterEach
  void clearGlobalCaches() {
    Databases.clearGlobalCaches();
  }

  @AfterAll
  static void report() {
    System.out.println("MIXED_OPERATIONS seeds=" + FIRST_SEED + ".." + (FIRST_SEED + HISTORIES - 1) + " " + COUNTED);
  }

  private static void count(final String what, final int howOften) {
    COUNTED.merge(what, howOften, Integer::sum);
  }

  static Stream<Arguments> settings() {
    return Stream.of(VersioningType.values()).flatMap(versioning -> IntStream.of(2, 3, 8).mapToObj(window -> Arguments.of(versioning, window)));
  }

  @FunctionalInterface
  private interface Check {
    void check(Path path, JsonResourceSession session, ModelHistory history) throws IOException;
  }

  /** Every kind of change in an order that depends on the seed, with new commits after a truncation and after a revert. */
  private static void write(final Path path, final ModelHistory history, final VersioningType versioning, final int window,
      final long seed) {
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .versioningApproach(versioning)
                                                   .maxNumberOfRevisionsToRestore(window)
                                                   .build());
      try (final JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
        try (final JsonNodeTrx writer = writer(session, window, seed)) {
          history.begin(session, writer);
          for (int round = 0; round < ROUNDS; round++) {
            history.step(writer);
            history.changeWholeRow(writer);
            history.step(writer);
          }
        }
        try (final JsonNodeTrx writer = session.beginNodeTrx()) {
          history.truncate(writer);
        }
        try (final JsonNodeTrx writer = writer(session, window, seed)) {
          for (int round = 0; round < ROUNDS; round++) {
            history.step(writer);
            history.changeWholeRow(writer);
          }
          history.revert(writer);
          history.changeWholeRow(writer);
          history.step(writer);
        }
      }
    }
  }

  private static JsonNodeTrx writer(final JsonResourceSession session, final int window, final long seed) {
    return Epochs.of(window, seed) == Epochs.DATA_FILE
        ? session.beginNodeTrx(CHANGES_OF_A_FLUSH, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH)
        : session.beginNodeTrx();
  }

  private void forEachHistory(final VersioningType versioning, final int window, final Check check) throws IOException {
    int mixed = 0;
    final Map<String, Integer> done = new HashMap<>();
    for (long seed = FIRST_SEED; seed < FIRST_SEED + HISTORIES; seed++) {
      final ModelHistory history = new ModelHistory(3_000_000 + seed, versioning, window, Epochs.of(window, seed), Values.ANY);
      final Path path = directory.resolve("mixed-" + seed);
      try (final ForcedForms _ = Form.MIXED.on(seed)) {
        write(path, history, versioning, window, seed);
        Databases.clearGlobalCaches();
        try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
            final JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
          history.requireEveryRevision(session);
          mixed += chainsOfBothForms(path, session, versioning);
          Databases.clearGlobalCaches();
          check.check(path, session, history);
        }
      } catch (final AssertionError | RuntimeException e) {
        throw new AssertionError(versioning + ", window " + window + ", seed " + seed + ", last steps:\n  " + history.lastSteps() + "\n"
            + e.getMessage(), e);
      }
      for (final String operation : Stream.concat(OPERATIONS.stream(), MORE_OPERATIONS.stream()).toList()) {
        final int found = (int) history.log.stream().filter(line -> line.startsWith(operation)).count();
        done.merge(operation, found, Integer::sum);
        count(versioning + " " + operation.trim(), found);
      }
      count(versioning + " histories", 1);
      Databases.clearGlobalCaches();
      Databases.removeDatabase(path);
    }
    for (final String operation : OPERATIONS) {
      assertTrue(done.get(operation) > 0, () -> "no history has: " + operation);
    }
    assertTrue(versioning == VersioningType.FULL || mixed > 0, "no chain has fragments of both forms");
  }

  /** How many pages, each in one revision, are made of fragments of both forms. */
  private static int chainsOfBothForms(final Path path, final JsonResourceSession session, final VersioningType versioning)
      throws IOException {
    int chains = 0;
    int mixed = 0;
    try (final FileChannel file = FileChannel.open(data(path))) {
      for (int revision = 1; revision <= session.getMostRecentRevisionNumber(); revision++) {
        try (final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
          for (long page = 0; page <= reader.getMaxNodeKey() >> Constants.NDP_NODE_COUNT_EXPONENT; page++) {
            final PageReference reference =
                reader.getStorageEngineReader().getLeafPageReference(page, 0, IndexType.DOCUMENT);
            if (!reference.getPageFragments().isEmpty()) {
              final Set<Boolean> forms = new TreeSet<>();
              forms.add(isOfRows(file, reference.getKey()));
              for (final PageFragmentKey fragment : reference.getPageFragments()) {
                forms.add(isOfRows(file, fragment.key()));
              }
              chains++;
              mixed += forms.size() - 1;
            }
          }
        }
      }
    }
    count(versioning + " chains", chains);
    count(versioning + " chains of both forms", mixed);
    return mixed;
  }

  private static boolean isOfRows(final FileChannel file, final long offset) throws IOException {
    final ByteBuffer kind = ByteBuffer.allocate(1);
    file.read(kind, offset + Integer.BYTES);
    return kind.get(0) != PageKind.KEYVALUELEAFPAGE.getID();
  }

  private static Path data(final Path database) {
    return database.resolve(DatabaseConfiguration.DatabasePaths.DATA.getFile())
                   .resolve(RESOURCE)
                   .resolve(ResourceConfiguration.ResourcePaths.DATA.getPath())
                   .resolve("sirix.data");
  }

  // ----- The history of a node

  /** The revisions that an axis reaches, each with the node as the model has it there. */
  private static List<Integer> reached(final AbstractTemporalAxis<JsonNodeReadOnlyTrx, JsonNodeTrx> axis, final List<Map<Long, Node>> models, final long key) {
    final List<Integer> revisions = new ArrayList<>();
    while (axis.hasNext()) {
      try (final JsonNodeReadOnlyTrx reader = axis.next()) {
        final int revision = reader.getRevisionNumber();
        revisions.add(revision);
        final Node node = models.get(revision).get(key);
        assertTrue(node != null, () -> "revision " + revision + " has no node " + key);
        ModelDocument.requireNode(reader, node);
      }
    }
    return revisions;
  }

  @ParameterizedTest
  @MethodSource("settings")
  void theHistoryOfEachNodeIsThatOfTheModel(final VersioningType versioning, final int window) throws IOException {
    forEachHistory(versioning, window, (_, session, history) -> {
      final List<Map<Long, Node>> models = new ArrayList<>();
      models.add(Map.of());
      final Set<Long> keys = new TreeSet<>();
      for (int revision = 1; revision <= history.newest(); revision++) {
        models.add(Objects.requireNonNull(history.revisions.get(revision)).document.byKey());
        keys.addAll(models.get(revision).keySet());
      }
      final Random random = new Random(history.newest());
      for (final long key : keys) {
        final List<Integer> has = IntStream.rangeClosed(1, history.newest()).filter(r -> models.get(r).containsKey(key)).boxed().toList();
        final int start = has.get(random.nextInt(has.size()));
        try (final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(start)) {
          assertTrue(reader.moveTo(key));
          final String node = "node " + key + " from revision " + start;
          assertEquals(has, reached(new AllTimeAxis<>(session, reader), models, key), () -> "all times of " + node);
          assertEquals(has.stream().filter(r -> r >= start).toList(),
              reached(new FutureAxis<>(session, reader, IncludeSelf.YES), models, key), () -> "future of " + node);
          assertEquals(has.stream().filter(r -> r <= start).toList().reversed(),
              reached(new PastAxis<>(session, reader, IncludeSelf.YES), models, key), () -> "past of " + node);
          assertEquals(has.contains(start + 1)
              ? List.of(start + 1)
              : List.of(), reached(new NextAxis<>(session, reader), models, key), () -> "next of " + node);
          assertEquals(has.contains(start - 1)
              ? List.of(start - 1)
              : List.of(), reached(new PreviousAxis<>(session, reader), models, key), () -> "previous of " + node);
          assertEquals(has.contains(1)
              ? List.of(1)
              : List.of(), reached(new FirstAxis<>(session, reader), models, key), () -> "first of " + node);
          assertEquals(has.contains(history.newest())
              ? List.of(history.newest())
              : List.of(), reached(new LastAxis<>(session, reader), models, key), () -> "last of " + node);
        }
        count(versioning + " node histories", 1);
      }
    });
  }

  // ----- The differences of two revisions

  private record Difference(DiffType type, long newKey, long oldKey) {
  }

  private static List<Difference> differences(final JsonResourceSession session, final int newer, final int older) {
    final List<Difference> differences = new ArrayList<>();
    DiffFactory.invokeJsonDiff(new DiffFactory.Builder<>(session, newer, older, DiffOptimized.NO, Set.of(new DiffObserver() {
      @Override
      public void diffListener(final DiffType type, final long newKey, final long oldKey, final DiffDepth depth) {
        differences.add(new Difference(type, newKey, oldKey));
      }

      @Override
      public void diffDone() {
        // The list is complete when the call returns.
      }
    })));
    return differences;
  }

  /** Every node that only one of the revisions has, or that has another name or value, lies in something that is reported. */
  private static void requireDifferences(final ModelDocument newer, final ModelDocument older, final List<Difference> differences) {
    final Set<Long> ofNew = new TreeSet<>();
    final Set<Long> ofOld = new TreeSet<>();
    for (final Difference difference : differences) {
      if (difference.type() != DiffType.SAME && difference.type() != DiffType.SAMEHASH) {
        ofNew.add(difference.newKey());
        ofOld.add(difference.oldKey());
      }
    }
    final Map<Long, Node> newNodes = newer.byKey();
    final Map<Long, Node> oldNodes = older.byKey();
    newNodes.forEach((key, node) -> {
      final Node before = oldNodes.get(key);
      if (before == null || !Objects.equals(before.value, node.value) || !Objects.equals(before.name, node.name)) {
        assertTrue(isReported(node, ofNew), () -> "not reported as new or changed: " + node + ", before " + before);
      }
    });
    oldNodes.forEach((key, node) -> {
      if (!newNodes.containsKey(key)) {
        assertTrue(isReported(node, ofOld), () -> "not reported as gone: " + node);
      }
    });
    if (newNodes.keySet().equals(oldNodes.keySet()) && newer.root.children.isEmpty()) {
      assertTrue(ofNew.isEmpty(), () -> "reported, and nothing differs: " + differences);
    }
  }

  private static boolean isReported(final Node node, final Set<Long> keys) {
    for (Node at = node; at != null; at = at.parent) {
      if (keys.contains(at.key)) {
        return true;
      }
    }
    return false;
  }

  @ParameterizedTest
  @MethodSource("settings")
  void theDifferencesOfTwoRevisionsAreThoseOfTheModelAndOfASlottedStore(final VersioningType versioning, final int window)
      throws IOException {
    forEachHistory(versioning, window, (path, session, history) -> {
      final long seed = Long.parseLong(path.getFileName().toString().substring("mixed-".length()));
      final Path other = directory.resolve("slotted-" + seed);
      final Map<String, List<Difference>> found = new TreeMap<>();
      final Map<String, String> texts = new TreeMap<>();
      for (int older = 1; older < history.newest(); older++) {
        for (int newer = older + 1; newer <= history.newest(); newer += 1 + older % 3) {
          final List<Difference> differences = differences(session, newer, older);
          requireDifferences(document(history, newer), document(history, older), differences);
          found.put(older + " " + newer, differences);
          texts.put(older + " " + newer, new BasicJsonDiff("db").generateDiff(session, older, newer));
          count(versioning + " diffs", 1);
        }
      }
      writeSlotted(other, versioning, window, seed);
      try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(other);
          final JsonResourceSession slotted = database.beginResourceSession(RESOURCE)) {
        found.forEach((pair, differences) -> {
          final String[] revisions = pair.split(" ");
          final int older = Integer.parseInt(revisions[0]);
          final int newer = Integer.parseInt(revisions[1]);
          assertEquals(differences(slotted, newer, older), differences, () -> "differences of " + pair);
          assertEquals(new BasicJsonDiff("db").generateDiff(slotted, older, newer), texts.get(pair), () -> "text of the differences of " + pair);
        });
      }
      Databases.removeDatabase(other);
    });
  }

  /** The same history once more, in a process-wide choice of its own: the one of the caller is put back afterwards. */
  private static void writeSlotted(final Path path, final VersioningType versioning, final int window, final long seed) {
    try (final ForcedForms _ = ForcedForms.insteadSlotted()) {
      write(path, new ModelHistory(3_000_000 + seed, versioning, window, Epochs.of(window, seed), Values.ANY), versioning, window, seed);
    }
  }

  private static ModelDocument document(final ModelHistory history, final int revision) {
    return Objects.requireNonNull(history.revisions.get(revision)).document;
  }

  // ----- An index that is built later

  @ParameterizedTest
  @MethodSource("settings")
  void indexesThatAreBuiltFromSuchPagesFindWhatTheModelHas(final VersioningType versioning, final int window) throws IOException {
    forEachHistory(versioning, window, (_, session, history) -> {
      try (final JsonNodeTrx writer = session.beginNodeTrx()) {
        history.buildIndexes(session, writer);
        history.requireBuiltIndexes(session);
        for (int round = 0; round < ROUNDS; round++) {
          history.changeSome(writer);
          history.changeWholeRow(writer);
          Databases.clearGlobalCaches();
          history.requireBuiltIndexes(session);
        }
      }
      history.requireEveryRevision(session);
      count(versioning + " indexes built", 4);
    });
  }

  // ----- A backup

  @ParameterizedTest
  @MethodSource("settings")
  void aRestoredBackupHasEveryRevision(final VersioningType versioning, final int window) throws IOException {
    forEachHistory(versioning, window, (path, session, history) -> {
      final Path backup = directory.resolve("backup-" + path.getFileName());
      final Path restored = directory.resolve("restored-" + path.getFileName());
      final List<Revision> kept = new ArrayList<>(history.revisions);
      BackupManager.backupDatabase(path, backup);
      try (final JsonNodeTrx writer = session.beginNodeTrx()) {
        history.changeWholeRow(writer);
      }
      BackupManager.restoreDatabase(backup, restored);
      Databases.clearGlobalCaches();
      try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(restored);
          final JsonResourceSession copy = database.beginResourceSession(RESOURCE)) {
        assertEquals(kept.size() - 1, copy.getMostRecentRevisionNumber());
        for (int revision = 1; revision < kept.size(); revision++) {
          ModelHistory.requireRevision(copy, revision, kept.get(revision));
        }
        // The restored store goes on as the first one did.
        try (final JsonNodeTrx writer = copy.beginNodeTrx()) {
          writer.revertTo(1);
          writer.commit();
        }
        ModelHistory.requireRevision(copy, 1, kept.get(1));
      }
      Databases.removeDatabase(restored);
      Databases.removeDatabase(backup);
      count(versioning + " backups", 1);
    });
  }
}
