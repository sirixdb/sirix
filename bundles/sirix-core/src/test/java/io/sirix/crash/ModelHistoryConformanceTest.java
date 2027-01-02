/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.crash;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.crash.ModelHistory.Epochs;
import io.sirix.crash.ModelHistory.Revision;
import io.sirix.crash.ModelHistory.Values;
import io.sirix.io.StorageType;
import io.sirix.page.RowPageStoreCheck;
import io.sirix.page.ForcedForms;
import io.sirix.settings.StringCompressionType;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.jspecify.annotations.Nullable;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-273: no committed record is lost or changed. Random histories run against a model outside the
 * store; every revision is read back completely after every commit with empty caches, through the cursor
 * and through every declared index, and after a power loss at every write and every sync.
 *
 * <p>
 * The property {@code sirix.rowform.histories} gives the number of seeds per setting, 1 by default, and
 * {@code sirix.rowform.firstSeed} the first of them.
 */
@Verifies("FMT-273")
@Isolated
final class ModelHistoryConformanceTest {

  private static final String RESOURCE = "resource";
  private static final int HISTORIES = Integer.getInteger("sirix.rowform.histories", 1);
  private static final long FIRST_SEED = Long.getLong("sirix.rowform.firstSeed", 1);
  private static final int STEPS = 10;
  private static final int CHANGES_OF_A_FLUSH = 5;

  private static final Covered COVERED = new Covered();

  /** In which form the pages of a document are stored: as FMT-265 says, or as the test says. */
  enum Form {
    WRITER, SLOTTED, ROWS, MIXED;

    ForcedForms on(final long seed) {
      return switch (this) {
        case WRITER -> ForcedForms.counted();
        case SLOTTED -> ForcedForms.slotted();
        case ROWS -> ForcedForms.rows();
        case MIXED -> ForcedForms.on((pageKey, revision) -> asRows(seed, pageKey, revision));
      };
    }

    /**
     * The first boolean of a {@link Random} is the same for thousands of seeds side by side, so a page would have one form
     * in all its revisions. The seed of a {@link SplittableRandom} is mixed first.
     */
    static boolean asRows(final long seed, final long pageKey, final long revision) {
      return new SplittableRandom(31 * (31 * seed + pageKey) + revision).nextBoolean();
    }
  }

  @TempDir
  Path directory;

  @AfterEach
  void clearGlobalCaches() {
    Databases.clearGlobalCaches();
  }

  /** What a run has covered: the numbers that FMT-273 asks to be reported. */
  @AfterAll
  static void report() {
    System.out.println("MODEL_HISTORIES seeds=" + FIRST_SEED + ".." + (FIRST_SEED + HISTORIES - 1) + " histories="
        + COVERED.histories + " chains=" + COVERED.chains + " chainsOfBothForms=" + COVERED.chainsOfBothForms + " revisions=" + COVERED.revisions + " crashes=" + COVERED.crashes + " revisionsRead="
        + ModelHistory.REVISIONS_READ + " rowPages=" + ForcedForms.rowPages() + " slottedPages="
        + ForcedForms.slottedPages() + " rowPagesOfCompressedTexts=" + ForcedForms.rowPagesOfCompressedTexts() + " packedColumns=" + ForcedForms.packedColumns() + " declined=" + ForcedForms.declined());
  }

  /** Without this the histories say nothing about fragments of both forms in one chain. */
  @Test
  void aPageChangesItsFormFromRevisionToRevision() {
    final int pages = 4;
    final int revisions = 12;
    int rows = 0;
    int withOneForm = 0;
    for (long seed = 1; seed <= 100; seed++) {
      for (int page = 0; page < pages; page++) {
        int here = 0;
        for (int revision = 1; revision <= revisions; revision++) {
          here += Form.asRows(seed, page, revision)
              ? 1
              : 0;
        }
        rows += here;
        withOneForm += here == 0 || here == revisions
            ? 1
            : 0;
      }
    }
    final int all = 100 * pages * revisions;
    assertTrue(rows > all * 45 / 100 && rows < all * 55 / 100, rows + " of " + all + " as rows");
    assertTrue(withOneForm < 4, withOneForm + " pages have one form in all revisions");
  }

  static Stream<Arguments> settings() {
    final List<Arguments> settings = new ArrayList<>();
    for (final VersioningType versioning : VersioningType.values()) {
      for (final int window : new int[] {1, 2, 3, 8}) {
        settings.add(Arguments.of(versioning, window, Form.WRITER, Values.ANY));
        settings.add(Arguments.of(versioning, window, Form.SLOTTED, Values.ANY));
        settings.add(Arguments.of(versioning, window, window % 2 == 0
            ? Form.MIXED
            : Form.ROWS, Values.ANY));
        settings.add(Arguments.of(versioning, window, window % 2 == 0
            ? Form.WRITER
            : Form.MIXED, Values.PACKED));
        settings.add(Arguments.of(versioning, window, window % 2 == 0
            ? Form.WRITER
            : Form.ROWS, Values.WORDS));
      }
    }
    return settings.stream();
  }

  /**
   * A transaction that writes its pages at the commit or that a history has spill them, or one that also writes them
   * into the data file after every few changes. Both may change the same pages again.
   */
  private static JsonNodeTrx writer(final JsonResourceSession session, final long seed) {
    return Epochs.of(session.getResourceConfig().maxNumberOfRevisionsToRestore, seed) == Epochs.DATA_FILE
        ? session.beginNodeTrx(CHANGES_OF_A_FLUSH, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH)
        : session.beginNodeTrx();
  }

  private static Database<JsonResourceSession> create(final Path path, final VersioningType versioning,
      final int window, final Values values) {
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    final Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
    database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                 .storageType(StorageType.FILE_CHANNEL)
                                                 .versioningApproach(versioning)
                                                 .maxNumberOfRevisionsToRestore(window)
                                                 .stringCompressionType(values == Values.WORDS
                                                     ? StringCompressionType.FSST
                                                     : StringCompressionType.NONE)
                                                 .build());
    return database;
  }

  private static final class Covered {
    int histories;
    int revisions;
    int crashes;
    int chains;
    int chainsOfBothForms;

    void add(final ModelHistory history) {
      histories++;
      revisions += history.newest();
    }

    void addChains(final Path path) throws IOException {
      Databases.clearGlobalCaches();
      try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
          final JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
        final FragmentChains found = FragmentChains.of(path, RESOURCE, session);
        chains += found.all();
        chainsOfBothForms += found.ofBothForms();
      }
      Databases.clearGlobalCaches();
    }
  }

  /** The first difference ends the run with all that is needed to repeat it. */
  private static AssertionError failure(final String setting, final ModelHistory history, final Throwable cause) {
    return new AssertionError(setting + ", last steps:\n  " + history.lastSteps() + "\n" + cause.getMessage(), cause);
  }

  @ParameterizedTest
  @MethodSource("settings")
  void everyRevisionIsReadBackAfterEveryCommitAndReopen(final VersioningType versioning, final int window,
      final Form form, final Values values) throws IOException {
    for (long seed = FIRST_SEED; seed < FIRST_SEED + HISTORIES; seed++) {
      final ModelHistory history = new ModelHistory(seed, versioning, window, Epochs.of(window, seed), values);
      final Path path = directory.resolve("reopened-" + seed);
      try (final ForcedForms _ = form.on(seed).countingPacked(values == Values.PACKED)) {
        try (final Database<JsonResourceSession> database = create(path, versioning, window, values);
            final JsonResourceSession session = database.beginResourceSession(RESOURCE);
            final JsonNodeTrx writer = writer(session, seed)) {
          history.begin(session, writer);
        }
        requireStore(path, history);
        final Random random = new Random(-seed);
        for (int step = 0; step < STEPS; step++) {
          final boolean truncate = random.nextInt(8) == 0;
          Databases.clearGlobalCaches();
          try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
              final JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
            if (truncate) {
              // What the session keeps of the dropped revisions must not reach the ones that follow.
              history.requireEveryRevision(session);
              try (final JsonNodeTrx writer = session.beginNodeTrx()) {
                history.truncate(writer);
              }
            }
            try (final JsonNodeTrx writer = writer(session, seed)) {
              history.step(writer);
            }
            history.requireEveryRevision(session);
          }
          requireStore(path, history);
        }
        requireRowFormOfEveryPage(path, values);
        COVERED.addChains(path);
      } catch (final AssertionError | RuntimeException e) {
        throw failure(versioning + ", window " + window + ", " + form + ", " + values + ", seed " + seed + ", reopened", history, e);
      }
      Databases.removeDatabase(path);
      COVERED.add(history);
    }
  }

  /** One writer makes the whole history; each commit is read from a copy of the files as they were then. */
  @ParameterizedTest
  @MethodSource("settings")
  void everyRevisionIsReadBackFromTheFilesOfEachCommit(final VersioningType versioning, final int window,
      final Form form, final Values values) throws IOException {
    for (long seed = FIRST_SEED; seed < FIRST_SEED + HISTORIES; seed++) {
      final ModelHistory history = new ModelHistory(1_000_000 + seed, versioning, window, Epochs.of(window, seed), values);
      final Path path = directory.resolve("kept-" + seed);
      final List<List<@Nullable Revision>> stored = new ArrayList<>();
      try (final ForcedForms _ = form.on(seed).countingPacked(values == Values.PACKED)) {
        try (final Database<JsonResourceSession> database = create(path, versioning, window, values);
            final JsonResourceSession session = database.beginResourceSession(RESOURCE);
            final JsonNodeTrx writer = writer(session, seed)) {
          history.begin(session, writer);
          for (int step = 0; step < STEPS; step++) {
            history.step(writer);
            stored.add(new ArrayList<>(history.revisions));
            copy(path, directory.resolve("copy-" + step));
          }
          history.requireEveryRevision(session);
        }
        for (int step = 0; step < STEPS; step++) {
          final Path copy = directory.resolve("copy-" + step);
          requireRevisions(copy, List.of(stored.get(step)));
          Databases.clearGlobalCaches();
          Databases.removeDatabase(copy);
        }
        requireRowFormOfEveryPage(path, values);
        COVERED.addChains(path);
      } catch (final AssertionError | RuntimeException e) {
        throw failure(versioning + ", window " + window + ", " + form + ", " + values + ", seed " + seed + ", one writer", history, e);
      }
      Databases.removeDatabase(path);
      COVERED.add(history);
    }
  }

  @ParameterizedTest
  @MethodSource("crashSettings")
  void aPowerLossLosesNoCommittedRevision(final VersioningType versioning, final Form form, final Values values)
      throws IOException {
    for (long seed = FIRST_SEED; seed < FIRST_SEED + HISTORIES; seed++) {
      crash(versioning, 1 + (int) (seed + versioning.ordinal()) % 4, form, values, seed);
    }
  }

  static Stream<Arguments> crashSettings() {
    return Stream.of(VersioningType.values())
                 .flatMap(versioning -> Stream.of(
                     Stream.of(Form.values()).map(form -> Arguments.of(versioning, form, Values.ANY)),
                     Stream.of(Form.WRITER, Form.MIXED).map(form -> Arguments.of(versioning, form, Values.PACKED)),
                     Stream.of(Form.WRITER, Form.ROWS).map(form -> Arguments.of(versioning, form, Values.WORDS))))
                 .flatMap(settings -> settings);
  }

  private void crash(final VersioningType versioning, final int window, final Form form, final Values values,
      final long seed) throws IOException {
    final ModelHistory history = new ModelHistory(2_000_000 + seed, versioning, window, Epochs.of(window, seed), values);
    final Path path = directory.resolve("recorded-" + seed);
    final PowerLossRecorder recorder = new PowerLossRecorder();
    final List<List<@Nullable Revision>> stored = new ArrayList<>();
    final int first = HISTORIES == 1
        ? STEPS - 2
        : 0;
    String where = "while recording";
    PowerLossRecordingStorage.install(path, recorder);
    try (final ForcedForms _ = form.on(seed).countingPacked(values == Values.PACKED)) {
      try (final Database<JsonResourceSession> database = create(path, versioning, window, values);
          final JsonResourceSession session = database.beginResourceSession(RESOURCE);
          final JsonNodeTrx writer = writer(session, seed)) {
        history.begin(session, writer);
        // A rollback writes nothing, so a history whose recorded steps are rollbacks goes on until it writes.
        boolean written = false;
        for (int step = 0; step < STEPS || !written; step++) {
          final int newest = history.newest();
          if (step >= first) {
            stored.add(new ArrayList<>(history.revisions));
            recorder.mark("step " + step, history.newest());
          }
          if (step == STEPS - 1 && seed % 2 == 0) {
            history.truncate(writer);
            if (history.newest() == newest) {
              // Nothing was removed, so the history goes on, and after a truncation only a rollback lets it (TXN-404).
              writer.rollback();
            }
          } else {
            history.step(writer);
          }
          written |= step >= first && history.newest() != newest;
        }
        stored.add(new ArrayList<>(history.revisions));
        recorder.mark("end", history.newest());
      } finally {
        PowerLossRecordingStorage.uninstall();
      }
      final List<PowerLossRecorder.Op> ops = recorder.snapshotOps();
      final List<PowerLossRecorder.Milestone> marks = recorder.snapshotMilestones();
      int state = 0;
      for (int step = 0; step + 1 < marks.size(); step++) {
        final long start = marks.get(step).lastSeqInclusive();
        for (long instant = start + 1; instant <= marks.get(step + 1).lastSeqInclusive(); instant++) {
          for (final boolean applied : new boolean[] {false, true}) {
            where = marks.get(step).name() + ", power loss at operation " + (instant - start) + ", writes in flight "
                + (applied
                    ? "applied"
                    : "lost");
            final Path crashed = directory.resolve("state-" + state++);
            materialize(path, crashed, ops, start, instant, applied);
            requireRevisions(crashed, List.of(stored.get(step), stored.get(step + 1)));
            Databases.clearGlobalCaches();
            Databases.removeDatabase(crashed);
          }
        }
      }
      assertTrue(state > 10, "only " + state + " crashes");
      COVERED.crashes += state;
      COVERED.addChains(path);
    } catch (final AssertionError | RuntimeException e) {
      throw failure(versioning + ", window " + window + ", " + form + ", " + values + ", seed " + seed + ", " + where, history, e);
    }
    Databases.removeDatabase(path);
    COVERED.add(history);
  }

  private static void materialize(final Path recorded, final Path crashed, final List<PowerLossRecorder.Op> ops,
      final long start, final long instant, final boolean applied) throws IOException {
    final Set<Long> inFlight = new HashSet<>();
    if (applied) {
      for (final PowerLossRecorder.Op op : ops) {
        if (op.seq > start && op.seq <= instant) {
          inFlight.add(op.seq);
        }
      }
    }
    copy(recorded, crashed);
    final Path data = resource(crashed).resolve(ResourceConfiguration.ResourcePaths.DATA.getPath());
    Files.write(data.resolve("sirix.data"),
        CrashStateMaterializer.materialize(ops, PowerLossRecorder.TargetFile.DATA, instant, inFlight, Map.of()));
    Files.write(data.resolve("sirix.revisions"),
        CrashStateMaterializer.materialize(ops, PowerLossRecorder.TargetFile.REVISIONS, instant, inFlight, Map.of()));
  }

  /** A stored page does not hold its symbol table, so one with compressed texts cannot be encoded again on its own. */
  private static void requireRowFormOfEveryPage(final Path path, final Values values) {
    if (values != Values.WORDS) {
      RowPageStoreCheck.requireEveryPage(resource(path));
    }
  }

  private static void requireStore(final Path path, final ModelHistory history) {
    requireRevisions(path, List.of(history.revisions));
  }

  /** Open the store with empty caches: it is one of these states, and each revision of it is whole. */
  private static void requireRevisions(final Path path, final List<List<@Nullable Revision>> states) {
    Databases.clearGlobalCaches();
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        final JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
      final int newest = session.getMostRecentRevisionNumber();
      AssertionError difference = new AssertionError("opened at revision " + newest);
      for (final List<@Nullable Revision> state : states) {
        if (state.size() - 1 == newest) {
          try {
            for (int number = 1; number <= newest; number++) {
              ModelHistory.requireRevision(session, number, Objects.requireNonNull(state.get(number)));
            }
            return;
          } catch (final AssertionError e) {
            difference = e;
          }
        }
      }
      throw difference;
    }
  }

  private static Path resource(final Path database) {
    return database.resolve(DatabaseConfiguration.DatabasePaths.DATA.getFile()).resolve(RESOURCE);
  }

  private static void copy(final Path source, final Path target) throws IOException {
    try (final Stream<Path> paths = Files.walk(source)) {
      for (final Path path : (Iterable<Path>) paths::iterator) {
        final Path copied = target.resolve(source.relativize(path));
        if (Files.isDirectory(path)) {
          Files.createDirectories(copied);
        } else {
          Files.copy(path, copied);
        }
      }
    }
  }
}
