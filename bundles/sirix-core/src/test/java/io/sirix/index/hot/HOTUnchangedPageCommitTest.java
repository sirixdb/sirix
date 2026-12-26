/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.hot.HOTCommittedPages.StoredPage;
import io.sirix.io.StorageType;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.SplittableRandom;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** TXN-313: a commit stores no HOT page that holds nothing new. */
@Verifies("TXN-313")
final class HOTUnchangedPageCommitTest {

  private static final String RESOURCE = "resource";
  private static final int LOADED = 24_000;
  private static final int SMALL_COMMITS = 40;
  private static final int PUTS_PER_SMALL_COMMIT = 4;
  private static final int BULK = 2_000;

  @TempDir
  Path temporaryDirectory;

  @AfterEach
  void clearGlobalCaches() {
    Databases.clearGlobalCaches();
  }

  static Stream<Arguments> kindsAndVersionings() {
    final List<Arguments> arguments = new ArrayList<>();
    for (final HOTIndexKind kind : HOTIndexKind.values()) {
      for (final VersioningType versioning : VersioningType.values()) {
        arguments.add(Arguments.of(kind, versioning));
      }
    }
    return arguments.stream();
  }

  /**
   * Ids as an index sees them: dense runs, each longer than a leaf, and keys next to a run. The nodes
   * over a run discriminate its low bits only, so a key that shares a run's prefix up to some bit
   * above them descends into the run, differs from it at that more significant bit and does not
   * belong into the leaf its descent ends at. One run is long enough to need two levels of nodes, so
   * that such a descent also passes an indirect page below the place where the key goes.
   */
  private static final class ClusteredIds {
    private static final int RUNS = 10;
    private static final int RUN_BITS = 12;
    private static final int LONG_RUN_BITS = 16;
    private static final int ID_BITS = 40;
    private static final int BESIDE_ONE_IN = 4;
    private final SplittableRandom random;
    private final long[] starts = new long[RUNS];

    ClusteredIds(final long seed) {
      random = new SplittableRandom(seed);
      for (int i = 0; i < RUNS; i++) {
        starts[i] = random.nextLong(1L << ID_BITS) & -(1L << LONG_RUN_BITS);
      }
    }

    long inRun() {
      return random.nextInt(4) != 0
          ? starts[0] + random.nextInt(1 << LONG_RUN_BITS)
          : starts[random.nextInt(RUNS)] + random.nextInt(1 << RUN_BITS);
    }

    long next() {
      final long id = inRun();
      return random.nextInt(BESIDE_ONE_IN) == 0
          ? id ^ 1L << random.nextInt(LONG_RUN_BITS, ID_BITS)
          : id;
    }

    int payload() {
      return random.nextInt(256);
    }
  }

  /** Stored and unchanged pages of a run of commits. */
  private static final class Counts {
    int leaves;
    int indirects;
    int unchangedLeaves;
    int unchangedIndirects;
    long bytes;
    long unchangedBytes;
    final List<String> staleChains = new ArrayList<>();

    void add(final Path dataFile, final HOTCommittedPages base, final HOTCommittedPages now) throws IOException {
      final List<StoredPage> stored = now.storedSince(base);
      final List<StoredPage> unchanged = now.unchangedSince(base);
      leaves += (int) stored.stream().filter(StoredPage::leaf).count();
      indirects += (int) stored.stream().filter(page -> !page.leaf()).count();
      unchangedLeaves += (int) unchanged.stream().filter(StoredPage::leaf).count();
      unchangedIndirects += (int) unchanged.stream().filter(page -> !page.leaf()).count();
      bytes += HOTCommittedPages.frameBytes(dataFile, stored);
      unchangedBytes += HOTCommittedPages.frameBytes(dataFile, unchanged);
      staleChains.addAll(now.staleChains());
    }

    @Override
    public String toString() {
      return leaves + " leaves, " + indirects + " indirect pages, " + bytes + " bytes; unchanged: " + unchangedLeaves
          + " leaves, " + unchangedIndirects + " indirect pages, " + unchangedBytes + " bytes";
    }
  }

  /** What one run of the workload stored. */
  private record Outcome(Counts small, Counts large, List<StoredPage> largeUnchanged) {
  }

  @ParameterizedTest(name = "{0}, {1}")
  @MethodSource("kindsAndVersionings")
  void smallCommitsAndALargeOneStoreNoUnchangedPage(final HOTIndexKind kind, final VersioningType versioning)
      throws IOException {
    final Outcome outcome = run(kind, versioning, "first", new ArrayList<>());
    System.out.println("TXN-313 | " + kind + " | " + versioning + " | " + SMALL_COMMITS + " small commits: "
        + outcome.small + " | one large commit: " + outcome.large);
    assertEquals(0, outcome.small.unchangedLeaves + outcome.small.unchangedIndirects,
        "small commits: " + outcome.small);
    assertEquals(0, outcome.large.unchangedIndirects, "large commit: " + outcome.large);
    if (!outcome.largeUnchanged.isEmpty()) {
      // Two thousand puts may change a leaf and split it back to what it was. The same puts once more
      // tell such a leaf from one that no put changed: its content was gone after some put.
      final List<StoredPage> neverGone = new ArrayList<>(outcome.largeUnchanged);
      run(kind, versioning, "second", neverGone);
      assertEquals(List.of(), neverGone, "the large commit stored leaves which no put had changed");
    }
    assertEquals(List.of(), outcome.small.staleChains);
    assertEquals(List.of(), outcome.large.staleChains);
  }

  /**
   * @param watched leaves of the revision before the large commit; those that a put of it changes are
   *        removed from the list
   */
  private Outcome run(final HOTIndexKind kind, final VersioningType versioning, final String name,
      final List<StoredPage> watched) throws IOException {
    final Path databasePath = temporaryDirectory.resolve(name);
    final Path dataFile = databasePath.resolve("resources").resolve(RESOURCE).resolve("data").resolve("sirix.data");
    Databases.createJsonDatabase(new DatabaseConfiguration(databasePath));
    final Counts small = new Counts();
    final Counts large = new Counts();
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(databasePath)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                   .versioningApproach(versioning)
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .build());
      try (JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
        final ClusteredIds ids = new ClusteredIds(20261225L);
        HOTCommittedPages base = put(session, kind, ids, true, LOADED, new ArrayList<>());
        for (int i = 0; i < SMALL_COMMITS; i++) {
          final HOTCommittedPages now = put(session, kind, ids, false, PUTS_PER_SMALL_COMMIT, new ArrayList<>());
          small.add(dataFile, base, now);
          base = now;
        }
        final HOTCommittedPages now = put(session, kind, ids, false, BULK, watched);
        large.add(dataFile, base, now);
        return new Outcome(small, large, now.unchangedSince(base));
      }
    }
  }

  private static HOTCommittedPages put(final JsonResourceSession session, final HOTIndexKind kind,
      final ClusteredIds ids, final boolean runsOnly, final int count, final List<StoredPage> watched) {
    try (JsonNodeTrx wtx = session.beginNodeTrx()) {
      final StorageEngineWriter engine = wtx.getStorageEngineWriter();
      try (HOTIndexKind.Writer writer = kind.open(engine)) {
        for (int i = 0; i < count; i++) {
          writer.put(runsOnly
              ? ids.inRun()
              : ids.next(), ids.payload());
          watched.removeIf(
              page -> !page.content()
                           .equals(HOTCommittedPages.contentAt(engine, kind.root(engine), page.keys().getFirst())));
        }
      }
      wtx.commit();
    }
    try (JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx()) {
      return HOTCommittedPages.read(rtx.getStorageEngineReader(), kind.root(rtx.getStorageEngineReader()));
    }
  }
}
