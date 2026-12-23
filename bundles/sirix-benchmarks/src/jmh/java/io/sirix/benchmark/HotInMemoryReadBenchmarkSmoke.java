package io.sirix.benchmark;

import io.sirix.access.Databases;
import org.openjdk.jmh.results.RunResult;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;
import org.openjdk.jmh.runner.options.TimeValue;

import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collection;
import java.util.HashSet;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public final class HotInMemoryReadBenchmarkSmoke {
  private HotInMemoryReadBenchmarkSmoke() {}

  public static void main(final String[] args) throws Exception {
    final Path corpus = Files.createTempFile("hot-one-title-", ".json");
    final String previousCorpus = System.getProperty("sirix.bench.corpus");
    final Set<Path> existingDatabases = hotDatabaseDirectories();
    try {
      Files.writeString(corpus, "[{\"title\":\"Movie\"}]");
      System.setProperty("sirix.bench.corpus", corpus.toString());
      final Options options = new OptionsBuilder().include(
          "^io.sirix.benchmark.HotInMemoryReadBenchmark\\.(serializeKey|pointGet|pointGetHotKeys|descendToLeaf|lowerBoundSeek|findEntryInLeaf)$")
                                                  .forks(0)
                                                  .warmupIterations(0)
                                                  .measurementIterations(1)
                                                  .measurementTime(TimeValue.milliseconds(10))
                                                  .shouldFailOnError(true)
                                                  .build();
      final Collection<RunResult> results = new Runner(options).run();
      if (results.size() != 6) {
        throw new AssertionError(
            "Expected all six stored-key stages to run on a one-title corpus, got " + results.size());
      }
      assertNoNewDatabases(existingDatabases, "successful smoke trial");

      System.setProperty("sirix.bench.corpus", corpus.resolveSibling("missing-hot-corpus.json").toString());
      final HotInMemoryReadBenchmark failedTrial = new HotInMemoryReadBenchmark();
      try {
        failedTrial.setUp(null);
        throw new AssertionError("Expected setup to fail for a missing corpus");
      } catch (final UncheckedIOException expected) {
        assertNoNewDatabases(existingDatabases, "failed setup");
      }
      verifyRecorderOwnedCleanup(options, corpus, existingDatabases);
    } finally {
      if (previousCorpus == null) {
        System.clearProperty("sirix.bench.corpus");
      } else {
        System.setProperty("sirix.bench.corpus", previousCorpus);
      }
      Files.deleteIfExists(corpus);
    }
  }

  private static void verifyRecorderOwnedCleanup(final Options options, final Path corpus,
      final Set<Path> existingDatabases) throws Exception {
    final Path root = Files.createTempDirectory("hot-recorder-owned-").toAbsolutePath();
    final String property = "sirix.bench.hotManagedTempDir";
    final String previousRoot = System.getProperty(property);
    try {
      System.setProperty(property, root.toString());
      System.setProperty("sirix.bench.corpus", corpus.toString());
      final Collection<RunResult> results = new Runner(options).run();
      final Set<Path> managed = hotDatabaseDirectories(root);
      if (results.size() != 6 || managed.size() != results.size()) {
        throw new AssertionError("Expected one recorder-owned database per successful trial: " + managed);
      }
      assertNoNewDatabases(existingDatabases, "recorder-owned trial");
      System.setProperty("sirix.bench.corpus", root.resolve("missing.json").toString());
      try {
        new HotInMemoryReadBenchmark().setUp(null);
        throw new AssertionError("Expected setup to fail for a missing corpus");
      } catch (final UncheckedIOException expected) {
        if (!managed.equals(hotDatabaseDirectories(root))) {
          throw new AssertionError("Failed setup left a recorder-owned database behind");
        }
      }
      System.setProperty("sirix.bench.corpus", corpus.toString());
      final Path relativeRoot = Path.of("").toAbsolutePath().relativize(root);
      for (final String invalidRoot : new String[] {relativeRoot.toString(), root.resolve("missing-root").toString()}) {
        System.setProperty(property, invalidRoot);
        try {
          new HotInMemoryReadBenchmark().setUp(null);
          throw new AssertionError("Expected an invalid recorder-owned directory to be rejected: " + invalidRoot);
        } catch (final IllegalArgumentException expected) {
          if (!managed.equals(hotDatabaseDirectories(root))) {
            throw new AssertionError("Invalid recorder-owned directory changed the fixture set");
          }
          assertNoNewDatabases(existingDatabases, "invalid recorder-owned directory");
        } catch (final Exception unexpected) {
          throw new AssertionError("Expected invalid recorder-owned directory rejection before setup", unexpected);
        }
      }
    } finally {
      if (previousRoot == null) {
        System.clearProperty(property);
      } else {
        System.setProperty(property, previousRoot);
      }
      for (final Path path : hotDatabaseDirectories(root)) {
        Databases.removeDatabase(path);
      }
      Files.delete(root);
    }
  }

  private static Set<Path> hotDatabaseDirectories() throws Exception {
    return hotDatabaseDirectories(Path.of(System.getProperty("java.io.tmpdir")));
  }

  private static Set<Path> hotDatabaseDirectories(final Path temporaryDirectory) throws Exception {
    try (Stream<Path> entries = Files.list(temporaryDirectory)) {
      return entries.filter(path -> path.getFileName().toString().startsWith("hot-inmem-read"))
                    .collect(Collectors.toCollection(HashSet::new));
    }
  }

  private static void assertNoNewDatabases(final Set<Path> existing, final String phase) throws Exception {
    final Set<Path> remaining = hotDatabaseDirectories();
    remaining.removeAll(existing);
    if (!remaining.isEmpty()) {
      throw new AssertionError("Temporary benchmark databases remain after " + phase + ": " + remaining);
    }
  }
}
