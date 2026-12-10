package io.sirix.benchmark;

import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.results.RunResult;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;
import org.openjdk.jmh.runner.options.TimeValue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collection;

/**
 * Runs the read methods added to the nightly set (CONV-305) on small fixtures, so a broken setup
 * check or a method that throws fails without a timed run: the child and following axis scans of
 * {@link JsonDocumentReadBenchmark} on 16 records, and the three methods of
 * {@link HotIndexReadBenchmark} on a 64-title corpus with an 8-key range scan, once each; and
 * {@link VersionedDocWorkloadBenchmark#w4FieldHistoryAxis} {@value #FIELD_HISTORY_CALLS} times in
 * one trial, more than the 13 calls whose 5,001 transactions each fit the session's 65,536
 * revision-epoch slots when the method leaves them open.
 */
public final class NightlyReadBenchmarksSmoke {

  private static final int TITLES = 64;

  static final int FIELD_HISTORY_CALLS = 16;

  private NightlyReadBenchmarksSmoke() {}

  public static void main(final String[] args) throws Exception {
    final Path corpus = Files.createTempFile("nightly-read-smoke-", ".json");
    final String previousCorpus = System.getProperty(HotIndexReadBenchmark.CORPUS_PROPERTY);
    try {
      Files.writeString(corpus, corpus(TITLES));
      System.setProperty(HotIndexReadBenchmark.CORPUS_PROPERTY, corpus.toString());
      expect(run("^io.sirix.benchmark.JsonDocumentReadBenchmark\\.(childAxisScan|followingAxisScan)$", "records", "16"),
          2);
      expect(run("^io.sirix.benchmark.HotIndexReadBenchmark\\.(casRangeScan|pathIndexScan|nameIndexPointGet)$",
          "scanKeys", "8"), 3);
      final Options fieldHistory =
          new OptionsBuilder().include("^io.sirix.benchmark.VersionedDocWorkloadBenchmark\\.w4FieldHistoryAxis$")
                              .param("config", "lean")
                              .mode(Mode.SingleShotTime)
                              .forks(0)
                              .warmupIterations(0)
                              .measurementIterations(1)
                              .measurementBatchSize(FIELD_HISTORY_CALLS)
                              .shouldFailOnError(true)
                              .build();
      expect(new Runner(fieldHistory).run(), 1);
    } finally {
      if (previousCorpus == null) {
        System.clearProperty(HotIndexReadBenchmark.CORPUS_PROPERTY);
      } else {
        System.setProperty(HotIndexReadBenchmark.CORPUS_PROPERTY, previousCorpus);
      }
      Files.deleteIfExists(corpus);
    }
  }

  private static Collection<RunResult> run(final String include, final String param, final String value)
      throws Exception {
    final Options options = new OptionsBuilder().include(include)
                                                .param(param, value)
                                                .forks(0)
                                                .warmupIterations(0)
                                                .measurementIterations(1)
                                                .measurementTime(TimeValue.milliseconds(10))
                                                .shouldFailOnError(true)
                                                .build();
    return new Runner(options).run();
  }

  private static void expect(final Collection<RunResult> results, final int methods) {
    if (results.size() != methods) {
      throw new AssertionError("expected " + methods + " methods to run, got " + results.size());
    }
  }

  /** An array of {@code count} movie-like records with distinct titles. */
  private static String corpus(final int count) {
    final StringBuilder json = new StringBuilder(count * 40);
    json.append('[');
    for (int i = 0; i < count; i++) {
      if (i > 0) {
        json.append(',');
      }
      json.append("{\"title\":\"Movie ").append(i).append("\",\"year\":").append(1900 + i).append('}');
    }
    return json.append(']').toString();
  }
}
