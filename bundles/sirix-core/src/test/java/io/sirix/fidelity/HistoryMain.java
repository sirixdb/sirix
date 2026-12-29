package io.sirix.fidelity;

import io.sirix.access.Databases;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Runs histories by seed: first seed, how many, steps, one text in how many may hold half a pair;
 * {@code -Dxml=true} for XML, {@code -Dimport=true} for imports of whole JSON documents.
 */
public final class HistoryMain {

  private HistoryMain() {}

  public static void main(final String[] args) throws Exception {
    final long first = Long.parseLong(args[0]);
    final int count = Integer.parseInt(args[1]);
    final int steps = Integer.parseInt(args[2]);
    final int halfPairs = Integer.parseInt(args[3]);
    final boolean show = args.length > 4;
    final boolean xml = Boolean.getBoolean("xml");
    final Map<String, String> failures = new TreeMap<>();
    int failed = 0;
    for (long seed = first; seed < first + count; seed++) {
      final Path store = Files.createTempDirectory("fidelity");
      List<String> log = List.of();
      try {
        if (Boolean.getBoolean("import")) {
          try (final JsonImportHistory history = new JsonImportHistory(store, seed)) {
            log = history.log;
            history.run(steps);
          }
        } else if (xml) {
          try (final XmlHistory history = new XmlHistory(store.resolve("db"), seed, halfPairs)) {
            log = history.log;
            history.run(steps);
          }
        } else {
          try (final JsonHistory history = new JsonHistory(store.resolve("db"), seed, halfPairs)) {
            log = history.log;
            history.run(steps);
          }
        }
      } catch (final Throwable failure) {
        failed++;
        final StackTraceElement[] trace = failure.getStackTrace();
        String at = "";
        for (final StackTraceElement element : trace) {
          if (element.getClassName().startsWith("io.sirix") && !element.getClassName().contains("fidelity")) {
            at = element.toString();
            break;
          }
        }
        final String text = String.valueOf(failure.getMessage());
        final String shape =
            failure.getClass().getSimpleName() + " " + text.replaceAll("'[^']*'", "''").replaceAll("[0-9]+", "#");
        failures.merge(shape.substring(0, Math.min(150, shape.length())) + " " + at,
            seed + " (" + log.size() + " calls) last: " + (log.isEmpty()
                ? ""
                : log.getLast()) + " | " + text.substring(0, Math.min(300, text.length())),
            (a, b) -> a);
        if (show) {
          log.forEach(System.out::println);
          failure.printStackTrace(System.out);
        }
      } finally {
        Databases.clearGlobalCaches();
        try (var files = Files.walk(store)) {
          files.sorted(Comparator.reverseOrder()).forEach(file -> file.toFile().delete());
        }
      }
    }
    System.out.println(count + " histories, " + failed + " failed");
    failures.forEach((kind, example) -> System.out.println("== " + kind + "\n   " + example));
  }
}
