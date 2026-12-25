package io.sirix.fidelity;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/** Runs histories by seed: first seed, how many, steps, one text in how many may hold half a pair. */
public final class HistoryMain {

  private HistoryMain() {}

  public static void main(final String[] args) throws Exception {
    final long first = Long.parseLong(args[0]);
    final int count = Integer.parseInt(args[1]);
    final int steps = Integer.parseInt(args[2]);
    final int halfPairs = Integer.parseInt(args[3]);
    final boolean show = args.length > 4;
    final Map<String, String> failures = new TreeMap<>();
    int failed = 0;
    for (long seed = first; seed < first + count; seed++) {
      final Path store = Files.createTempDirectory("fidelity");
      List<String> log = List.of();
      try {
        JsonHistory history = null;
        try {
          history = new JsonHistory(store.resolve("db"), seed, halfPairs);
          log = history.log;
          history.run(steps);
        } finally {
          if (history != null) {
            try {
              history.close();
            } catch (final RuntimeException ignored) {
              io.sirix.access.Databases.clearGlobalCaches();
            }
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
        final String shape = failure.getClass().getSimpleName() + " "
            + text.replaceAll("'[^']*'", "''").replaceAll("[0-9]+", "#");
        failures.merge(shape.substring(0, Math.min(150, shape.length()))
            + " " + at, seed + " (" + log.size() + " calls) last: " + (log.isEmpty()
                ? ""
                : log.getLast()) + " | " + text.substring(0, Math.min(300, text.length())), (a, b) -> a);
        if (show) {
          log.forEach(System.out::println);
          failure.printStackTrace(System.out);
        }
      } finally {
        try (var files = Files.walk(store)) {
          files.sorted(Comparator.reverseOrder()).forEach(file -> file.toFile().delete());
        }
      }
    }
    System.out.println(count + " histories, " + failed + " failed");
    failures.forEach((kind, example) -> System.out.println("== " + kind + "\n   " + example));
  }
}
