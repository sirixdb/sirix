package io.sirix.benchmark;

import io.sirix.benchmark.HotLeafStoreWork.Read;
import java.nio.file.Path;

/**
 * Prints the answer of every read of {@link HotLeafStoreWork} at the first and the last revision,
 * for the comparison of two builds. Usage: {@code HotLeafAnswersMain <database> <records>}.
 */
public final class HotLeafAnswersMain {

  private static final int REPETITIONS = 5;

  private HotLeafAnswersMain() {}

  public static void main(final String[] args) {
    if (args.length != 2) {
      throw new IllegalArgumentException("Usage: HotLeafAnswersMain <database> <records>");
    }
    for (final boolean last : new boolean[] {false, true}) {
      try (HotLeafStoreWork work = new HotLeafStoreWork(Path.of(args[0]), Integer.parseInt(args[1]), last)) {
        for (final Read read : Read.values()) {
          for (int i = 0; i < REPETITIONS; i++) {
            System.out.printf("answer revision=%s read=%s %s%n", last
                ? "last"
                : "first", read, work.run(read));
          }
        }
      }
    }
  }
}
