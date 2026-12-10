/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.counts;

/**
 * Which implementation steps of the descendant-count specification (FMT-501, CONF-110, CONF-111,
 * TXN-901 to TXN-908, JAPI-112, JAPI-113, REST-214 to REST-216, QRY-701, QRY-702) have landed. The
 * spec-derived tests of a step carry {@link CountPlanned} and stay disabled until the step's
 * constant here is flipped to {@code true}: one edit per step, in this one file, enables every test
 * of that step at once, in every module. No test can be switched on or off by itself, and none can
 * be weakened by editing its own annotation.
 *
 * <p>
 * Running the planned tests before their step lands needs no edit:
 * {@code -Dsirix.counts.planned=run} enables all of them, so a reviewer can watch them fail now.
 * Every failure caused by a missing member names it, the requirement that needs it and the step
 * that adds it (see {@link CountSeam}).
 *
 * <ul>
 * <li>Step 1, {@link #HASH_KINDS}: POSTORDER is removed and every surface accepts only NONE and
 * ROLLING (CONF-111, JAPI-113, REST-216). The specification records this as a separate
 * implementation PR.</li>
 * <li>Step 2, {@link #COUNTS}: the {@code descendantCounts} setting and its creation surfaces
 * (CONF-110, JAPI-112, REST-214), the record layout (FMT-501), per-operation maintenance and its
 * exactness (TXN-901, TXN-902), recovery (TXN-906), the ordinary-transaction budgets (TXN-907
 * clauses 1 to 3 and the ordinary half of clause 5) and the readers (REST-215, QRY-701,
 * QRY-702).</li>
 * <li>Step 3, {@link #STREAMING}: close-time computation during streaming imports (TXN-903), the
 * import pin reservation in the intent log's pinned region (TXN-904), commit boundaries inside an
 * import (TXN-905) and the import budgets (TXN-907 clause 4 and the import half of clause 5).</li>
 * </ul>
 *
 * <p>
 * TXN-908 is a timed comparison, not a test: its gate definition lives with the benchmark
 * ({@code bundles/sirix-benchmarks}, {@code DescendantCountWriteBenchmark}) and is split by step —
 * benchmarks 1 and 3 with their counts-off arms run on the step 2 head before step 2 merges, and
 * benchmark 2 with the hashed import runs on the step 3 head before step 3 merges.
 */
public final class CountSteps {

  /** System property that enables every planned test regardless of the constants below. */
  public static final String FORCE_PROPERTY = "sirix.counts.planned";

  /** The step that removes POSTORDER and restricts every surface to NONE and ROLLING. */
  public static final int HASH_KINDS = 1;

  /** The step that adds the setting, the record layout, per-operation maintenance and readers. */
  public static final int COUNTS = 2;

  /** The step that adds close-time computation and the import pin reservation. */
  public static final int STREAMING = 3;

  /** Whether step 1 has landed: CONF-111, JAPI-113, REST-216. */
  static final boolean STEP_1_LANDED = true;

  /**
   * Whether step 2 has landed: CONF-110, FMT-501, JAPI-112, TXN-901, TXN-902, TXN-906, REST-214/215,
   * QRY-701/702.
   */
  static final boolean STEP_2_LANDED = true;

  /** Whether step 3 has landed: TXN-903, TXN-904, TXN-905. */
  static final boolean STEP_3_LANDED = false;

  private CountSteps() {
    throw new AssertionError("no instances");
  }

  static boolean isLanded(final int step) {
    return switch (step) {
      case HASH_KINDS -> STEP_1_LANDED;
      case COUNTS -> STEP_2_LANDED;
      case STREAMING -> STEP_3_LANDED;
      default -> throw new IllegalArgumentException("descendant-count tests wait for step 1, 2 or 3, not " + step);
    };
  }

  /** Whether {@code -Dsirix.counts.planned=run} forces the planned tests on. */
  public static boolean forced() {
    return "run".equals(System.getProperty(FORCE_PROPERTY));
  }

  /** Whether the tests of {@code step} run in this JVM. */
  public static boolean enabled(final int step) {
    return forced() || isLanded(step);
  }

  /** The reason text a disabled planned test reports. */
  public static String disabledReason(final int step, final String[] requirements) {
    return String.join(", ", requirements) + " planned: enabled when descendant-count step " + step
        + " lands (flip CountSteps.STEP_" + step + "_LANDED; -D" + FORCE_PROPERTY + "=run runs it now)";
  }
}
