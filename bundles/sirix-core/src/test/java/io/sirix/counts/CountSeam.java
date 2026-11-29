/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.counts;

import io.sirix.access.ResourceConfiguration;
import org.jspecify.annotations.Nullable;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;

/**
 * The one place where the descendant-count tests touch members that do not exist yet. The tests
 * assert behaviour; this class only <em>binds</em> them to the members the specification requires,
 * so that the tests compile today and run the day the members exist.
 *
 * <p>
 * The specification names some members exactly
 * ({@code ResourceConfiguration.Builder.descendantCounts},
 * {@code ResourceConfiguration.hasDescendantCounts}, the settings member, the REST parameter, the
 * CLI option, the QName {@code sdb:SIRIXDBF0007}). For the state it only describes (a
 * record-modification counter for counts, re-reads caused by an exhausted pin reservation, pin and
 * unpin events, live pinned-region slots and forwarding entries, a tiny reservation, a raised
 * nesting limit), this class fixes one name each, and fails a test with a message naming the
 * missing member, the requirement that needs it and the step that adds it (see {@link #missing}).
 * An implementer binds a different name by editing the string constants here; the assertions of the
 * tests stay as they are.
 *
 * <h2>Members named by the specification (step 2)</h2>
 * <ul>
 * <li>{@code ResourceConfiguration.Builder descendantCounts(boolean)} (JAPI-112)</li>
 * <li>{@code boolean ResourceConfiguration.hasDescendantCounts()} (JAPI-112)</li>
 * <li>the settings member {@code "descendantCounts"} (CONF-110)</li>
 * </ul>
 *
 * <h2>Diagnostics contract on {@code io.sirix.access.trx.node.DescendantCountDiagnostics}
 * (static)</h2>
 *
 * <table>
 * <caption>Required members</caption>
 * <tr>
 * <th>Member</th>
 * <th>Meaning</th>
 * <th>Required by</th>
 * </tr>
 * <tr>
 * <td>{@code static final boolean ENABLED}, from {@code -Dsirix.counts.workDiag=true}</td>
 * <td>the gate of the counters below, folded in at class initialization so production pays
 * nothing</td>
 * <td>every counter</td>
 * </tr>
 * <tr>
 * <td>{@code long containerCountModifications()}</td>
 * <td>document container records whose stored count a writer changed: one per container record
 * modified for counts, counted once per operation or import boundary</td>
 * <td>TXN-902, TXN-903, TXN-905, TXN-907 clauses 1 to 3</td>
 * </tr>
 * <tr>
 * <td>{@code long[] containerCountModifiedKeys()}</td>
 * <td>the node keys of those modifications since the last reset, one entry per modification, in
 * order</td>
 * <td>TXN-902 (the row's last column), TXN-903</td>
 * </tr>
 * <tr>
 * <td>{@code long[][] containerCountModifiedKeysByImportBoundary()}</td>
 * <td>one group per import commit, containing all count modifications since the preceding boundary,
 * including imported containers; concatenation equals {@code containerCountModifiedKeys()}</td>
 * <td>TXN-905</td>
 * </tr>
 * <tr>
 * <td>{@code long pathCountModifications()}, {@code long[] pathCountModifiedKeys()}</td>
 * <td>the same for path-summary nodes</td>
 * <td>TXN-901 (path-summary ancestors)</td>
 * </tr>
 * <tr>
 * <td>{@code long importReReads()}</td>
 * <td>record-page loads a streaming import made for structural, count or hash work after its pin
 * reservation was exhausted</td>
 * <td>TXN-904, TXN-905, TXN-907 clause 4</td>
 * </tr>
 * <tr>
 * <td>{@code int importExhaustionDepth()}</td>
 * <td>the depth at which the last import first exhausted its reservation, or {@code -1}</td>
 * <td>TXN-904 (the WARN summary)</td>
 * </tr>
 * <tr>
 * <td>{@code long importPinEvents()}, {@code long importUnpinEvents()}</td>
 * <td>pages that joined or left the intent log's pinned region because they held an active-path
 * frontier record</td>
 * <td>TXN-904</td>
 * </tr>
 * <tr>
 * <td>{@code int importPinnedFrontierPagesPeak()}</td>
 * <td>the largest number of frontier pages in the pinned region at one time, since the last
 * reset</td>
 * <td>TXN-904 (the cap)</td>
 * </tr>
 * <tr>
 * <td>{@code int importReservationFrames()}</td>
 * <td>the reservation of the running or last import, in record-page frames: (pre-existing depth of
 * the insertion point + nesting limit + 2)</td>
 * <td>TXN-904</td>
 * </tr>
 * <tr>
 * <td>{@code int importPinnedSlotsLive()}, {@code int importForwardingEntriesLive()}</td>
 * <td>pinned-region slots (tombstones included) and forwarding entries an import still holds</td>
 * <td>TXN-904, TXN-907 clause 5</td>
 * </tr>
 * <tr>
 * <td>{@code static long pageReads()} on {@code io.sirix.io.filechannel.FileChannelReader}</td>
 * <td>record pages loaded from storage by any reader or writer of the process (a monotonic
 * total)</td>
 * <td>TXN-907 clause 4 (page loads with no term in the import's size, and its positive
 * control)</td>
 * </tr>
 * <tr>
 * <td>{@code void reset()}</td>
 * <td>every counter above to zero (depth to {@code -1})</td>
 * <td>every capture</td>
 * </tr>
 * </table>
 *
 * <h2>Knobs (system properties read when a write transaction begins)</h2>
 * <ul>
 * <li>{@code sirix.import.pinReservationFrames}: replaces the computed reservation by a fixed
 * number of frames, so a test can exhaust it with legal nesting (TXN-904's tiny reservation).</li>
 * <li>{@code sirix.import.nestingLimit}: raises the streaming import nesting limit (TXN-904:
 * raising it MUST grow the reservation).</li>
 * </ul>
 */
public final class CountSeam {

  /** CONF-110's settings member and builder method. */
  public static final String SETTING = "descendantCounts";

  static final String BUILDER_METHOD = "descendantCounts";

  static final String ACCESSOR = "hasDescendantCounts";

  static final String DIAGNOSTICS = "io.sirix.access.trx.node.DescendantCountDiagnostics";

  static final String ENABLED_FIELD = "ENABLED";

  static final String PAGE_READS_OWNER = "io.sirix.io.filechannel.FileChannelReader";

  /** The JVM argument that switches the diagnostics counters on; the test tasks provide it. */
  public static final String DIAG_ARGUMENT = "-Dsirix.counts.workDiag=true";

  /** TXN-904's tiny-reservation knob. */
  public static final String RESERVATION_PROPERTY = "sirix.import.pinReservationFrames";

  /** TXN-904's nesting-limit knob. */
  public static final String NESTING_LIMIT_PROPERTY = "sirix.import.nestingLimit";

  /** The JSON nesting limit of TXN-904's baseline (Gson {@code JsonReader}). */
  public static final int JSON_NESTING_LIMIT = 255;

  private CountSeam() {
    throw new AssertionError("no instances");
  }

  // ---------------------------------------------------------------------------------------------
  // JAPI-112 / CONF-110: the builder option and the accessor
  // ---------------------------------------------------------------------------------------------

  /** {@code builder.descendantCounts(value)}; propagates the builder's own exception unchanged. */
  public static ResourceConfiguration.Builder descendantCounts(final ResourceConfiguration.Builder builder,
      final boolean value) {
    return (ResourceConfiguration.Builder) invoke(builder, BUILDER_METHOD, "JAPI-112", CountSteps.COUNTS,
        new Class<?>[] {boolean.class}, value);
  }

  /** {@code configuration.hasDescendantCounts()}. */
  public static boolean hasDescendantCounts(final ResourceConfiguration configuration) {
    return (Boolean) invoke(configuration, ACCESSOR, "JAPI-112", CountSteps.COUNTS, new Class<?>[0]);
  }

  /** A builder for {@code resource} with the given count setting. */
  public static ResourceConfiguration.Builder builder(final String resource, final boolean counts) {
    return descendantCounts(ResourceConfiguration.newBuilder(resource), counts);
  }

  /** Whether the builder exposes the option (a test that asserts it is in the stable manifest). */
  public static boolean builderOptionExists() {
    try {
      ResourceConfiguration.Builder.class.getMethod(BUILDER_METHOD, boolean.class);
      return true;
    } catch (final NoSuchMethodException absent) {
      return false;
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Diagnostics (step 2: modifications; step 3: import pins and re-reads)
  // ---------------------------------------------------------------------------------------------

  /** Fails unless the diagnostics class exists and its gate is on in this JVM. */
  public static void requireDiagnostics(final String requirement) {
    final Class<?> owner = diagnostics(requirement, CountSteps.COUNTS);
    try {
      final Field gate = owner.getDeclaredField(ENABLED_FIELD);
      gate.setAccessible(true);
      if (!Modifier.isStatic(gate.getModifiers()) || !gate.getBoolean(null)) {
        throw new AssertionError(requirement + ": the descendant-count work counters are switched off; run with "
            + DIAG_ARGUMENT + " (the test tasks of sirix-core and sirix-query provide it)");
      }
    } catch (final NoSuchFieldException absent) {
      throw missing(DIAGNOSTICS + "." + ENABLED_FIELD, requirement, CountSteps.COUNTS);
    } catch (final IllegalAccessException failure) {
      throw new AssertionError(failure);
    }
  }

  /**
   * Whether the diagnostics gate is on; fails naming the member when the class does not exist yet.
   */
  public static boolean diagnosticsEnabled() {
    final Class<?> owner = diagnostics("TXN-907", CountSteps.COUNTS);
    try {
      final Field gate = owner.getDeclaredField(ENABLED_FIELD);
      gate.setAccessible(true);
      return gate.getBoolean(null);
    } catch (final NoSuchFieldException absent) {
      throw missing(DIAGNOSTICS + "." + ENABLED_FIELD, "TXN-907", CountSteps.COUNTS);
    } catch (final IllegalAccessException failure) {
      throw new AssertionError(failure);
    }
  }

  public static void resetDiagnostics() {
    staticCall("reset", "TXN-907", CountSteps.COUNTS);
  }

  public static long containerCountModifications() {
    return (Long) staticCall("containerCountModifications", "TXN-902", CountSteps.COUNTS);
  }

  public static long[] containerCountModifiedKeys() {
    return (long[]) staticCall("containerCountModifiedKeys", "TXN-902", CountSteps.COUNTS);
  }

  public static long[][] containerCountModifiedKeysByImportBoundary() {
    return (long[][]) staticCall("containerCountModifiedKeysByImportBoundary", "TXN-905", CountSteps.STREAMING);
  }

  public static long pathCountModifications() {
    return (Long) staticCall("pathCountModifications", "TXN-901", CountSteps.COUNTS);
  }

  public static long[] pathCountModifiedKeys() {
    return (long[]) staticCall("pathCountModifiedKeys", "TXN-901", CountSteps.COUNTS);
  }

  public static long importReReads() {
    return (Long) staticCall("importReReads", "TXN-904", CountSteps.STREAMING);
  }

  public static int importExhaustionDepth() {
    return (Integer) staticCall("importExhaustionDepth", "TXN-904", CountSteps.STREAMING);
  }

  public static long importPinEvents() {
    return (Long) staticCall("importPinEvents", "TXN-904", CountSteps.STREAMING);
  }

  public static long importUnpinEvents() {
    return (Long) staticCall("importUnpinEvents", "TXN-904", CountSteps.STREAMING);
  }

  public static int importPinnedFrontierPagesPeak() {
    return (Integer) staticCall("importPinnedFrontierPagesPeak", "TXN-904", CountSteps.STREAMING);
  }

  public static int importReservationFrames() {
    return (Integer) staticCall("importReservationFrames", "TXN-904", CountSteps.STREAMING);
  }

  public static int importPinnedSlotsLive() {
    return (Integer) staticCall("importPinnedSlotsLive", "TXN-904", CountSteps.STREAMING);
  }

  public static int importForwardingEntriesLive() {
    return (Integer) staticCall("importForwardingEntriesLive", "TXN-904", CountSteps.STREAMING);
  }

  /** Record pages loaded from storage so far (TXN-907 clause 4). */
  public static long pageReads() {
    try {
      final Method method = Class.forName(PAGE_READS_OWNER).getMethod("pageReads");
      return (Long) method.invoke(null);
    } catch (final ClassNotFoundException | NoSuchMethodException absent) {
      throw missing(PAGE_READS_OWNER + ".pageReads()", "TXN-907", CountSteps.STREAMING);
    } catch (final InvocationTargetException failure) {
      throw rethrow(failure.getCause());
    } catch (final IllegalAccessException failure) {
      throw new AssertionError(failure);
    }
  }

  /** Runs {@code body} with a system property set, restoring the previous value afterwards. */
  public static void withProperty(final String name, final String value, final ThrowingRunnable body) throws Exception {
    final String previous = System.getProperty(name);
    System.setProperty(name, value);
    try {
      body.run();
    } finally {
      if (previous == null) {
        System.clearProperty(name);
      } else {
        System.setProperty(name, previous);
      }
    }
  }

  /** A body that may throw. */
  @FunctionalInterface
  public interface ThrowingRunnable {
    void run() throws Exception;
  }

  // ---------------------------------------------------------------------------------------------
  // Reflection
  // ---------------------------------------------------------------------------------------------

  /** Invokes {@code name} on {@code target}; the target's own exception propagates unchanged. */
  public static Object invoke(final Object target, final String name, final String requirement, final int step,
      final Class<?>[] parameters, final Object... arguments) {
    final Method method;
    try {
      method = target.getClass().getMethod(name, parameters);
    } catch (final NoSuchMethodException absent) {
      throw missing(target.getClass().getName() + "." + name, requirement, step);
    }
    try {
      return method.invoke(target, arguments);
    } catch (final InvocationTargetException failure) {
      throw rethrow(failure.getCause());
    } catch (final IllegalAccessException failure) {
      throw new AssertionError(failure);
    }
  }

  private static Class<?> diagnostics(final String requirement, final int step) {
    try {
      return Class.forName(DIAGNOSTICS);
    } catch (final ClassNotFoundException absent) {
      throw missing(DIAGNOSTICS, requirement, step);
    }
  }

  private static Object staticCall(final String name, final String requirement, final int step) {
    final Class<?> owner = diagnostics(requirement, step);
    final Method method;
    try {
      method = owner.getDeclaredMethod(name);
    } catch (final NoSuchMethodException absent) {
      throw missing(DIAGNOSTICS + "." + name + "()", requirement, step);
    }
    try {
      method.setAccessible(true);
      return method.invoke(null);
    } catch (final InvocationTargetException failure) {
      throw rethrow(failure.getCause());
    } catch (final IllegalAccessException failure) {
      throw new AssertionError(failure);
    }
  }

  private static RuntimeException rethrow(final @Nullable Throwable cause) {
    if (cause instanceof RuntimeException runtime) {
      return runtime;
    }
    if (cause instanceof Error error) {
      throw error;
    }
    return new IllegalStateException(cause);
  }

  /** The failure a test reports when a member the specification requires does not exist yet. */
  public static AssertionError missing(final String member, final String requirement, final int step) {
    return new AssertionError(member + " is missing: " + requirement + " requires it and descendant-count step " + step
        + " adds it (bind another name in io.sirix.counts.CountSeam)");
  }
}
