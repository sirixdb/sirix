package io.sirix.utils;

import io.sirix.index.IndexType;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Supplier;

/**
 * Work units for identity replay and its source bookkeeping. Disabled in production; a static-final
 * gate removes event calls from compiled hot paths. Cursor/storage events are global (including
 * writer reinitialization and nested reader fallbacks), so captures must isolate the measured
 * operation.
 */
public final class ReplayWorkDiagnostics {
  public static final boolean ENABLED = Boolean.getBoolean("sirix.replay.workDiag");
  private static final LongAdder RECORD_VISITS = new LongAdder();
  private static final LongAdder DOCUMENT_VISITS = new LongAdder();
  private static final LongAdder PATH_STEPS = new LongAdder();
  private static final LongAdder CREATED_IDENTITIES = new LongAdder();
  private static final LongAdder STAGED_RECORDS = new LongAdder();
  private static final LongAdder ANCESTOR_STEPS = new LongAdder();
  private static final LongAdder SIDECAR_READS = new LongAdder();
  private static final LongAdder SIDECAR_IDENTITY_REFUSALS = new LongAdder();
  private static final LongAdder FALLBACK_PAGES = new LongAdder();
  private static final LongAdder BOOKKEEPING = new LongAdder();
  private static final LongAdder PROJECTION_IDENTITY_ROWS = new LongAdder();
  private static final LongAdder PROJECTION_IDENTITY_LABEL_BYTES = new LongAdder();
  private static final LongAdder VALID_TIME_BOUND_FIELDS = new LongAdder();
  private static final LongAdder PROJECTION_ORDER_SLOTS = new LongAdder();
  private static final LongAdder PROJECTION_RECORD_READS = new LongAdder();

  /**
   * Nesting depth of {@link #uncounted} on a thread. A consistency check is not engine work, and a
   * budget that counted its reads would bound the check instead of the operation.
   */
  // One int[1] lives with the thread; reuse avoids a per-event allocation and it retains nothing.
  @SuppressWarnings("java:S5164")
  private static final ThreadLocal<int[]> UNCOUNTED_DEPTH = ThreadLocal.withInitial(() -> new int[1]);

  private ReplayWorkDiagnostics() {}

  /**
   * Runs a consistency check on this thread without counting the events it raises. For assertions
   * that read what the engine itself has no need to read; never for engine work.
   *
   * @param check the check
   * @param <T> its result type
   * @return what {@code check} returns
   */
  public static <T> T uncounted(final Supplier<T> check) {
    if (!ENABLED) {
      return check.get();
    }
    final int[] depth = UNCOUNTED_DEPTH.get();
    depth[0]++;
    try {
      return check.get();
    } finally {
      depth[0]--;
    }
  }

  private static boolean counting() {
    return UNCOUNTED_DEPTH.get()[0] == 0;
  }

  /** A document cursor move or a storage event already specialized to DOCUMENT. */
  public static void recordVisited() {
    if (ENABLED && counting()) {
      RECORD_VISITS.increment();
      DOCUMENT_VISITS.increment();
    }
  }

  /** Index-aware storage event; no type check survives when diagnostics are disabled. */
  public static void recordVisited(final IndexType indexType) {
    if (ENABLED && counting()) {
      RECORD_VISITS.increment();
      if (indexType == IndexType.DOCUMENT) {
        DOCUMENT_VISITS.increment();
      }
    }
  }

  public static long documentVisits() {
    return DOCUMENT_VISITS.sum();
  }

  public static void pathStep() {
    if (ENABLED && counting())
      PATH_STEPS.increment();
  }

  public static void identityCreated() {
    if (ENABLED && counting())
      CREATED_IDENTITIES.increment();
  }

  public static void recordStaged() {
    if (ENABLED && counting())
      STAGED_RECORDS.increment();
  }

  public static void ancestorStep() {
    if (ENABLED && counting())
      ANCESTOR_STEPS.increment();
  }

  public static void sidecarRead() {
    if (ENABLED && counting())
      SIDECAR_READS.increment();
  }

  /** A sidecar refused because its envelope named another resource incarnation (FMT-218). */
  public static void sidecarIdentityRefused() {
    if (ENABLED && counting())
      SIDECAR_IDENTITY_REFUSALS.increment();
  }

  public static void fallbackPage() {
    if (ENABLED && counting())
      FALLBACK_PAGES.increment();
  }

  public static void bookkeeping(final long operations) {
    if (ENABLED && counting())
      BOOKKEEPING.add(operations);
  }

  public static void projectionIdentityRows(final long rows) {
    if (ENABLED && counting())
      PROJECTION_IDENTITY_ROWS.add(rows);
  }

  public static void projectionIdentityLabelBytes(final long bytes) {
    if (ENABLED && counting())
      PROJECTION_IDENTITY_LABEL_BYTES.add(bytes);
  }

  public static void validTimeBoundFieldVisited() {
    if (ENABLED && counting())
      VALID_TIME_BOUND_FIELDS.increment();
  }

  public static void projectionOrderSlotRead() {
    if (ENABLED && counting())
      PROJECTION_ORDER_SLOTS.increment();
  }

  public static void projectionRecordRead() {
    if (ENABLED && counting())
      PROJECTION_RECORD_READS.increment();
  }

  public static long recordVisits() {
    return RECORD_VISITS.sum();
  }

  public static long pathSteps() {
    return PATH_STEPS.sum();
  }

  public static long createdIdentities() {
    return CREATED_IDENTITIES.sum();
  }

  public static long stagedRecords() {
    return STAGED_RECORDS.sum();
  }

  public static long ancestorSteps() {
    return ANCESTOR_STEPS.sum();
  }

  public static long sidecarReads() {
    return SIDECAR_READS.sum();
  }

  public static long sidecarIdentityRefusals() {
    return SIDECAR_IDENTITY_REFUSALS.sum();
  }

  public static long fallbackPages() {
    return FALLBACK_PAGES.sum();
  }

  public static long bookkeepingOperations() {
    return BOOKKEEPING.sum();
  }

  public static long projectionIdentityRows() {
    return PROJECTION_IDENTITY_ROWS.sum();
  }

  public static long projectionIdentityLabelBytes() {
    return PROJECTION_IDENTITY_LABEL_BYTES.sum();
  }

  public static long validTimeBoundFields() {
    return VALID_TIME_BOUND_FIELDS.sum();
  }

  public static long projectionOrderSlots() {
    return PROJECTION_ORDER_SLOTS.sum();
  }

  public static long projectionRecordReads() {
    return PROJECTION_RECORD_READS.sum();
  }
}
