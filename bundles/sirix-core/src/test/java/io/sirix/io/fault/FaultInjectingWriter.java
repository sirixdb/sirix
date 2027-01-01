/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.io.fault;

import io.sirix.access.ResourceConfiguration;
import io.sirix.exception.SirixIOException;
import io.sirix.io.RevisionFileData;
import io.sirix.io.Writer;
import io.sirix.node.BytesOut;
import io.sirix.page.PageReference;
import io.sirix.page.RevisionRootPage;
import io.sirix.page.UberPage;
import io.sirix.page.interfaces.Page;

import java.time.Instant;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

/**
 * A delegating {@link Writer} that throws at a configurable {@link Point} after a configurable
 * number of invocations. Used to simulate process death partway through a commit or other Writer
 * operation, so recovery can be exercised in CI without needing a real {@code kill -9}.
 *
 * <p>
 * Usage:
 *
 * <pre>{@code
 * FaultInjectingWriter w = new FaultInjectingWriter(realWriter).injectAt(Point.AFTER_UBER_PAGE_REFERENCE_WRITE, 1);
 *
 * // real writer code path uses w; the second writeUberPageReference call throws.
 * }</pre>
 *
 * <p>
 * The decorator is forward-only — once an injection has fired, subsequent calls delegate normally
 * (no automatic re-arming). To re-fire, call {@link #injectAt(Point, int)} again.
 *
 * <p>
 * This class is test-scope-only; production code never sees it. {@link FaultInjectingStorage} wires
 * it into the live storage factory, so real
 * {@link io.sirix.access.trx.node.AbstractResourceSession} commits run through the injector.
 */
public final class FaultInjectingWriter implements Writer {

  /**
   * Where to throw. Names map onto the {@link Writer} entry points: every injected method that
   * mutates storage has both a {@code BEFORE_*} and an {@code AFTER_*} point so a test can simulate
   * "crashed before write started" vs. "crashed after write returned but before next step." Read-only
   * Reader methods inherited from {@link Writer}'s {@code extends Reader} are not injected — recovery
   * doesn't depend on read failures. The spill-file writes
   * ({@code writeSpilled}/{@code copySpilledPage}/{@code flushSpilledBufferedWrites}) are forwarded
   * but carry no point: nothing in the durability contract turns on them. The bytes of index leaves
   * that left the memory are the exception (TXN-710): the transaction reads them again, so both ways
   * have a point.
   *
   * <p>
   * {@code AFTER_UBER_PAGE_REFERENCE_WRITE} and {@code BEFORE_DISCARD_SPILLED_WRITES} are NOT
   * interchangeable, and the difference decides which requirement a test exercises. The
   * {@link Writer#writeUberPageReference} durability contract makes its RETURN the commit
   * acknowledge, so a throw out of that method leaves the caller unable to tell whether the beacon
   * reached stable storage: that is an uncertain outcome (TXN-705), not a known durable one.
   * {@code BEFORE_DISCARD_SPILLED_WRITES} fires on the first storage call the commit makes AFTER the
   * beacon write returned, so the revision is known durable and the failure is post-durable cleanup
   * (TXN-307).
   */
  public enum Point {
    BEFORE_WRITE, AFTER_WRITE, BEFORE_UBER_PAGE_REFERENCE_WRITE, AFTER_UBER_PAGE_REFERENCE_WRITE, BEFORE_DISCARD_SPILLED_WRITES, AFTER_DISCARD_SPILLED_WRITES, BEFORE_TRUNCATE_TO, AFTER_TRUNCATE_TO, BEFORE_TRUNCATE, AFTER_TRUNCATE, BEFORE_FORCE_ALL, AFTER_FORCE_ALL, BEFORE_CLOSE, AFTER_CLOSE, BEFORE_WRITE_SPILLED_BYTES, BEFORE_READ_SPILLED_BYTES,
  }

  /** Exception thrown at the injection point — distinct so tests can catch it cleanly. */
  public static final class SimulatedCrashException extends RuntimeException {
    public SimulatedCrashException(final String message) {
      super(message);
    }
  }

  private final Writer delegate;
  private final Consumer<Runnable> syncRunner;
  private volatile Point activePoint;
  private volatile Point followUp;
  private final AtomicInteger countdown = new AtomicInteger();
  private Runnable beforeDiscardSpilledWrites;
  private boolean damageSpilledBytes;

  public FaultInjectingWriter(final Writer delegate) {
    this(delegate, Runnable::run);
  }

  /** @param syncRunner runs the calls that sync files */
  FaultInjectingWriter(final Writer delegate, final Consumer<Runnable> syncRunner) {
    this.delegate = Objects.requireNonNull(delegate, "delegate");
    this.syncRunner = Objects.requireNonNull(syncRunner, "syncRunner");
  }

  /**
   * Arm the injector. The next {@code afterNCalls}-th invocation of the method corresponding to
   * {@code point} will throw {@link SimulatedCrashException} instead of (or in addition to) calling
   * the delegate. {@code afterNCalls == 1} means "throw on the very next call;" {@code 2} means "let
   * one call through, throw on the next."
   *
   * <p>
   * Calling this again before the previous arming fires replaces it.
   */
  public FaultInjectingWriter injectAt(final Point point, final int afterNCalls) {
    if (afterNCalls < 1) {
      throw new IllegalArgumentException("afterNCalls must be >= 1, got " + afterNCalls);
    }
    this.activePoint = Objects.requireNonNull(point, "point");
    this.countdown.set(afterNCalls);
    return this;
  }

  /** After the pending injection fired, the next call of {@code point} fails as well. */
  public FaultInjectingWriter thenAt(final Point point) {
    this.followUp = Objects.requireNonNull(point, "point");
    return this;
  }

  /** Disarm any pending injection; subsequent calls delegate normally. */
  public FaultInjectingWriter clear() {
    this.activePoint = null;
    this.followUp = null;
    this.countdown.set(0);
    return this;
  }

  /** Whether the injector is armed for {@code point}. */
  public boolean isArmedFor(final Point point) {
    return this.activePoint == point;
  }

  /** The next read of spilled bytes gets one that is not what was written. */
  public void damageNextSpilledBytes() {
    damageSpilledBytes = true;
  }

  /** Whether the damage asked for was not read yet. */
  public boolean isDamagePending() {
    return damageSpilledBytes;
  }

  /** Whether an injection is pending. */
  public boolean isArmed() {
    return activePoint != null;
  }

  /** Run a one-shot fixture action before spill cleanup (post-beacon in the commit path). */
  public void beforeDiscardSpilledWrites(final Runnable action) {
    beforeDiscardSpilledWrites = Objects.requireNonNull(action, "action");
  }

  /**
   * Internal: fire if the active point matches and the countdown hits zero. Disarms after firing so
   * subsequent calls delegate normally — the decorator simulates a single crash, not a
   * continuously-failing storage device.
   */
  private void maybeFire(final Point point) {
    if (this.activePoint != point) {
      return;
    }
    if (this.countdown.decrementAndGet() != 0) {
      return;
    }
    this.activePoint = followUp;
    this.followUp = null;
    this.countdown.set(1);
    throw new SimulatedCrashException("FaultInjectingWriter: crash at " + point);
  }

  // ─────────────────────── Writer methods ───────────────────────

  @Override
  public Writer write(final ResourceConfiguration resourceConfiguration, final PageReference pageReference,
      final Page page, final BytesOut<?> bufferedBytes) {
    maybeFire(Point.BEFORE_WRITE);
    delegate.write(resourceConfiguration, pageReference, page, bufferedBytes);
    maybeFire(Point.AFTER_WRITE);
    return this;
  }

  @Override
  public Writer writeUberPageReference(final ResourceConfiguration resourceConfiguration,
      final PageReference pageReference, final Page page, final BytesOut<?> bufferedBytes) {
    maybeFire(Point.BEFORE_UBER_PAGE_REFERENCE_WRITE);
    syncRunner.accept(() -> delegate.writeUberPageReference(resourceConfiguration, pageReference, page, bufferedBytes));
    maybeFire(Point.AFTER_UBER_PAGE_REFERENCE_WRITE);
    return this;
  }

  /**
   * Forwarded, not defaulted, for the same reason as {@link #supportsTruncateTo()}: the default says
   * "no spill file", so a silent decorator would route the storage engine down the no-spill path and
   * the test would no longer exercise the code it wrapped.
   */
  @Override
  public boolean supportsSpilledWrites() {
    return delegate.supportsSpilledWrites();
  }

  @Override
  public Writer writeSpilled(final ResourceConfiguration resourceConfiguration, final PageReference pageReference,
      final Page page, final BytesOut<?> bufferedBytes) {
    delegate.writeSpilled(resourceConfiguration, pageReference, page, bufferedBytes);
    return this;
  }

  @Override
  public void flushSpilledBufferedWrites(final BytesOut<?> bufferedBytes) {
    delegate.flushSpilledBufferedWrites(bufferedBytes);
  }

  @Override
  public void copySpilledPage(final ResourceConfiguration resourceConfiguration, final PageReference pageReference,
      final BytesOut<?> bufferedBytes) {
    delegate.copySpilledPage(resourceConfiguration, pageReference, bufferedBytes);
  }

  @Override
  public long writeSpilledBytes(final long offset, final MemorySegment source, final int length, final int extent) {
    maybeFire(Point.BEFORE_WRITE_SPILLED_BYTES);
    return delegate.writeSpilledBytes(offset, source, length, extent);
  }

  @Override
  public void readSpilledBytes(final long offset, final MemorySegment destination, final int length) {
    maybeFire(Point.BEFORE_READ_SPILLED_BYTES);
    delegate.readSpilledBytes(offset, destination, length);
    if (damageSpilledBytes) {
      damageSpilledBytes = false;
      final int position = length / 2;
      final byte stored = destination.get(ValueLayout.JAVA_BYTE, position);
      destination.set(ValueLayout.JAVA_BYTE, position, (byte) (stored ^ 1));
    }
  }

  /**
   * The first storage call a commit makes after {@link #writeUberPageReference} returned, i.e. the
   * first post-durable cleanup step — see the {@link Point} documentation for why that distinction
   * matters.
   */
  @Override
  public void discardSpilledWrites() {
    final Runnable action = beforeDiscardSpilledWrites;
    beforeDiscardSpilledWrites = null;
    if (action != null) {
      action.run();
    }
    maybeFire(Point.BEFORE_DISCARD_SPILLED_WRITES);
    delegate.discardSpilledWrites();
    maybeFire(Point.AFTER_DISCARD_SPILLED_WRITES);
  }

  @Override
  public boolean supportsUncommittedWrites() {
    return delegate.supportsUncommittedWrites();
  }

  @Override
  public boolean supportsReclaimableUncommittedWrites() {
    return delegate.supportsReclaimableUncommittedWrites();
  }

  @Override
  public void requireCompatibleRevisionRoots(final int lastRevision) {
    delegate.requireCompatibleRevisionRoots(lastRevision);
  }

  @Override
  public Writer truncateTo(final int revision) {
    maybeFire(Point.BEFORE_TRUNCATE_TO);
    syncRunner.accept(() -> delegate.truncateTo(revision));
    maybeFire(Point.AFTER_TRUNCATE_TO);
    return this;
  }

  @Override
  public void mirrorFrontierBeacon() {
    delegate.mirrorFrontierBeacon();
  }

  @Override
  public void recoverTo(final int revision) {
    maybeFire(Point.BEFORE_TRUNCATE_TO);
    delegate.recoverTo(revision);
    maybeFire(Point.AFTER_TRUNCATE_TO);
  }

  /**
   * Forwarded, not defaulted. {@link Writer#supportsTruncateTo()} defaults to {@code true}, so a
   * decorator that stays silent CLAIMS a capability on behalf of a delegate that may not have it —
   * and callers ask this precisely so they can refuse before mutating anything. Wrapping an in-memory
   * writer would then let a rollback downgrade the uber-page beacons and only afterwards hit the
   * delegate's {@code UnsupportedOperationException}, which is the half-applied state the capability
   * check exists to prevent.
   */
  @Override
  public boolean supportsTruncateTo() {
    return delegate.supportsTruncateTo();
  }

  @Override
  public Writer truncate() {
    maybeFire(Point.BEFORE_TRUNCATE);
    delegate.truncate();
    maybeFire(Point.AFTER_TRUNCATE);
    return this;
  }

  @Override
  public void flushBufferedWrites(final BytesOut<?> bufferedBytes) {
    delegate.flushBufferedWrites(bufferedBytes);
  }

  @Override
  public void forceAll() {
    maybeFire(Point.BEFORE_FORCE_ALL);
    delegate.forceAll();
    maybeFire(Point.AFTER_FORCE_ALL);
  }

  @Override
  public void close() {
    maybeFire(Point.BEFORE_CLOSE);
    delegate.close();
    maybeFire(Point.AFTER_CLOSE);
  }

  // ─────────────────────── Reader methods (inherited via Writer extends Reader)
  // ───────────────────────
  // Read-only methods are not injected — recovery contracts don't depend on read failures.

  @Override
  public PageReference readUberPageReference() {
    return delegate.readUberPageReference();
  }

  @Override
  public Page read(final PageReference key, final ResourceConfiguration resourceConfiguration) {
    return delegate.read(key, resourceConfiguration);
  }

  @Override
  public boolean returnsSharedPages() {
    return delegate.returnsSharedPages();
  }

  @Override
  public RevisionRootPage readRevisionRootPage(final int revision, final ResourceConfiguration resourceConfiguration) {
    return delegate.readRevisionRootPage(revision, resourceConfiguration);
  }

  @Override
  public Instant readRevisionRootPageCommitTimestamp(final int revision) {
    return delegate.readRevisionRootPageCommitTimestamp(revision);
  }

  @Override
  public RevisionFileData getRevisionFileData(final int revision) {
    return delegate.getRevisionFileData(revision);
  }
}
