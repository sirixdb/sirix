package io.sirix.query.function.jn.temporal;

import io.brackit.query.ErrorCode;
import io.brackit.query.QueryException;
import io.brackit.query.atomic.Int64;
import io.brackit.query.atomic.Int32;
import io.brackit.query.atomic.IntNumeric;
import io.brackit.query.jdm.Item;
import io.brackit.query.jdm.Iter;
import io.brackit.query.sequence.AbstractSequence;
import io.brackit.query.sequence.BaseIter;
import io.sirix.access.ValidTimeConfig;
import io.sirix.index.interval.IntervalDomain;
import io.sirix.query.function.jn.temporal.ValidTimeIntervalIndex.Evidence;
import io.sirix.query.json.JsonDBItem;
import io.sirix.query.json.JsonDBObject;
import io.sirix.query.json.ThreadSafeJsonReadOnlyTrx;
import org.roaringbitmap.longlong.Roaring64Bitmap;

import org.jspecify.annotations.Nullable;

import java.time.Instant;
import java.util.Arrays;
import java.util.Objects;

final class ValidTimeKeySequence extends AbstractSequence {
  private final JsonDBItem document;
  private final Instant instant;
  private final ValidTimeConfig config;
  private final boolean strictStart;
  private final boolean strictEnd;
  private final @Nullable ValidTimeResidual residual;
  private final int indexId;
  private final boolean exactPoint;
  /** The caller proved the array an exact cohort, so a half-open exact point is exact from keys. */
  private final boolean provenExact;
  private @Nullable Evidence evidence;
  private volatile long @Nullable [] candidates;

  ValidTimeKeySequence(final JsonDBItem document, final Instant instant, final ValidTimeConfig config,
      final boolean strictStart, final boolean strictEnd, final @Nullable ValidTimeResidual residual,
      final int indexId) {
    this(document, instant, config, strictStart, strictEnd, residual, indexId, false);
  }

  ValidTimeKeySequence(final JsonDBItem document, final Instant instant, final ValidTimeConfig config,
      final boolean strictStart, final boolean strictEnd, final @Nullable ValidTimeResidual residual, final int indexId,
      final boolean provenExact) {
    this.provenExact = provenExact;
    this.document = document;
    this.instant = instant;
    this.config = config;
    this.strictStart = strictStart;
    this.strictEnd = strictEnd;
    this.residual = residual;
    this.indexId = indexId;
    exactPoint = new IntervalDomain().isExact(instant);
  }

  /** Already proved exact range matches; no timestamp fields need verification. */
  static ValidTimeKeySequence exactKeys(final JsonDBItem document, final Instant instant, final ValidTimeConfig config,
      final int indexId, final long[] keys) {
    final ValidTimeKeySequence sequence =
        new ValidTimeKeySequence(document, instant, config, false, false, null, indexId);
    sequence.candidates = keys;
    sequence.evidence = new Evidence(keys, new Roaring64Bitmap());
    return sequence;
  }

  ValidTimeKeySequence withResidual(final ValidTimeResidual comparison) {
    final ValidTimeKeySequence verified = new ValidTimeKeySequence(document, instant, config, strictStart, strictEnd,
        Objects.requireNonNull(comparison), indexId, provenExact);
    verified.evidence = evidence;
    verified.candidates = candidates;
    return verified;
  }

  private long[] candidates() {
    if (candidates == null) {
      // A proven-exact cohort at an exact half-open point is the one-stab key route the primitive
      // key request already takes: no end-equal chunk and no verification mask is read.
      evidence = provenExact && exactPoint && strictEnd && !strictStart
          ? new Evidence(ValidTimeIntervalIndex.exactCohortMembers(document, instant, indexId), new Roaring64Bitmap())
          : ValidTimeIntervalIndex.candidates(document, instant, strictStart, strictEnd, indexId);
      candidates = evidence.members();
    }
    return candidates;
  }

  @SuppressWarnings("NullAway") // Only called for nonempty candidates, after evidence is loaded.
  private boolean needsVerification(final long key) {
    return residual != null || !exactPoint || evidence.unverified().contains(key);
  }

  private boolean matches(final JsonDBObject object) {
    return ValidTimeIndexScan.isValidAtTime(object, instant, config.getNormalizedValidFromPath(),
        config.getNormalizedValidToPath(), residual == null && strictStart, strictEnd)
        && (residual == null || residual.test(object));
  }

  private JsonDBObject item(final long key) {
    final var trx = document.getTrxUnpositioned();
    if (!trx.moveTo(key) || !trx.isObject()) {
      throw new IllegalStateException("Valid-time index object is not readable: " + key);
    }
    return new JsonDBObject(trx, document.getCollection());
  }

  private boolean matches(final long key) {
    if (!needsVerification(key)) {
      return true;
    }
    final var trx = document.getTrxUnpositioned();
    final long savedKey = trx.getNodeKey();
    try {
      return matches(item(key));
    } finally {
      if (trx.getNodeKey() != savedKey) {
        trx.moveTo(savedKey);
      }
    }
  }

  int revision() {
    return document.getTrxUnpositioned().getRevisionNumber();
  }

  /** Close the reader of the document; for a caller that took the keys and drops the sequence. */
  void releaseDocument() {
    ThreadSafeJsonReadOnlyTrx.releaseOwner(document.getTrxUnpositioned());
  }

  long[] matchingKeys() {
    final long[] keys = candidates();
    if (allMatchesProven(keys)) {
      return keys.clone();
    }
    final long[] matches = new long[keys.length];
    int count = 0;
    for (final long key : keys) {
      if (matches(key)) {
        matches[count++] = key;
      }
    }
    return count == matches.length
        ? matches
        : Arrays.copyOf(matches, count);
  }

  private boolean allMatchesProven(final long[] keys) {
    return residual == null && exactPoint
        && (keys.length == 0 || (evidence != null && evidence.unverified().isEmpty()));
  }

  @Override
  public boolean isRepeatable() {
    return true;
  }

  @Override
  public @Nullable IntNumeric knownSize() {
    if (!exactPoint || residual != null) {
      return null;
    }
    final long[] keys = candidates();
    if (allMatchesProven(keys)) {
      return new Int64(keys.length);
    }
    // Only key-exact matches can supply cardinality without constructing or verifying objects.
    for (final long key : keys) {
      if (needsVerification(key)) {
        return null;
      }
    }
    return new Int64(keys.length);
  }

  @Override
  public IntNumeric size() {
    final long[] keys = candidates();
    if (allMatchesProven(keys)) {
      return new Int64(keys.length);
    }
    long count = 0;
    for (final long key : keys) {
      if (matches(key)) {
        count++;
      }
    }
    return new Int64(count);
  }

  @Override
  public boolean booleanValue() {
    try (final Iter iterator = iterate()) {
      final Item first = iterator.next();
      if (first == null) {
        return false;
      }
      if (iterator.next() != null) {
        throw new QueryException(ErrorCode.ERR_INVALID_ARGUMENT_TYPE,
            "Effective boolean value is undefined for a sequence of JSON objects");
      }
      return first.booleanValue();
    }
  }

  @Override
  public @Nullable Item get(final IntNumeric position) {
    if (position.cmp(Int32.ONE) < 0) {
      return null;
    }
    final long[] keys = candidates();
    long remaining = position.cmp(new Int64(keys.length)) > 0
        ? (long) keys.length + 1
        : position.longValue();
    for (final long key : keys) {
      if (needsVerification(key)) {
        final JsonDBObject object = item(key);
        if (matches(object) && --remaining == 0) {
          return object;
        }
      } else if (--remaining == 0) {
        return item(key);
      }
    }
    return null;
  }

  @Override
  public Iter iterate() {
    return new BaseIter() {
      private int position;
      private boolean closed;

      @Override
      public @Nullable Item next() {
        if (closed) {
          return null;
        }
        final long[] keys = candidates();
        while (position < keys.length) {
          final long key = keys[position++];
          final JsonDBObject object = item(key);
          if (!needsVerification(key) || matches(object)) {
            return object;
          }
        }
        return null;
      }

      @Override
      public void close() {
        closed = true;
      }
    };
  }
}
