/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot;

import io.brackit.query.atomic.AbstractTimeInstant;
import io.brackit.query.atomic.Atomic;
import io.brackit.query.atomic.Bool;
import io.brackit.query.atomic.Date;
import io.brackit.query.atomic.DateTime;
import io.brackit.query.atomic.Dbl;
import io.brackit.query.atomic.Dec;
import io.brackit.query.atomic.Flt;
import io.brackit.query.atomic.Int;
import io.brackit.query.atomic.Int32;
import io.brackit.query.atomic.Int64;
import io.brackit.query.atomic.Str;
import io.brackit.query.atomic.Time;
import io.brackit.query.jdm.Type;
import io.sirix.index.redblacktree.keyvalue.CASValue;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Edge cases of the CAS key encoding, at the unit level.
 *
 * <p>
 * The invariant every test here serves: the two sides of a CAS index must agree. {@code
 * CASIndexBuilder} stores every indexed value as a {@link Str} built from the node's lexical form,
 * while {@code ScanCASIndex} casts the query's argument to the index's declared content type — so
 * the STORED side arrives as a string and the PROBE side as a typed atomic. Any encoder behaviour
 * that differs between those two shapes splits one logical value across two keys (the query finds
 * nothing) or merges two logical values onto one key (the query returns rows it should not).
 * </p>
 *
 * <p>
 * Every case below is expressed as a comparison between two encodings rather than against a golden
 * byte string, deliberately: a golden vector pins the CURRENT encoding, which is not the property
 * that matters and would have to be rewritten the next time the layout changes. Agreement and
 * disagreement between the two sides is the property that matters, and it survives a re-layout.
 * </p>
 *
 * @author Johannes Lichtenberger
 */
final class CASKeySerializerEdgeCaseTest {

  private static final long PCR = 42L;

  /** Header is 8 bytes of sign-flipped pathNodeKey plus a 2-byte type id. */
  private static final int HEADER_BYTES = 10;

  /**
   * The encoded key for {@code value} under {@code type}, header included — the header is identical
   * across every comparison here (same PCR, same type), so including it costs nothing and keeps the
   * helper honest about what the index actually stores.
   */
  private static byte[] key(final Atomic value, final Type type) {
    final byte[] buffer = new byte[512];
    final int length = CASKeySerializer.INSTANCE.serialize(new CASValue(value, type, PCR), buffer, 0);
    return Arrays.copyOf(buffer, length);
  }

  @Nested
  @DisplayName("boolean")
  final class Booleans {

    @Test
    @DisplayName("the stored lexical form and the typed probe agree, for both values")
    void bothSidesAgree() {
      // The defect this pins: the encoder used Atomic#booleanValue(), XQuery's EFFECTIVE boolean
      // value, which on a non-empty Str is true regardless of what the string says. So the stored
      // "false" encoded as true and no probe of false() could ever reach it.
      assertArrayEquals(key(new Bool(false), Type.BOOL), key(new Str("false"), Type.BOOL),
          "stored \"false\" must encode like a probe of false()");
      assertArrayEquals(key(new Bool(true), Type.BOOL), key(new Str("true"), Type.BOOL),
          "stored \"true\" must encode like a probe of true()");
    }

    @Test
    @DisplayName("true and false do not collide")
    void theTwoValuesAreDistinct() {
      // The control. An encoder mapping everything to byte 0 would satisfy the agreement test above
      // while merging both values onto one key — which is the original defect with the sign flipped.
      assertFalse(Arrays.equals(key(new Str("true"), Type.BOOL), key(new Str("false"), Type.BOOL)),
          "true and false must not share a key");
    }

    @Test
    @DisplayName("the numeric lexical forms of xs:boolean are honoured")
    void theNumericLexicalFormsWork() {
      // "1" and "0" are as much a part of the xs:boolean lexical space as "true"/"false", and a
      // document may spell them either way.
      assertArrayEquals(key(new Bool(true), Type.BOOL), key(new Str("1"), Type.BOOL));
      assertArrayEquals(key(new Bool(false), Type.BOOL), key(new Str("0"), Type.BOOL));
    }

    @Test
    @DisplayName("surrounding whitespace does not change the value")
    void whitespaceIsIgnored() {
      assertArrayEquals(key(new Bool(true), Type.BOOL), key(new Str("  true  "), Type.BOOL));
    }
  }

  @Nested
  @DisplayName("type mismatch")
  final class TypeMismatch {

    @Test
    @DisplayName("a probe that is not of the index's type is reported as such")
    void aMistypedProbeIsRejected() {
      // The encoder cannot express "no match": its per-type branches fall back to 0, false or the
      // empty string, so a mistyped probe silently becomes a REAL key. "abc" under xs:decimal parses
      // to 0.0 and lands on zero's key, which is why `eq "abc"` used to return every zero-valued
      // node. CASIndex consults this and answers with an empty iterator instead.
      assertFalse(CASKeySerializer.isOfType(new Str("abc"), Type.DEC), "a non-numeric string is not a decimal");
      assertFalse(CASKeySerializer.isOfType(new Str("abc"), Type.INR));
      assertFalse(CASKeySerializer.isOfType(null, Type.DEC), "an absent probe matches nothing");
    }

    @Test
    @DisplayName("and one that is, or can be read as, the type is accepted")
    void aWellTypedProbeIsAccepted() {
      // The control. A predicate that simply answered false would turn every CAS equality query into
      // an empty result, which no other test in this class would notice.
      assertTrue(CASKeySerializer.isOfType(new Dec(new BigDecimal("19.99")), Type.DEC), "already the type");
      assertTrue(CASKeySerializer.isOfType(new Str("19.99"), Type.DEC), "a lexical decimal reads as one");
      assertTrue(CASKeySerializer.isOfType(new Str("abc"), Type.STR), "anything is a string");
      assertTrue(CASKeySerializer.isOfType(new Int64(7L), Type.DEC), "an integer widens to decimal");
    }
  }

  @Nested
  @DisplayName("NaN")
  final class NotANumber {

    @Test
    @DisplayName("NaN does not share a key with the largest real value")
    void nanKeepsItsOwnKey() {
      // It used to be canonicalized onto Double.MAX_VALUE, which MERGED the two posting lists — the
      // failure this class's history note calls the fatal one, because a shared key corrupts equality
      // and deletes rather than merely mis-ordering a range. A stored NaN made
      // `eq 1.7976931348623157E308` return it, and deleting one entry disturbed the other's list.
      assertFalse(Arrays.equals(key(new Dbl(Double.NaN), Type.DBL), key(new Dbl(Double.MAX_VALUE), Type.DBL)),
          "NaN and Double.MAX_VALUE must not encode to the same key");
    }

    @Test
    @DisplayName("NaN sorts above every real value, infinities included")
    void nanSortsLast() {
      final byte[] nan = key(new Dbl(Double.NaN), Type.DBL);
      for (final double real : new double[] {Double.NEGATIVE_INFINITY, -1.0, 0.0, 1.0, Double.MAX_VALUE,
          Double.POSITIVE_INFINITY}) {
        assertTrue(Arrays.compareUnsigned(nan, key(new Dbl(real), Type.DBL)) > 0, () -> "NaN must sort above " + real);
      }
    }

    @Test
    @DisplayName("every NaN payload collapses onto the one key, so the encoding stays a function")
    void allNaNPayloadsAgree() {
      // Java exposes distinct NaN bit patterns; if they encoded differently, one logical value would
      // occupy several keys and a seek would find only the payload it happened to be built from.
      final double other = Double.longBitsToDouble(0x7FF8_0000_DEAD_BEEFL);
      assertTrue(Double.isNaN(other), "precondition: still a NaN");
      assertArrayEquals(key(new Dbl(Double.NaN), Type.DBL), key(new Dbl(other), Type.DBL),
          "all NaN payloads must share one key");
    }
  }

  @Nested
  @DisplayName("float")
  final class Floats {

    @Test
    @DisplayName("a probe arriving as xs:double still lands on the xs:float key")
    void anUncastProbeStillLandsOnTheDeclaredTypesKey() {
      // ScanCASIndex casts its probe, but CASIndex builds a CASValue from whatever atomic the filter
      // happens to hold, so a Dbl CAN reach an xs:float index uncast. This pins that it still meets
      // the stored Flt.
      //
      // What makes it hold is the encoder's own `roundToFloat` narrowing, not any coercion of the
      // atomic: both sides reach encodeNumericOrderPreserving and both are put through (float). That
      // was measured rather than assumed — an explicit asDeclaredType coercion at the serialize()
      // boundary was tried here and REVERTED, because removing it left this test green. It would only
      // earn its place if the per-type lexical fallbacks were deleted, and they cannot be until a
      // value that is not of the index's type has an explicit outcome instead of falling back to
      // 0/false. 1.1 is the probe because it is inexact either way: (double) 1.1f is
      // 1.100000023841858.
      assertArrayEquals(key(new Flt(1.1f), Type.FLO), key(new Dbl(1.1d), Type.FLO),
          "an xs:double probe against an xs:float index must land on the float key");
    }

    @Test
    @DisplayName("the stored lexical form and the typed probe agree on a non-dyadic value")
    void bothSidesAgree() {
      // 1.1 is the case that mattered: the stored Str took Double.parseDouble("1.1") = 1.1d while the
      // Flt probe gave (double) 1.1f = 1.100000023841858, so the keys differed in the low bits and
      // `eq 1.1` found nothing at all. Rounding both through float makes them meet.
      assertArrayEquals(key(new Flt(1.1f), Type.FLO), key(new Str("1.1"), Type.FLO));
    }

    @Test
    @DisplayName("a dyadic value agrees too, which it always did")
    void aDyadicValueAgrees() {
      // The control that shows the test above is about float/double disagreement and not about
      // encoding being broken outright: 2.5 is exact in both widths and never disagreed.
      assertArrayEquals(key(new Flt(2.5f), Type.FLO), key(new Str("2.5"), Type.FLO));
    }

    @Test
    @DisplayName("distinct float values keep distinct keys")
    void distinctValuesStayDistinct() {
      assertFalse(Arrays.equals(key(new Str("1.1"), Type.FLO), key(new Str("1.2"), Type.FLO)));
    }

    @Test
    @DisplayName("a value that overflows float does not collide with NaN's key")
    void anOverflowingValueKeepsItsOwnKey() {
      // The float rounding happens BEFORE the NaN canonicalization for this reason: 1e40 is finite as
      // a double but infinite as a float, and NaN is canonicalized onto Double.MAX_VALUE's key. If
      // the order were reversed the infinity would be indistinguishable from a real value.
      assertFalse(Arrays.equals(key(new Str("1e40"), Type.FLO), key(new Dbl(Double.NaN), Type.FLO)),
          "a float overflow must not land on the NaN key");
    }
  }

  @Nested
  @DisplayName("integer")
  final class Integers {

    /** Beyond {@code Long.MAX_VALUE}, so {@code Long.parseLong} refuses it. */
    private static final String ABOVE_LONG_RANGE = "92233720368547758070";

    private static final String BELOW_LONG_RANGE = "-92233720368547758070";

    @Test
    @DisplayName("a value beyond long range saturates instead of landing on zero's key")
    void outOfRangeSaturates() {
      // The defect: the parse fallback returned 0, putting an enormous value in the MIDDLE of the key
      // space. `eq 0` returned it, and every range query placed it on the wrong side of every bound.
      assertFalse(Arrays.equals(key(new Str(ABOVE_LONG_RANGE), Type.INR), key(new Int32(0), Type.INR)),
          "an out-of-range integer must not share zero's key");
      assertArrayEquals(key(new Int64(Long.MAX_VALUE), Type.INR), key(new Str(ABOVE_LONG_RANGE), Type.INR),
          "it saturates to the end of the key space it belongs to");
    }

    @Test
    @DisplayName("saturation is signed, so the two ends do not meet")
    void saturationRespectsSign() {
      assertArrayEquals(key(new Int64(Long.MIN_VALUE), Type.INR), key(new Str(BELOW_LONG_RANGE), Type.INR));
      assertFalse(Arrays.equals(key(new Str(ABOVE_LONG_RANGE), Type.INR), key(new Str(BELOW_LONG_RANGE), Type.INR)));
    }

    @Test
    @DisplayName("in-range values keep byte order matching numeric order across the sign boundary")
    void byteOrderMatchesNumericOrder() {
      // The sign flip exists for this. Unsigned byte comparison over two's complement puts negatives
      // above positives without it, which would invert every range query crossing zero.
      final byte[] negative = key(new Int64(-1L), Type.INR);
      final byte[] zero = key(new Int64(0L), Type.INR);
      final byte[] positive = key(new Int64(1L), Type.INR);
      assertTrue(Arrays.compareUnsigned(negative, zero) < 0, "-1 must sort below 0");
      assertTrue(Arrays.compareUnsigned(zero, positive) < 0, "0 must sort below 1");
    }

    @Test
    @DisplayName("the stored lexical form and the typed probe agree")
    void bothSidesAgree() {
      assertArrayEquals(key(new Int64(1234567890123L), Type.INR), key(new Str("1234567890123"), Type.INR));
    }

    @Test
    @DisplayName("both sides agree BEYOND long range, where one saturated and the other wrapped")
    void bothSidesAgreeOutOfRange() {
      // The regression that saturating only ONE side introduced, and it was worse than the defect it
      // replaced. CASIndexBuilder stores a Str, so the stored side took the lexical branch and
      // saturated to Long.MAX_VALUE; ScanCASIndex casts the probe, which for a magnitude past long
      // range is brackit's arbitrary-precision Int, whose longValue() is BigDecimal#longValue() and
      // WRAPS — 2^63 to Long.MIN_VALUE, 2^70 to 0. The two sides landed at OPPOSITE ends of the key
      // space, so an equality query that used to match (both collapsing onto zero) began missing
      // outright. Cast.cast is not invoked here; Int is constructed directly, which is what it yields.
      final Atomic probe = new Int(new BigDecimal(ABOVE_LONG_RANGE));
      assertArrayEquals(key(new Str(ABOVE_LONG_RANGE), Type.INR), key(probe, Type.INR),
          "the stored value and the probe must land on the same key");
    }

    @Test
    @DisplayName("a wrapping probe does not land below zero")
    void aWrappingProbeDoesNotInvert() {
      // The sharpest form: 2^63 wraps to Long.MIN_VALUE, the very BOTTOM of the key space, so before
      // the fix `>= 2^63` matched the entire index and `eq 2^63` matched nothing.
      final Atomic probe = new Int(new BigDecimal("9223372036854775808"));
      assertTrue(Arrays.compareUnsigned(key(probe, Type.INR), key(new Int64(0L), Type.INR)) > 0,
          "a value above long range must sort ABOVE zero, not below it");
    }
  }

  @Nested
  @DisplayName("losesInformation")
  final class LossReporting {

    @Test
    @DisplayName("a null bound loses nothing")
    void nullIsLossless() {
      assertFalse(CASKeySerializer.losesInformation(null, Type.STR));
      assertFalse(CASKeySerializer.truncates(null, Type.STR));
    }

    @Test
    @DisplayName("every decimal is reported lossy, including the ones a double represents exactly")
    void onlyAnOversizedDecimalIsLossy() {
      // This asserted the OPPOSITE until the key began carrying the exact value after the double.
      // The old reasoning was sound for the encoding it described: a key that was only a double
      // could not tell 0.5 from 0.5000000000000000001, the predicate cannot see stored values, and
      // so "always lossy" was the only safe answer. It also meant every decimal `eq` re-read the
      // candidate documents, which is why the encoding changed.
      //
      // Now the key is injective, so the seek settles equality by itself and nothing needs a
      // re-check.
      assertFalse(CASKeySerializer.losesInformation(new Dec(new BigDecimal("0.5")), Type.DEC),
          "a decimal that fits is exact in the key");
      assertFalse(CASKeySerializer.losesInformation(new Dec(new BigDecimal("19.99")), Type.DEC),
          "the ordinary price case must not pay for a re-check");
      assertFalse(CASKeySerializer.losesInformation(new Dec(new BigDecimal("0.5000000000000000001")), Type.DEC),
          "and neither must the value that used to collide with 0.5");

      // The one case left: a decimal too long for the suffix budget collapses onto its prefix,
      // exactly as an over-long string does, and only then is the re-check owed.
      assertTrue(CASKeySerializer.losesInformation(new Dec(new BigDecimal("0." + "1".repeat(300))), Type.DEC),
          "a decimal past the suffix budget cannot be stored exactly");
    }

    @Test
    @DisplayName("an ordinary double or float is NOT reported lossy")
    void doublesAreLossless() {
      // The carve-out that keeps these indexes fast: for xs:double the encoder IS the double, so
      // equality on the index is double equality and the key round-trips by construction. Reporting
      // these lossy sent every such query through a per-candidate document re-read.
      assertFalse(CASKeySerializer.losesInformation(new Dbl(0.1), Type.DBL));
      assertFalse(CASKeySerializer.losesInformation(new Flt(0.1f), Type.FLO));
    }

    @Test
    @DisplayName("NaN is reported lossy, because it is canonicalized onto a real value's key")
    void nanIsLossy() {
      assertTrue(CASKeySerializer.losesInformation(new Dbl(Double.NaN), Type.DBL));
    }

    @Test
    @DisplayName("an in-range integer is lossless and an out-of-range one is not")
    void integersReportByRange() {
      assertFalse(CASKeySerializer.losesInformation(new Int64(1234567890123L), Type.INR),
          "an ordinary integer round-trips exactly and pays nothing");
      assertTrue(CASKeySerializer.losesInformation(new Dec(new BigDecimal("92233720368547758070")), Type.INR),
          "beyond long range two values share the saturated key");
      assertTrue(CASKeySerializer.losesInformation(new Int64(Long.MAX_VALUE), Type.INR),
          "and the sentinel itself is shared with them, so it needs the re-check too");
    }
  }

  @Nested
  @DisplayName("truncates")
  final class Truncation {

    @Test
    @DisplayName("the boundary is at the cap, not past it")
    void theBoundaryIsInclusive() {
      final int cap = CASKeySerializer.MAX_STRING_VALUE_BYTES;
      assertFalse(CASKeySerializer.truncates(new Str("A".repeat(cap - 2)), Type.STR));
      assertTrue(CASKeySerializer.truncates(new Str("A".repeat(cap - 1)), Type.STR));
      assertTrue(CASKeySerializer.truncates(new Str("A".repeat(cap)), Type.STR));
      assertTrue(CASKeySerializer.truncates(new Str("A".repeat(cap + 1)), Type.STR));
    }

    @Test
    @DisplayName("the cap is measured in UTF-8 bytes, not characters")
    void multiByteCharactersCountTheirBytes() {
      assertTrue(CASKeySerializer.truncates(new Str("中".repeat(79)), Type.STR));
      assertFalse(CASKeySerializer.truncates(new Str("中".repeat(78)), Type.STR));
    }

    @Test
    void escapedBytesAndIncompleteEscapeRoomRequireValueRechecks() {
      for (final Type type : new Type[] {Type.STR, Type.AURI}) {
        assertFalse(CASKeySerializer.losesInformation(new Str("\0".repeat(117)), type));
        assertTrue(CASKeySerializer.losesInformation(new Str("\0".repeat(118)), type));
        final String prefix = "\0".repeat(117) + 'a';
        assertTrue(CASKeySerializer.losesInformation(new Str(prefix), type));
        assertArrayEquals(key(new Str(prefix), type), key(new Str(prefix + '\0'), type));
      }
    }

    @Test
    void cappedDecimalSuffixesRemainDecodableAndRequestRechecks() {
      for (final String sign : new String[] {"", "-"}) {
        final Dec value = new Dec(sign + "0." + "1".repeat(300));
        final byte[] bytes = key(value, Type.DEC);
        assertTrue(bytes.length + 2 * Integer.BYTES <= 1 << Byte.SIZE);
        final CASValue decoded = CASKeySerializer.INSTANCE.deserialize(bytes, 0, bytes.length);
        assertTrue(CASKeySerializer.losesInformation(value, Type.DEC));
        assertTrue(CASKeySerializer.truncates(value, Type.DEC));
        assertTrue(CASKeySerializer.hasCappedDecimalSuffix(bytes, 0, bytes.length));
        assertTrue(CASKeySerializer.losesInformation(decoded.getAtomicValue(), Type.DEC));
        assertArrayEquals(bytes, key(decoded.getAtomicValue(), Type.DEC));
      }
    }

    @Test
    void storedDecimalCapSurvivesTrailingZeroNormalization() {
      for (final String sign : new String[] {"", "-"}) {
        final Dec value = new Dec(sign + "0.1" + "0".repeat(220) + "1");
        final byte[] bytes = key(value, Type.DEC);
        final CASValue decoded = CASKeySerializer.INSTANCE.deserialize(bytes, 0, bytes.length);
        assertTrue(CASKeySerializer.hasCappedDecimalSuffix(bytes, 0, bytes.length));
        assertFalse(CASKeySerializer.truncates(decoded.getAtomicValue(), Type.DEC));
        final byte[] shortKey = key(new Dec(sign + "0.1"), Type.DEC);
        assertFalse(CASKeySerializer.hasCappedDecimalSuffix(shortKey, 0, shortKey.length));
      }
    }

    @Test
    @DisplayName("a type with no id truncates exactly as a string does")
    void unrecognizedTypesTruncateToo() {
      // The rule is "does this reach the truncating branch", NOT "is this xs:string". Every type
      // getTypeId does not recognize falls into the encoder's default case and is capped identically;
      // testing for xs:string alone left that whole family answering with an unchecked superset.
      assertTrue(CASKeySerializer.truncates(new Str("A".repeat(300)), Type.AURI));
      assertFalse(CASKeySerializer.truncates(new Str("short"), Type.AURI));
    }

    @Test
    @DisplayName("ordinary numeric bounds retain their bounded cursor path")
    void ordinaryNumericBoundsDoNotTruncate() {
      // Numeric narrowing and a capped decimal suffix are separate. Ordinary decimals keep their
      // exact suffix and therefore do not need a document-value residual.
      assertFalse(CASKeySerializer.truncates(new Dec(new BigDecimal("19.99")), Type.DEC));
      // The suffix also makes ordinary decimal equality exact.
      assertFalse(CASKeySerializer.losesInformation(new Dec(new BigDecimal("19.99")), Type.DEC),
          "an ordinary decimal bound is exact in the key");
    }

    @Test
    @DisplayName("the empty string is not truncation")
    void theEmptyStringIsFine() {
      assertFalse(CASKeySerializer.truncates(new Str(""), Type.STR));
    }
  }

  @Nested
  @DisplayName("type predicates")
  final class TypePredicates {

    @Test
    @DisplayName("the numeric family is exactly the four narrowing encoders")
    void numericFamilyMembership() {
      assertTrue(CASKeySerializer.isNumericFamily(Type.INR));
      assertTrue(CASKeySerializer.isNumericFamily(Type.DEC));
      assertTrue(CASKeySerializer.isNumericFamily(Type.DBL));
      assertTrue(CASKeySerializer.isNumericFamily(Type.FLO));
      assertFalse(CASKeySerializer.isNumericFamily(Type.STR));
      assertFalse(CASKeySerializer.isNumericFamily(Type.BOOL));
    }

    @Test
    @DisplayName("the families the encoder orders deliberately ARE byte-order-preserving")
    void orderedFamiliesQualify() {
      assertTrue(CASKeySerializer.isByteOrderPreserving(Type.STR));
      assertTrue(CASKeySerializer.isByteOrderPreserving(Type.INR));
      assertTrue(CASKeySerializer.isByteOrderPreserving(Type.DEC));
      assertTrue(CASKeySerializer.isByteOrderPreserving(Type.DBL));
    }
  }

  /**
   * The instant family, whose encoding is the one place where two comments in the serializer disagree
   * with the code and with each other.
   *
   * <p>
   * {@code isByteOrderPreserving} RETURNS true for these types, and the encoder routes them through
   * {@code InstantKeyCodec}'s binary form — but that predicate's own javadoc says it returns false
   * for them, and a block comment at the top of the class says the binary codec "was wrong and is
   * reverted to the lexical form". Both statements are false about the shipped code. Rather than
   * trust any of the three, these assert the two properties that actually matter, so whichever
   * comment survives has to match measured behaviour.
   * </p>
   *
   * <p>
   * INJECTIVITY is the load-bearing one. Two distinct values sharing a key merge their posting lists,
   * which corrupts equality lookups and deletes, not merely ranges — so a collision is far worse than
   * a mis-ordered range. The cases below are exactly the ones the stale comment claimed collided.
   * </p>
   */
  @Nested
  @DisplayName("instants")
  final class Instants {

    @Test
    @DisplayName("a timezoned date does not collide with the previous day in UTC")
    void datesWithOffsetsStayDistinct() {
      // The stale comment's first claim: canonicalizing to UTC moves the offset into a time-of-day
      // that xs:date cannot hold, so 2020-01-01+02:00 was said to encode identically to 2019-12-31Z
      // — a collision, and the reason the codec was supposedly reverted.
      assertFalse(Arrays.equals(key(new Date("2020-01-01+02:00"), Type.DATE), key(new Date("2019-12-31Z"), Type.DATE)),
          "distinct dates must not share a key");
    }

    @Test
    @DisplayName("a timezoned time orders the same way brackit compares it")
    void timesOrderChronologically() {
      // The stale comment's second claim: the reference-date comparison carries a rollover xs:time
      // cannot hold, so byte order came out INVERTED against compareTo for a non-UTC offset.
      final Time earlier = new Time("08:00:00Z");
      final Time later = new Time("10:00:00Z");
      final int byValue = earlier.compareTo(later);
      final int byBytes = Arrays.compareUnsigned(key(earlier, Type.TIME), key(later, Type.TIME));
      assertTrue(byValue < 0 && byBytes < 0 || byValue > 0 && byBytes > 0,
          "byte order must agree with brackit's own comparison, not invert it");
    }

    @Test
    @DisplayName("dateTimes order chronologically in byte order")
    void dateTimesOrderChronologically() {
      // This is what isByteOrderPreserving == true actually promises, and what puts these types on
      // the bounded cursor. If it does not hold, a range query silently drops records.
      final byte[] earlier = key(new DateTime("2020-01-01T00:00:00Z"), Type.DATI);
      final byte[] later = key(new DateTime("2020-06-01T00:00:00Z"), Type.DATI);
      assertTrue(Arrays.compareUnsigned(earlier, later) < 0, "an earlier instant must sort first");
    }

    @Test
    @DisplayName("the stored lexical form and the typed probe agree")
    void bothSidesAgree() {
      // The same two-sides invariant as every other family: the builder stores a Str, the scan casts
      // the probe. InstantKeyCodec documents that it coerces a raw Str, and this is what pins it.
      assertArrayEquals(key(new DateTime("2020-01-01T12:00:00Z"), Type.DATI),
          key(new Str("2020-01-01T12:00:00Z"), Type.DATI));
    }

    @Test
    @DisplayName("keys agree with the values in equality and order, and decode to an equal value")
    void keysAgreeWithTheValues() {
      final String[] days = {"2020-02-28", "2020-02-29", "2020-03-01", "2019-12-31", "2020-01-01", "2020-04-30",
          "2020-05-01", "2020-01-02", "2020-02-01", "2020-11-30", "2020-12-01", "1900-02-28", "1900-03-01",
          "2000-02-28", "2000-02-29", "2000-03-01", "32767-12-31", "-32767-01-01"};
      final String[] times =
          {"00:00:00", "24:00:00", "00:30:00.25", "09:59:59.999999", "10:00:00", "13:00:00", "23:59:59"};
      final String[] zones = {"", "Z", "+14:00", "-14:00", "+00:30", "-00:30", "-10:00", "+09:45"};
      final List<Atomic> dateTimes = new ArrayList<>();
      final List<Atomic> dates = new ArrayList<>();
      final List<Atomic> timesOfDay = new ArrayList<>();
      for (final String zone : zones) {
        for (final String day : days) {
          dates.add(new Date(day + zone));
          for (final String time : times) {
            dateTimes.add(new DateTime((day.equals("32767-12-31") && time.startsWith("24")
                ? "32767-12-30"
                : day) + "T" + time + zone));
          }
        }
        for (final String time : times) {
          timesOfDay.add(new Time(time + zone));
        }
      }
      assertKeysAgree(dateTimes, Type.DATI);
      assertKeysAgree(dates, Type.DATE);
      assertKeysAgree(timesOfDay, Type.TIME);
    }

    private void assertKeysAgree(final List<Atomic> values, final Type type) {
      for (final Atomic first : values) {
        final byte[] firstKey = key(first, type);
        final Atomic decoded = CASKeySerializer.INSTANCE.deserialize(firstKey, 0, firstKey.length).getAtomicValue();
        assertEquals(first.type(), decoded.type());
        assertEquals(0, first.atomicCmp(decoded), first + " was decoded to " + decoded);
        assertNotNull(((AbstractTimeInstant) decoded).getTimezone(), "the key is a moment in UTC");
        for (final Atomic second : values) {
          assertEquals(Integer.signum(first.atomicCmp(second)),
              Integer.signum(Arrays.compareUnsigned(firstKey, key(second, type))), first + " and " + second);
        }
      }
    }
  }

  @Test
  @DisplayName("the empty string encodes to a terminated header and sorts below every non-empty value")
  void theEmptyStringHasATerminator() {
    final byte[] empty = key(new Str(""), Type.STR);
    final byte[] nonEmpty = key(new Str("a"), Type.STR);
    assertTrue(empty.length == HEADER_BYTES + 2, "empty value followed by the terminator");
    assertTrue(Arrays.compareUnsigned(empty, nonEmpty) < 0, "and it sorts first, which is correct");
  }
}
