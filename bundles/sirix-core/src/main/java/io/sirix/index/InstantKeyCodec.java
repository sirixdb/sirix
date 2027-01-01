/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index;

import io.brackit.query.QueryException;
import io.brackit.query.atomic.AbstractTimeInstant;
import io.brackit.query.atomic.Atomic;
import io.brackit.query.atomic.DTD;
import io.brackit.query.atomic.Date;
import io.brackit.query.atomic.DateTime;
import io.brackit.query.atomic.Time;
import io.brackit.query.jdm.Type;

import java.nio.charset.StandardCharsets;
import java.util.Objects;

import static java.util.Objects.requireNonNull;

/**
 * Storage helper for the XQuery instant family — {@code xs:dateTime}, {@code xs:date} and
 * {@code xs:time}: it reduces a value to the absolute instant it denotes, so every HOT index
 * consumer agrees on representation and a byte-ordered scan orders them chronologically.
 *
 * <h2>A key is a moment in UTC</h2>
 * <p>
 * The value is reduced to the point on the timeline it denotes, and that is what is written.
 * Unsigned byte order is chronological order, and two spellings of one moment have one key, which
 * is what {@code eq} means for these types. A value without a timezone is one in the implicit
 * timezone, which is UTC. An {@code xs:date} denotes the start of its day, an {@code xs:time} a
 * moment of the reference date {@code 1972-12-31}; the key keeps the time of day of the one and the
 * day of the other, because {@code 2020-01-01+02:00} and {@code 2019-12-31Z} are two values.
 *
 * <p>
 * A year of the types fits in two bytes, the year of their moment in UTC need not. The year 32768
 * is written as the thirteenth month of 32767, which stands behind all others.
 *
 * @author Johannes Lichtenberger
 */
public final class InstantKeyCodec {

  private InstantKeyCodec() {
    throw new AssertionError("no instances");
  }

  /**
   * Whether {@code type} is one of the instant types this helper handles.
   *
   * <p>
   * Deliberately NOT including {@code xs:duration} and its subtypes: durations are only partially
   * ordered (a month is not a fixed number of days), so they have no place in an ordered index key.
   *
   * @param type the type to test, may be {@code null}
   * @return {@code true} iff {@code type} is {@code xs:dateTime}, {@code xs:date} or {@code xs:time}
   */
  public static boolean isInstantType(final Type type) {
    return type != null && (type.instanceOf(Type.DATI) || type.instanceOf(Type.DATE) || type.instanceOf(Type.TIME));
  }

  /** Bytes an encoded instant occupies: year(2) month(1) day(1) hours(1) minutes(1) micros(4). */
  public static final int BYTES = 10;

  /**
   * Reference date XQuery uses to compare bare {@code xs:time} values (§10.4 op:time-less-than).
   * Encoding relative to it is what preserves the ±1-day carry a timezone conversion can produce.
   */
  private static final short TIME_REFERENCE_YEAR = 1972;
  private static final byte TIME_REFERENCE_MONTH = 12;
  private static final byte TIME_REFERENCE_DAY = 31;

  private static final int MINUTES_PER_DAY = 24 * 60;

  private static final int MAX_TIMEZONE_MINUTES = 14 * 60;

  /**
   * Encode {@code value} into {@code dest} at {@code offset}, as the absolute instant it denotes.
   *
   * @param value the value; a raw {@code Str} carrying the lexical form is accepted and coerced,
   *        because that is what the index builders hand over
   * @param type the declared content type, used to coerce {@code value} when it is untyped
   * @param dest destination buffer, must hold {@link #BYTES} from {@code offset}
   * @param offset where to start writing
   * @return {@link #BYTES}
   */
  public static int encode(final Atomic value, final Type type, final byte[] dest, final int offset) {
    requireNonNull(value, "value");
    requireNonNull(dest, "dest");
    Objects.checkFromIndexSize(offset, BYTES, dest.length);

    final AbstractTimeInstant instant = asTimeInstant(value, type);
    int year = instant.getYear();
    int month = instant.getMonth();
    int day = instant.getDay();
    if (instant instanceof Time) {
      year = TIME_REFERENCE_YEAR;
      month = TIME_REFERENCE_MONTH;
      day = TIME_REFERENCE_DAY;
    }
    int minutes = instant.getHours() * 60 + instant.getMinutes();
    final DTD timezone = instant.getTimezone();
    if (timezone != null) {
      final int zoneMinutes = timezone.getHours() * 60 + timezone.getMinutes();
      minutes += timezone.isNegative()
          ? zoneMinutes
          : -zoneMinutes;
    }
    if (minutes < 0 || minutes >= MINUTES_PER_DAY) {
      day += Math.floorDiv(minutes, MINUTES_PER_DAY);
      minutes = Math.floorMod(minutes, MINUTES_PER_DAY);
      if (day < 1) {
        if (--month < 1) {
          month = 12;
          year--;
        }
        day += daysInMonth(year, month);
      } else if (day > daysInMonth(year, month)) {
        day -= daysInMonth(year, month);
        if (++month > 12 && year < Short.MAX_VALUE) {
          month = 1;
          year++;
        }
      }
    }
    final int signFlippedYear = (year ^ 0x8000) & 0xFFFF;
    final int micros = instant.getMicros();
    int pos = offset;
    dest[pos++] = (byte) (signFlippedYear >>> 8);
    dest[pos++] = (byte) signFlippedYear;
    dest[pos++] = (byte) month;
    dest[pos++] = (byte) day;
    dest[pos++] = (byte) (minutes / 60);
    dest[pos++] = (byte) (minutes % 60);
    dest[pos++] = (byte) (micros >>> 24);
    dest[pos++] = (byte) (micros >>> 16);
    dest[pos++] = (byte) (micros >>> 8);
    dest[pos] = (byte) micros;
    return BYTES;
  }

  /** Encode into a right-sized array, for callers that hand back a {@code byte[]}. */
  public static byte[] toBytes(final Atomic value, final Type type) {
    final byte[] out = new byte[BYTES];
    encode(value, type, out, 0);
    return out;
  }

  private static int daysInMonth(final int year, final int month) {
    return switch (month) {
      case 2 -> year % 4 == 0 && (year % 100 != 0 || year % 400 == 0)
          ? 29
          : 28;
      case 4, 6, 9, 11 -> 30;
      default -> 31;
    };
  }

  /**
   * Decode a key to a value of the type that is the same moment.
   *
   * <p>
   * The spelling of the stored value is not part of the key. A date or a time gets a timezone that
   * puts the moment on the start of a day or on the reference date; without it the value would be
   * another one.
   *
   * @param bytes buffer holding the key
   * @param offset offset of the encoded moment
   * @param length its length in bytes
   * @param type the declared content type, which selects the returned atomic's class
   * @return the decoded value
   */
  public static Atomic decode(final byte[] bytes, final int offset, final int length, final Type type) {
    requireNonNull(bytes, "bytes");
    if (length < BYTES) {
      throw new IllegalArgumentException("instant key holds " + length + " bytes, expected " + BYTES);
    }
    Objects.checkFromIndexSize(offset, BYTES, bytes.length);

    final int year = (short) ((((bytes[offset] & 0xFF) << 8) | (bytes[offset + 1] & 0xFF)) ^ 0x8000);
    final int month = bytes[offset + 2];
    final int day = bytes[offset + 3];
    final int minutes = bytes[offset + 4] * 60 + bytes[offset + 5];
    final int micros = ((bytes[offset + 6] & 0xFF) << 24) | ((bytes[offset + 7] & 0xFF) << 16)
        | ((bytes[offset + 8] & 0xFF) << 8) | (bytes[offset + 9] & 0xFF);
    if (type != null && type.instanceOf(Type.DATE)) {
      return dateAt(year, month, day, minutes);
    }
    if (type != null && type.instanceOf(Type.TIME)) {
      return timeAt(month, day, minutes, micros);
    }
    return new DateTime((short) year, (byte) month, (byte) day, (byte) (minutes / 60), (byte) (minutes % 60), micros,
        AbstractTimeInstant.UTC_TIMEZONE);
  }

  /** The date whose day starts the given minutes after the start of a day in UTC. */
  private static Date dateAt(final int year, final int month, final int day, final int minutes) {
    if (minutes <= MAX_TIMEZONE_MINUTES) {
      return new Date((short) year, (byte) month, (byte) day, timezone(-minutes));
    }
    // The next day started there; it is the same month, the next one or that of the next year.
    final boolean sameMonth = day < daysInMonth(year, month);
    final boolean sameYear = sameMonth || month < 12;
    return new Date((short) (sameYear
        ? year
        : year + 1),
        (byte) (sameMonth
            ? month
            : sameYear
                ? month + 1
                : 1),
        (byte) (sameMonth
            ? day + 1
            : 1),
        timezone(MINUTES_PER_DAY - minutes));
  }

  /** The time of the reference date that is the given moment of it or of a day beside it in UTC. */
  private static Time timeAt(final int month, final int day, final int minutes, final int micros) {
    final int zoneMinutes;
    if (day == TIME_REFERENCE_DAY) {
      zoneMinutes = 0;
    } else if (month == TIME_REFERENCE_MONTH) {
      zoneMinutes = MINUTES_PER_DAY - minutes;
    } else {
      zoneMinutes = -(minutes + 1);
    }
    final int local = Math.floorMod(minutes + zoneMinutes, MINUTES_PER_DAY);
    return new Time((byte) (local / 60), (byte) (local % 60), micros, timezone(zoneMinutes));
  }

  private static DTD timezone(final int minutes) {
    if (minutes == 0) {
      return AbstractTimeInstant.UTC_TIMEZONE;
    }
    final int magnitude = Math.abs(minutes);
    return new DTD(minutes < 0, 0, (byte) (magnitude / 60), (byte) (magnitude % 60), 0);
  }

  /**
   * Recover the typed instant from its lexical form.
   *
   * @param lexical the lexical form
   * @param type the declared content type, which selects the returned atomic's class
   * @return the typed value
   */
  public static Atomic fromLexical(final String lexical, final Type type) {
    requireNonNull(lexical, "lexical");
    try {
      if (type != null && type.instanceOf(Type.DATE)) {
        return new Date(lexical);
      }
      if (type != null && type.instanceOf(Type.TIME)) {
        return new Time(lexical);
      }
      return new DateTime(lexical);
    } catch (final QueryException e) {
      throw new IllegalArgumentException("value '" + lexical + "' is not a valid " + type, e);
    }
  }

  /**
   * Coerce to a typed instant. The CAS index builder and the change listener both hand a raw
   * {@link io.brackit.query.atomic.Str} carrying the document's lexical form while the declared type
   * says {@code xs:dateTime}, so the typed object has to be reconstructed rather than assumed.
   */
  private static AbstractTimeInstant asTimeInstant(final Atomic value, final Type type) {
    if (value instanceof AbstractTimeInstant instant) {
      return instant;
    }
    return (AbstractTimeInstant) fromLexical(value.stringValue(), type);
  }
}
