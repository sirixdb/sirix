/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.spec.Verifies;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.constraints.IntRange;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

/** FMT-263: whatever becomes a number comes back as the same bytes, and the numbers sort as the times. */
@Verifies("FMT-263")
final class TimestampTextPropertyTest {

  private static final int[] TIME_CLASSES = {ValueClass.DATE, ValueClass.TIME_T, ValueClass.TIME_SPACE,
      ValueClass.TIME_Z, ValueClass.TIME_MILLIS};

  /** Texts of the lengths of the forms, made of the characters that times are made of. */
  @Provide
  Arbitrary<String> almostTimes() {
    return Arbitraries.of("dddd-0d-0d", "dddd-0d-0dT0d:dd:dd", "dddd-0d-1d 1d:dd:dd",
        "dddd-1d-2dT0d:dd:ddZ", "dddd-0d-3dT2d:dd:dd.dddZ", "dddd-02-2d", "xxxxxxxxxx", "xxxxxxxxxxxxxxxxxxx",
        "xxxxxxxxxxxxxxxxxxxx", "xxxxxxxxxxxxxxxxxxxxxxxx").flatMap(
            pattern -> Arbitraries.randomValue(random -> {
              final StringBuilder text = new StringBuilder(pattern.length());
              for (int i = 0; i < pattern.length(); i++) {
                text.append(switch (pattern.charAt(i)) {
                  case 'd' -> (char) ('0' + random.nextInt(10));
                  case 'x' -> "0123456789-T:Z. ".charAt(random.nextInt(16));
                  default -> pattern.charAt(i);
                });
              }
              return text.toString();
            }));
  }

  @Property(tries = 20_000)
  void whatBecomesANumberComesBack(@ForAll("almostTimes") final String text, @ForAll @IntRange(max = 9) final int at) {
    final byte[] bytes = text.getBytes(StandardCharsets.US_ASCII);
    try (Arena arena = Arena.ofConfined()) {
      final MemorySegment page = arena.allocate(bytes.length + 10L);
      MemorySegment.copy(bytes, 0, page, ValueLayout.JAVA_BYTE, at, bytes.length);
      final int timeClass = TimestampText.classOf(page, at, bytes.length);
      if (timeClass == ValueClass.TEXT) {
        return;
      }
      final long number = TimestampText.parse(page, at, timeClass);
      if (number == TimestampText.NOT_A_TIME) {
        return;
      }
      final byte[] written = new byte[bytes.length + 10];
      Arrays.fill(written, (byte) '#');
      assertEquals(bytes.length, TimestampText.write(number, timeClass, written, at));
      final byte[] expected = new byte[written.length];
      Arrays.fill(expected, (byte) '#');
      System.arraycopy(bytes, 0, expected, at, bytes.length);
      assertArrayEquals(expected, written, text);
    }
  }

  @Property(tries = 20_000)
  void numbersSortAsTheirTexts(@ForAll @IntRange(max = 4) final int form, @ForAll final long one,
      @ForAll final long other) {
    final int timeClass = TIME_CLASSES[form];
    final long first = inRange(one, timeClass);
    final long second = inRange(other, timeClass);
    final byte[] firstText = new byte[TimestampText.length(timeClass)];
    final byte[] secondText = new byte[TimestampText.length(timeClass)];
    TimestampText.write(first, timeClass, firstText, 0);
    TimestampText.write(second, timeClass, secondText, 0);
    assertEquals(Long.signum(Long.compare(first, second)), Integer.signum(Arrays.compare(firstText, secondText)));
    assertEquals(first, TimestampText.parse(MemorySegment.ofArray(firstText), 0, timeClass));
  }

  /** Any number moved into the range of the class. */
  private static long inRange(final long number, final int timeClass) {
    final long day = Math.floorMod(number, 3_652_059L);
    final long rest = number >>> 32;
    return switch (timeClass) {
      case ValueClass.DATE -> day - 719_162;
      case ValueClass.TIME_MILLIS -> (day + 306) << 27 | rest % 86_400_000;
      default -> (day - 719_162) * 86_400 + rest % 86_400;
    };
  }
}
