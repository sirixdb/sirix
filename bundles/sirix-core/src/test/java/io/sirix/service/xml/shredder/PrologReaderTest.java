package io.sirix.service.xml.shredder;

import io.sirix.spec.Verifies;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.IntRange;
import net.jqwik.api.constraints.Size;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.StringReader;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** JAPI-320: what is kept of a document is read again as it was read first. */
@Verifies("JAPI-320")
final class PrologReaderTest {

  private static final int TARGET = 700;

  /** Gives its characters in parts, as a connection does. */
  private static StringReader inParts(final String text, final int part, final AtomicInteger closed) {
    return new StringReader(text) {
      @Override
      public int read(final char[] target, final int offset, final int length) throws IOException {
        return super.read(target, offset, Math.min(length, part));
      }

      @Override
      public void close() {
        closed.incrementAndGet();
        super.close();
      }
    };
  }

  /**
   * The model is the text and a place in it. A step reads one character (0), sets a mark (1), returns
   * to it (2), keeps nothing more (3), or reads up to that many characters.
   */
  @Property(tries = 1_000)
  void itReadsLikeAPlaceInTheText(@ForAll @IntRange(max = 3_000) final int length,
      @ForAll @IntRange(min = 1, max = 900) final int part,
      @ForAll @Size(max = 60) final List<@IntRange(max = TARGET) Integer> steps) throws IOException {
    final StringBuilder characters = new StringBuilder(length);
    for (int i = 0; i < length; i++) {
      characters.append((char) (' ' + i));
    }
    final String text = characters.toString();
    try (final PrologReader reader = new PrologReader(inParts(text, part, new AtomicInteger()))) {
      assertTrue(reader.markSupported());
      int place = 0;
      int mark = -1;
      for (final int step : steps) {
        switch (step) {
          case 0 -> {
            assertEquals(place < length
                ? text.charAt(place++)
                : -1, reader.read());
          }
          case 1 -> {
            reader.mark(step);
            mark = place;
          }
          case 2 -> {
            if (mark != -1) {
              reader.reset();
              place = mark;
            }
          }
          case 3 -> {
            reader.mark(0);
            mark = -1;
          }
          default -> {
            final char[] target = new char[TARGET + 2];
            final int count = reader.read(target, 1, step);
            if (place == length) {
              assertEquals(-1, count);
            } else {
              assertTrue(count > 0 && count <= step, "read: " + count);
              assertEquals(text.substring(place, place + count), new String(target, 1, count));
              assertEquals(0, target[0] + target[count + 1], "characters outside the asked range");
              place += count;
            }
          }
        }
      }
    }
  }

  @Test
  void itClosesItsSourceAndRefusesARangeOutsideTheTarget() throws IOException {
    final AtomicInteger closed = new AtomicInteger();
    final PrologReader reader = new PrologReader(inParts("text", 4, closed));
    assertThrows(IndexOutOfBoundsException.class, () -> reader.read(new char[2], 1, 2));
    assertEquals('t', reader.read());
    reader.close();
    assertEquals(1, closed.get());
  }
}
