package io.sirix.service.json.shredder;

import java.io.IOException;
import java.io.StringReader;
import java.util.concurrent.atomic.AtomicBoolean;
import com.google.gson.stream.JsonToken;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The reader without a load; {@code SessionCloseDuringLongChangeTest} has the load and the close.
 */
@Verifies("TXN-506")
@Timeout(value = 9, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
final class WaitingJsonReaderTest {

  @Test
  void readsAnInputOfManyBlocksAndClosesIt() throws IOException {
    final int count = 5_000;
    final StringBuilder text = new StringBuilder("[0");
    for (int i = 1; i < count; i++) {
      text.append(',').append(i);
    }
    final AtomicBoolean closed = new AtomicBoolean();
    final StringReader input = new StringReader(text.append(']').toString()) {
      @Override
      public void close() {
        closed.set(true);
        super.close();
      }
    };
    try (WaitingJsonReader reader = new WaitingJsonReader(input)) {
      reader.beginArray();
      for (int i = 0; i < count; i++) {
        assertEquals(i, reader.nextInt());
      }
      reader.endArray();
      assertEquals(JsonToken.END_DOCUMENT, reader.peek());
      assertFalse(closed.get());
    }
    assertTrue(closed.get(), "the connection must be given back");
  }

  @Test
  void refusesAMissingInputOrWriter() throws IOException {
    assertThrows(NullPointerException.class, () -> new WaitingJsonReader(null));
    try (WaitingJsonReader reader = new WaitingJsonReader(new StringReader("[]"))) {
      assertThrows(NullPointerException.class, () -> reader.loadInto(null));
    }
  }
}
