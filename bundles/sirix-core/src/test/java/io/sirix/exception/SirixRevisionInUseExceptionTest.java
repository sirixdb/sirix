package io.sirix.exception;

import io.sirix.exception.SirixRevisionInUseException.OpenReader;
import io.sirix.exception.SirixRevisionInUseException.ReaderKind;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * What the refusal of TXN-404 tells: the target, and every blocking reader with kind, ID and
 * revision.
 */
@Verifies("TXN-404")
final class SirixRevisionInUseExceptionTest {

  @Test
  void namesTheTargetAndEveryReader() {
    final List<OpenReader> readers = List.of(new OpenReader(ReaderKind.NODE_READ_TRANSACTION, 7, 3),
        new OpenReader(ReaderKind.STORAGE_ENGINE_READER, 5, 4));
    final SirixRevisionInUseException refusal = new SirixRevisionInUseException(2, readers);
    assertEquals(2, refusal.getTargetRevision());
    assertEquals(readers, refusal.getReaders());
    assertEquals("Cannot truncate to revision 2: open readers hold revisions it would remove: "
        + "node read transaction 7 at revision 3, storage engine reader 5 at revision 4. "
        + "Nothing was changed. Close them, or the sessions and query compile chains that opened them, "
        + "or let a running backup end, and repeat the call.", refusal.getMessage());
  }

  @Test
  void theMessageOfALongListSaysHowManyItLeavesOut() {
    final String complete = new SirixRevisionInUseException(2, readers(16)).getMessage();
    assertEquals(16, complete.split(" at revision ", -1).length - 1);
    assertEquals(-1, complete.indexOf(" more"));

    final SirixRevisionInUseException refusal = new SirixRevisionInUseException(2, readers(19));
    assertEquals(19, refusal.getReaders().size());
    assertEquals(complete.replace("revision 18.", "revision 18 and 3 more."), refusal.getMessage());
  }

  @Test
  void aRefusalNamesABlockingReader() {
    final List<OpenReader> kept = List.of(new OpenReader(ReaderKind.NODE_READ_TRANSACTION, 1, 2));
    assertThrows(IllegalArgumentException.class, () -> new SirixRevisionInUseException(2, kept));
    assertThrows(IllegalArgumentException.class, () -> new SirixRevisionInUseException(2, List.of()));
  }

  /** Readers 1 to {@code count} at the revisions from 3 on. */
  private static List<OpenReader> readers(final int count) {
    return IntStream.rangeClosed(1, count)
                    .mapToObj(id -> new OpenReader(ReaderKind.STORAGE_ENGINE_READER, id, id + 2))
                    .toList();
  }
}
