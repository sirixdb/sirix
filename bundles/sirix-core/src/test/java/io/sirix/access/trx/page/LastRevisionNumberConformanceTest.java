package io.sirix.access.trx.page;

import io.sirix.access.DatabaseType;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.JsonResourceSessionImpl;
import io.sirix.cache.BufferManager;
import io.sirix.exception.SirixIOException;
import io.sirix.io.Writer;
import io.sirix.page.UberPage;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** FMT-247: the last revision number of the format is refused by name, not passed over. */
@Verifies("FMT-247")
final class LastRevisionNumberConformanceTest {

  /** The uber page holds the number of revisions, 0 to this one, in a positive int32. */
  private static final int LAST = Integer.MAX_VALUE - 1;

  @Test
  @DisplayName("no transaction that would write a revision behind the last number opens")
  void nothingIsWrittenBehindTheLastRevision() {
    final Writer backend = mock(Writer.class);
    final RuntimeException refusal = openAfter(LAST, backend);
    assertEquals(SirixIOException.class, refusal.getClass());
    assertTrue(refusal.getMessage().contains("full") && refusal.getMessage().contains(Integer.toString(LAST)),
        refusal.getMessage());
    verify(backend).close();
  }

  @Test
  @DisplayName("the last number itself can still be written")
  void theLastRevisionIsNotRefused() {
    // The mocked store ends the opening later, for another reason than the revision number.
    final RuntimeException other = openAfter(LAST - 1, mock(Writer.class));
    assertFalse(String.valueOf(other.getMessage()).contains(Integer.toString(LAST)), other.getMessage());
  }

  /** What opening a writer reports on a resource named "full" whose newest revision is this one. */
  private static RuntimeException openAfter(final int newest, final Writer backend) {
    final JsonResourceSessionImpl session = mock(JsonResourceSessionImpl.class);
    when(session.getResourceConfig()).thenReturn(ResourceConfiguration.newBuilder("full").build());
    final var storageEngineWriterFactory = new StorageEngineWriterFactory(DatabaseType.JSON);
    final var uberPage = new UberPage(newest + 1);
    final var mockValue = mock(BufferManager.class);
    return assertThrows(RuntimeException.class, () -> storageEngineWriterFactory.createStorageEngineWriter(session,
        uberPage, backend, 1, newest, newest, newest, true, mockValue));
  }
}
