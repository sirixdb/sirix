package io.sirix.access.trx.node;

import io.sirix.JsonTestHelper;
import io.sirix.JsonTestHelper.PATHS;
import io.sirix.access.ReadTransactionScope;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.spy;

/**
 * QRY-802: a transaction that fails to close keeps no other open and does not replace the failure.
 */
final class ReadTransactionReleaseFailureTest {
  /** Far above what a healthy read takes. */
  private static final Duration BOUND = Duration.ofSeconds(30);

  @BeforeEach
  void setUp() {
    JsonTestHelper.deleteEverything();
  }

  @AfterEach
  void tearDown() {
    JsonTestHelper.deleteEverything();
  }

  @ParameterizedTest
  @ValueSource(ints = {0, 1, 2})
  void theOthersAreClosedAndTheCloseFailureIsSuppressed(final int failing) {
    final var database = JsonTestHelper.getDatabase(PATHS.PATH1.getFile());
    @SuppressWarnings("unchecked")
    final var session =
        (AbstractResourceSession<JsonNodeReadOnlyTrx, JsonNodeTrx>) (AbstractResourceSession<?, ?>) database.beginResourceSession(
            JsonTestHelper.RESOURCE);
    final ReadTransactionScope scope = new ReadTransactionScope(BOUND);
    final List<JsonNodeReadOnlyTrx> readers = new ArrayList<>();
    scope.run(() -> {
      for (int i = 0; i < 3; i++) {
        readers.add(session.beginNodeReadOnlyTrx());
      }
    });
    final JsonNodeReadOnlyTrx broken = readers.remove(failing);
    final JsonNodeReadOnlyTrx refusing = spy(broken);
    final RuntimeException closeFailure = new IllegalStateException("close failed");
    doThrow(closeFailure).when(refusing).close();
    session.nodeTrxMap.put(broken.getId(), refusing);

    final RuntimeException queryFailure = new IllegalStateException("query failed");
    scope.release(queryFailure);

    for (final JsonNodeReadOnlyTrx reader : readers) {
      assertTrue(reader.isClosed());
    }
    assertArrayEquals(new Throwable[] {closeFailure}, queryFailure.getSuppressed());
    broken.close();
  }
}
