package io.sirix.access.trx.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.exception.SirixCorruptionException;
import io.sirix.exception.SirixIOException;
import io.sirix.exception.SirixRuntimeException;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.nio.channels.ClosedByInterruptException;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.concurrent.CancellationException;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** FMT-248, clause 2: which failure of a read names the page, and with which type. */
@Verifies("FMT-248")
final class UnreadablePageTest {

  private static final long PAGE = 4096L;

  private static ResourceConfiguration resource() {
    final ResourceConfiguration resource = ResourceConfiguration.newBuilder("the-resource").build();
    resource.resourcePath = Path.of("/secret/place/the-database/resources/the-resource");
    return resource;
  }

  private static void assertNamed(final Throwable failure, final Throwable cause) {
    final SirixCorruptionException corruption = assertInstanceOf(SirixCorruptionException.class, failure);
    assertEquals(PAGE, corruption.getPageKey());
    assertSame(cause, corruption.getCause());
    assertTrue(
        corruption.getMessage()
                  .startsWith(
                      "Page at offset 4096 of resource 'the-resource' in database 'the-database' cannot be read: "),
        corruption.getMessage());
    assertFalse(corruption.getMessage().contains("/secret"), corruption.getMessage());
  }

  /** The type callers of a read know. */
  static Stream<RuntimeException> ioFailures() {
    return Stream.of(new SirixIOException("too short"),
        new SirixIOException(new NoSuchFileException("/secret/place/sirix.data")));
  }

  static Stream<RuntimeException> rawFailures() {
    return Stream.of(new IndexOutOfBoundsException("index 7"), new NullPointerException(),
        new ClassCastException("kind"), new IllegalArgumentException("negative"));
  }

  @ParameterizedTest
  @MethodSource("ioFailures")
  void ioFailureKeepsItsTypeAndGainsTheName(final RuntimeException failure) {
    final RuntimeException named = UnreadablePage.named(resource(), PAGE, failure);
    assertInstanceOf(SirixIOException.class, named);
    assertNamed(named.getCause(), failure);
    assertEquals(named.getCause().getMessage(), named.getMessage());
  }

  @ParameterizedTest
  @MethodSource("rawFailures")
  void decodingFailureBecomesTheNamedCorruption(final RuntimeException failure) {
    assertNamed(UnreadablePage.named(resource(), PAGE, failure), failure);
  }

  /**
   * The loader of the tries reports a failed read as an IllegalStateException, on which routes
   * decline.
   */
  @ParameterizedTest
  @MethodSource("ioFailures")
  void failedReadOfATriePageStaysDeclinable(final RuntimeException failure) {
    final RuntimeException named = UnreadablePage.namedForTrie(resource(), PAGE, failure);
    assertEquals(IllegalStateException.class, named.getClass());
    assertNamed(named.getCause(), failure);
    assertEquals(named.getCause().getMessage(), named.getMessage());
  }

  @ParameterizedTest
  @MethodSource("rawFailures")
  void decodingFailureOfATriePageBecomesTheNamedCorruption(final RuntimeException failure) {
    assertNamed(UnreadablePage.namedForTrie(resource(), PAGE, failure), failure);
  }

  /**
   * A check that knows only the page, such as the one of a checksum list, gets the rest of the name.
   */
  @Test
  void corruptionWithoutItsResourceGainsTheName() {
    final SirixCorruptionException shortList = new SirixCorruptionException(8L, "the list is too short");
    for (final RuntimeException named : new RuntimeException[] {UnreadablePage.named(resource(), PAGE, shortList),
        UnreadablePage.namedForTrie(resource(), PAGE, shortList)}) {
      assertNamed(named, shortList);
      assertTrue(named.getMessage().endsWith("cannot be read: the list is too short"), named.getMessage());
    }
    final SirixIOException wrapped = new SirixIOException("wrapped", shortList);
    final RuntimeException named = UnreadablePage.named(resource(), PAGE, wrapped);
    assertInstanceOf(SirixIOException.class, named);
    assertNamed(named.getCause(), wrapped);
  }

  @Test
  void theReasonIsTheMessageOfTheFailure() {
    assertTrue(UnreadablePage.named(resource(), PAGE, new SirixIOException("too short"))
                             .getMessage()
                             .endsWith("cannot be read: too short"));
    assertTrue(UnreadablePage.named(resource(), PAGE, new IndexOutOfBoundsException("index 7"))
                             .getMessage()
                             .endsWith("cannot be read: java.lang.IndexOutOfBoundsException: index 7"));
    assertTrue(UnreadablePage.named(resource(), PAGE, new SirixIOException(new IOException("/secret/device")))
                             .getMessage()
                             .endsWith("cannot be read: the storage failed the read"));
  }

  @Test
  void illegalStateKeepsItsTypeAndGainsTheName() {
    final IllegalStateException failure = new IllegalStateException("corrupt length");
    for (final RuntimeException named : new RuntimeException[] {UnreadablePage.named(resource(), PAGE, failure),
        UnreadablePage.namedForTrie(resource(), PAGE, failure)}) {
      assertEquals(IllegalStateException.class, named.getClass());
      assertNamed(named.getCause(), failure);
    }
  }

  /** Failures that say nothing about the page, or that name it already. */
  static Stream<RuntimeException> otherFailures() {
    final SirixCorruptionException corruption = SirixCorruptionException.checksumMismatch(8L, resource(), 1L, 2L);
    return Stream.of(new SirixIOException(new ClosedByInterruptException()),
        new IllegalStateException("Already closed"), new CancellationException("cancelled"),
        new SirixRuntimeException("pruned"), corruption, new IllegalStateException("wrapped", corruption));
  }

  @ParameterizedTest
  @MethodSource("otherFailures")
  void failureThatIsNotAboutThePageStaysAsItIs(final RuntimeException failure) {
    assertSame(failure, UnreadablePage.named(resource(), PAGE, failure));
    assertSame(failure, UnreadablePage.namedForTrie(resource(), PAGE, failure));
  }
}
