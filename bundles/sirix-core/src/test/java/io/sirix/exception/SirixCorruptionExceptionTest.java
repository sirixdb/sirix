package io.sirix.exception;

import io.sirix.access.ResourceConfiguration;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** FMT-248, clause 2: the error names the page and is found however often it was wrapped. */
@Verifies("FMT-248")
final class SirixCorruptionExceptionTest {

  private static final SirixCorruptionException CORRUPTION = new SirixCorruptionException(4096L, "damaged");

  private static Throwable wrapped(final int times) {
    Throwable failure = CORRUPTION;
    for (int i = 0; i < times; i++) {
      failure = new IllegalStateException("level " + i, failure);
    }
    return failure;
  }

  @Test
  void isFoundThroughItsWrappers() {
    assertSame(CORRUPTION, SirixCorruptionException.causeOf(CORRUPTION));
    assertSame(CORRUPTION, SirixCorruptionException.causeOf(wrapped(1)));
    assertSame(CORRUPTION, SirixCorruptionException.causeOf(wrapped(20)));
  }

  @Test
  void isNotFoundWhereThereIsNone() {
    assertNull(SirixCorruptionException.causeOf(null));
    assertNull(SirixCorruptionException.causeOf(new IllegalStateException("closed", new SirixIOException("other"))));
  }

  /** Two failures can be each other's cause; asking them must end. */
  @Test
  void causesInACircleEnd() {
    final IllegalStateException first = new IllegalStateException("first");
    final IllegalStateException second = new IllegalStateException("second", first);
    first.initCause(second);
    assertNull(SirixCorruptionException.causeOf(first));
  }

  @Test
  void namesOnlyWhatIsKnown() {
    final ResourceConfiguration resource = ResourceConfiguration.newBuilder("r").build();
    assertEquals("Page at offset 8 of resource 'r' cannot be read: short",
        new SirixCorruptionException(8L, resource, "short", null).getMessage());
    resource.resourcePath = Path.of("r");
    assertEquals("Page at offset 8 of resource 'r' cannot be read: short",
        new SirixCorruptionException(8L, resource, "short", null).getMessage());
    resource.resourcePath = Path.of("/d/resources/r");
    assertEquals("Page at offset 8 of resource 'r' in database 'd' cannot be read: short",
        new SirixCorruptionException(8L, resource, "short", null).getMessage());
    resource.resourcePath = Path.of("/files/d/resources/r");
    assertEquals("Page at offset 8 of resource 'r' in database 'd' cannot be read: short",
        new SirixCorruptionException(8L, resource, "short", null).getMessage());
  }

  @Test
  void checksumMismatchNamesPageResourceAndBothHashes() {
    final ResourceConfiguration resource = ResourceConfiguration.newBuilder("r").build();
    resource.resourcePath = Path.of("/files/d/resources/r");
    final SirixCorruptionException mismatch = SirixCorruptionException.checksumMismatch(8L, resource, 1L, 2L);
    assertEquals(8L, mismatch.getPageKey());
    assertEquals(Long.BYTES, mismatch.getExpectedHash().length);
    assertEquals(Long.BYTES, mismatch.getActualHash().length);
    assertTrue(mismatch.getMessage().contains("resource 'r' in database 'd'"), mismatch.getMessage());
    assertTrue(mismatch.namesResource());
    assertFalse(CORRUPTION.namesResource(), "a message without the resource says so");
    assertTrue(mismatch.getMessage().contains("8"), mismatch.getMessage());
  }
}
