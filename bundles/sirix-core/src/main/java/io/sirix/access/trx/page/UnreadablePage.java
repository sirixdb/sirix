package io.sirix.access.trx.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.exception.SirixCorruptionException;
import io.sirix.exception.SirixIOException;
import io.sirix.exception.SirixRuntimeException;
import org.jspecify.annotations.Nullable;

import java.io.IOException;
import java.nio.channels.ClosedChannelException;

/**
 * Turns the failure of one page read into one that names the page and its resource (FMT-701). Runs
 * only after a read failed; a read that succeeds never reaches it.
 */
final class UnreadablePage {

  /** What a closed {@code Arena} answers; the JDK has no type of its own for it. */
  private static final String CLOSED_MAPPING = "Already closed";

  private UnreadablePage() {}

  /**
   * A page that cannot be read: the type callers of a read know, with the named corruption as its
   * cause.
   */
  static SirixIOException failure(final ResourceConfiguration resource, final long pageKey, final String reason,
      final @Nullable RuntimeException cause) {
    final SirixCorruptionException corruption = new SirixCorruptionException(pageKey, resource, reason, cause);
    return new SirixIOException(corruption.getMessage(), corruption);
  }

  /**
   * The failure to throw for a page that could not be read. A {@link SirixIOException} and an
   * {@link IllegalStateException} keep their type, which callers know and index routes decline on,
   * and carry the {@link SirixCorruptionException} as their cause; any other decoding failure becomes
   * that exception. A failure that says nothing about the page, such as a closed reader or a pruned
   * revision, stays as it is.
   *
   * @param resource the resource the page belongs to
   * @param pageKey the offset of the page
   * @param failure what the read threw
   * @return the failure to throw
   */
  static RuntimeException named(final ResourceConfiguration resource, final long pageKey,
      final RuntimeException failure) {
    if (SirixCorruptionException.causeOf(failure) != null) {
      return failure;
    }
    if (failure instanceof SirixIOException) {
      return isClosedOrInterrupted(failure)
          ? failure
          : failure(resource, pageKey, reasonOf(failure), failure);
    }
    if (failure instanceof SirixRuntimeException) {
      return failure;
    }
    if (failure instanceof IllegalStateException) {
      return failure.getClass() != IllegalStateException.class || CLOSED_MAPPING.equals(failure.getMessage())
          ? failure
          : declinable(new SirixCorruptionException(pageKey, resource, reasonOf(failure), failure));
    }
    return new SirixCorruptionException(pageKey, resource, reasonOf(failure), failure);
  }

  /**
   * As {@link #named}, for the pages of an index or a trie: what an index route may decline is an
   * {@link IllegalStateException}. A checksum mismatch stays the corruption it is.
   */
  static RuntimeException namedForIndex(final ResourceConfiguration resource, final long pageKey,
      final RuntimeException failure) {
    if (failure instanceof SirixCorruptionException) {
      return failure;
    }
    final RuntimeException named = named(resource, pageKey, failure);
    final SirixCorruptionException corruption = SirixCorruptionException.causeOf(named);
    return corruption == null || named instanceof IllegalStateException
        ? named
        : declinable(corruption);
  }

  private static IllegalStateException declinable(final SirixCorruptionException corruption) {
    return new IllegalStateException(corruption.getMessage(), corruption);
  }

  private static boolean isClosedOrInterrupted(final Throwable failure) {
    return failure.getCause() instanceof ClosedChannelException;
  }

  /**
   * The reason in words. The message of an {@link IOException} can hold a path, so it is left out.
   */
  private static String reasonOf(final RuntimeException failure) {
    if (failure.getCause() instanceof IOException) {
      return "the storage failed the read";
    }
    return failure instanceof SirixIOException
        ? failure.getMessage()
        : failure.toString();
  }
}
