package io.sirix.access.trx.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.exception.SirixCorruptionException;
import io.sirix.exception.SirixIOException;
import io.sirix.exception.SirixRuntimeException;
import org.jspecify.annotations.Nullable;

import java.io.IOException;
import java.nio.channels.ClosedChannelException;

/**
 * Turns the failure of one page read into one that names the page and its resource (FMT-248). Runs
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

  /** Whether a failure already names an unreadable page and its resource. */
  static boolean isNamed(final RuntimeException failure) {
    final SirixCorruptionException corruption = SirixCorruptionException.causeOf(failure);
    return corruption != null && corruption.namesResource();
  }

  /**
   * The failure to throw for a page that could not be read. A {@link SirixIOException} and an
   * {@link IllegalStateException} keep their type, which callers know and routes that are only an
   * optimization decline on, and carry the {@link SirixCorruptionException} as their cause; any other
   * decoding failure becomes that exception. A failure that says nothing about the page, such as a
   * closed reader or a pruned revision, stays as it is.
   *
   * @param resource the resource the page belongs to
   * @param pageKey the offset of the page
   * @param failure what the read threw
   * @return the failure to throw
   */
  static RuntimeException named(final ResourceConfiguration resource, final long pageKey,
      final RuntimeException failure) {
    if (isNamed(failure)) {
      return failure;
    }
    if (failure instanceof SirixIOException) {
      return isClosedOrInterrupted(failure)
          ? failure
          : failure(resource, pageKey, reasonOf(failure), failure);
    }
    if (failure instanceof SirixRuntimeException && !(failure instanceof SirixCorruptionException)) {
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
   * As {@link #named}, for a page of the tries, whose loader reports a failed read as an
   * {@link IllegalStateException}. A checksum mismatch stays the corruption it is.
   */
  static RuntimeException namedForTrie(final ResourceConfiguration resource, final long pageKey,
      final RuntimeException failure) {
    final RuntimeException named = named(resource, pageKey, failure);
    return named instanceof SirixIOException && named.getCause() instanceof final SirixCorruptionException corruption
        ? declinable(corruption)
        : named;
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
    return failure instanceof SirixIOException || failure instanceof SirixCorruptionException
        ? failure.getMessage()
        : failure.toString();
  }
}
