package io.sirix.exception;

import io.sirix.access.ResourceConfiguration;
import io.sirix.io.HashAlgorithm;
import io.sirix.io.PageHasher;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.file.Path;

/**
 * A stored page that cannot be read: its checksum does not match, its frame or image cannot be
 * decoded, it is a page of another kind than its reference names, or the device refuses the read
 * (FMT-248). It is never an answer about the data: a value on such a page is unreadable, not
 * absent.
 * 
 * <p>
 * It typically means:
 * <ul>
 * <li>Storage media corruption (bit rot, disk failure)</li>
 * <li>Incomplete write (crash during commit)</li>
 * <li>External modification of data files</li>
 * </ul>
 * </p>
 * 
 * <p>
 * In a single-node deployment, corruption cannot be repaired automatically. The application should
 * consider:
 * </p>
 * <ul>
 * <li>Failing fast and alerting operators</li>
 * <li>Attempting to read from an earlier revision (older data may be intact)</li>
 * <li>Restoring from backup</li>
 * </ul>
 */
public final class SirixCorruptionException extends SirixRuntimeException {

  private static final Logger LOGGER = LoggerFactory.getLogger(SirixCorruptionException.class);

  private static final long serialVersionUID = 1L;

  private static final int MAX_CAUSE_DEPTH = 64;

  /**
   * The storage key (offset) of the corrupted page.
   */
  private final long pageKey;

  /**
   * Description of where the corruption occurred (e.g., "compressed", "uncompressed").
   */
  private final String context;

  /**
   * The expected hash bytes (from PageReference).
   */
  private final byte[] expectedHash;

  /**
   * The actual hash bytes computed from the read data.
   */
  private final byte[] actualHash;

  /**
   * Whether the message names the resource and its database.
   */
  private final boolean resourceNamed;

  /**
   * Create a new corruption exception with detailed information.
   * 
   * <p>
   * The constructor logs the error at ERROR level with hex-encoded hashes for debugging purposes.
   * </p>
   *
   * @param pageKey storage key (byte offset) of the corrupted page
   * @param context description of where corruption was detected
   * @param expectedHash the expected hash from the page reference
   * @param actualHash the actual hash computed from read data
   */
  public SirixCorruptionException(long pageKey, String context, byte[] expectedHash, byte[] actualHash) {
    this(pageKey, context, expectedHash, actualHash, false);
  }

  private SirixCorruptionException(final long pageKey, final String context, final byte[] expectedHash,
      final byte[] actualHash, final boolean resourceNamed) {
    super(buildMessage(pageKey, context, expectedHash, actualHash));
    this.resourceNamed = resourceNamed;
    this.pageKey = pageKey;
    this.context = context;
    this.expectedHash = expectedHash != null
        ? expectedHash.clone()
        : null;
    this.actualHash = actualHash != null
        ? actualHash.clone()
        : null;

    // Log detailed error information
    LOGGER.error("PAGE CORRUPTION DETECTED: key={}, context={}, expected={}, actual={}", pageKey, context,
        PageHasher.toHexString(expectedHash), PageHasher.toHexString(actualHash));
  }

  /**
   * Create a new corruption exception with a custom message.
   *
   * @param pageKey storage key of the corrupted page
   * @param message custom error message
   */
  public SirixCorruptionException(long pageKey, String message) {
    super(message);
    this.resourceNamed = false;
    this.pageKey = pageKey;
    this.context = "unknown";
    this.expectedHash = null;
    this.actualHash = null;

    LOGGER.error("PAGE CORRUPTION DETECTED: key={}, message={}", pageKey, message);
  }

  /**
   * A stored page that could not be read, for a reason other than its checksum.
   *
   * @param pageKey storage key (byte offset) of the unreadable page
   * @param resource the resource the page belongs to
   * @param reason why the page cannot be read; must not name a path of the file system
   * @param cause the failure of the read
   */
  public SirixCorruptionException(final long pageKey, final ResourceConfiguration resource, final String reason,
      final @Nullable Throwable cause) {
    super("Page at offset " + pageKey + nameOf(resource) + " cannot be read: " + reason, cause);
    this.resourceNamed = true;
    this.pageKey = pageKey;
    this.context = "unreadable";
    this.expectedHash = null;
    this.actualHash = null;

    LOGGER.error("PAGE CORRUPTION DETECTED: {}", getMessage());
  }

  /**
   * A stored page whose bytes do not match the checksum its parent holds.
   *
   * @param pageKey storage key (byte offset) of the corrupted page
   * @param resource the resource the page belongs to
   * @param expectedHash the hash the reference holds
   * @param actualHash the hash of the stored bytes
   * @return the failure, naming the page and the resource
   */
  public static SirixCorruptionException checksumMismatch(final long pageKey, final ResourceConfiguration resource,
      final long expectedHash, final long actualHash) {
    return new SirixCorruptionException(pageKey, "compressed" + nameOf(resource),
        HashAlgorithm.longToBytes(expectedHash), HashAlgorithm.longToBytes(actualHash), true);
  }

  /**
   * The unreadable page behind a failure, however often the failure was wrapped on its way.
   *
   * @param failure the failure a caller received
   * @return the first corruption in its cause chain, or {@code null} if no page was unreadable
   */
  public static @Nullable SirixCorruptionException causeOf(final @Nullable Throwable failure) {
    Throwable current = failure;
    // Bounded: a cause chain can be a cycle.
    for (int depth = 0; current != null && depth != MAX_CAUSE_DEPTH; depth++) {
      if (current instanceof final SirixCorruptionException corruption) {
        return corruption;
      }
      current = current.getCause();
    }
    return null;
  }

  /**
   * Whether this failure names the resource of the page and its database. A check that knows only the
   * page does not; the reader it fails adds them (FMT-248).
   */
  public boolean namesResource() {
    return resourceNamed;
  }

  private static String nameOf(final ResourceConfiguration resource) {
    final Path path = resource.resourcePath;
    // <database>/resources/<resource>: the directory of a database carries its name.
    return " of resource '" + resource.getName() + "'" + (path == null || path.getNameCount() < 3
        ? ""
        : " in database '" + path.getName(path.getNameCount() - 3) + "'");
  }

  private static String buildMessage(long pageKey, String context, byte[] expectedHash, byte[] actualHash) {
    return String.format("Page corruption detected at key %d (%s): expected hash %s, actual hash %s", pageKey, context,
        PageHasher.toHexString(expectedHash), PageHasher.toHexString(actualHash));
  }

  /**
   * Get the storage key (byte offset) of the corrupted page.
   * 
   * @return the page key
   */
  public long getPageKey() {
    return pageKey;
  }

  /**
   * Get the context description of where corruption was detected.
   * 
   * @return context string (e.g., "compressed", "uncompressed")
   */
  public String getContext() {
    return context;
  }

  /**
   * Get the expected hash bytes.
   * 
   * @return copy of expected hash, or null if not available
   */
  public byte[] getExpectedHash() {
    return expectedHash != null
        ? expectedHash.clone()
        : null;
  }

  /**
   * Get the actual hash bytes computed from the read data.
   * 
   * @return copy of actual hash, or null if not available
   */
  public byte[] getActualHash() {
    return actualHash != null
        ? actualHash.clone()
        : null;
  }
}

