package io.sirix.io.filechannel;

import io.sirix.access.ResourceConfiguration;
import io.sirix.exception.SirixIOException;
import io.sirix.io.DurableFiles;
import io.sirix.io.IOStorage;
import io.sirix.io.RevisionFileData;

import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFileAttributeView;
import java.util.Arrays;

import static java.util.Objects.requireNonNull;

/**
 * The page store, revision index and settings of a resource as they were at one committed revision
 * (TXN-614).
 *
 * <p>
 * Everything from {@link IOStorage#DATA_REGION_START} to the end of that revision's root page, and
 * every revision record up to its own, is written once: later commits only append behind it. What
 * writers replace, the beacon region before it and the settings file, {@link #capture} keeps in
 * memory. A copy therefore needs no lock, only the check at its end ({@link #requireStillPresent})
 * that no truncate removed the revision meanwhile.
 */
public final class PinnedRevisionFiles {

  /** Name of the spill file a writer keeps beside the page store; it never holds committed data. */
  public static final String SPILL_FILENAME = "sirix.spill";

  private static final Path DATA = ResourceConfiguration.ResourcePaths.DATA.getPath().resolve(IOStorage.FILENAME);
  private static final Path REVISIONS =
      ResourceConfiguration.ResourcePaths.DATA.getPath().resolve(IOStorage.REVISIONS_FILENAME);
  private static final Path SETTINGS = ResourceConfiguration.ResourcePaths.CONFIG_BINARY.getPath();

  private final Path resource;
  private final int revision;
  private final byte[] settings;
  private final byte[] header;
  private final byte[] revisionRecord;
  private final long dataEnd;

  private PinnedRevisionFiles(final Path resource, final int revision, final byte[] settings, final byte[] header,
      final byte[] revisionRecord, final long dataEnd) {
    this.resource = resource;
    this.revision = revision;
    this.settings = settings;
    this.header = header;
    this.revisionRecord = revisionRecord;
    this.dataEnd = dataEnd;
  }

  /**
   * Captures {@code revision} of the resource in {@code resourceDirectory}. The caller keeps the
   * resource's writers out, and {@code revision} is its last committed one, so that the beacons read
   * here advertise it.
   *
   * @throws SirixIOException if the resource does not hold that revision intact
   */
  public static PinnedRevisionFiles capture(final Path resourceDirectory, final int revision) {
    requireNonNull(resourceDirectory, "resourceDirectory");
    try (final FileChannel data = FileChannel.open(resourceDirectory.resolve(DATA), StandardOpenOption.READ);
        final FileChannel revisions = FileChannel.open(resourceDirectory.resolve(REVISIONS), StandardOpenOption.READ)) {
      final byte[] record =
          readFully(revisions, IOStorage.revisionsFileOffset(revision), IOStorage.REVISIONS_FILE_RECORD_SIZE);
      final ByteBuffer fields = ByteBuffer.wrap(record).order(ByteOrder.LITTLE_ENDIAN);
      final RevisionFileData root = IOStorage.decodeRevisionRecord(revision, fields.getLong(), fields.getLong(),
          fields.getLong(), fields.getLong());
      final long dataEnd = FileChannelWriter
                                            .validateRevisionRootFrame(data, root, revision, data.size(), -1L,
                                                "Backup of " + resourceDirectory)
                                            .frameEnd();
      return new PinnedRevisionFiles(resourceDirectory, revision,
          Files.readAllBytes(resourceDirectory.resolve(SETTINGS)),
          readFully(data, 0L, Math.toIntExact(IOStorage.DATA_REGION_START)), record, dataEnd);
    } catch (final IOException e) {
      throw new SirixIOException("Could not read revision " + revision + " of " + resourceDirectory + ".", e);
    }
  }

  /** The captured revision. */
  public int revision() {
    return revision;
  }

  /**
   * Whether {@link #copyTo} writes {@code relativePath}, a file relative to the resource directory.
   */
  public static boolean covers(final Path relativePath) {
    return relativePath.equals(DATA) || relativePath.equals(REVISIONS) || relativePath.equals(SETTINGS);
  }

  /**
   * Writes the captured files below {@code targetResource} and forces their contents. The caller
   * makes their names durable and calls {@link #requireStillPresent} once it has copied everything
   * else.
   *
   * @return the number of bytes written
   * @throws IOException if copying fails, also because the source no longer holds the revision
   */
  public long copyTo(final Path targetResource) throws IOException {
    Files.createDirectories(targetResource.resolve(ResourceConfiguration.ResourcePaths.DATA.getPath()));
    copy(DATA, targetResource, header, dataEnd);
    final long revisionsEnd = IOStorage.revisionsFileOffset(revision) + IOStorage.REVISIONS_FILE_RECORD_SIZE;
    copy(REVISIONS, targetResource, new byte[0], revisionsEnd);
    copy(SETTINGS, targetResource, settings, settings.length);
    return dataEnd + revisionsEnd + settings.length;
  }

  /** Writes {@code captured}, then the source's bytes from its length up to {@code end}. */
  private void copy(final Path file, final Path targetResource, final byte[] captured, final long end)
      throws IOException {
    final Path targetFile = targetResource.resolve(file);
    try (final FileChannel source = FileChannel.open(resource.resolve(file), StandardOpenOption.READ);
        final FileChannel target = create(resource.resolve(file), targetFile)) {
      final ByteBuffer first = ByteBuffer.wrap(captured);
      while (first.hasRemaining()) {
        target.write(first);
      }
      transfer(source, captured.length, end, target);
    }
    DurableFiles.forceFile(targetFile);
  }

  /**
   * Checks that the source still holds the captured revision.
   *
   * <p>
   * A truncate below it cuts the page store first and the revision records last, and only a later
   * commit, whose record carries a later timestamp, writes either again. So the page store must still
   * reach the captured end and then the record must read back unchanged.
   *
   * @throws IOException if the revision was removed since the capture
   */
  public void requireStillPresent() throws IOException {
    try (final FileChannel data = FileChannel.open(resource.resolve(DATA), StandardOpenOption.READ);
        final FileChannel revisions = FileChannel.open(resource.resolve(REVISIONS), StandardOpenOption.READ)) {
      if (data.size() < dataEnd || !Arrays.equals(revisionRecord,
          readFully(revisions, IOStorage.revisionsFileOffset(revision), IOStorage.REVISIONS_FILE_RECORD_SIZE))) {
        throw new EOFException("Revision " + revision + " was removed from " + resource + " while it was copied");
      }
    }
  }

  /** Creates {@code target} with the permissions of {@code source}, as copying the file would. */
  private static FileChannel create(final Path source, final Path target) throws IOException {
    final FileChannel channel = FileChannel.open(target, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
    try {
      final PosixFileAttributeView permissions = Files.getFileAttributeView(target, PosixFileAttributeView.class);
      if (permissions != null) {
        permissions.setPermissions(Files.getPosixFilePermissions(source));
      }
      return channel;
    } catch (final IOException | RuntimeException failure) {
      channel.close();
      throw failure;
    }
  }

  private static void transfer(final FileChannel source, final long start, final long end, final FileChannel target)
      throws IOException {
    long position = start;
    while (position < end) {
      final long copied = source.transferTo(position, end - position, target);
      if (copied <= 0L) {
        throw new EOFException("The source ended at " + position + " instead of " + end);
      }
      position += copied;
    }
  }

  private static byte[] readFully(final FileChannel channel, final long offset, final int length) throws IOException {
    final byte[] bytes = new byte[length];
    final ByteBuffer buffer = ByteBuffer.wrap(bytes);
    while (buffer.hasRemaining()) {
      if (channel.read(buffer, offset + buffer.position()) < 0) {
        throw new EOFException("Expected " + length + " bytes at " + offset);
      }
    }
    return bytes;
  }
}
