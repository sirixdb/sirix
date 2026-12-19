package io.sirix.io.filechannel;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.exception.SirixCorruptionException;
import io.sirix.exception.SirixIOException;
import io.sirix.io.IOStorage;
import io.sirix.io.RevisionIndex;
import io.sirix.io.StorageType;
import io.sirix.page.RevisionRootPage;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import jdk.jfr.Recording;
import jdk.jfr.consumer.RecordedEvent;
import jdk.jfr.consumer.RecordingFile;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * VER-301: the opt-in bounded revision-root read
 * ({@code -Dsirix.filechannel.revisionRootWindow=true}) is read-ahead only. Speculative bytes must
 * not select a page, weaken checksum verification or hide truncation, so every retained revision
 * must decode to exactly the page the ordinary header-then-body read returns, and the extra bytes
 * must stay inside the documented geometry.
 */
@ResourceLock(Resources.SYSTEM_PROPERTIES)
final class RevisionRootWindowTest {
  private static final String WINDOW = "sirix.filechannel.revisionRootWindow";
  private static final String COMPACT = "sirix.filechannel.compactRevisionIndex";
  private static final int CEILING = 6;

  /** Documented geometry of the bounded read (VER-301). */
  private static final int ROOT_LOOK_BEHIND = 2304;
  private static final int ROOT_PREFIX = 512;
  private static final int MAX_LOOK_BEHIND = 16 * 1024;

  /**
   * The revision whose distance to its predecessor exceeds the default look-behind without reaching
   * the cap, so the adaptive branch is the only one that can reach the preceding root.
   */
  private static final int ADJACENT_SPAN_REVISION = 5;
  private static final int ADJACENT_SPAN_CHARS = 6144;

  /** The JDK's own file-read event, the independent record of what the channel was asked for. */
  private static final String FILE_READ = "jdk.FileRead";

  private static final String WINDOW_OFF = "window-off";
  private static final String WINDOW_ON = "window-on";
  private static final String WINDOW_ON_WITHOUT_INDEX = "window-on-without-index";

  /** Revision, commit timestamp and document bound of one root page. */
  private record Root(int revision, long timestampMicros, long maxNodeKey) {
  }

  /** What one measured {@code readRevisionRootPage} fetched, and what it answered. */
  private record Measured(long bytes, int revision, long maxNodeKey) {
  }

  private static ResourceConfiguration commitGrowingRevisions(final Path path) {
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (var db = Databases.openJsonDatabase(path)) {
      db.createResource(ResourceConfiguration.newBuilder("items").storageType(StorageType.FILE_CHANNEL).build());
      try (var session = db.beginResourceSession("items"); var writer = session.beginNodeTrx()) {
        writer.insertArrayAsFirstChild();
        final long array = writer.getNodeKey();
        writer.commit();
        // Grow the resource between commits so the roots land at a spread of data-file offsets
        // rather than all inside the first look-behind window.
        for (int revision = 2; revision <= CEILING; revision++) {
          if (revision == ADJACENT_SPAN_REVISION) {
            writer.moveTo(array);
            writer.insertStringValueAsFirstChild(incompressible(ADJACENT_SPAN_CHARS));
          } else {
            for (int value = 0; value < 400; value++) {
              writer.moveTo(array);
              writer.insertNumberValueAsFirstChild(value);
            }
          }
          writer.commit();
        }
        return session.getResourceConfig();
      }
    }
  }

  /** A fixed-seed payload no codec in the pipeline can shrink, so the span it adds is stable. */
  private static String incompressible(final int chars) {
    final var random = new Random(0x51712026L);
    final var payload = new StringBuilder(chars);
    for (int i = 0; i < chars; i++) {
      payload.append((char) ('!' + random.nextInt(94)));
    }
    return payload.toString();
  }

  private static Path dataFileOf(final ResourceConfiguration config) {
    return config.resourcePath.resolve(ResourceConfiguration.ResourcePaths.DATA.getPath()).resolve(IOStorage.FILENAME);
  }

  private static List<Root> readRoots(final ResourceConfiguration config) {
    final var roots = new ArrayList<Root>(CEILING + 1);
    final var storage = StorageType.FILE_CHANNEL.getInstance(config);
    try (var reader = storage.createReader()) {
      for (int revision = 0; revision <= CEILING; revision++) {
        final RevisionRootPage page = reader.readRevisionRootPage(revision, config);
        roots.add(new Root(page.getRevision(), page.getRevisionTimestampMicros(), page.getMaxNodeKeyInDocumentIndex()));
      }
    } finally {
      storage.close();
    }
    return roots;
  }

  /**
   * Run {@code body} as a fresh process would: the opt-ins set, and the per-resource record cache and
   * revision directory empty, since both are reloaded from disk only when they disagree with it.
   */
  private static void withProperties(final String window, final String compact, final ResourceConfiguration config,
      final Runnable body) {
    final String previousWindow = System.getProperty(WINDOW);
    final String previousCompact = System.getProperty(COMPACT);
    try {
      System.setProperty(WINDOW, window);
      System.setProperty(COMPACT, compact);
      reset(config);
      body.run();
    } finally {
      restore(WINDOW, previousWindow);
      restore(COMPACT, previousCompact);
      reset(config);
    }
  }

  private static void reset(final ResourceConfiguration config) {
    final var cache = StorageType.CACHE_REPOSITORY.get(dataFileOf(config));
    if (cache != null) {
      cache.synchronous().invalidateAll();
    }
    StorageType.getRevisionIndexHolder(config).update(RevisionIndex.EMPTY);
  }

  private static void restore(final String key, final String previous) {
    if (previous == null) {
      System.clearProperty(key);
    } else {
      System.setProperty(key, previous);
    }
  }

  @Test
  void aWindowedRootReadDecodesTheSamePagesAsTheOrdinaryRead(@TempDir final Path dir) {
    final ResourceConfiguration config = commitGrowingRevisions(dir.resolve("db"));
    final var reference = new ArrayList<Root>();
    withProperties("false", "false", config, () -> reference.addAll(readRoots(config)));
    assertEquals(CEILING + 1, reference.size());
    assertEquals(CEILING, reference.get(CEILING).revision());
    assertTrue(reference.get(CEILING).maxNodeKey() > reference.get(1).maxNodeKey());

    withProperties("true", "false", config, () -> assertEquals(reference, readRoots(config)));

    // The published offsets and hashes are the only path on which the look-behind is computed.
    withProperties("true", "true", config, () -> {
      assertEquals(reference, readRoots(config));
      assertNotEquals(0, StorageType.getRevisionIndexHolder(config).get().rootHash(CEILING));
    });
  }

  /**
   * The bounded read is read-ahead only, so the one thing it must change is how much the data file is
   * asked for. Measured at the public storage/reader boundary, on the thread that calls it, against
   * the published revision offsets and the root's own length header rather than the reader's
   * arithmetic.
   */
  @Test
  void aWindowedRootReadFetchesTheAdjacentSpanAndOneRootPrefix(@TempDir final Path dir) throws IOException {
    final ResourceConfiguration config = commitGrowingRevisions(dir.resolve("db"));
    final Path dataFile = dataFileOf(config);
    final long[] offsets = new long[2];
    final var expected = new ArrayList<Root>(1);
    withProperties("false", "false", config, () -> {
      final var storage = StorageType.FILE_CHANNEL.getInstance(config);
      try (var reader = storage.createReader()) {
        offsets[0] = reader.getRevisionFileData(ADJACENT_SPAN_REVISION - 1).offset();
        offsets[1] = reader.getRevisionFileData(ADJACENT_SPAN_REVISION).offset();
        final RevisionRootPage page = reader.readRevisionRootPage(ADJACENT_SPAN_REVISION, config);
        expected.add(
            new Root(page.getRevision(), page.getRevisionTimestampMicros(), page.getMaxNodeKeyInDocumentIndex()));
      } finally {
        storage.close();
      }
    });
    final long span = offsets[1] - offsets[0];
    final int rootLength = lengthHeaderAt(dataFile, offsets[1]);
    assertTrue(span > ROOT_LOOK_BEHIND && span < MAX_LOOK_BEHIND,
        () -> "fixture must place the predecessor inside the adaptive band, span was " + span);
    assertTrue(Integer.BYTES + rootLength <= ROOT_PREFIX,
        () -> "fixture must keep the root inside one prefix, length was " + rootLength);
    assertTrue(Files.size(dataFile) >= offsets[1] + ROOT_PREFIX, "fixture must extend a full prefix past the root");

    final Map<String, Measured> measured = new HashMap<>();
    withProperties("false", "true", config,
        () -> measured.put(WINDOW_OFF, measure(config, dir.resolve("window-off.jfr"))));
    withProperties("true", "true", config,
        () -> measured.put(WINDOW_ON, measure(config, dir.resolve("window-on.jfr"))));
    withProperties("true", "false", config,
        () -> measured.put(WINDOW_ON_WITHOUT_INDEX, measure(config, dir.resolve("window-on-without-index.jfr"))));

    assertEquals(3, measured.size());
    assertEquals(Integer.BYTES + rootLength, measured.get(WINDOW_OFF).bytes(),
        "the ordinary read fetches the length header and the root body, nothing else");
    assertEquals(span + ROOT_PREFIX, measured.get(WINDOW_ON).bytes(),
        "the bounded read reaches back to the adjacent root and takes one prefix at it");
    assertEquals(ROOT_LOOK_BEHIND + ROOT_PREFIX, measured.get(WINDOW_ON_WITHOUT_INDEX).bytes(),
        "without published offsets the look-behind stays at the default");

    for (final Measured mode : measured.values()) {
      assertEquals(expected.getFirst().revision(), mode.revision());
      assertEquals(expected.getFirst().maxNodeKey(), mode.maxNodeKey());
    }
  }

  @Test
  void aWindowedRootReadStillRejectsADamagedOrTruncatedRoot(@TempDir final Path dir) {
    final ResourceConfiguration config = commitGrowingRevisions(dir.resolve("db"));
    final Path dataFile = dataFileOf(config);
    withProperties("true", "true", config, () -> {
      final var storage = StorageType.FILE_CHANNEL.getInstance(config);
      try (var reader = storage.createReader()) {
        assertEquals(CEILING, reader.readRevisionRootPage(CEILING, config).getRevision());
        final long offset = reader.getRevisionFileData(CEILING).offset();
        flipByte(dataFile, offset + Integer.BYTES);
        assertThrows(SirixCorruptionException.class, () -> reader.readRevisionRootPage(CEILING, config));
        truncate(dataFile, offset + Integer.BYTES - 1);
        assertThrows(SirixIOException.class, () -> reader.readRevisionRootPage(CEILING, config));
      } finally {
        storage.close();
      }
    });
  }

  /**
   * One root read through the real storage, with the JDK counting the bytes it asked the file for.
   */
  private static Measured measure(final ResourceConfiguration config, final Path dump) {
    final var storage = StorageType.FILE_CHANNEL.getInstance(config);
    try (var reader = storage.createReader()) {
      reader.readRevisionRootPage(ADJACENT_SPAN_REVISION, config);
      final RevisionRootPage page;
      try (final Recording recording = new Recording()) {
        recording.enable(FILE_READ).withThreshold(Duration.ZERO).withoutStackTrace();
        recording.setToDisk(true);
        recording.start();
        page = reader.readRevisionRootPage(ADJACENT_SPAN_REVISION, config);
        recording.stop();
        recording.dump(dump);
      } catch (final IOException e) {
        throw new SirixIOException(e);
      }
      return new Measured(bytesRead(dump, dataFileOf(config), Thread.currentThread().threadId()), page.getRevision(),
          page.getMaxNodeKeyInDocumentIndex());
    } finally {
      storage.close();
    }
  }

  /** Only reads this thread issued against this resource's data file count towards the geometry. */
  private static long bytesRead(final Path dump, final Path dataFile, final long threadId) {
    final Path expected = dataFile.toAbsolutePath().normalize();
    long bytes = 0;
    try (final RecordingFile events = new RecordingFile(dump)) {
      while (events.hasMoreEvents()) {
        final RecordedEvent event = events.readEvent();
        if (!FILE_READ.equals(event.getEventType().getName()) || event.getThread() == null
            || event.getThread().getJavaThreadId() != threadId || !event.hasField("path")
            || !event.hasField("bytesRead")) {
          continue;
        }
        final String path = event.getString("path");
        if (path != null && Path.of(path).toAbsolutePath().normalize().equals(expected)) {
          bytes += event.getLong("bytesRead");
        }
      }
    } catch (final IOException e) {
      throw new SirixIOException(e);
    }
    return bytes;
  }

  /** The length the writer recorded in front of the root body, read straight from the data file. */
  private static int lengthHeaderAt(final Path dataFile, final long position) {
    try (var channel = FileChannel.open(dataFile, StandardOpenOption.READ)) {
      final ByteBuffer header = ByteBuffer.allocate(Integer.BYTES).order(ByteOrder.LITTLE_ENDIAN);
      assertEquals(Integer.BYTES, channel.read(header, position));
      return header.flip().getInt();
    } catch (final IOException e) {
      throw new SirixIOException(e);
    }
  }

  private static void flipByte(final Path dataFile, final long position) {
    try (var channel = FileChannel.open(dataFile, StandardOpenOption.READ, StandardOpenOption.WRITE)) {
      final ByteBuffer one = ByteBuffer.allocate(1);
      assertEquals(1, channel.read(one, position));
      one.flip();
      channel.write(ByteBuffer.wrap(new byte[] {(byte) (one.get() ^ 0x5A)}), position);
    } catch (final IOException e) {
      throw new SirixIOException(e);
    }
  }

  private static void truncate(final Path dataFile, final long size) {
    try (var channel = FileChannel.open(dataFile, StandardOpenOption.WRITE)) {
      channel.truncate(size);
    } catch (final IOException e) {
      throw new SirixIOException(e);
    }
  }
}
