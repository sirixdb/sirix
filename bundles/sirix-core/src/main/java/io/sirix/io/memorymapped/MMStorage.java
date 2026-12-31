/*
 * Copyright (c) 2022, University of Konstanz, Distributed Systems Group All rights reserved.
 * <p>
 * Redistribution and use in source and binary forms, with or without modification, are permitted
 * provided that the following conditions are met: * Redistributions of source code must retain the
 * above copyright notice, this list of conditions and the following disclaimer. * Redistributions
 * in binary form must reproduce the above copyright notice, this list of conditions and the
 * following disclaimer in the documentation and/or other materials provided with the distribution.
 * * Neither the name of the University of Konstanz nor the names of its contributors may be used to
 * endorse or promote products derived from this software without specific prior written permission.
 * <p>
 * THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND ANY EXPRESS OR
 * IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED WARRANTIES OF MERCHANTABILITY AND
 * FITNESS FOR A PARTICULAR PURPOSE ARE DISCLAIMED. IN NO EVENT SHALL <COPYRIGHT HOLDER> BE LIABLE
 * FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING,
 * BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE, DATA, OR PROFITS;
 * OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT,
 * STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE
 * OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
 */

package io.sirix.io.memorymapped;

import io.sirix.io.ResourceFormatCompatibility.Proof;

import org.jspecify.annotations.Nullable;
import io.sirix.page.UberPage;
import com.github.benmanes.caffeine.cache.AsyncCache;
import io.sirix.access.ResourceConfiguration;
import io.sirix.io.filechannel.FileChannelWriter;
import io.sirix.io.filechannel.SpillChannelHolder;
import io.sirix.page.PagePersister;
import io.sirix.page.SerializationType;
import io.sirix.exception.SirixIOException;
import io.sirix.io.Reader;
import io.sirix.io.RevisionFileData;
import io.sirix.io.RevisionIndexHolder;
import io.sirix.io.bytepipe.ByteHandler;
import io.sirix.io.bytepipe.ByteHandlerPipeline;
import io.sirix.io.DurabilityFence;
import io.sirix.io.DurableFiles;
import io.sirix.io.IOStorage;
import io.sirix.io.ResourceFormatCompatibility;
import io.sirix.io.SharedArenas;
import io.sirix.io.StorageChannels;
import io.sirix.io.Writer;
import io.sirix.io.filechannel.FileChannelReader;
import io.sirix.utils.OS;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Storage, to provide offheap memory mapped access.
 * <p>
 * Uses a shared Arena for memory-mapped segments to avoid creating a new Arena per reader. The
 * Arena is managed at the storage level and shared across all readers. When the file grows (after
 * commits), the mapping is remapped to cover the new file size.
 * <p>
 * Uses reference counting to ensure arenas are not closed while readers are still using them. Old
 * arenas are kept alive until all readers using them are closed.
 *
 * @author Johannes Lichtenberger
 */
public final class MMStorage implements IOStorage {

  /**
   * Whether the platform refuses to shorten a file as long as a part of it is mapped, as Windows
   * does. The mapping is shared by all readers and stays when the last one closes, and readers of
   * retained revisions keep using it during a truncation, so it cannot be released first. The only
   * place that decides this; not final, so that a test can take the decision of the other platform.
   */
  static volatile boolean mappedFilesCannotShrink = OS.isWindows();

  private final UberPage openingUberPage;

  /**
   * Data file name.
   */
  private static final String FILENAME = "sirix.data";

  /**
   * Revisions file name.
   */
  private static final String REVISIONS_FILENAME = "sirix.revisions";

  /**
   * Byte handler pipeline.
   */
  private final ByteHandlerPipeline byteHandlerPipeline;

  final Semaphore semaphore = new Semaphore(1);

  /**
   * Revision file data cache.
   */
  private final AsyncCache<Integer, RevisionFileData> cache;

  private final Path revisionsFilePath;

  private final Path dataFilePath;

  /**
   * The key of this resource's {@link DurabilityFence}, normalized once by the first writer: a writer
   * is opened per commit. Guarded by {@link #semaphore}.
   */
  private @Nullable Path fenceDirectory;

  private final SpillChannelHolder spillChannelHolder = new SpillChannelHolder();

  /**
   * Current arena generation for new readers.
   */
  private volatile ArenaGeneration currentGeneration;

  /**
   * List of old arena generations that still have active readers. These will be closed when their
   * reference count reaches zero.
   */
  private final List<ArenaGeneration> oldGenerations = new ArrayList<>();

  /**
   * Last known size of the data file when mapped.
   */
  private volatile long lastDataFileSize;

  /**
   * Last known size of the revisions file when mapped.
   */
  private volatile long lastRevisionsFileSize;

  /**
   * Lock for synchronizing remap operations.
   */
  private final Object remapLock = new Object();

  /** Set once {@link #close()} ran. Guarded by {@link #remapLock}. */
  private boolean closed;

  /**
   * Revision index holder for fast timestamp lookups.
   */
  private final RevisionIndexHolder revisionIndexHolder;

  /**
   * Represents a generation of memory-mapped segments with reference counting. When the file grows, a
   * new generation is created and old generations are kept alive until all readers using them are
   * closed.
   */
  static final class ArenaGeneration {
    private final Arena arena;
    private final MemorySegment dataSegment;
    private final MemorySegment revisionsSegment;
    private final AtomicInteger refCount = new AtomicInteger(0);
    private volatile boolean isOldGeneration = false;

    ArenaGeneration(Arena arena, MemorySegment dataSegment, MemorySegment revisionsSegment) {
      this.arena = arena;
      this.dataSegment = dataSegment;
      this.revisionsSegment = revisionsSegment;
    }

    void incrementRefCount() {
      refCount.incrementAndGet();
    }

    /**
     * Decrements the reference count. For OLD generations only: closes the arena if it reaches zero.
     * Current generation is kept alive even with refCount=0 until storage is closed.
     * 
     * @return true if the arena was closed (only happens for old generations), false otherwise
     */
    boolean decrementRefCount() {
      int newCount = refCount.decrementAndGet();
      if (newCount == 0 && isOldGeneration) {
        closeArenaOrSkip(arena);
        return true;
      }
      return false;
    }

    /**
     * Arena release goes through {@link SharedArenas#close(Arena)}: on HotSpot that is a real
     * {@code Arena.ofShared().close()} (deterministic unmap), while in a GraalVM native image the
     * storage maps into {@code Arena.ofAuto()} (closing a shared arena would require
     * {@code -H:+SharedArenaSupport}, which GraalVM 25 cannot combine with
     * {@code jdk.incubator.vector}) and the unmap happens once the generation becomes unreachable.
     * {@code -Dsirix.mmstorage.skipArenaClose=true} is kept as a legacy escape hatch that skips the
     * release entirely, and requires {@code -Dsirix.diagnostics.allowUnsafeLifetime=true}. It is
     * unsupported in production.
     */
    private static final boolean SKIP_ARENA_CLOSE = SharedArenas.skipArenaClose();

    private static void closeArenaOrSkip(final Arena arena) {
      if (SKIP_ARENA_CLOSE)
        return;
      SharedArenas.close(arena);
    }

    /**
     * Marks this generation as old (replaced by a new generation). Old generations will be closed when
     * their refCount reaches 0.
     */
    void markAsOld() {
      this.isOldGeneration = true;
    }

    MemorySegment getDataSegment() {
      return dataSegment;
    }

    MemorySegment getRevisionsSegment() {
      return revisionsSegment;
    }

    int getRefCount() {
      return refCount.get();
    }

    void close() {
      closeArenaOrSkip(arena);
    }
  }

  /**
   * Constructor.
   *
   * @param resourceConfig the resource configuration
   * @param cache the revision file data cache
   * @param revisionIndexHolder the revision index holder
   */
  public MMStorage(final ResourceConfiguration resourceConfig, final AsyncCache<Integer, RevisionFileData> cache,
      final RevisionIndexHolder revisionIndexHolder) {
    this(resourceConfig, cache, revisionIndexHolder, null);
  }

  public MMStorage(final ResourceConfiguration resourceConfig, final AsyncCache<Integer, RevisionFileData> cache,
      final RevisionIndexHolder revisionIndexHolder, final @Nullable Proof compatibility) {
    assert resourceConfig != null : "resourceConfig must not be null!";
    final Proof verified = compatibility == null
        ? ResourceFormatCompatibility.verify(resourceConfig)
        : compatibility;
    verified.requireResource(resourceConfig.resourcePath);
    this.openingUberPage = DurabilityFence.openingRoot(resourceConfig.resourcePath, verified.uberPage());
    this.openingUberPage.getFeatures().requireReadable();
    final Path dataDirectory = resourceConfig.resourcePath.resolve(ResourceConfiguration.ResourcePaths.DATA.getPath());
    revisionsFilePath = dataDirectory.resolve(REVISIONS_FILENAME);
    dataFilePath = dataDirectory.resolve(FILENAME);
    byteHandlerPipeline = resourceConfig.byteHandlePipeline;
    this.cache = cache;
    this.revisionIndexHolder = revisionIndexHolder;
    // Builders and deserialization (including deserializeForTool) require a nonzero UUID (FMT-102).
    resourceUuidMsb = resourceConfig.resourceUuid.getMostSignificantBits();
    resourceUuidLsb = resourceConfig.resourceUuid.getLeastSignificantBits();
    IOStorage.requireCommittedBeacon(resourceConfig, this.openingUberPage);
  }

  /**
   * Constructor (backward compatibility).
   *
   * @param resourceConfig the resource configuration
   * @param cache the revision file data cache
   */
  public MMStorage(final ResourceConfiguration resourceConfig, final AsyncCache<Integer, RevisionFileData> cache) {
    this(resourceConfig, cache, new RevisionIndexHolder());
  }

  /** Halves of the configuration's nonzero resource identity UUID (FMT-102). */
  private final long resourceUuidMsb;
  private final long resourceUuidLsb;

  /** Channel-validation cache; see {@code SuperblockValidator} for scope and invalidation. */
  private void validateSuperblocksOnce() {
    io.sirix.io.SuperblockValidator.validateOnce(getDataFilePath(), io.sirix.io.Superblock.ROLE_DATA, resourceUuidMsb,
        resourceUuidLsb);
    io.sirix.io.SuperblockValidator.validateOnce(getRevisionFilePath(), io.sirix.io.Superblock.ROLE_REVISIONS,
        resourceUuidMsb, resourceUuidLsb);
  }

  @Override
  public UberPage getOpeningUberPage() {
    return openingUberPage;
  }

  @Override
  public Reader createReader() {
    // Guard the release with the acquired flag: release() must run ONLY after a successful acquire.
    // Previously the finally released unconditionally, so a failed tryAcquire / timeout, or a throw
    // from validateSuperblocksOnce before the acquire, each added a permit to the Semaphore(1),
    // permanently defeating the intended mutual exclusion.
    boolean sempahoreAcquired = false;
    try {
      validateSuperblocksOnce();
      sempahoreAcquired = semaphore.tryAcquire(5, TimeUnit.SECONDS);

      if (!sempahoreAcquired) {
        throw new IllegalStateException("Couldn't acquire semaphore.");
      }

      final ArenaGeneration generation;

      synchronized (remapLock) {
        // spec: TXN-206 -- checked under the lock close() takes, so no late reader can put back a file
        // that a removal after the close has deleted.
        if (closed) {
          throw new IllegalStateException("The storage is closed: " + getDataFilePath());
        }
        final Path dataFilePath = createDirectoriesAndFile();
        final Path revisionsOffsetFilePath = getRevisionFilePath();
        createRevisionsOffsetFileIfItDoesNotExist(revisionsOffsetFilePath);

        final long currentDataFileSize = Files.size(dataFilePath);
        final long currentRevisionsFileSize = Files.size(revisionsOffsetFilePath);

        // Check if we need to create or remap the segments
        if (currentGeneration == null || currentDataFileSize > lastDataFileSize
            || currentRevisionsFileSize > lastRevisionsFileSize) {

          // TXN-205: retire the current generation only once its successor is mapped. A generation that
          // is retired and still current would be retired, and released, a second time.
          final ArenaGeneration mapped =
              mapGeneration(dataFilePath, currentDataFileSize, revisionsOffsetFilePath, currentRevisionsFileSize);

          // Move old generation to oldGenerations list (don't close it yet - readers may still use it)
          if (currentGeneration != null) {
            currentGeneration.markAsOld();
            oldGenerations.add(currentGeneration);
          }

          currentGeneration = mapped;
          lastDataFileSize = currentDataFileSize;
          lastRevisionsFileSize = currentRevisionsFileSize;
        }

        generation = currentGeneration;
        generation.incrementRefCount();
      }

      // Create reader with reference-counted generation
      final MMFileReader reader = new MMFileReader(generation.getDataSegment(), generation.getRevisionsSegment(),
          new ByteHandlerPipeline(byteHandlerPipeline), SerializationType.DATA, new PagePersister(),
          cache.synchronous(), generation, this);
      reader.setStoreFeatures(openingUberPage.getFeatures());
      reader.setSpillChannelHolder(spillChannelHolder);
      return reader;
    } catch (final IOException | InterruptedException e) {
      throw new SirixIOException(e);
    } finally {
      if (sempahoreAcquired) {
        semaphore.release();
      }
    }
  }

  /** Map both files into a new shared-access arena, which is released again if either fails. */
  private static ArenaGeneration mapGeneration(final Path dataFile, final long dataFileSize, final Path revisionsFile,
      final long revisionsFileSize) throws IOException {
    // Strategy-dependent, see SharedArenas.
    final Arena arena = SharedArenas.newSharedArena();
    try (final var dataFileChannel = FileChannel.open(dataFile);
        final var revisionsFileChannel = FileChannel.open(revisionsFile)) {
      return new ArenaGeneration(arena, dataFileChannel.map(FileChannel.MapMode.READ_ONLY, 0, dataFileSize, arena),
          revisionsFileChannel.map(FileChannel.MapMode.READ_ONLY, 0, revisionsFileSize, arena));
    } catch (final IOException | RuntimeException | Error failure) {
      SharedArenas.close(arena);
      throw failure;
    }
  }

  /**
   * Called by MMFileReader when it is closed to decrement the reference count for its arena
   * generation.
   *
   * @param generation the arena generation to release
   */
  void releaseGeneration(ArenaGeneration generation) {
    synchronized (remapLock) {
      if (generation.decrementRefCount()) {
        // Arena was closed, remove from old generations list if present
        oldGenerations.remove(generation);
      }
    }
  }

  private void createRevisionsOffsetFileIfItDoesNotExist(Path revisionsOffsetFilePath) throws IOException {
    if (!Files.exists(revisionsOffsetFilePath)) {
      openingUberPage.getFeatures().requireWritable();
      DurableFiles.createFile(revisionsOffsetFilePath);
    }
  }

  private Path createDirectoriesAndFile() throws IOException {
    final Path concreteStorage = getDataFilePath();

    if (!Files.exists(concreteStorage)) {
      openingUberPage.getFeatures().requireWritable();
      Files.createDirectories(concreteStorage.getParent());
      DurableFiles.createFile(concreteStorage);
    }

    return concreteStorage;
  }

  @Override
  public synchronized Writer createWriter() {
    openingUberPage.getFeatures().requireWritable();
    // Guard the release with the acquired flag (see createReader) — a failed acquire must not add a
    // permit to the Semaphore(1).
    boolean sempahoreAcquired = false;
    try {
      validateSuperblocksOnce();
      sempahoreAcquired = semaphore.tryAcquire(5, TimeUnit.SECONDS);

      if (!sempahoreAcquired) {
        throw new IllegalStateException("Couldn't acquire semaphore.");
      }

      final Path dataFilePath = createDirectoriesAndFile();
      final Path revisionsOffsetFilePath = getRevisionFilePath();

      createRevisionsOffsetFileIfItDoesNotExist(revisionsOffsetFilePath);
      // Looked up for each writer: a fence ends with the open database, this storage may not.
      Path fenceKey = fenceDirectory;
      if (fenceKey == null) {
        fenceKey = dataFilePath.toAbsolutePath().normalize().getParent();
        fenceDirectory = fenceKey;
      }
      final DurabilityFence fence = DurabilityFence.of(fenceKey);
      final var dataFileChannel =
          StorageChannels.writerChannel(fence, dataFilePath, createDataFileChannel(dataFilePath), false);
      // Write-through channels — see FileChannelStorage.createWriter for the rationale (the MM
      // backend shares FileChannelWriter for all writes).
      final var revisionsOffsetFileChannel =
          StorageChannels.writerChannel(fence, revisionsOffsetFilePath, FileChannel.open(revisionsOffsetFilePath,
              StandardOpenOption.READ, StandardOpenOption.WRITE, StandardOpenOption.SYNC), true);
      final var beaconDurableChannel = StorageChannels.writerChannel(fence, dataFilePath,
          FileChannel.open(dataFilePath, StandardOpenOption.WRITE, StandardOpenOption.DSYNC), true);

      final var byteHandlePipeline = new ByteHandlerPipeline(byteHandlerPipeline);
      final var serializationType = SerializationType.DATA;
      final var pagePersister = new PagePersister();
      final var reader = new FileChannelReader(dataFileChannel, revisionsOffsetFileChannel, byteHandlePipeline,
          serializationType, pagePersister, cache.synchronous());
      reader.setStoreFeatures(openingUberPage.getFeatures());

      // MM readers remap only when the physical file size grew; preallocated in-place commits
      // would leave fresh readers on a stale mapping, so this backend pins the legacy grow path.
      final FileChannelWriter writer =
          new FileChannelWriter(dataFileChannel, revisionsOffsetFileChannel, beaconDurableChannel, serializationType,
              pagePersister, cache, revisionIndexHolder, reader, /* preallocatedCommit */ false,
              /* lazyRevisionRecords */ false, revisionsOffsetFilePath, resourceUuidMsb, resourceUuidLsb);
      writer.setSpillChannelHolder(spillChannelHolder);
      return writer;
    } catch (final IOException | InterruptedException e) {
      throw new SirixIOException(e);
    } finally {
      if (sempahoreAcquired) {
        semaphore.release();
      }
    }
  }

  private FileChannel createDataFileChannel(Path dataFilePath) throws IOException {
    return FileChannel.open(dataFilePath, StandardOpenOption.READ, StandardOpenOption.WRITE, StandardOpenOption.SPARSE);
  }

  private FileChannel createRevisionsOffsetFileChannel(Path revisionsOffsetFilePath) throws IOException {
    return FileChannel.open(revisionsOffsetFilePath, StandardOpenOption.READ, StandardOpenOption.WRITE);
  }

  @Override
  public void close() {
    synchronized (remapLock) {
      closed = true;
      // Close current generation if no readers are using it
      if (currentGeneration != null) {
        if (currentGeneration.getRefCount() == 0) {
          currentGeneration.close();
        } else {
          // Readers are still using it - mark as old so it will be closed when they're done
          currentGeneration.markAsOld();
          oldGenerations.add(currentGeneration);
        }
        currentGeneration = null;
      }

      // Close any old generations with no active readers
      oldGenerations.removeIf(gen -> {
        if (gen.getRefCount() == 0) {
          gen.close();
          return true;
        }
        return false;
      });
    }
  }

  /**
   * Getting path for data file.
   *
   * @return the path for this data file
   */
  private Path getDataFilePath() {
    return dataFilePath;
  }

  /**
   * Getting concrete storage for this file.
   *
   * @return the concrete storage for this database
   */
  private Path getRevisionFilePath() {
    return revisionsFilePath;
  }

  @Override
  public boolean exists() {
    final Path storage = getDataFilePath();
    try {
      return Files.exists(storage) && Files.size(storage) > 0;
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  @Override
  public ByteHandler getByteHandler() {
    return byteHandlerPipeline;
  }

  @Override
  public boolean mayRefuseToShortenFiles() {
    return mappedFilesCannotShrink;
  }

  @Override
  public RevisionIndexHolder getRevisionIndexHolder() {
    return revisionIndexHolder;
  }
}
