/*
 * Copyright (c) 2023, Sirix Contributors
 *
 * All rights reserved.
 *
 * Redistribution and use in source and binary forms, with or without
 * modification, are permitted provided that the following conditions are met:
 *     * Redistributions of source code must retain the above copyright
 *       notice, this list of conditions and the following disclaimer.
 *     * Redistributions in binary form must reproduce the above copyright
 *       notice, this list of conditions and the following disclaimer in the
 *       documentation and/or other materials provided with the distribution.
 *     * Neither the name of the <organization> nor the
 *       names of its contributors may be used to endorse or promote products
 *       derived from this software without specific prior written permission.
 *
 * THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND
 * ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED
 * WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE
 * DISCLAIMED. IN NO EVENT SHALL <COPYRIGHT HOLDER> BE LIABLE FOR ANY
 * DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES
 * (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES;
 * LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND
 * ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT
 * (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE OF THIS
 * SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
 */

package io.sirix.access;

import io.sirix.utils.ConfigurationProperties;
import io.sirix.utils.ToStringHelper;
import com.google.gson.stream.JsonReader;
import com.google.gson.stream.JsonWriter;
import io.sirix.api.Database;
import org.jspecify.annotations.Nullable;
import io.sirix.exception.SirixIOException;
import io.sirix.io.DurableFiles;
import io.sirix.io.TextFileChecksum;

import java.io.StringReader;
import java.io.StringWriter;
import java.io.IOException;
import java.nio.file.FileSystemException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.FileTime;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.LockSupport;

import static io.sirix.utils.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

/**
 * Represents a configuration of a database. Includes all settings which have to be made during the
 * creation of the database.
 *
 * @author Sebastian Graf, University of Konstanz
 */
public final class DatabaseConfiguration {

  /**
   * Paths for a {@link Database}. Each {@link Database} has the same folder layout.
   */
  public enum DatabasePaths {
    /**
     * File to store db settings.
     */
    CONFIG_BINARY(Paths.get("dbsetting.obj"), false),
    /**
     * File to store encryption db settings.
     */
    KEY_SELECTOR(Paths.get("keyselector"), true),
    /**
     * File to store the data.
     */
    DATA(Paths.get("resources"), true),
    /**
     * Lock file.
     */
    LOCK(Paths.get(".lock"), false);

    /**
     * Location of the file.
     */
    private final Path mFile;

    /**
     * Is the location a folder or no?
     */
    private final boolean mIsFolder;

    /**
     * Constructor.
     *
     * @param file to be set
     * @param isFolder determines if the file is a folder instead
     */
    DatabasePaths(final Path file, final boolean isFolder) {
      mFile = requireNonNull(file);
      mIsFolder = isFolder;
    }

    /**
     * Getting the file for the kind.
     *
     * @return the file to the kind
     */
    public Path getFile() {
      return mFile;
    }

    /**
     * Check if file is denoted as folder or not.
     *
     * @return boolean if file is folder
     */
    public boolean isFolder() {
      return mIsFolder;
    }

    /**
     * Checking a structure in a folder to be equal with the data in this enum.
     *
     * @param file to be checked
     * @return -1 if less folders are there, 0 if the structure is equal to the one expected, 1 if the
     *         structure has more folders
     */
    public static int compareStructure(final Path file) {
      requireNonNull(file);
      int existing = 0;
      for (final DatabasePaths paths : values()) {
        final Path currentFile = file.resolve(paths.getFile());
        if (paths != LOCK && Files.exists(currentFile)) {
          existing++;
        }
      }
      return existing - values().length + 1;
    }
  }

  // STATIC STANDARD FIELDS
  /**
   * Path to file.
   */
  private final Path file;

  /**
   * Maximum unique resource ID.
   */
  private long maxResourceID;

  /**
   * Unique database ID to distinguish this database from others in a global BufferManager.
   */
  private long databaseId;

  /**
   * The database type.
   */
  private DatabaseType databaseType;

  /**
   * System property to configure maximum segment allocation size. Value should be in bytes, e.g.,
   * "17179869184" for 16GB. Alternatively, use suffixes: "16G", "16GB", "16384M", "16384MB".
   */
  public static final String SEGMENT_ALLOCATION_SIZE_PROPERTY = "sirix.allocator.maxSize";

  /**
   * Default maximum segment allocation size: 16GB. Can be overridden via system property
   * {@link #SEGMENT_ALLOCATION_SIZE_PROPERTY}.
   */
  private static final long DEFAULT_SEGMENT_ALLOCATION_SIZE =
      parseSegmentSize(System.getProperty(SEGMENT_ALLOCATION_SIZE_PROPERTY, "16G"));

  /**
   * Parse segment size from string with optional suffix (G, GB, M, MB, K, KB).
   */
  static long parseSegmentSize(final String value) {
    final long bytes = ConfigurationProperties.parsePositiveBytes(SEGMENT_ALLOCATION_SIZE_PROPERTY, value);
    if (bytes > 1L << 40) {
      throw new IllegalArgumentException(
          "Invalid -D" + SEGMENT_ALLOCATION_SIZE_PROPERTY + "=" + value + ": maximum allocator cap is 1 TiB");
    }
    return bytes;
  }

  /** Process startup request used when an embedder asks for caches before opening a database. */
  static long defaultSegmentAllocationSize() {
    return DEFAULT_SEGMENT_ALLOCATION_SIZE;
  }

  /**
   * Maximum buffer size for memory segment allocation. Default is 16GB (configurable via
   * -Dsirix.allocator.maxSize=XXG). This is a startup request for the process-wide allocator. The
   * first initialization fixes its allowance; opening another database does not resize it.
   */
  private long maxSegmentAllocationSize = DEFAULT_SEGMENT_ALLOCATION_SIZE;

  /**
   * Constructor with the path to be set.
   *
   * @param file file to be set
   */
  public DatabaseConfiguration(final Path file) {
    this.file = file;
  }

  /**
   * Set the database type.
   *
   * @param type the database type.
   * @return this {@link DatabaseConfiguration} instance
   */
  public DatabaseConfiguration setDatabaseType(final DatabaseType type) {
    databaseType = requireNonNull(type);
    return this;
  }

  /**
   * Get the database type.
   *
   * @return the database type
   */
  public DatabaseType getDatabaseType() {
    return databaseType;
  }

  /**
   * Set the startup request for the process-wide allocator. The first initialization wins; a
   * persisted request from a later database cannot resize the active allocator.
   *
   * @param size requested allocator allowance in bytes
   * @return this {@link DatabaseConfiguration} instance
   */
  public DatabaseConfiguration setMaxSegmentAllocationSize(final long size) {
    checkArgument(size > 0, "Max buffer size must be positive");
    checkArgument(size <= 1L << 40, "Max buffer size must not exceed 1 TB");
    this.maxSegmentAllocationSize = size;
    return this;
  }

  /**
   * Get this database's startup request, which can differ from the active process allowance.
   *
   * @return requested allocator allowance in bytes
   */
  public long getMaxSegmentAllocationSize() {
    return maxSegmentAllocationSize;
  }


  /**
   * Set unique maximum resource ID.
   *
   * @param id maximum resource ID
   * @return this {@link DatabaseConfiguration} instance
   */
  public DatabaseConfiguration setMaximumResourceID(final long id) {
    checkArgument(id >= 0, "ID must be >= 0!");
    maxResourceID = id;
    return this;
  }

  /**
   * Get maximum resource transactions.
   *
   * @return maximum resource ID
   */
  public long getMaxResourceID() {
    return maxResourceID;
  }

  /**
   * Set unique database ID.
   *
   * @param id database ID
   * @return this {@link DatabaseConfiguration} instance
   */
  public DatabaseConfiguration setDatabaseId(final long id) {
    checkArgument(id >= 0, "Database ID must be >= 0!");
    databaseId = id;
    return this;
  }

  /**
   * Get the unique database ID.
   *
   * @return database ID
   */
  public long getDatabaseId() {
    return databaseId;
  }

  /**
   * Getting the database file.
   *
   * @return the database file
   */
  public Path getDatabaseFile() {
    return file;
  }

  @Override
  public String toString() {
    return ToStringHelper.of(this).add("File", file).toString();
  }

  @Override
  public boolean equals(final @Nullable Object obj) {
    if (!(obj instanceof DatabaseConfiguration other))
      return false;

    return java.util.Objects.equals(file, other.file);
  }

  @Override
  public int hashCode() {
    return file.hashCode();
  }

  /**
   * Get the configuration file.
   *
   * @return configuration file
   */
  public Path getConfigFile() {
    return file.resolve(DatabasePaths.CONFIG_BINARY.getFile());
  }

  /**
   * Get the database name.
   *
   * @return the database name
   */
  public String getDatabaseName() {
    return file.getFileName().toString();
  }

  /**
   * Parsed field values of one {@code dbsetting.obj}, cached together with the file attributes the
   * content was read under. {@link DatabaseConfiguration} is mutable (setters are part of the open
   * flow), so the immutable VALUES are cached and a fresh configuration is constructed per
   * {@link #deserialize(Path)} call — a caller mutating its copy can never poison the cache.
   */
  private record ParsedConfig(int maxResourceID, long databaseId, DatabaseType databaseType,
      long maxSegmentAllocationSize, FileTime lastModifiedTime, long size) {
  }

  /**
   * Cache of parsed {@code dbsetting.obj} contents keyed by the config file's normalized absolute
   * path. REST handlers deserialize the same file up to three times per request (open, database type
   * lookup, handlers); a hit costs one {@code stat} instead of a full read + JSON parse. Freshness:
   * (mtime, size) check per call, plus explicit invalidation in
   * {@link #serialize(DatabaseConfiguration)} so coarse mtime granularity can never serve a stale
   * in-JVM write.
   */
  private static final ConcurrentHashMap<Path, ParsedConfig> DESERIALIZE_CACHE = new ConcurrentHashMap<>();

  /** Config files are tiny; the cap only guards unbounded growth across created/removed databases. */
  private static final int DESERIALIZE_CACHE_MAX_ENTRIES = 1_024;

  /**
   * Id minting on open atomically replaces {@code dbsetting.obj} while other threads deserialize the
   * same file outside the global open lock. On Windows a reader that opens the file mid-replace — or
   * the replace that runs while a reader still holds the old file open — fails with a transient
   * sharing violation ("The process cannot access the file because it is being used by another
   * process"). The lock is released within microseconds, so a short bounded retry turns the race into
   * a clean operation. POSIX has no such semantics: the first attempt always succeeds there and this
   * retry code is never reached.
   */
  private static final int CONFIG_IO_MAX_ATTEMPTS = 64;

  /** Spin for the first handful of attempts, then nap briefly — the whole budget stays near 10 ms. */
  private static void pauseForConfigContention(final int attempt) {
    if (attempt < 16) {
      Thread.onSpinWait();
    } else {
      LockSupport.parkNanos(200_000L); // 0.2 ms
    }
  }

  /**
   * Atomically and durably replaces {@code configFile} with {@code tmpFile} (TXN-616), retrying the
   * transient Windows sharing violation a concurrent reader can raise. A non-transient failure (e.g.
   * a genuinely unwritable directory) exhausts the bounded retries and is rethrown to the caller
   * unchanged; a replacement that happened but cannot be made durable fails at once with a
   * {@link SirixIOException} naming the directory.
   */
  static void moveIntoPlace(final Path tmpFile, final Path configFile) throws IOException {
    IOException lastError = null;
    for (int attempt = 0; attempt < CONFIG_IO_MAX_ATTEMPTS; attempt++) {
      try {
        // Keep settings replacement atomic; an unsupported atomic move must fail.
        DurableFiles.replace(tmpFile, configFile);
        return;
      } catch (final FileSystemException e) {
        // Only the OS-level file-system errors (sharing/lock violation on Windows) are worth
        // retrying; the source temp file is still present, so this is a contention signal.
        lastError = e;
        pauseForConfigContention(attempt);
      }
    }
    throw lastError;
  }

  /**
   * Serializing a {@link DatabaseConfiguration} to a json file.
   *
   * @param config to be serialized
   * @throws SirixIOException if an I/O error occurs
   */
  public static void serialize(final DatabaseConfiguration config) throws SirixIOException {
    final Path configFile = config.getConfigFile();
    Path tmpFile = null;
    try {
      // Write-to-temp + atomic move: openDatabase deserializes the config outside the global open
      // lock now, so a concurrent reader must observe either the old or the new file in full,
      // never a truncated write in progress.
      tmpFile = Files.createTempFile(configFile.getParent(), "dbsetting", ".tmp");
      final StringWriter text = new StringWriter(256);
      try (final JsonWriter jsonWriter = new JsonWriter(text)) {
        jsonWriter.beginObject();
        jsonWriter.name("ID").value(config.maxResourceID);
        jsonWriter.name("databaseId").value(config.databaseId);
        jsonWriter.name("databaseType").value(config.databaseType.toString());
        jsonWriter.name("maxSegmentAllocationSize").value(config.maxSegmentAllocationSize);
        jsonWriter.endObject();
      }
      Files.write(tmpFile, TextFileChecksum.sealJson(text.toString()));
      DurableFiles.forceFile(tmpFile);
      moveIntoPlace(tmpFile, configFile);
    } catch (final IOException e) {
      if (tmpFile != null) {
        try {
          Files.deleteIfExists(tmpFile);
        } catch (final IOException ignored) {
          // best-effort cleanup of the temp file
        }
      }
      throw new SirixIOException(e);
    } finally {
      DESERIALIZE_CACHE.remove(configFile.toAbsolutePath().normalize());
    }
  }

  /**
   * Generate a DatabaseConfiguration out of a file.
   *
   * @param file where the DatabaseConfiguration lies in as json
   * @return a new {@link DatabaseConfiguration} class
   * @throws SirixIOException if an I/O error occurs
   */
  public static DatabaseConfiguration deserialize(final Path file) {
    final Path dbFile = file.toAbsolutePath();
    final Path configFile = dbFile.resolve(DatabasePaths.CONFIG_BINARY.getFile());
    final Path cacheKey = configFile.normalize();

    SirixIOException lastError = null;
    for (int attempt = 0; attempt < CONFIG_IO_MAX_ATTEMPTS; attempt++) {
      try {
        return deserializeOnce(dbFile, configFile, cacheKey);
      } catch (final SirixIOException e) {
        // A concurrent atomic replace of dbsetting.obj (id minting on open) can make a Windows
        // reader momentarily observe a sharing violation while the file plainly still exists. That
        // is transient — retry briefly. A genuinely missing file (database removed) does not come
        // back here: exists() is false, so we rethrow immediately without spinning.
        if (!Files.exists(configFile)) {
          throw e;
        }
        lastError = e;
        pauseForConfigContention(attempt);
      }
    }
    throw lastError;
  }

  public static DatabaseConfiguration deserializeForTool(final Path file) {
    final Path dbFile = file.toAbsolutePath();
    final Path configFile = dbFile.resolve(DatabasePaths.CONFIG_BINARY.getFile());
    try {
      return fromParsedConfig(dbFile,
          parseConfigFile(configFile, Files.readAttributes(configFile, BasicFileAttributes.class)));
    } catch (final IOException failure) {
      throw new SirixIOException(failure);
    }
  }

  private static DatabaseConfiguration deserializeOnce(final Path dbFile, final Path configFile, final Path cacheKey) {
    final BasicFileAttributes attributes;
    try {
      attributes = Files.readAttributes(configFile, BasicFileAttributes.class);
    } catch (final IOException e) {
      // The file is gone (database removed) — drop any stale entry and fail like the uncached read.
      DESERIALIZE_CACHE.remove(cacheKey);
      throw new SirixIOException(e);
    }

    ParsedConfig parsed = DESERIALIZE_CACHE.get(cacheKey);
    if (parsed == null || !parsed.lastModifiedTime().equals(attributes.lastModifiedTime())
        || parsed.size() != attributes.size()) {
      parsed = parseConfigFile(configFile, attributes);
      if (DESERIALIZE_CACHE.size() >= DESERIALIZE_CACHE_MAX_ENTRIES) {
        DESERIALIZE_CACHE.clear();
      }
      DESERIALIZE_CACHE.put(cacheKey, parsed);
    }

    return fromParsedConfig(dbFile, parsed);
  }

  private static DatabaseConfiguration fromParsedConfig(final Path dbFile, final ParsedConfig parsed) {
    // Bind the configuration to the directory the settings were read from; they hold no path
    // (CONF-113).
    final DatabaseConfiguration config =
        new DatabaseConfiguration(dbFile).setMaximumResourceID(parsed.maxResourceID())
                                         .setDatabaseType(parsed.databaseType())
                                         .setMaxSegmentAllocationSize(parsed.maxSegmentAllocationSize());

    // If databaseId was present in file, use it; otherwise it will be assigned later
    if (parsed.databaseId() >= 0) {
      config.setDatabaseId(parsed.databaseId());
    }

    return config;
  }

  private static ParsedConfig parseConfigFile(final Path configFile, final BasicFileAttributes attributes) {
    try (final JsonReader jsonReader =
        new JsonReader(new StringReader(TextFileChecksum.openJson(Files.readAllBytes(configFile), configFile)))) {
      jsonReader.beginObject();
      final int ID = readMember(jsonReader, "ID", JsonReader::nextInt, configFile);
      final long databaseId = readMember(jsonReader, "databaseId", JsonReader::nextLong, configFile);
      final String type = readMember(jsonReader, "databaseType", JsonReader::nextString, configFile);
      final long maxSegmentAllocationSize =
          readMember(jsonReader, "maxSegmentAllocationSize", JsonReader::nextLong, configFile);
      if (jsonReader.hasNext()) {
        throw new SirixIOException(configFile + ": unknown database settings field '" + jsonReader.nextName() + "'");
      }
      jsonReader.endObject();
      final DatabaseType dbType =
          DatabaseType.fromString(type)
                      .orElseThrow(() -> new SirixIOException(configFile + ": unknown databaseType '" + type + "'"));

      return new ParsedConfig(ID, databaseId, dbType, maxSegmentAllocationSize, attributes.lastModifiedTime(),
          attributes.size());
    } catch (final IOException e) {
      throw new SirixIOException(e);
    }
  }

  /** The members have a fixed order (CONF-103). */
  private static <T> T readMember(final JsonReader reader, final String name, final MemberValue<T> value,
      final Path file) throws IOException {
    final String found = reader.hasNext()
        ? reader.nextName()
        : "";
    if (!found.equals(name)) {
      throw new SirixIOException(
          file + ": expected the database settings field '" + name + "' but found '" + found + "'");
    }
    try {
      return value.read(reader);
    } catch (final IllegalStateException | NumberFormatException wrongKind) {
      throw new SirixIOException(file + ": the database settings field '" + name + "' has no valid value", wrongKind);
    }
  }

  @FunctionalInterface
  private interface MemberValue<T> {
    T read(JsonReader reader) throws IOException;
  }
}
