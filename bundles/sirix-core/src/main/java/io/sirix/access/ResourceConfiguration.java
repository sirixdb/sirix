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

import io.sirix.exception.UnsupportedFormatVersionException;
import io.sirix.utils.ToStringHelper;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.google.gson.stream.JsonReader;
import com.google.gson.stream.JsonToken;
import com.google.gson.stream.JsonWriter;
import io.sirix.BinaryEncodingVersion;
import io.sirix.access.trx.node.DescendantCountSupport;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.exception.SirixIOException;
import io.sirix.exception.SirixUsageException;
import io.sirix.io.DurableFiles;
import io.sirix.io.HashAlgorithm;
import io.sirix.io.StorageType;
import io.sirix.io.TextFileChecksum;
import io.sirix.io.bytepipe.ByteHandler;
import io.sirix.io.bytepipe.ByteHandlerKind;
import io.sirix.io.bytepipe.ByteHandlerPipeline;
import io.sirix.io.bytepipe.FFILz4Compressor;
import io.sirix.index.aggregate.DerivedIndexMaintainer;
import io.sirix.node.NodeSerializerImpl;
import io.sirix.node.interfaces.RecordSerializer;
import io.sirix.settings.RegionCompressionType;
import io.sirix.settings.StringCompressionType;
import io.sirix.settings.VersioningType;
import io.sirix.utils.ChildCounts;
import net.openhft.hashing.LongHashFunction;
import org.jspecify.annotations.Nullable;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.StringReader;
import java.io.StringWriter;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.security.SecureRandom;
import java.util.HexFormat;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Supplier;

import static io.sirix.utils.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

/**
 * Holds the settings for a resource which acts as a base for session that can not change. This
 * includes all settings which are persistent. Each {@link ResourceConfiguration} is furthermore
 * bound to one fixed database denoted by a related {@link DatabaseConfiguration}.
 *
 * @author Sebastian Graf, University of Konstanz
 * @author Johannes Lichtenberger
 */
public final class ResourceConfiguration {

  /**
   * Paths in a resource. Each resource has the same folder layout.
   */
  public enum ResourcePaths {

    /**
     * Folder for storage of data.
     */
    DATA(Paths.get("data"), true),

    /**
     * Folder for the transaction log.
     */
    TRANSACTION_INTENT_LOG(Paths.get("log"), true),

    /**
     * File to store the resource settings.
     */
    CONFIG_BINARY(Paths.get("ressetting.obj"), false),

    /**
     * File to store index definitions.
     */
    INDEXES(Paths.get("indexes"), true),

    /**
     * Folder to store the encryption key.
     */
    ENCRYPTION_KEY(Paths.get("encryption"), true),

    /**
     * Folder to store the update operations.
     */
    UPDATE_OPERATIONS(Paths.get("update-operations"), true);

    /**
     * Location of the file.
     */
    private final Path path;

    /**
     * Is the location a folder or no?
     */
    private final boolean isFolder;

    /**
     * Constructor.
     *
     * @param path the path
     * @param isFolder determines if the path denotes a filer or not
     */
    ResourcePaths(final Path path, final boolean isFolder) {
      this.path = path;
      this.isFolder = isFolder;
    }

    /**
     * Getting the path.
     *
     * @return the path
     */
    public Path getPath() {
      return path;
    }

    /**
     * Check if file is denoted as folder or not.
     *
     * @return {@code true} if file is a folder, {@code false} otherwise
     */
    public boolean isFolder() {
      return isFolder;
    }

    /**
     * Checking a structure in a folder to be equal with the data in this enum.
     *
     * @param file to be checked
     * @return -1 if less folders are there, 0 if the structure is equal to the one expected, 1 if the
     *         structure has more folders
     * @throws NullPointerException if {@code file} is {@code null}
     */
    public static int compareStructure(final Path file) {
      int existing = 0;
      for (final ResourcePaths paths : values()) {
        final Path currentFile = file.resolve(paths.getPath());
        if (Files.exists(currentFile)) {
          existing++;
        }
      }
      return existing - values().length;
    }
  }

  // FIXED STANDARD FIELDS
  /**
   * Standard storage.
   */
  private static final StorageType STORAGE = StorageType.FILE_CHANNEL;
  // OS.isWindows() ? StorageType.FILE_CHANNEL : OS.is64Bit() ? StorageType.MEMORY_MAPPED :
  // StorageType.FILE_CHANNEL;

  /**
   * Standard versioning approach.
   */
  private static final VersioningType VERSIONING = VersioningType.SLIDING_SNAPSHOT;

  /** Name of the system property that overrides {@link #DEFAULT_HASH_TYPE} for a whole JVM. */
  public static final String HASH_TYPE_PROPERTY = "sirix.hashType";

  /**
   * Default node-hash kind for a newly created resource: {@link HashType#NONE}. Hashing is an
   * explicit choice — call {@link Builder#hashType(HashType)} to maintain an incremental Merkle-tree
   * hash ({@link HashType#ROLLING}), the only other supported kind (CONF-111). Override the default
   * for a whole JVM with {@code -Dsirix.hashType=ROLLING}; an unsupported value fails this class's
   * initialization, so no resource is created with a substituted default.
   *
   * <p>
   * An <em>existing</em> resource is unaffected: its hash kind is persisted in the resource settings
   * and read back by {@link #deserialize(Path)}, so a store created with hashes keeps them.
   *
   * <p>
   * Hashing is a change-detection aid, not cryptographic tamper evidence. Enabling it retains
   * value-derived ancestor hashes even after a value is deleted. See
   * <a href="https://github.com/sirixdb/sirix/blob/main/docs/ERASURE_PREPARATION.md">erasure
   * preparation</a> for capabilities, storage costs and privacy consequences.
   */
  public static final HashType DEFAULT_HASH_TYPE = defaultHashType(System.getProperty(HASH_TYPE_PROPERTY));

  /**
   * Resolve {@link #DEFAULT_HASH_TYPE} from the {@value #HASH_TYPE_PROPERTY} system property.
   *
   * @param property the property's value, or {@code null} when it is unset
   * @return {@link HashType#NONE} when the property is unset, else the named hash type
   * @throws IllegalArgumentException if the property names no supported hash type; the message names
   *         the rejected value and the supported kinds
   */
  static HashType defaultHashType(final String property) {
    return property == null
        ? HashType.NONE
        : HashType.fromString(property);
  }

  /**
   * Versions to restore.
   */
  private static final int VERSIONS_TO_RESTORE = 3;

  /**
   * Serializer for records.
   */
  private static final RecordSerializer NODE_SERIALIZER = new NodeSerializerImpl();

  /**
   * The current binary encoding version. Single version (V0) — the on-disk format includes a version
   * byte to reserve room for future bumps, but there are no alternative encodings to select at
   * runtime.
   */
  public static final BinaryEncodingVersion BINARY_ENCODING_VERSION = BinaryEncodingVersion.V0;

  /**
   * Stable identifier of the node-hash function baked into the on-disk format (XXH3-64 via
   * {@code LongHashFunction.xx3()}). Persisted in the resource settings and validated on open so that
   * a future change of the hash function is detectable instead of silently re-verifying old resources
   * against the wrong function.
   */
  public static final String NODE_HASH_FUNCTION_ID = "XX3";

  // END FIXED STANDARD FIELDS

  // MEMBERS FOR FIXED FIELDS
  /**
   * Type of Storage (File, BerkeleyDB).
   */
  public final StorageType storageType;

  /**
   * Kind of revisioning (Full, Incremental, Differential).
   */
  public final VersioningType versioningType;

  /**
   * Kind of node hash: {@link HashType#NONE} or {@link HashType#ROLLING} (CONF-111).
   */
  public final HashType hashType;

  /**
   * Number of revisions to restore a complete set of data.
   */
  public final int maxNumberOfRevisionsToRestore;

  /**
   * Byte handler pipeline.
   */
  public final ByteHandlerPipeline byteHandlePipeline;

  /**
   * Path for the resource to be associated.
   */
  public Path resourcePath;

  /**
   * DatabaseConfiguration for this {@link ResourceConfiguration}.
   */
  private DatabaseConfiguration databaseConfig;

  /**
   * Determines if text-compression should be used or not (default is true).
   */
  public final boolean useTextCompression;

  /**
   * Determines if a path summary should be build and kept up to date or not.
   */
  public final boolean withPathSummary;

  /**
   * Determines if per-path value statistics (count, nullCount, sum, min, max, HLL) are maintained on
   * the PathSummary nodes. Requires {@link #withPathSummary} to be true. When enabled, aggregate
   * queries over unfiltered paths ({@code sum/avg/min/max}, {@code countDistinct}) can short-circuit
   * via the PathSummary without scanning data pages — typically microseconds instead of seconds.
   */
  public final boolean withPathStatistics;

  /**
   * Retained bulk-loader tuning request. JSON auto-committing imports now maintain hashes and
   * descendant counts incrementally at every publication boundary regardless of this flag: a final
   * repair cannot fix already-published intermediate revisions. Non-auto-committing JSON imports
   * repair the complete newly inserted forest once, without walking unchanged sibling subtrees.
   */
  public final boolean repairBulkInsertHashes;

  /**
   * Persistents records / commonly nodes.
   */
  public final RecordSerializer recordPersister;

  /**
   * Unique ID.
   */
  private long id;

  /**
   * Determines if dewey IDs are generated and stored or not.
   */
  public final boolean areDeweyIDsStored;

  /**
   * The distance between sibling DeweyIDs when generating new IDs.
   * 
   * <p>
   * Larger values (e.g., 64, 128) are better for high-insert workloads as they reduce the chance of
   * needing to overflow into deeper levels. Smaller values (e.g., 8, 16) result in more compact
   * DeweyIDs for read-mostly workloads.
   * </p>
   * 
   * <p>
   * Default is 16, which provides a good balance for mixed workloads.
   * </p>
   */
  public final int deweyIdSiblingDistance;

  /**
   * The hash function used for hashing nodes.
   */
  public final LongHashFunction nodeHashFunction;

  /**
   * The name of the resource.
   */
  private final String resourceName;

  /**
   * Determines whether resource child count should be tracked
   */
  private final boolean storeChildCount;

  /**
   * Whether container records and path-summary nodes store their descendant count (CONF-110,
   * FMT-501). Fixed at creation; {@link HashType#ROLLING} requires it.
   */
  private final boolean descendantCounts;

  /**
   * Whether interfaces that carry request-level preconditions refuse a mutating request without one
   * (CONF-109). A policy, not a format choice, so it is the one persisted setting a later rewrite may
   * change; volatile because {@link #publishRequirePreconditions(boolean)} changes it under open
   * sessions.
   */
  private volatile boolean requirePreconditions;

  /**
   * Determines if diffs are going to be stored or not.
   */
  private final boolean storeDiffs;

  /**
   * Determines if custom commit timestamps should be stored or not.
   */
  private final boolean customCommitTimestamps;

  /**
   * Store the full node history of each record.
   */
  private final boolean storeNodeHistory;

  private final boolean aggregateKernel;

  /**
   * Binary encoding version of storage.
   */
  private final BinaryEncodingVersion binaryVersion;

  /**
   * String compression type for string-containing nodes.
   */
  public final StringCompressionType stringCompressionType;

  /**
   * How PAX region payloads are compressed on the wire — the explicit speed/size dial.
   * Self-describing per payload on disk, so changing it never invalidates existing pages.
   */
  public final RegionCompressionType regionCompressionType;

  /**
   * Whether to verify page checksums on read operations.
   * 
   * <p>
   * When enabled, each page read from storage is verified against its stored XXH3 hash to detect
   * corruption. Uses zero-copy verification for native memory segments (~15 GB/s throughput).
   * </p>
   * 
   * <p>
   * Default is {@code true} for data integrity. Disable only if benchmarking.
   * </p>
   */
  public final boolean verifyChecksumsOnRead;

  /** Salt record pages on first serialization; disable only for reproducible test fixtures. */
  public final boolean saltRecordPages;

  /**
   * The hash algorithm used for page checksums.
   *
   * <p>
   * Default is {@link HashAlgorithm#XXH3}, which provides ~15 GB/s throughput. The algorithm can be
   * changed for future extensibility, though changing it requires re-writing all pages.
   * </p>
   */
  public final HashAlgorithm hashAlgorithm;

  /**
   * Configuration for valid time support in bitemporal queries.
   *
   * <p>
   * When set, this enables first-class valid time support, allowing optimized bitemporal queries
   * using functions like jn:valid-at() and jn:open-bitemporal().
   * </p>
   *
   * <p>
   * The configuration specifies which JSON paths hold the validFrom and validTo timestamps for valid
   * time intervals.
   * </p>
   */
  public final ValidTimeConfig validTimeConfig;

  /**
   * Per-resource identity UUID, generated at resource creation and written into both files'
   * superblocks (reserved bytes [40, 56)). Cross-links the binary files to this settings file:
   * opening a data file with a different resource's settings — the classic "restored the JSON from
   * the wrong backup" corruption — fails fast instead of misreading. Never {@code null} and never the
   * all-zero UUID: 1.0 settings must identify their resource (FMT-102).
   */
  public final UUID resourceUuid;

  /**
   * The resource incarnation id (FMT-209): an independent uniform unsigned 64-bit draw from a
   * cryptographically secure RNG, persisted in the settings as {@code incarnationId}, 16 lowercase
   * hexadecimal digits (CONF-102). It identifies the incarnation and timeline the revision numbers
   * belong to, so it changes only where that timeline ends: resource creation (including recreation),
   * truncate (TXN-404), whole-resource replacement (REST-210, which creates a new resource) and
   * backup restore (TXN-613/614). Ordinary commits, reopen and settings rewrites keep it. Read at
   * open and settings level only, never per record.
   */
  private volatile long incarnationId;

  /**
   * What stands for this resource in the keys of the process-wide caches: the incarnation id, except
   * between the publication of a new one by a truncation and the end of that truncation. A reader
   * takes it once, when it opens. Not volatile: the admission a reader takes before and checks
   * afterwards orders the two (TXN-404), so a read costs what a read of a constant field costs.
   */
  private long cacheIdentity;

  // END MEMBERS FOR FIXED FIELDS

  /** One shared generator; {@link SecureRandom} is thread-safe and the draws are rare. */
  private static final SecureRandom INCARNATION_ID_RANDOM = new SecureRandom();

  /** CONF-102: the encoded length of an incarnation id. */
  private static final int INCARNATION_ID_DIGITS = 16;

  private static final HexFormat INCARNATION_ID_FORMAT = HexFormat.of();

  /**
   * Get a new builder instance.
   *
   * @param resource the name of the resource
   * @return {@link Builder} instance
   * @throws NullPointerException if {@code resource} or {@code config} is {@code null}
   */
  public static Builder newBuilder(final String resource) {
    return new Builder(resource);
  }

  /**
   * The canonical name of a resource (CONF-105): a single relative name that cannot escape or alias
   * its database's resource directory.
   *
   * @param name the name to check
   * @return the canonical form of {@code name}
   * @throws NullPointerException if {@code name} is {@code null}
   * @throws InvalidPathException if {@code name} is no path of this file system
   * @throws SirixUsageException if {@code name} is not a canonical single relative name
   */
  public static String canonicalResourceName(final String name) {
    final Path path = Path.of(requireNonNull(name)).normalize();
    final String canonicalName = path.toString();
    if (path.getRoot() != null || path.getNameCount() != 1 || canonicalName.isEmpty() || canonicalName.equals("..")) {
      throw new SirixUsageException("Invalid resource name: " + name);
    }
    return canonicalName;
  }

  /**
   * Convenience constructor using the standard settings.
   *
   * @param builder {@link Builder} reference
   */
  private ResourceConfiguration(final ResourceConfiguration.Builder builder) {
    storageType = builder.type;
    byteHandlePipeline = builder.byteHandler;
    versioningType = builder.revisionKind;
    hashType = builder.hashType;
    maxNumberOfRevisionsToRestore = builder.maxNumberOfRevisionsToRestore;
    useTextCompression = builder.useTextCompression;
    withPathSummary = builder.pathSummary;
    withPathStatistics = builder.pathStatistics;
    repairBulkInsertHashes = builder.repairBulkInsertHashes;
    areDeweyIDsStored = builder.useDeweyIDs;
    deweyIdSiblingDistance = builder.deweyIdSiblingDistance;
    recordPersister = builder.persistenter;
    resourceName = builder.resource;
    nodeHashFunction = builder.hashFunction;
    storeChildCount = builder.storeChildCount;
    descendantCounts = builder.descendantCounts;
    requirePreconditions = builder.requirePreconditions;
    storeDiffs = builder.storeDiffs;
    customCommitTimestamps = builder.customCommitTimestamps;
    storeNodeHistory = builder.storeNodeHistory;
    aggregateKernel = builder.aggregateKernel;
    binaryVersion = builder.binaryEncodingVersion;
    stringCompressionType = builder.stringCompressionType;
    regionCompressionType = builder.regionCompressionType;
    verifyChecksumsOnRead = builder.verifyChecksumsOnRead;
    saltRecordPages = builder.saltRecordPages;
    hashAlgorithm = builder.hashAlgorithm;
    validTimeConfig = builder.validTimeConfig;
    resourceUuid = builder.resourceUuid;
    // Never a sentinel (FMT-209): even a configuration that is never persisted carries a real draw.
    incarnationId = drawIncarnationId();
    cacheIdentity = incarnationId;
  }

  /**
   * The resource incarnation id (FMT-209), an unsigned 64-bit value.
   *
   * @return the id as a signed {@code long} carrying the unsigned bits
   */
  public long getIncarnationId() {
    return incarnationId;
  }

  /**
   * The number that stands for this resource in the keys of the process-wide caches, next to the id
   * of its database. No two histories share it: a revision number and a file offset below it mean one
   * content for as long as the process runs (TXN-404).
   *
   * @return the identity of the resource in cache keys
   */
  public long getCacheIdentity() {
    return cacheIdentity;
  }

  /**
   * Ends the use of the identity under which the caches hold the removed revisions: every reader that
   * opens from here on uses the incarnation id the truncation published. Runs after the files are cut
   * and before a reader may open a revision that takes a removed number.
   */
  public void startCacheIdentity() {
    cacheIdentity = incarnationId;
  }

  /**
   * Encodes an incarnation id as CONF-102 persists it.
   *
   * @param incarnationId the unsigned 64-bit id
   * @return exactly 16 lowercase hexadecimal digits
   */
  public static String formatIncarnationId(final long incarnationId) {
    return INCARNATION_ID_FORMAT.toHexDigits(incarnationId);
  }

  private static long drawIncarnationId() {
    return INCARNATION_ID_RANDOM.nextLong();
  }

  /**
   * Draws the id of a newly created resource (FMT-209: creation, including recreation). Runs before
   * the first settings write, so a configuration object reused for several creations never hands one
   * incarnation id to two resources.
   */
  void drawIncarnationIdForCreation() {
    incarnationId = drawIncarnationId();
    cacheIdentity = incarnationId;
  }

  /**
   * Draws a fresh incarnation id for this persisted resource and durably publishes it in its settings
   * (FMT-209, TXN-404; durable on return through TXN-616's {@code DurableFiles}). A failure before
   * the rename leaves both the settings and this configuration unchanged. After the rename this
   * configuration adopts the installed id even if the directory barrier fails; the failure still
   * propagates.
   *
   * @throws SirixIOException if the settings cannot be read or durably rewritten
   */
  public void publishFreshIncarnationId() {
    final long fresh = drawIncarnationId();
    writeIncarnationId(resourcePath, fresh, this);
  }

  /**
   * Draws a fresh incarnation id for the persisted resource in {@code resourceDirectory} and durably
   * publishes it in its settings (FMT-209: backup restore draws per restored resource before exposing
   * it; durable on return through TXN-616's {@code DurableFiles}). Only the {@code incarnationId}
   * member changes; every other setting is kept as written. A failure before the rename leaves the
   * settings unchanged; a failure after it leaves the new id installed and still propagates.
   *
   * @param resourceDirectory the resource directory holding {@code ressetting.obj}
   * @throws SirixIOException if the settings are not a valid 1.0 settings document or cannot be
   *         durably rewritten
   */
  public static void publishFreshIncarnationId(final Path resourceDirectory) {
    writeIncarnationId(requireNonNull(resourceDirectory), drawIncarnationId(), null);
  }

  /**
   * Replaces the persisted {@code incarnationId} member with {@code incarnationId}: write a sibling
   * temporary file, force it and replace the settings with it through {@code DurableFiles} (TXN-616),
   * so a crash leaves the old or the new document in full, and the new one durably once this returns,
   * on every platform.
   */
  private static void writeIncarnationId(final Path resourceDirectory, final long incarnationId,
      final @Nullable ResourceConfiguration configuration) {
    final Path configFile = resourceDirectory.resolve(ResourcePaths.CONFIG_BINARY.getPath());
    final JsonObject settings = readSettings(configFile);
    // The member already exists, so the replacement keeps its position in the document.
    settings.addProperty(INCARNATION_ID_NAME, formatIncarnationId(incarnationId));
    replaceSettings(resourceDirectory, configFile, settings, "cannot publish a new incarnation id",
        () -> adopt(configuration, incarnationId));
  }

  /**
   * Durably rewrites the persisted {@code requirePreconditions} policy of this resource (CONF-109)
   * and adopts it: the member is written when {@code required} and removed otherwise, and every other
   * setting, the resource id, the UUID and the incarnation id included, is kept as written. A failure
   * before the rename leaves the settings and this configuration unchanged.
   *
   * @param required whether a mutating request without a precondition is refused
   * @throws SirixIOException if the settings are not a valid 1.0 settings document or cannot be
   *         durably rewritten
   */
  public void publishRequirePreconditions(final boolean required) {
    writeRequirePreconditions(resourcePath, required, this);
  }

  /**
   * Durably rewrites the persisted {@code requirePreconditions} policy of the resource in
   * {@code resourceDirectory} (CONF-109), as {@link #publishRequirePreconditions(boolean)} does for a
   * live configuration. A session opened afterwards reads the new value.
   *
   * @param resourceDirectory the resource directory holding {@code ressetting.obj}
   * @param required whether a mutating request without a precondition is refused
   * @throws SirixIOException if the settings are not a valid 1.0 settings document or cannot be
   *         durably rewritten
   */
  public static void publishRequirePreconditions(final Path resourceDirectory, final boolean required) {
    writeRequirePreconditions(requireNonNull(resourceDirectory), required, null);
  }

  private static void writeRequirePreconditions(final Path resourceDirectory, final boolean required,
      final @Nullable ResourceConfiguration configuration) {
    final Path configFile = resourceDirectory.resolve(ResourcePaths.CONFIG_BINARY.getPath());
    final JsonObject settings = readSettings(configFile);
    final JsonElement persisted = settings.get(REQUIRE_PRECONDITIONS_NAME);
    if (persisted != null && !(persisted.isJsonPrimitive() && persisted.getAsJsonPrimitive().isBoolean())) {
      throw nonBooleanRequirePreconditions(configFile);
    }
    if (required) {
      settings.addProperty(REQUIRE_PRECONDITIONS_NAME, true);
    } else {
      // Omitted when false, so the document returns to the bytes of a resource that never set it.
      settings.remove(REQUIRE_PRECONDITIONS_NAME);
    }
    replaceSettings(resourceDirectory, configFile, settings, "cannot publish the requirePreconditions setting", () -> {
      if (configuration != null) {
        configuration.requirePreconditions = required;
      }
    });
  }

  private static SirixIOException nonBooleanRequirePreconditions(final Path configFile) {
    return new SirixIOException(
        configFile + SETTINGS_FIELD + REQUIRE_PRECONDITIONS_NAME + "' must be the boolean true or false");
  }

  /**
   * Reads the settings document for a single-member rewrite, refusing one without a valid incarnation
   * id.
   */
  private static JsonObject readSettings(final Path configFile) {
    final JsonObject settings;
    try {
      settings = JsonParser.parseString(TextFileChecksum.openJson(Files.readAllBytes(configFile), configFile))
                           .getAsJsonObject();
    } catch (final IOException | RuntimeException e) {
      throw new SirixIOException(configFile + ": cannot read the resource settings", e);
    }
    validateIncarnationId(settings.get(INCARNATION_ID_NAME), configFile);
    return settings;
  }

  /**
   * Replaces the settings document with {@code settings}: write a sibling temporary file, force it
   * and move it into place through {@code DurableFiles} (TXN-616). {@code installed} runs once the
   * file holds the new document, also when making its directory entry durable then fails.
   */
  private static void replaceSettings(final Path resourceDirectory, final Path configFile, final JsonObject settings,
      final String failure, final Runnable installed) {
    Path tmpFile = null;
    try {
      tmpFile = Files.createTempFile(resourceDirectory, "ressetting", ".tmp");
      try (final FileChannel channel = FileChannel.open(tmpFile, StandardOpenOption.WRITE)) {
        final ByteBuffer bytes = ByteBuffer.wrap(TextFileChecksum.sealJson(settings.toString()));
        while (bytes.hasRemaining()) {
          channel.write(bytes);
        }
      }
      // TXN-616: the one content force the crash model and every platform recognise.
      DurableFiles.forceFile(tmpFile);
      try {
        // TXN-616: atomic and durable on return on every platform, Windows included.
        DatabaseConfiguration.moveIntoPlace(tmpFile, configFile);
      } catch (final SirixIOException notDurable) {
        // The replacement happened but its directory entry could not be made durable: the file
        // already holds the new value, so the live configuration adopts it before the failure propagates.
        tmpFile = null;
        installed.run();
        throw notDurable;
      }
      tmpFile = null;
      installed.run();
    } catch (final IOException e) {
      throw new SirixIOException(configFile + ": " + failure, e);
    } finally {
      if (tmpFile != null) {
        try {
          Files.deleteIfExists(tmpFile);
        } catch (final IOException _) {
          // Best effort: a leftover temporary file is not a settings document.
        }
      }
    }
  }

  private static void adopt(final @Nullable ResourceConfiguration configuration, final long incarnationId) {
    if (configuration != null) {
      configuration.incarnationId = incarnationId;
    }
  }

  /**
   * Validates a persisted {@code incarnationId} member (CONF-102): a JSON string of exactly 16
   * lowercase hexadecimal digits. Absence, any other JSON type and any other spelling are refused;
   * nothing defaults to a sentinel (FMT-209).
   */
  private static void validateIncarnationId(final @Nullable JsonElement member, final Path configFile) {
    if (member == null) {
      throw missingIncarnationId(configFile);
    }
    if (!member.isJsonPrimitive() || !member.getAsJsonPrimitive().isString()) {
      throw new SirixIOException(
          configFile + SETTINGS_FIELD + INCARNATION_ID_NAME + "' must be a string of 16 lowercase hexadecimal digits");
    }
    parseIncarnationId(member.getAsString(), configFile);
  }

  private static long parseIncarnationId(final String value, final Path configFile) {
    if (value.length() != INCARNATION_ID_DIGITS) {
      throw malformedIncarnationId(configFile);
    }
    for (int i = 0; i < INCARNATION_ID_DIGITS; i++) {
      final char c = value.charAt(i);
      if (!((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'))) {
        throw malformedIncarnationId(configFile);
      }
    }
    return Long.parseUnsignedLong(value, 16);
  }

  private static SirixIOException malformedIncarnationId(final Path configFile) {
    return new SirixIOException(configFile + SETTINGS_FIELD + INCARNATION_ID_NAME
        + "' must be exactly 16 lowercase hexadecimal digits (CONF-102)");
  }

  private static SirixIOException missingIncarnationId(final Path configFile) {
    return new SirixIOException(configFile + ": the resource settings lack the required '" + INCARNATION_ID_NAME
        + "' member (FMT-209); every 1.0 resource carries one and none is assumed");
  }

  public BinaryEncodingVersion getBinaryEncodingVersion() {
    return binaryVersion;
  }

  public boolean customCommitTimestamps() {
    return customCommitTimestamps;
  }

  ResourceConfiguration setDatabaseConfiguration(final DatabaseConfiguration config) {
    databaseConfig = requireNonNull(config);
    resourcePath = databaseConfig.getDatabaseFile()
                                 .resolve(DatabaseConfiguration.DatabasePaths.DATA.getFile())
                                 .resolve(resourceName);
    return this;
  }

  /**
   * Set a unique ID.
   *
   * @param id the ID to set
   * @return this instance
   */
  public ResourceConfiguration setID(final long id) {
    checkArgument(id >= 0, "The ID must be >= 0!");
    this.id = id;
    return this;
  }

  /**
   * Get the storage type.
   *
   * @return The storage type.
   */
  public StorageType getStorageType() {
    return storageType;
  }

  /**
   * Get the unique ID.
   *
   * @return the unique resource ID
   */
  public long getID() {
    return id;
  }

  /**
   * Get the database ID from the parent database configuration.
   *
   * <p>
   * Returns {@code 0} when no configuration is attached, and that value is a HAZARD rather than a
   * neutral default: this id is the leading component of every JVM-global cache key in the engine —
   * {@code PageReference}, {@code HOTLookupKey}, {@code NamesCacheKey}, {@code PathSummaryCacheKey},
   * {@code RevisionRootPageCacheKey} and the HOT lookup cache. Resource ids restart at 0 in every
   * database, so two unattached resources collapse onto the same {@code (0, 0, revision, …)} key
   * space and one is served the other's cached data.
   * </p>
   *
   * <p>
   * Only the HOT lookup cache currently guards against it ({@code AbstractHOTIndexReader} disables
   * memoization for id 0). Making the unattached state impossible here is the real fix, but it cannot
   * be done from this accessor alone: {@link #setDatabaseConfiguration} is package-private and
   * {@code NodeStorageEngineReaderTest} legitimately builds a configuration without a database, so
   * throwing breaks callers that never touch a cache. Closing it properly means either widening that
   * setter and requiring it, or applying the id-0 guard at the other five key sites.
   * </p>
   *
   * @return the database ID, or 0 if database configuration not set
   */
  public long getDatabaseId() {
    return databaseConfig != null
        ? databaseConfig.getDatabaseId()
        : 0;
  }

  @Override
  public int hashCode() {
    return Objects.hash(storageType, versioningType, hashType, resourcePath, databaseConfig);
  }

  @Override
  public boolean equals(final Object obj) {
    if (!(obj instanceof final ResourceConfiguration other))
      return false;

    return Objects.equals(storageType, other.storageType) && Objects.equals(versioningType, other.versioningType)
        && Objects.equals(hashType, other.hashType) && Objects.equals(resourcePath, other.resourcePath)
        && Objects.equals(databaseConfig, other.databaseConfig);
  }

  @Override
  public String toString() {
    return ToStringHelper.of(this)
                         .add("Resource", resourcePath)
                         .add("Type", storageType)
                         .add("Revision", versioningType)
                         .add("hashType", hashType)
                         .toString();
  }

  /**
   * Get the resource.
   *
   * @return the resource
   */
  public Path getResource() {
    return resourcePath;
  }

  /**
   * Get the resource name.
   *
   * @return the resource name
   */
  public String getName() {
    return resourceName;
  }

  public boolean storeDiffs() {
    return storeDiffs;
  }

  /**
   * Get the configuration file.
   *
   * @return configuration file
   */
  public Path getConfigFile() {
    return resourcePath.resolve(ResourcePaths.CONFIG_BINARY.getPath());
  }

  public boolean storeChildCount() {
    return storeChildCount;
  }

  /**
   * Whether this resource stores descendant counts (CONF-110): the persisted {@code descendantCounts}
   * setting, fixed when the resource is created.
   *
   * <p>
   * With counts, {@code getDescendantCount()} of a transaction returns the exact number of counted
   * records below the current node. Without counts it refuses with
   * {@link UnsupportedOperationException}; code that can work without a count tests this method
   * first.
   *
   * @return {@code true} if container records and path-summary nodes store their descendant count
   */
  public boolean hasDescendantCounts() {
    return descendantCounts;
  }

  /**
   * Whether this resource refuses a mutating request that carries no precondition (CONF-109): the
   * persisted {@code requirePreconditions} policy. It binds the interfaces that carry request-level
   * preconditions, REST among them. It never binds the embedded Java API, whose caller holds the
   * writer and is the trust boundary, nor internal maintenance writes.
   *
   * @return {@code true} if a request-level precondition is required for a mutation
   */
  public boolean requiresPreconditions() {
    return requirePreconditions;
  }

  /** Whether this internal resource runs the aggregate kernel directly. */
  public boolean aggregateKernel() {
    return aggregateKernel;
  }

  public boolean storeNodeHistory() {
    return storeNodeHistory;
  }

  /**
   * Get the valid time configuration.
   *
   * @return the valid time configuration, or null if not configured
   */
  public ValidTimeConfig getValidTimeConfig() {
    return validTimeConfig;
  }

  /**
   * Check if valid time support is enabled for this resource.
   *
   * @return true if valid time is configured, false otherwise
   */
  public boolean hasValidTimeSupport() {
    return validTimeConfig != null;
  }

  /**
   * JSON names.
   */
  private static final String[] JSONNAMES =
      {"binaryEncoding", "revisioning", "revisioningClass", "numbersOfRevisiontoRestore", "byteHandlers", "storageKind",
          "hashKind", "hashFunction", "compression", "pathSummary", "resourceID", "deweyIDsStored", "persistenter",
          "storeDiffs", "customCommitTimestamps", "storeNodeHistory", "storeChildCount", "stringCompressionType",
          "deweyIdSiblingDistance", "verifyChecksumsOnRead", "hashAlgorithm", "validTimeConfig", "validFromPath",
          "validToPath", "pathStatistics", "repairBulkInsertHashes", "resourceUuid", "regionCompression",
          "aggregateKernel", "saltRecordPages", "incarnationId", "descendantCounts", "requirePreconditions"};

  /** CONF-102 / FMT-209 member name. */
  private static final String INCARNATION_ID_NAME = JSONNAMES[30];

  /** The required boolean member of CONF-110, written immediately after the incarnation id. */
  private static final String DESCENDANT_COUNTS_NAME = JSONNAMES[31];

  /** The optional boolean member of CONF-109, written last and only when true. */
  private static final String REQUIRE_PRECONDITIONS_NAME = JSONNAMES[32];

  /** Begins the message about a member of the settings file, behind the name of the file. */
  private static final String SETTINGS_FIELD = ": settings field '";

  /**
   * The one name of the {@code persistenter} member: the record form of the FMT chapter (CONF-113).
   */
  private static final String RECORD_FORM = "default";

  /**
   * The resource that holds the key of an encrypted {@code resource}: its source if it is derived.
   */
  private static Path keyResource(final Path resource) {
    final String name = resource.getFileName().toString();
    return DerivedIndexMaintainer.isDerivedResourceName(name)
        ? resource.resolveSibling(name.substring(0, name.length() - DerivedIndexMaintainer.SUFFIX.length()))
        : resource;
  }

  /** Refuse a serializer or a byte handler the settings have no name for (CONF-113). */
  private static void requireFormatNames(final ResourceConfiguration config) {
    if (config.recordPersister.getClass() != NodeSerializerImpl.class) {
      throw new SirixIOException("The format has no name for the record serializer "
          + config.recordPersister.getClass().getName() + ", so it cannot be stored");
    }
    for (final ByteHandler handler : config.byteHandlePipeline.getComponents()) {
      ByteHandlerKind.of(handler);
    }
  }

  /**
   * Serialize the configuration, preserving the installed resource incarnation.
   *
   * @param config configuration to serialize
   * @throws SirixIOException if an I/O error occurs or existing nonempty settings are invalid
   */
  public static void serialize(final ResourceConfiguration config) throws SirixIOException {
    // Before the file is opened: a refusal must not leave it empty (CONF-113).
    requireFormatNames(config);
    final Path configFile = config.getConfigFile();
    final Path keyResource = keyResource(config.getResource());
    final long incarnationId;
    // A retained configuration may predate a truncate or restore performed through another instance.
    try {
      if (Files.exists(configFile) && Files.size(configFile) > 0) {
        incarnationId = deserialize(config.getResource()).getIncarnationId();
      } else {
        incarnationId = config.getIncarnationId();
      }
    } catch (final IOException e) {
      throw new SirixIOException(e);
    }
    config.incarnationId = incarnationId;
    config.cacheIdentity = incarnationId;
    final StringWriter text = new StringWriter(1024);
    try (final JsonWriter jsonWriter = new JsonWriter(text)) {
      jsonWriter.beginObject();
      // Binary encoding | page layout.
      jsonWriter.name(JSONNAMES[0]).value(config.binaryVersion.name());
      // Versioning.
      jsonWriter.name(JSONNAMES[1]);
      jsonWriter.beginObject();
      jsonWriter.name(JSONNAMES[2]).value(config.versioningType.name());
      jsonWriter.name(JSONNAMES[3]).value(config.maxNumberOfRevisionsToRestore);
      jsonWriter.endObject();
      // ByteHandlers.
      jsonWriter.name(JSONNAMES[4]);
      jsonWriter.beginArray();
      for (final ByteHandler handler : config.byteHandlePipeline.getComponents()) {
        ByteHandlerKind.write(handler, keyResource, jsonWriter);
      }
      jsonWriter.endArray();
      // Storage type.
      jsonWriter.name(JSONNAMES[5]).value(config.storageType.name());
      // Hashing type.
      jsonWriter.name(JSONNAMES[6]).value(config.hashType.name());
      // Hash function — stable identifier, validated on deserialize.
      jsonWriter.name(JSONNAMES[7]).value(NODE_HASH_FUNCTION_ID);
      // Text compression.
      jsonWriter.name(JSONNAMES[8]).value(config.useTextCompression);
      // Path summary.
      jsonWriter.name(JSONNAMES[9]).value(config.withPathSummary);
      // ID.
      jsonWriter.name(JSONNAMES[10]).value(config.id);
      // Dewey IDs stored or not.
      jsonWriter.name(JSONNAMES[11]).value(config.areDeweyIDsStored);
      // Persistenter.
      jsonWriter.name(JSONNAMES[12]).value(RECORD_FORM);
      // Diffs.
      jsonWriter.name(JSONNAMES[13]).value(config.storeDiffs);
      // Custom commit timestamps.
      jsonWriter.name(JSONNAMES[14]).value(config.customCommitTimestamps);
      // Node history.
      jsonWriter.name(JSONNAMES[15]).value(config.storeNodeHistory);
      // Child count.
      jsonWriter.name(JSONNAMES[16]).value(config.storeChildCount);
      // String compression type.
      jsonWriter.name(JSONNAMES[17]).value(config.stringCompressionType.name());
      // DeweyID sibling distance.
      jsonWriter.name(JSONNAMES[18]).value(config.deweyIdSiblingDistance);
      // Verify checksums on read.
      jsonWriter.name(JSONNAMES[19]).value(config.verifyChecksumsOnRead);
      // Hash algorithm for checksums.
      jsonWriter.name(JSONNAMES[20]).value(config.hashAlgorithm.name());
      // Valid time configuration.
      if (config.validTimeConfig != null) {
        jsonWriter.name(JSONNAMES[21]);
        jsonWriter.beginObject();
        jsonWriter.name(JSONNAMES[22]).value(config.validTimeConfig.getValidFromPath());
        jsonWriter.name(JSONNAMES[23]).value(config.validTimeConfig.getValidToPath());
        jsonWriter.endObject();
      }
      // Path statistics.
      jsonWriter.name(JSONNAMES[24]).value(config.withPathStatistics);
      // Retained bulk-loader tuning request.
      jsonWriter.name(JSONNAMES[25]).value(config.repairBulkInsertHashes);
      // Resource identity UUID (cross-linked to both superblocks); always written (FMT-102).
      jsonWriter.name(JSONNAMES[26]).value(config.resourceUuid.toString());
      // Region wire compression (speed/size dial).
      jsonWriter.name(JSONNAMES[27]).value(config.regionCompressionType.name());
      jsonWriter.name(JSONNAMES[28]).value(config.aggregateKernel);
      jsonWriter.name(JSONNAMES[29]).value(config.saltRecordPages);
      // Resource incarnation id (FMT-209), a string: JSON numbers cannot hold every u64 (CONF-102).
      jsonWriter.name(INCARNATION_ID_NAME).value(formatIncarnationId(incarnationId));
      // Always written, also when false: the reader has no default for it (CONF-110).
      jsonWriter.name(DESCENDANT_COUNTS_NAME).value(config.descendantCounts);
      // Omitted when false: a resource that never enables it keeps its settings bytes (CONF-109).
      if (config.requirePreconditions) {
        jsonWriter.name(REQUIRE_PRECONDITIONS_NAME).value(true);
      }
      jsonWriter.endObject();
      Files.write(configFile, TextFileChecksum.sealJson(text.toString()));
    } catch (final IOException e) {
      throw new SirixIOException(e);
    }
    // Contents only: the settings file's name is made durable by the resource creation that wrote
    // it, together with the rest of the resource directory (TXN-616).
    DurableFiles.forceFile(configFile);

    // Database config.
    DatabaseConfiguration.serialize(config.databaseConfig);
  }

  /**
   * Reads the next field name and fails fast when it is not the expected one. The resource settings
   * are format identity: required fields must not be silently misparsed (this used to be an
   * {@code assert}, a no-op in production). Tail fields are dispatched separately by name; see
   * {@code spec/CONF-configuration.md} for the settings contract.
   */
  private static void expectField(final JsonReader jsonReader, final String expected, final Path configFile)
      throws IOException {
    final String name = jsonReader.nextName();
    if (!name.equals(expected)) {
      throw new SirixIOException(
          configFile + ": malformed resource settings — expected field '" + expected + "' but found '" + name + "'");
    }
  }

  /**
   * Deserializing a Resource configuration from a JSON-file from the persistent storage. //todo add
   * track child count parameter here
   *
   * @param file where the resource lies in.
   * @return a complete {@link ResourceConfiguration} instance
   * @throws SirixIOException if an I/O error occurs or the resource identity is missing or zero
   * @throws UnsupportedFormatVersionException if the persisted binary encoding is not supported
   */
  public static ResourceConfiguration deserialize(final Path file) throws SirixIOException {
    return deserialize(file, () -> DatabaseConfiguration.deserialize(databaseOf(file)));
  }

  public static ResourceConfiguration deserializeForTool(final Path file) {
    return deserialize(file, () -> DatabaseConfiguration.deserializeForTool(databaseOf(file)));
  }

  /**
   * As {@link #deserializeForTool(Path)}, for a resource whose database has no settings file yet: a
   * backup writes it last (TXN-614).
   *
   * @param file where the resource lies in
   * @param database the settings its database is going to have
   */
  public static ResourceConfiguration deserializeForTool(final Path file, final DatabaseConfiguration database) {
    requireNonNull(database);
    return deserialize(file, () -> database);
  }

  private static Path databaseOf(final Path resource) {
    return resource.getParent().getParent();
  }

  private static ResourceConfiguration deserialize(final Path file, final Supplier<DatabaseConfiguration> database) {
    final Path configFile = file.resolve(ResourcePaths.CONFIG_BINARY.getPath());
    final byte[] content;
    try {
      content = Files.readAllBytes(configFile);
    } catch (final IOException unreadable) {
      throw new SirixIOException(unreadable);
    }
    try {
      return deserialize(file, database, configFile, content);
    } catch (final RuntimeException refusal) {
      // Every open reads the settings, so the version is looked for on its own only on this path.
      requireSupportedBinaryEncoding(content, configFile);
      throw refusal;
    }
  }

  private static ResourceConfiguration deserialize(final Path file, final Supplier<DatabaseConfiguration> database,
      final Path configFile, final byte[] content) {
    try (final JsonReader jsonReader =
        new JsonReader(new StringReader(TextFileChecksum.openJson(content, configFile)))) {
      jsonReader.beginObject();
      // Binary encoding version.
      expectField(jsonReader, JSONNAMES[0], configFile);
      final BinaryEncodingVersion binaryEncodingVersion = readBinaryEncodingVersion(jsonReader, configFile);
      // Versioning.
      expectField(jsonReader, JSONNAMES[1], configFile);
      jsonReader.beginObject();
      expectField(jsonReader, JSONNAMES[2], configFile);
      final VersioningType revisioning = VersioningType.valueOf(jsonReader.nextString());
      expectField(jsonReader, JSONNAMES[3], configFile);
      final int revisionToRestore = jsonReader.nextInt();
      if (jsonReader.hasNext()) {
        throw new SirixIOException(configFile + ": unknown revisioning settings field '" + jsonReader.nextName() + "'");
      }
      jsonReader.endObject();
      // ByteHandlers.
      final List<ByteHandler> handlerList = new ArrayList<>();
      expectField(jsonReader, JSONNAMES[4], configFile);
      final String handlerMember = configFile + SETTINGS_FIELD + JSONNAMES[4] + "'";
      if (jsonReader.peek() != JsonToken.BEGIN_ARRAY) {
        throw new SirixIOException(handlerMember + ": expected an array but found " + jsonReader.peek());
      }
      final Path keyResource = keyResource(file);
      jsonReader.beginArray();
      while (jsonReader.hasNext()) {
        handlerList.add(ByteHandlerKind.read(jsonReader, keyResource, handlerMember));
      }
      jsonReader.endArray();
      final ByteHandlerPipeline pipeline = new ByteHandlerPipeline(handlerList.toArray(new ByteHandler[0]));
      // Storage type.
      expectField(jsonReader, JSONNAMES[5], configFile);
      final StorageType storage = StorageType.valueOf(jsonReader.nextString());
      // Hashing type.
      expectField(jsonReader, JSONNAMES[6], configFile);
      final HashType hashing = parseHashKind(jsonReader.nextString(), configFile);
      // Hashing function identity — validated so a future function change is detectable. Legacy
      // configs stored LongHashFunction.xx3().toString(); both spellings mean XXH3.
      expectField(jsonReader, JSONNAMES[7], configFile);
      final String hashFunctionId = jsonReader.nextString();
      if (!NODE_HASH_FUNCTION_ID.equals(hashFunctionId) && !hashFunctionId.toLowerCase(Locale.ROOT).contains("xx3")) {
        throw new SirixIOException(configFile + ": resource was written with node-hash function '" + hashFunctionId
            + "' but this build only supports '" + NODE_HASH_FUNCTION_ID
            + "' (XXH3-64) — node hashes would not verify");
      }
      // Text compression.
      expectField(jsonReader, JSONNAMES[8], configFile);
      final boolean compression = jsonReader.nextBoolean();
      // Path summary.
      expectField(jsonReader, JSONNAMES[9], configFile);
      final boolean pathSummary = jsonReader.nextBoolean();
      // Unique ID.
      expectField(jsonReader, JSONNAMES[10], configFile);
      final int ID = jsonReader.nextInt();
      expectField(jsonReader, JSONNAMES[11], configFile);
      final boolean deweyIDsStored = jsonReader.nextBoolean();
      expectField(jsonReader, JSONNAMES[12], configFile);
      final String recordForm = jsonReader.nextString();
      if (!RECORD_FORM.equals(recordForm)) {
        throw new SirixIOException(configFile + ": unknown record form '" + recordForm + "' in settings field '"
            + JSONNAMES[12] + "'; the only one is '" + RECORD_FORM + "'");
      }
      expectField(jsonReader, JSONNAMES[13], configFile);
      final boolean storeDiffs = jsonReader.nextBoolean();
      expectField(jsonReader, JSONNAMES[14], configFile);
      final boolean customCommitTimestamps = jsonReader.nextBoolean();
      expectField(jsonReader, JSONNAMES[15], configFile);
      final boolean storeNodeHistory = jsonReader.nextBoolean();
      expectField(jsonReader, JSONNAMES[16], configFile);
      final boolean storeChildCount = jsonReader.nextBoolean();

      // Tail fields use names so omissions cannot shift decoding; CONF-102 owns required members
      // and read defaults. Unknown names are refused; only the extensions object is safe to skip.
      StringCompressionType stringCompressionType = StringCompressionType.NONE;
      int deweyIdSiblingDistance = 16;
      boolean verifyChecksumsOnRead = true;
      HashAlgorithm hashAlgorithm = HashAlgorithm.XXH3;
      String name;

      ValidTimeConfig validTimeConfig = null;
      boolean pathStatistics = false;
      boolean repairBulkInsertHashes = false;
      UUID resourceUuid = null;
      RegionCompressionType regionCompressionType = RegionCompressionType.LZ77;
      boolean aggregateKernel = false;
      boolean saltRecordPages = true;
      boolean hasIncarnationId = false;
      long incarnationId = 0L;
      boolean hasDescendantCounts = false;
      boolean descendantCounts = false;
      boolean hasRequirePreconditions = false;
      boolean requirePreconditions = false;
      while (jsonReader.hasNext()) {
        name = jsonReader.nextName();
        if (name.equals(JSONNAMES[17])) {
          stringCompressionType = StringCompressionType.valueOf(jsonReader.nextString());
        } else if (name.equals(JSONNAMES[18])) {
          deweyIdSiblingDistance = jsonReader.nextInt();
        } else if (name.equals(JSONNAMES[19])) {
          verifyChecksumsOnRead = jsonReader.nextBoolean();
        } else if (name.equals(JSONNAMES[20])) {
          hashAlgorithm = HashAlgorithm.valueOf(jsonReader.nextString());
        } else if (name.equals(JSONNAMES[21])) {
          jsonReader.beginObject();
          String validFromPath = null;
          String validToPath = null;
          while (jsonReader.hasNext()) {
            String fieldName = jsonReader.nextName();
            if (fieldName.equals(JSONNAMES[22])) {
              validFromPath = jsonReader.nextString();
            } else if (fieldName.equals(JSONNAMES[23])) {
              validToPath = jsonReader.nextString();
            } else {
              throw new SirixIOException(configFile + ": unknown valid-time settings field '" + fieldName + "'");
            }
          }
          jsonReader.endObject();
          if (validFromPath != null && validToPath != null) {
            validTimeConfig = new ValidTimeConfig(validFromPath, validToPath);
          }
        } else if (name.equals(JSONNAMES[24])) {
          pathStatistics = jsonReader.nextBoolean();
        } else if (name.equals(JSONNAMES[25])) {
          repairBulkInsertHashes = jsonReader.nextBoolean();
        } else if (name.equals(JSONNAMES[26])) {
          resourceUuid = UUID.fromString(jsonReader.nextString());
        } else if (name.equals(JSONNAMES[27])) {
          regionCompressionType = RegionCompressionType.valueOf(jsonReader.nextString());
        } else if (name.equals(JSONNAMES[28])) {
          aggregateKernel = jsonReader.nextBoolean();
        } else if (name.equals(JSONNAMES[29])) {
          saltRecordPages = jsonReader.nextBoolean();
        } else if (name.equals(INCARNATION_ID_NAME)) {
          if (hasIncarnationId) {
            throw new SirixIOException(configFile + ": duplicate settings field '" + INCARNATION_ID_NAME + "'");
          }
          // peek first: nextString() would silently accept a JSON number.
          if (jsonReader.peek() != JsonToken.STRING) {
            throw new SirixIOException(configFile + SETTINGS_FIELD + INCARNATION_ID_NAME
                + "' must be a string of 16 lowercase hexadecimal digits");
          }
          incarnationId = parseIncarnationId(jsonReader.nextString(), configFile);
          hasIncarnationId = true;
        } else if (name.equals(DESCENDANT_COUNTS_NAME)) {
          if (hasDescendantCounts) {
            throw new SirixIOException(configFile + ": duplicate settings field '" + DESCENDANT_COUNTS_NAME + "'");
          }
          // peek first: nextBoolean() would accept the strings "true" and "false".
          if (jsonReader.peek() != JsonToken.BOOLEAN) {
            throw new SirixIOException(
                configFile + SETTINGS_FIELD + DESCENDANT_COUNTS_NAME + "' must be the boolean true or false");
          }
          descendantCounts = jsonReader.nextBoolean();
          hasDescendantCounts = true;
        } else if (name.equals(REQUIRE_PRECONDITIONS_NAME)) {
          if (hasRequirePreconditions) {
            throw new SirixIOException(configFile + ": duplicate settings field '" + REQUIRE_PRECONDITIONS_NAME + "'");
          }
          // peek first: nextBoolean() would accept the strings "true" and "false".
          if (jsonReader.peek() != JsonToken.BOOLEAN) {
            throw nonBooleanRequirePreconditions(configFile);
          }
          requirePreconditions = jsonReader.nextBoolean();
          hasRequirePreconditions = true;
        } else if (name.equals("extensions")) {
          if (jsonReader.peek() != JsonToken.BEGIN_OBJECT) {
            throw new SirixIOException(configFile + ": settings field 'extensions' must be an object");
          }
          jsonReader.skipValue();
        } else {
          throw new SirixIOException(configFile + ": unknown resource settings field '" + name + "'");
        }
      }

      jsonReader.endObject();
      if (!hasIncarnationId) {
        throw missingIncarnationId(configFile);
      }
      if (!hasDescendantCounts) {
        throw new SirixIOException(configFile + ": missing required resource settings field '" + DESCENDANT_COUNTS_NAME
            + "'; 1.0 has no reader for settings written without it");
      }
      final String refusedCombination = DescendantCountSupport.refusedCombination(hashing, descendantCounts);
      if (refusedCombination != null) {
        throw new SirixIOException(configFile + ": " + refusedCombination);
      }

      requireResourceIdentity(resourceUuid, configFile);

      // Deserialize database config.
      final DatabaseConfiguration dbConfig = database.get();

      // Builder.
      final ResourceConfiguration.Builder builder = ResourceConfiguration.newBuilder(file.getFileName().toString());
      builder.binaryEncodingVersion(binaryEncodingVersion)
             .byteHandlerPipeline(pipeline)
             .hashType(hashing)
             .versioningApproach(revisioning)
             .maxNumberOfRevisionsToRestore(revisionToRestore)
             .storageType(storage)
             .persistenter(new NodeSerializerImpl())
             .useTextCompression(compression)
             .buildPathSummary(pathSummary)
             .useDeweyIDs(deweyIDsStored)
             .storeDiffs(storeDiffs)
             .storeChildCount(storeChildCount)
             .descendantCounts(descendantCounts)
             .requirePreconditions(requirePreconditions)
             .customCommitTimestamps(customCommitTimestamps)
             .storeNodeHistory(storeNodeHistory)
             .stringCompressionType(stringCompressionType)
             .regionCompressionType(regionCompressionType)
             .aggregateKernel(aggregateKernel)
             .saltRecordPages(saltRecordPages)
             .deweyIdSiblingDistance(deweyIdSiblingDistance)
             .verifyChecksumsOnRead(verifyChecksumsOnRead)
             .hashAlgorithm(hashAlgorithm)
             .validTimeConfig(validTimeConfig)
             .buildPathStatistics(pathStatistics)
             .repairBulkInsertHashes(repairBulkInsertHashes)
             .resourceUuid(resourceUuid);

      // Deserialized instance.
      final ResourceConfiguration config = new ResourceConfiguration(builder);
      config.incarnationId = incarnationId;
      config.cacheIdentity = incarnationId;
      config.setDatabaseConfiguration(dbConfig);
      return config.setID(ID);
    } catch (IOException | IllegalArgumentException e) {
      throw new SirixIOException(e);
    }
  }

  /**
   * Resolves the persisted hash kind. Its domain is exactly NONE and ROLLING (CONF-111): any other
   * value, including a kind an earlier build wrote, is refused by name instead of being replaced by a
   * default, and the document is left as it is.
   */
  private static HashType parseHashKind(final String name, final Path configFile) {
    if (HashType.NONE.name().equals(name)) {
      return HashType.NONE;
    }
    if (HashType.ROLLING.name().equals(name)) {
      return HashType.ROLLING;
    }
    throw new SirixIOException(configFile + ": unsupported " + JSONNAMES[6] + " '" + name
        + "' in the resource settings; the supported kinds are NONE and ROLLING");
  }

  /**
   * Refuses settings of another format version, wherever they name it. That goes before any other
   * refusal (CONF-114): how files of another version look and end is not ours to judge.
   */
  private static void requireSupportedBinaryEncoding(final byte[] content, final Path configFile) {
    try (final JsonReader reader =
        new JsonReader(new InputStreamReader(new ByteArrayInputStream(content), StandardCharsets.UTF_8))) {
      reader.beginObject();
      while (reader.hasNext()) {
        final String name = reader.nextName();
        if (name.equals(JSONNAMES[0])) {
          readBinaryEncodingVersion(reader, configFile);
        } else {
          reader.skipValue();
        }
      }
    } catch (final IOException | IllegalStateException unreadable) {
      return;
    }
  }

  private static BinaryEncodingVersion readBinaryEncodingVersion(final JsonReader reader, final Path configFile)
      throws IOException {
    final JsonToken token = reader.peek();
    if (token != JsonToken.STRING && token != JsonToken.NUMBER) {
      throw new UnsupportedFormatVersionException(configFile + ": unsupported format version '" + token + "'");
    }
    return parseBinaryEncodingVersion(reader.nextString(), configFile);
  }

  /**
   * Resolves the persisted format version. 1.0 is the only on-disk format (FMT-401), so any other
   * name is refused with a plain message instead of the raw enum lookup failure.
   */
  private static BinaryEncodingVersion parseBinaryEncodingVersion(final String name, final Path configFile) {
    for (final BinaryEncodingVersion version : BinaryEncodingVersion.values()) {
      if (version.name().equals(name)) {
        return version;
      }
    }
    throw new UnsupportedFormatVersionException(configFile + ": unsupported format version '" + name + "'");
  }

  /** 1.0 settings MUST identify their resource with a nonzero UUID (FMT-102); there is no default. */
  private static void requireResourceIdentity(final UUID resourceUuid, final Path configFile) {
    if (resourceUuid == null) {
      throw new SirixIOException(configFile + ": missing required resource settings field '" + JSONNAMES[26] + "'");
    }
    if (resourceUuid.getMostSignificantBits() == 0 && resourceUuid.getLeastSignificantBits() == 0) {
      throw new SirixIOException(configFile + ": zero resource UUID in settings field '" + JSONNAMES[26] + "'");
    }
  }

  /**
   * Builder class for generating new {@link ResourceConfiguration} instance.
   */
  public static final class Builder {

    /**
     * Determines if diffs should be stored or not.
     */
    public boolean storeDiffs = true;

    /**
     * Hashing function for hashing nodes.
     */
    private final LongHashFunction hashFunction = LongHashFunction.xx3();

    /**
     * Type of Storage (File, Berkeley).
     */
    private StorageType type = STORAGE;

    /**
     * Kind of revisioning (Incremental, Differential).
     */
    private VersioningType revisionKind = VERSIONING;

    /**
     * Kind of node hashing; defaults to {@link #DEFAULT_HASH_TYPE}.
     */
    private HashType hashType = DEFAULT_HASH_TYPE;

    /**
     * Number of revisions to restore a complete set of data.
     */
    private int maxNumberOfRevisionsToRestore = VERSIONS_TO_RESTORE;

    /**
     * Record/Node persistenter.
     */
    private RecordSerializer persistenter = NODE_SERIALIZER;

    /**
     * Resource for this session.
     */
    private final String resource;

    /**
     * Determines if text-compression should be used or not (default is true).
     */
    private boolean useTextCompression;

    /**
     * Byte handler pipeline.
     */
    private ByteHandlerPipeline byteHandler;

    /**
     * Determines if DeweyIDs should be used or not.
     */
    private boolean useDeweyIDs = false;

    /**
     * The distance between sibling DeweyIDs when generating new IDs. Default is 16, which provides a
     * good balance for mixed workloads.
     */
    private int deweyIdSiblingDistance = 16;

    /**
     * Determines if a path summary should be build or not.
     *
     * <p>
     * On by default, matching {@code BasicJsonDBStore}. It used to default to {@code false} here, so a
     * resource created straight through this builder silently lost every optimisation that reads the
     * summary — path-based index selection, the count/sum answers, the scan's page-skip — while the
     * same resource created through the query store kept them. Two defaults for the same decision is
     * how a system ends up only being fast in the configuration its benchmarks happen to use.
     */
    private boolean pathSummary = true;

    /**
     * Determines if per-path value statistics are maintained on PathSummary nodes. Requires
     * {@link #pathSummary} to be {@code true}.
     */
    private boolean pathStatistics;

    /** Retained tuning request; JSON hashes/counts are maintained regardless of this value. */
    private boolean repairBulkInsertHashes = false;

    /**
     * Determines whether child count should be tracked or not.
     */
    private boolean storeChildCount;

    /** Descendant counts are on unless the creator switches them off (CONF-110). */
    private boolean descendantCounts = true;

    /** Request-level preconditions are optional unless the creator requires them (CONF-109). */
    private boolean requirePreconditions;

    /**
     * Determines if custom commit timestamps should be stored or not.
     */
    private boolean customCommitTimestamps;

    /**
     * Determines if node history should be stored or not.
     */
    private boolean storeNodeHistory = true;

    private boolean aggregateKernel;

    private BinaryEncodingVersion binaryEncodingVersion = BINARY_ENCODING_VERSION;

    /**
     * String compression type for string-containing nodes.
     */
    private StringCompressionType stringCompressionType = StringCompressionType.NONE;

    /**
     * Region wire compression defaults ON: the measured trade (−37% database size for ~13% ingest) is
     * the right default for a database whose stated goal is small storage, and the dial exists
     * precisely for resources that want the speed back.
     */
    private RegionCompressionType regionCompressionType = RegionCompressionType.LZ77;

    /**
     * Whether to verify page checksums on read operations. Default is true for data integrity.
     */
    private boolean verifyChecksumsOnRead = true;

    private boolean saltRecordPages = true;

    /**
     * Hash algorithm for page checksums. Default is XXH3 for maximum performance.
     */
    private HashAlgorithm hashAlgorithm = HashAlgorithm.XXH3;

    /**
     * Configuration for valid time support in bitemporal queries. Default is null (no valid time
     * support).
     */
    private ValidTimeConfig validTimeConfig = null;

    /**
     * Per-resource identity UUID. A fresh random UUID for new resources; overwritten with the persisted
     * value when deserializing an existing configuration, which must carry a nonzero one (FMT-102).
     */
    private UUID resourceUuid = UUID.randomUUID();

    /**
     * Constructor, setting the mandatory fields.
     *
     * @param resource the name of the resource
     * @throws NullPointerException if {@code resource} or {@code config} is {@code null}
     */
    public Builder(final String resource) {
      this.resource = canonicalResourceName(resource);
      pathSummary = true;
      storeChildCount = true;
      byteHandler = selectDefaultByteHandler();
    }

    /**
     * Set the storage type.
     *
     * @param type storage type to use
     * @return reference to the builder object
     */
    public Builder storageType(final StorageType type) {
      this.type = requireNonNull(type);
      return this;
    }

    // White-box per-region encoders keep scans SARGable, so outer block compression is off by
    // default; set -Dsirix.compression=lz4 for storage-size A/Bs that re-enable the legacy pipeline.
    private ByteHandlerPipeline selectDefaultByteHandler() {
      final String choice = System.getProperty("sirix.compression", "none").toLowerCase(Locale.ROOT);
      switch (choice) {
        case "none":
          return new ByteHandlerPipeline();
        case "lz4":
          if (!FFILz4Compressor.isNativeAvailable()) {
            // Graceful degrade: missing native → uncompressed pages, operator sees a warning.
            System.err.println("[sirix] WARN: liblz4 not available, falling back to uncompressed pages.");
            return new ByteHandlerPipeline();
          }
          return new ByteHandlerPipeline(new FFILz4Compressor());
        default:
          throw new IllegalArgumentException("Unknown sirix.compression value: '" + choice + "' (expected: none, lz4)");
      }
    }

    /**
     * Set the record persistenter.
     *
     * @param persistenter the record persistenter
     * @return reference to the builder object
     */
    public Builder persistenter(final RecordSerializer persistenter) {
      this.persistenter = requireNonNull(persistenter);
      return this;
    }

    /**
     * Set to {@code false} if no diffs should be stored.
     *
     * @param storeDiffs {code true}, if diffs should be stored, {@code false} if not
     * @return reference to the builder object
     */
    public Builder storeDiffs(final boolean storeDiffs) {
      this.storeDiffs = storeDiffs;
      return this;
    }

    /**
     * Set the versioning algorithm to use.
     *
     * @param versioning versioning algorithm to use
     * @return reference to the builder object
     */
    public Builder versioningApproach(final VersioningType versioning) {
      revisionKind = requireNonNull(versioning);
      return this;
    }

    /**
     * Set the hash type to use for the nodes. The default is {@link #DEFAULT_HASH_TYPE}:
     * {@link HashType#NONE} unless {@code -Dsirix.hashType} names another type, so node hashing is
     * opt-in. The choice is persisted with the resource settings when the resource is created and read
     * back on every open.
     *
     * <p>
     * The REST API's {@code ETag} and {@code If-Match} do not depend on this choice: they carry the
     * revision token on every resource, and a node hash is never a precondition.
     *
     * <p>
     * See {@link #DEFAULT_HASH_TYPE} for configuration and privacy consequences.
     *
     * @param hashType hash type to use
     * @return reference to the builder object
     */
    public Builder hashType(final HashType hashType) {
      this.hashType = requireNonNull(hashType);
      return this;
    }

    /**
     * Set whether the resource stores descendant counts (CONF-110). The default is {@code true}: every
     * container record and path-summary node then stores the exact number of counted records below it,
     * maintained on inserts and removals, whatever the hash kind. The value is fixed when the resource
     * is created.
     *
     * <p>
     * {@code false} saves the count field and its maintenance; {@code getDescendantCount()} then
     * refuses instead of answering. {@link HashType#ROLLING} requires counts: {@link #build()} refuses
     * that kind together with {@code false}.
     *
     * @param descendantCounts {@code true} to store descendant counts
     * @return reference to the builder object
     */
    public Builder descendantCounts(final boolean descendantCounts) {
      this.descendantCounts = descendantCounts;
      return this;
    }

    /**
     * Require a precondition on every mutating request of an interface that carries request-level
     * preconditions (CONF-109); {@code false}, the default, leaves them optional. The embedded Java API
     * is never bound by it.
     *
     * @param requirePreconditions {@code true} to refuse a mutating request without a precondition
     * @return reference to the builder object
     */
    public Builder requirePreconditions(final boolean requirePreconditions) {
      this.requirePreconditions = requirePreconditions;
      return this;
    }

    /**
     * Set the byte handler pipeline.
     *
     * @param byteHandler byte handler pipeline
     * @return reference to the builder object
     */
    public Builder byteHandlerPipeline(final ByteHandlerPipeline byteHandler) {
      this.byteHandler = requireNonNull(byteHandler);
      return this;
    }

    /**
     * Set the restore window: the largest number of stored fragments one page is restored from. It
     * bounds the work of a read, not the number of revisions kept.
     *
     * <p>
     * A larger window stores smaller changes and reads more fragments. With a window of 1 every changed
     * page is stored in full under every versioning type. {@link VersioningType#FULL} always does so. A
     * window above 256 works like one of 256, the most fragments a page can be stored as.
     *
     * @param revisionsToRestore the restore window, at least 1
     * @return reference to the builder object
     * @throws IllegalArgumentException if the window is zero or negative
     */
    public Builder maxNumberOfRevisionsToRestore(final int revisionsToRestore) {
      checkArgument(revisionsToRestore > 0, "revisionsToRestore must be > 0!");
      this.maxNumberOfRevisionsToRestore = revisionsToRestore;
      return this;
    }

    /**
     * Determines if DeweyIDs should be stored or not.
     *
     * @param useDeweyIDs flag whihc represents to use the deweyIds
     * @return reference to the builder object
     */
    public Builder useDeweyIDs(final boolean useDeweyIDs) {
      this.useDeweyIDs = useDeweyIDs;
      return this;
    }

    /**
     * Sets the distance between sibling DeweyIDs when generating new IDs.
     * 
     * <p>
     * Larger values (e.g., 64, 128) are better for high-insert workloads as they reduce the chance of
     * needing to overflow into deeper levels. Smaller values (e.g., 8, 16) result in more compact
     * DeweyIDs for read-mostly workloads.
     * </p>
     * 
     * <p>
     * Must be a positive even number. Default is 16.
     * </p>
     *
     * @param distance the distance between siblings (must be positive and even)
     * @return reference to the builder object
     * @throws IllegalArgumentException if distance is not positive or not even
     */
    public Builder deweyIdSiblingDistance(final int distance) {
      checkArgument(distance > 0, "deweyIdSiblingDistance must be positive!");
      checkArgument(distance % 2 == 0, "deweyIdSiblingDistance must be even!");
      this.deweyIdSiblingDistance = distance;
      return this;
    }

    /**
     * Determines if text-compression should be used or not.
     *
     * @param useTextCompression use text compression or not (default: yes)
     * @return reference to the builder object
     */
    public Builder useTextCompression(final boolean useTextCompression) {
      this.useTextCompression = useTextCompression;
      return this;
    }

    /**
     * Determines if a path summary should be build.
     *
     * @return reference to the builder object
     */
    public Builder buildPathSummary(final boolean buildPathSummary) {
      pathSummary = buildPathSummary;
      return this;
    }

    /**
     * Determines if per-path value statistics (count, nullCount, sum, min, max, HLL) are maintained on
     * PathSummary nodes. Requires {@code buildPathSummary(true)}.
     *
     * <p>
     * When enabled, aggregate queries ({@code sum/avg/min/max}, {@code countDistinct}) over unfiltered
     * paths short-circuit through the PathSummary — microseconds instead of a full scan. Costs ~10-20%
     * write-path overhead on top of plain PathSummary maintenance.
     *
     * @return reference to the builder object
     * @throws IllegalStateException if enabled without a path summary
     */
    public Builder buildPathStatistics(final boolean buildPathStatistics) {
      if (buildPathStatistics && !pathSummary) {
        throw new IllegalStateException(
            "buildPathStatistics requires buildPathSummary(true) — enable the path summary first");
      }
      this.pathStatistics = buildPathStatistics;
      return this;
    }

    /**
     * Retains the former final-repair preference in the resource configuration. JSON imports always
     * maintain the configured hash/count invariants, including intermediate auto-commit revisions; this
     * flag no longer defers that maintenance until the end of a JSON import.
     */
    public Builder repairBulkInsertHashes(final boolean repair) {
      this.repairBulkInsertHashes = repair;
      return this;
    }

    /**
     * Determines if the child count of a node should be stored or not.
     *
     * <p>
     * Disabling storage preserves JSON array access, container lengths, and serialized child-count
     * metadata. Exact counts are then derived from structural links as needed; see
     * {@link ChildCounts#get(NodeReadOnlyTrx)} for the work involved and
     * {@link NodeReadOnlyTrx#getChildCount()} for the raw metadata contract.
     *
     * @param storeChildCount store child count or not
     * @return reference to the builder object
     */
    public Builder storeChildCount(final boolean storeChildCount) {
      this.storeChildCount = storeChildCount;
      return this;
    }

    /**
     * Set to {@code true} if custom commit timestamps should be stored.
     *
     * @param customCommitTimestamps {code true}, if custom commit timestamps should be stored,
     *        {@code false} if not
     * @return reference to the builder object
     */
    public Builder customCommitTimestamps(final boolean customCommitTimestamps) {
      this.customCommitTimestamps = customCommitTimestamps;
      return this;
    }

    Builder aggregateKernel(final boolean enabled) {
      aggregateKernel = enabled;
      return this;
    }

    /**
     * Set to {@code true} if node history should be stored.
     *
     * @param storeNodeHistory {code true}, if node history should be stored, {@code false} if not
     * @return reference to the builder object
     */
    public Builder storeNodeHistory(boolean storeNodeHistory) {
      this.storeNodeHistory = storeNodeHistory;
      return this;
    }

    /**
     * Set the binary encoding version number.
     *
     * @param binaryEncodingVersion the binary encoding version number
     * @return reference to the builder object
     */
    public Builder binaryEncodingVersion(BinaryEncodingVersion binaryEncodingVersion) {
      this.binaryEncodingVersion = requireNonNull(binaryEncodingVersion);
      return this;
    }

    /**
     * Set the string compression type for string-containing nodes.
     * 
     * <p>
     * This controls whether and how strings in JSON/XML nodes are compressed:
     * <ul>
     * <li>{@link StringCompressionType#NONE} - No per-string compression (default)</li>
     * <li>{@link StringCompressionType#FSST} - Fast Static Symbol Table compression</li>
     * </ul>
     *
     * @param stringCompressionType the compression type to use
     * @return reference to the builder object
     */
    /**
     * Choose how PAX region payloads are compressed on the wire.
     *
     * @param regionCompressionType the compression type to use
     * @return this builder
     */
    public Builder regionCompressionType(RegionCompressionType regionCompressionType) {
      this.regionCompressionType = requireNonNull(regionCompressionType);
      return this;
    }

    public Builder stringCompressionType(StringCompressionType stringCompressionType) {
      this.stringCompressionType = requireNonNull(stringCompressionType);
      return this;
    }

    /**
     * Enable or disable page checksum verification on read operations.
     * 
     * <p>
     * When enabled, each page read from storage is verified against its stored XXH3 hash to detect
     * corruption. Uses zero-copy verification for native memory segments (~15 GB/s throughput).
     * </p>
     * 
     * <p>
     * Default is {@code true} for data integrity. Only disable for benchmarking or if external
     * integrity mechanisms are in place.
     * </p>
     *
     * @param verify true to enable checksum verification, false to disable
     * @return reference to the builder object
     */
    public Builder verifyChecksumsOnRead(boolean verify) {
      this.verifyChecksumsOnRead = verify;
      return this;
    }

    /**
     * Salt record pages on their first serialization (default: true). Disabling this writes zero salt
     * bytes for deterministic test fixtures; resources created this way lack the preparation for future
     * erasure of page-checksum residues.
     *
     * @param enabled whether record pages receive a random salt
     * @return this builder
     */
    public Builder saltRecordPages(final boolean enabled) {
      saltRecordPages = enabled;
      return this;
    }

    /**
     * Set the hash algorithm for page checksums.
     *
     * <p>
     * Default is {@link HashAlgorithm#XXH3}. Changing the algorithm after pages have been written
     * requires re-writing all pages.
     * </p>
     *
     * @param algorithm the hash algorithm to use
     * @return reference to the builder object
     */
    public Builder hashAlgorithm(HashAlgorithm algorithm) {
      this.hashAlgorithm = requireNonNull(algorithm);
      return this;
    }

    /**
     * Set the valid time configuration for bitemporal queries.
     *
     * <p>
     * When set, this enables valid time queries using {@code jn:valid-at}/{@code jn:open-bitemporal}
     * for JSON and {@code xn:valid-at}/{@code xn:open-bitemporal} for XML.
     * </p>
     *
     * <p>
     * For JSON, the persistent valid-time interval index and two {@code xs:dateTime} CAS indexes over
     * the valid-time fields are created automatically by the store layers (JSONiq
     * {@code jn:store}/{@code jn:load} with valid-time options and the REST create handler); resources
     * created directly through the Java API can create them explicitly via
     * {@code jn:create-valid-time-index}/{@code jn:create-cas-index} or the
     * {@code io.sirix.query.json.ValidTimeIndexes} helper. Setting this configuration alone does not
     * create any index. XML queries use an exact scan; XML indexes are deferred (VER-403).
     * </p>
     *
     * @param validTimeConfig the valid time configuration, or null to disable
     * @return reference to the builder object
     */
    public Builder validTimeConfig(ValidTimeConfig validTimeConfig) {
      this.validTimeConfig = validTimeConfig;
      return this;
    }

    /**
     * Sets the resource identity UUID. Deserialization passes the persisted value; new resources keep
     * the generated random default. The all-zero UUID is not an identity (FMT-102).
     *
     * @param resourceUuid the persisted nonzero UUID
     * @return reference to the builder object
     * @throws NullPointerException if {@code resourceUuid} is {@code null}
     * @throws IllegalArgumentException if {@code resourceUuid} is the all-zero UUID
     */
    public Builder resourceUuid(final UUID resourceUuid) {
      requireNonNull(resourceUuid);
      checkArgument(resourceUuid.getMostSignificantBits() != 0 || resourceUuid.getLeastSignificantBits() != 0,
          "The resource identity UUID must not be the all-zero UUID.");
      this.resourceUuid = resourceUuid;
      return this;
    }

    /**
     * Set the valid time paths for bitemporal queries.
     *
     * <p>
     * This is a convenience method equivalent to calling
     * {@code validTimeConfig(new ValidTimeConfig(validFromPath, validToPath))}.
     * </p>
     *
     * <p>
     * See {@link #validTimeConfig(ValidTimeConfig)} for how the valid-time interval index is created —
     * setting the paths alone does not create any index.
     * </p>
     *
     * <p>
     * In an XML database the paths are those of {@link XmlValidTimePath}: {@code "@validFrom"} is an
     * attribute of the record element, {@code "validFrom"} a direct child element. Creating the
     * resource refuses any other path (CONF-112).
     * </p>
     *
     * @param validFromPath path to the start bound; XML paths follow {@link XmlValidTimePath}
     * @param validToPath path to the end bound; XML paths follow {@link XmlValidTimePath}
     * @return reference to the builder object
     * @throws NullPointerException if any argument is null
     */
    public Builder validTimePaths(String validFromPath, String validToPath) {
      this.validTimeConfig = new ValidTimeConfig(validFromPath, validToPath);
      return this;
    }

    /**
     * Enable valid time support using convention-based field names.
     *
     * <p>
     * This uses the standard JSON field names "_validFrom" and "_validTo". For an XML resource pass
     * {@link ValidTimeConfig#withConventionalXmlPaths()} to {@link #validTimeConfig(ValidTimeConfig)}.
     * </p>
     *
     * <p>
     * This is a convenience method equivalent to calling
     * {@code validTimeConfig(ValidTimeConfig.withConventionalPaths())}.
     * </p>
     *
     * @return reference to the builder object
     */
    public Builder useConventionalValidTimePaths() {
      this.validTimeConfig = ValidTimeConfig.withConventionalPaths();
      return this;
    }

    @Override
    public String toString() {
      return ToStringHelper.of(this)
                           .add("binaryEncodingVersion", binaryEncodingVersion)
                           .add("Type", type)
                           .add("RevisionKind", revisionKind)
                           .add("hashType", hashType)
                           .add("HashFunction", hashFunction)
                           .add("PathSummary", pathSummary)
                           .add("TextCompression", useTextCompression)
                           .add("Store diffs", storeDiffs)
                           .add("Store child count", storeChildCount)
                           .add("Store node history", storeNodeHistory)
                           .add("Custom commit timestamps", customCommitTimestamps)
                           .add("Max number of revisions to restore", maxNumberOfRevisionsToRestore)
                           .add("Use deweyIDs", useDeweyIDs)
                           .add("Byte handler pipeline", byteHandler)
                           .add("Verify checksums on read", verifyChecksumsOnRead)
                           .add("Valid time config", validTimeConfig)
                           .toString();
    }

    /**
     * Building a new {@link ResourceConfiguration} with immutable fields.
     *
     * @return a new {@link ResourceConfiguration} instance
     */
    public ResourceConfiguration build() {
      final String refusedCombination = DescendantCountSupport.refusedCombination(hashType, descendantCounts);
      if (refusedCombination != null) {
        throw new IllegalArgumentException(refusedCombination);
      }
      return new ResourceConfiguration(this);
    }
  }
}
