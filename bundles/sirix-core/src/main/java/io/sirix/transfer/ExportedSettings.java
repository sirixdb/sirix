package io.sirix.transfer;

import io.sirix.access.ResourceConfiguration;
import io.sirix.access.ValidTimeConfig;
import io.sirix.access.trx.node.HashType;
import io.sirix.io.HashAlgorithm;
import io.sirix.io.StorageType;
import io.sirix.io.bytepipe.ByteHandler;
import io.sirix.io.bytepipe.ByteHandlerPipeline;
import io.sirix.io.bytepipe.DeflateCompressor;
import io.sirix.io.bytepipe.Encryptor;
import io.sirix.io.bytepipe.FFILz4Compressor;
import io.sirix.settings.RegionCompressionType;
import io.sirix.settings.StringCompressionType;
import io.sirix.settings.VersioningType;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/**
 * The settings of a resource in an export (FMT-604): the members of CONF-102 that describe the data
 * and not the installation it is stored in.
 */
final class ExportedSettings {

  private static final String LZ4 = "lz4";
  private static final String DEFLATE = "deflate";
  private static final String ENCRYPTION = "encryption";

  private ExportedSettings() {}

  static boolean isEncrypted(final ResourceConfiguration config) {
    for (final ByteHandler handler : config.byteHandlePipeline.getComponents()) {
      if (handler instanceof Encryptor) {
        return true;
      }
    }
    return false;
  }

  static void write(final ResourceConfiguration config, final ExportLines lines) throws IOException {
    lines.beginObject();
    lines.member("revisioning").beginObject();
    lines.member("revisioningClass").value(config.versioningType.name());
    lines.member("numbersOfRevisiontoRestore", config.maxNumberOfRevisionsToRestore);
    lines.endObject();
    lines.member("byteHandlers").beginArray();
    for (final ByteHandler handler : config.byteHandlePipeline.getComponents()) {
      lines.value(handlerName(handler));
    }
    lines.endArray();
    lines.member("storageKind").value(config.storageType.name());
    lines.member("hashKind").value(config.hashType.name());
    lines.member("hashFunction").value(ResourceConfiguration.NODE_HASH_FUNCTION_ID);
    lines.member("compression").value(config.useTextCompression);
    lines.member("pathSummary").value(config.withPathSummary);
    lines.member("deweyIDsStored").value(config.areDeweyIDsStored);
    lines.member("storeDiffs").value(config.storeDiffs());
    lines.member("customCommitTimestamps").value(config.customCommitTimestamps());
    lines.member("storeNodeHistory").value(config.storeNodeHistory());
    lines.member("storeChildCount").value(config.storeChildCount());
    lines.member("stringCompressionType").value(config.stringCompressionType.name());
    lines.member("deweyIdSiblingDistance", config.deweyIdSiblingDistance);
    lines.member("verifyChecksumsOnRead").value(config.verifyChecksumsOnRead);
    lines.member("hashAlgorithm").value(config.hashAlgorithm.name());
    final ValidTimeConfig validTime = config.getValidTimeConfig();
    if (validTime != null) {
      lines.member("validTimeConfig").beginObject();
      lines.member("validFromPath").value(validTime.getValidFromPath());
      lines.member("validToPath").value(validTime.getValidToPath());
      lines.endObject();
    }
    lines.member("pathStatistics").value(config.withPathStatistics);
    lines.member("repairBulkInsertHashes").value(config.repairBulkInsertHashes);
    lines.member("regionCompression").value(config.regionCompressionType.name());
    lines.member("saltRecordPages").value(config.saltRecordPages);
    lines.member("descendantCounts").value(config.hasDescendantCounts());
    if (config.requiresPreconditions()) {
      lines.member("requirePreconditions").value(true);
    }
    lines.endObject();
  }

  private static String handlerName(final ByteHandler handler) {
    return switch (handler) {
      case FFILz4Compressor _ -> LZ4;
      case DeflateCompressor _ -> DEFLATE;
      case Encryptor _ -> ENCRYPTION;
      default -> throw new IllegalArgumentException(
          "The export form has no name for the byte handler " + handler.getClass().getSimpleName());
    };
  }

  /**
   * Read the settings object at the current position.
   *
   * @param lines the export
   * @param name the name of the resource to create
   * @param resourceDirectory the directory the resource will have, where an encryption keeps its key
   * @return the settings of the new resource
   */
  static ResourceConfiguration read(final ImportLines lines, final String name, final Path resourceDirectory) {
    try {
      return readMembers(lines, name, resourceDirectory);
    } catch (final IllegalArgumentException | IllegalStateException e) {
      throw lines.refuse("The settings are not valid: " + e.getMessage(), e);
    }
  }

  private static ResourceConfiguration readMembers(final ImportLines lines, final String name,
      final Path resourceDirectory) {
    final var builder = ResourceConfiguration.newBuilder(name);
    lines.beginObject();
    lines.required("revisioning");
    lines.beginObject();
    lines.required("revisioningClass");
    builder.versioningApproach(constant(VersioningType.class, lines));
    builder.maxNumberOfRevisionsToRestore(lines.requiredInt("numbersOfRevisiontoRestore", 1));
    lines.endObject();
    lines.required("byteHandlers");
    builder.byteHandlerPipeline(readHandlers(lines, resourceDirectory));
    lines.required("storageKind");
    builder.storageType(constant(StorageType.class, lines));
    lines.required("hashKind");
    builder.hashType(constant(HashType.class, lines));
    lines.required("hashFunction");
    final String hashFunction = lines.string();
    if (!ResourceConfiguration.NODE_HASH_FUNCTION_ID.equals(hashFunction)) {
      throw lines.refuse("The node hashes were made with the unknown hash function " + hashFunction, null);
    }
    builder.useTextCompression(required(lines, "compression"));
    builder.buildPathSummary(required(lines, "pathSummary"));
    builder.useDeweyIDs(required(lines, "deweyIDsStored"));
    builder.storeDiffs(required(lines, "storeDiffs"));
    builder.customCommitTimestamps(required(lines, "customCommitTimestamps"));
    builder.storeNodeHistory(required(lines, "storeNodeHistory"));
    builder.storeChildCount(required(lines, "storeChildCount"));
    lines.required("stringCompressionType");
    builder.stringCompressionType(constant(StringCompressionType.class, lines));
    builder.deweyIdSiblingDistance(lines.requiredInt("deweyIdSiblingDistance", 1));
    builder.verifyChecksumsOnRead(required(lines, "verifyChecksumsOnRead"));
    lines.required("hashAlgorithm");
    builder.hashAlgorithm(constant(HashAlgorithm.class, lines));
    if (lines.member("validTimeConfig")) {
      lines.beginObject();
      lines.required("validFromPath");
      final String from = lines.string();
      lines.required("validToPath");
      builder.validTimeConfig(new ValidTimeConfig(from, lines.string()));
      lines.endObject();
    }
    builder.buildPathStatistics(required(lines, "pathStatistics"));
    builder.repairBulkInsertHashes(required(lines, "repairBulkInsertHashes"));
    lines.required("regionCompression");
    builder.regionCompressionType(constant(RegionCompressionType.class, lines));
    builder.saltRecordPages(required(lines, "saltRecordPages"));
    builder.descendantCounts(required(lines, "descendantCounts"));
    if (lines.member("requirePreconditions")) {
      if (!lines.bool()) {
        throw lines.refuse("Member \"requirePreconditions\" is written only when it is true", null);
      }
      builder.requirePreconditions(true);
    }
    lines.endObject();
    return builder.build();
  }

  private static ByteHandlerPipeline readHandlers(final ImportLines lines, final Path resourceDirectory) {
    final List<ByteHandler> handlers = new ArrayList<>();
    lines.beginArray();
    while (lines.element()) {
      final String handler = lines.string();
      handlers.add(switch (handler) {
        case LZ4 -> new FFILz4Compressor();
        case DEFLATE -> new DeflateCompressor();
        case ENCRYPTION -> new Encryptor(resourceDirectory);
        default -> throw lines.refuse("Unknown byte handler " + handler, null);
      });
    }
    return new ByteHandlerPipeline(handlers.toArray(new ByteHandler[0]));
  }

  private static boolean required(final ImportLines lines, final String name) {
    lines.required(name);
    return lines.bool();
  }

  private static <E extends Enum<E>> E constant(final Class<E> type, final ImportLines lines) {
    final String name = lines.string();
    try {
      return Enum.valueOf(type, name);
    } catch (final IllegalArgumentException e) {
      throw lines.refuse("Unknown " + type.getSimpleName() + " " + name, e);
    }
  }
}
