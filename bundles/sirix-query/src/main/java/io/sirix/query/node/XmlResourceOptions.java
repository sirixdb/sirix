package io.sirix.query.node;

import io.brackit.query.QueryException;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.ReplacementNames;
import io.sirix.access.ValidTimeConfig;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.access.trx.node.HashType;
import io.sirix.io.StorageType;
import io.sirix.settings.VersioningType;
import org.jspecify.annotations.Nullable;

import java.time.Instant;

import static java.util.Objects.requireNonNull;

/**
 * Immutable store-level resource settings shared by direct creation and collection additions. Each
 * resource gets its own configuration; commit timestamps remain specific to that resource.
 */
record XmlResourceOptions(StorageType storageType, boolean buildPathSummary, boolean buildPathStatistics,
    boolean storeDeweyIds, HashType hashType, boolean descendantCounts, VersioningType versioningType,
    boolean storeNodeHistory, int numberOfNodesBeforeAutoCommit, @Nullable ValidTimeConfig validTimeConfig) {

  XmlResourceOptions {
    requireNonNull(storageType);
    requireNonNull(hashType);
    requireNonNull(versioningType);
  }

  XmlNodeTrx beginImportTrx(final XmlResourceSession resourceSession) {
    return ReplacementNames.isStagedName(resourceSession.getResourceConfig().getName())
        ? resourceSession.beginNodeTrx()
        : resourceSession.beginNodeTrx(numberOfNodesBeforeAutoCommit);
  }

  /**
   * These settings with the choices of one store or load call applied; a choice the call does not
   * make keeps this store's setting.
   *
   * @throws QueryException if the call's choices and this store's settings together ask for node
   *         hashes without descendant counts (CONF-110); the message names both settings
   */
  XmlResourceOptions with(final XmlStoreOptions call) {
    final HashType chosenHashType = call.hashType() == null
        ? hashType
        : call.hashType();
    final boolean chosenCounts = call.descendantCounts() == null
        ? descendantCounts
        : call.descendantCounts();
    final ValidTimeConfig chosenValidTime = call.validTimeConfig() == null
        ? validTimeConfig
        : call.validTimeConfig();
    if (chosenHashType == hashType && chosenCounts == descendantCounts && chosenValidTime == validTimeConfig) {
      return this;
    }
    XmlStoreOptions.requireCountsWithHashes(chosenHashType, chosenCounts);
    return new XmlResourceOptions(storageType, buildPathSummary, buildPathStatistics, storeDeweyIds, chosenHashType,
        chosenCounts, versioningType, storeNodeHistory, numberOfNodesBeforeAutoCommit, chosenValidTime);
  }

  ResourceConfiguration create(final String resourceName, final @Nullable Instant commitTimestamp) {
    return ResourceConfiguration.newBuilder(resourceName)
                                .useDeweyIDs(storeDeweyIds)
                                .useTextCompression(false)
                                .buildPathSummary(buildPathSummary)
                                .buildPathStatistics(buildPathStatistics)
                                .storageType(storageType)
                                .customCommitTimestamps(commitTimestamp != null)
                                .hashType(hashType)
                                .descendantCounts(descendantCounts)
                                .versioningApproach(versioningType)
                                .storeNodeHistory(storeNodeHistory)
                                .validTimeConfig(validTimeConfig)
                                .build();
  }
}
