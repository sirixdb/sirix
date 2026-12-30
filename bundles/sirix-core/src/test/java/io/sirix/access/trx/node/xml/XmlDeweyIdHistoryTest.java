/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */

package io.sirix.access.trx.node.xml;

import io.sirix.access.trx.node.HashType;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;

/**
 * JAPI-305 over seeded histories of inserts, removals, moves, copies, commits, rollbacks and
 * reverts. The seeds are fixed, so a run says the same every time; the random counterpart is
 * {@link io.sirix.property.XmlDeweyIdHistoryPropertyTest}.
 */
@Verifies("JAPI-305")
final class XmlDeweyIdHistoryTest {

  private static final int STEPS = 120;
  private static final int SEEDS = 10;

  @TempDir
  Path temporary;

  @ParameterizedTest(name = "{0}")
  @EnumSource(VersioningType.class)
  @DisplayName("DeweyIDs follow the document after every step and in every revision")
  void everyStepOfAHistoryKeepsDeweyIdsInDocumentOrder(final VersioningType versioning) {
    for (int seed = 0; seed < SEEDS; seed++) {
      final int history = SEEDS * versioning.ordinal() + seed;
      XmlDeweyIdHistory.replay(temporary.resolve("history" + history), versioning, seed % 2 == 0
          ? HashType.ROLLING
          : HashType.NONE, 0, XmlDeweyIdHistory.random(history, STEPS));
    }
  }

  @ParameterizedTest(name = "maxNodes={0}")
  @ValueSource(ints = {1, 2, 3, 5, 8})
  @DisplayName("DeweyIDs follow the document when the engine commits between and inside the steps")
  void automaticCommitsKeepDeweyIdsInDocumentOrder(final int maxNodes) {
    for (int seed = 0; seed < SEEDS; seed++) {
      XmlDeweyIdHistory.replay(temporary.resolve("history" + seed), VersioningType.SLIDING_SNAPSHOT, HashType.ROLLING,
          maxNodes, XmlDeweyIdHistory.random(1_000L * maxNodes + seed, STEPS));
    }
  }
}
