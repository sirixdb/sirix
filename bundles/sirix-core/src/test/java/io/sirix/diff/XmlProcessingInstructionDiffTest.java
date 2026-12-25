/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.diff;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.diff.DiffFactory.DiffOptimized;
import io.sirix.diff.DiffFactory.DiffType;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * A processing instruction has a name and a value. The XML diffs compared only its name when they
 * decided between an updated and an equal node, and reported new data as no difference (QRY-901).
 */
@Verifies("QRY-901")
final class XmlProcessingInstructionDiffTest {

  private static final long INSTRUCTION = 2;

  @TempDir
  Path directory;

  /** The differences that name the instruction. */
  private static final class Reported implements DiffObserver {
    private final List<DiffType> types = new ArrayList<>();

    @Override
    public void diffListener(final DiffType diffType, final long newNodeKey, final long oldNodeKey,
        final DiffDepth depth) {
      if (newNodeKey == INSTRUCTION && oldNodeKey == INSTRUCTION) {
        types.add(diffType);
      }
    }

    @Override
    public void diffDone() {
      // The diff is invoked synchronously.
    }
  }

  @ParameterizedTest(name = "full={0} hashes={1} target={2} data={3}")
  @CsvSource({"true,NONE,go,later,UPDATED", "true,ROLLING,go,later,UPDATED", "true,NONE,stop,now,UPDATED",
      "true,ROLLING,stop,now,UPDATED", "true,NONE,go,now,SAME", "false,NONE,go,later,UPDATED",
      "false,ROLLING,go,later,UPDATED", "false,NONE,stop,now,UPDATED", "false,ROLLING,stop,now,UPDATED",
      "false,NONE,go,now,SAME"})
  void newDataAndANewTargetAreUpdates(final boolean full, final HashType hashes, final String target, final String data,
      final DiffType expected) {
    Databases.createXmlDatabase(new DatabaseConfiguration(directory));
    try (final var database = Databases.openXmlDatabase(directory)) {
      database.createResource(ResourceConfiguration.newBuilder("resource").hashType(hashes).build());
      try (final XmlResourceSession session = database.beginResourceSession("resource")) {
        try (final XmlNodeTrx writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<r><?go now?></r>"));
          writer.moveTo(INSTRUCTION);
          writer.setValue(data);
          writer.setName(new QNm(target));
          writer.commit();
        }
        final Reported reported = new Reported();
        final var builder = new DiffFactory.Builder<XmlNodeReadOnlyTrx, XmlNodeTrx>(session, 2, 1,
            hashes == HashType.NONE
                ? DiffOptimized.NO
                : DiffOptimized.HASHED,
            Set.of(reported));
        if (full) {
          DiffFactory.invokeFullXmlDiff(builder);
        } else {
          DiffFactory.invokeStructuralXmlDiff(builder);
        }
        assertEquals(List.of(expected), reported.types);
      }
    }
  }
}
