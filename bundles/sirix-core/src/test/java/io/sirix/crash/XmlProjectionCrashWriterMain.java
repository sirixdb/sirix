package io.sirix.crash;

import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.Path;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.xml.XmlIndexController;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.projection.XmlRandomEdits;
import io.sirix.service.InsertPosition;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.settings.VersioningType;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.Random;
import java.util.Set;

/**
 * The process that {@link XmlProjectionCrashRecoveryTest} kills: random edits of an XML resource with two
 * projection indexes, one commit after the other. Each commit that has returned is written to the ack
 * file and forced.
 */
public final class XmlProjectionCrashWriterMain {

  static final String RESOURCE = "crash-resource";

  private XmlProjectionCrashWriterMain() {}

  /** @param args the database, the ack file, and the seed of the edits */
  public static void main(final String[] args) throws IOException {
    final var database = Paths.get(args[0]);
    final int seed = Integer.parseInt(args[2]);
    final Random random = new Random(seed);
    final XmlRandomEdits edits = new XmlRandomEdits(random);
    final StringBuilder history = new StringBuilder();
    Databases.createXmlDatabase(new DatabaseConfiguration(database));
    try (final var opened = Databases.openXmlDatabase(database);
        final FileChannel ack = FileChannel.open(Paths.get(args[1]), StandardOpenOption.CREATE,
            StandardOpenOption.WRITE, StandardOpenOption.APPEND)) {
      opened.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                 .versioningApproach(
                                                     VersioningType.values()[seed % VersioningType.values().length])
                                                 .buildPathSummary(true)
                                                 .build());
      try (final XmlResourceSession session = opened.beginResourceSession(RESOURCE);
          final XmlNodeTrx trx = session.beginNodeTrx()) {
        new XmlShredder.Builder(trx, XmlShredder.createStringReader(edits.document(history)),
            InsertPosition.AS_FIRST_CHILD).build().call();
        final var controller = (XmlIndexController) session.getWtxIndexController(trx.getRevisionNumber());
        controller.createIndexes(Set.copyOf(definitions()), trx);
        while (true) {
          trx.commit();
          acknowledge(ack, trx.getRevisionNumber() - 1);
          for (int edit = random.nextInt(3); edit >= 0; edit--) {
            history.setLength(0);
            edits.apply(trx, history);
          }
        }
      }
    }
  }

  static List<IndexDef> definitions() {
    return List.of(definition("/rs/r", 0), definition("//r", 1));
  }

  private static IndexDef definition(final String records, final int id) {
    return IndexDefs.createProjectionIdxDef(path(records),
        List.of(path(records + "/@id"), path(records + "/n"), path(records + "/s"), path(records + "/d/e")),
        List.of(Type.LON, Type.STR, Type.DEC, Type.DBL), id, IndexDef.DbType.XML);
  }

  private static Path<QNm> path(final String path) {
    return Path.parse(path, PathParser.Type.XML);
  }

  private static void acknowledge(final FileChannel ack, final int revision) throws IOException {
    final ByteBuffer line = ByteBuffer.wrap((revision + "\n").getBytes(StandardCharsets.US_ASCII));
    while (line.hasRemaining()) {
      ack.write(line);
    }
    ack.force(true);
  }
}
