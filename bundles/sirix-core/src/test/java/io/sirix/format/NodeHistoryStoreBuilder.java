package io.sirix.format;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.util.Random;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.settings.VersioningType;
import it.unimi.dsi.fastutil.longs.LongArrayList;

/**
 * Builds the two stores whose node history {@link NodeHistoryCensus} counts beside the SH1 store: a
 * JSON log of meter readings with real instants and times of day, and an XML log. After the load
 * every JSON commit corrects 20 random readings (a hundredth of them every tenth commit), rewrites
 * the same 5 readings, removes 2 and appends 10. The seed is fixed.
 *
 * <p>
 * Usage: {@code NodeHistoryStoreBuilder <new directory> <readings> <commits> <versioning type>}.
 */
public final class NodeHistoryStoreBuilder {

  private static final String RESOURCE = "r";
  private static final int HOT_READINGS = 5;

  private final Random random = new Random(42);
  private final StringBuilder json = new StringBuilder();
  private Instant clock = Instant.parse("2026-03-02T06:13:07.219Z");

  private NodeHistoryStoreBuilder() {}

  /** Builds both stores below the given directory, which must not exist. */
  public static void main(final String[] args) throws IOException {
    final Path root = Path.of(args[0]);
    if (Files.exists(root)) {
      throw new IllegalArgumentException("refusing to write into the existing " + root);
    }
    Files.createDirectories(root);
    final int readings = Integer.parseInt(args[1]);
    final VersioningType versioning = VersioningType.valueOf(args[3]);
    final NodeHistoryStoreBuilder builder = new NodeHistoryStoreBuilder();
    builder.buildJson(root.resolve("json"), readings, Integer.parseInt(args[2]), versioning);
    builder.buildXml(root.resolve("xml"), readings / 10, versioning);
  }

  private void buildJson(final Path path, final int readings, final int commits, final VersioningType versioning) {
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(configuration(versioning));
      try (JsonResourceSession session = database.beginResourceSession(RESOURCE);
          JsonNodeTrx wtx = session.beginNodeTrx()) {
        json.append('[');
        for (int id = 0; id < readings; id++) {
          appendReading(id == 0
              ? ""
              : ",", id);
        }
        wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json.append(']').toString()),
            JsonNodeTrx.Commit.NO);
        wtx.commit();
        final LongArrayList objects = new LongArrayList(readings);
        wtx.moveToDocumentRoot();
        wtx.moveToFirstChild();
        wtx.moveToFirstChild();
        do {
          objects.add(wtx.getNodeKey());
        } while (wtx.moveToRightSibling());
        // The first objects are the hot ones and are never removed.
        for (int commit = 1; commit <= commits; commit++) {
          final int corrections = commit % 10 == 0
              ? readings / 100
              : 20;
          for (int i = 0; i < corrections; i++) {
            correct(wtx, objects.getLong(random.nextInt(objects.size())));
          }
          for (int i = 0; i < HOT_READINGS; i++) {
            correct(wtx, objects.getLong(i));
          }
          for (int i = 0; i < 2; i++) {
            wtx.moveTo(objects.removeLong(HOT_READINGS + random.nextInt(objects.size() - HOT_READINGS)));
            wtx.remove();
          }
          for (int i = 0; i < 10; i++) {
            json.setLength(0);
            appendReading("", readings + commit * 10 + i);
            wtx.moveTo(objects.getLong(objects.size() - 1));
            wtx.insertSubtreeAsRightSibling(JsonShredder.createStringReader(json.toString()), JsonNodeTrx.Commit.NO);
            objects.add(wtx.getNodeKey());
          }
          wtx.commit();
        }
      }
    }
  }

  private void buildXml(final Path path, final int events, final VersioningType versioning) {
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (Database<XmlResourceSession> database = Databases.openXmlDatabase(path)) {
      database.createResource(configuration(versioning));
      try (XmlResourceSession session = database.beginResourceSession(RESOURCE);
          XmlNodeTrx wtx = session.beginNodeTrx()) {
        final StringBuilder xml = new StringBuilder("<log>");
        for (int id = 0; id < events; id++) {
          xml.append("<e id=\"").append(id).append("\"><v>").append(random.nextInt(1_000)).append("</v></e>");
        }
        wtx.insertSubtreeAsFirstChild(XmlShredder.createStringReader(xml.append("</log>").toString()));
        wtx.commit();
        for (int commit = 0; commit < 20; commit++) {
          wtx.moveToDocumentRoot();
          wtx.moveToFirstChild();
          wtx.moveToFirstChild();
          for (int i = 0; i < commit; i++) {
            wtx.moveToRightSibling();
          }
          wtx.moveToFirstChild();
          wtx.moveToFirstChild();
          wtx.setValue(Integer.toString(commit));
          wtx.commit();
        }
      }
    }
  }

  private static ResourceConfiguration configuration(final VersioningType versioning) {
    return ResourceConfiguration.newBuilder(RESOURCE).storeNodeHistory(true).versioningApproach(versioning).build();
  }

  private void appendReading(final String separator, final int id) {
    clock = clock.plusMillis(300L + random.nextInt(9_000));
    json.append(separator)
        .append("{\"id\":")
        .append(id)
        .append(",\"at\":\"")
        .append(clock)
        .append("\",\"tod\":\"")
        .append(LocalTime.ofInstant(clock, ZoneOffset.UTC))
        .append("\",\"value\":")
        .append(random.nextInt(100_000))
        .append(",\"unit\":\"kWh\",\"ok\":")
        .append(random.nextInt(50) != 0)
        .append('}');
  }

  private void correct(final JsonNodeTrx wtx, final long object) {
    wtx.moveTo(object);
    wtx.moveToFirstChild();
    for (int field = 0; field < 3; field++) {
      wtx.moveToRightSibling();
    }
    wtx.setNumberValue(random.nextInt(100_000));
  }
}
