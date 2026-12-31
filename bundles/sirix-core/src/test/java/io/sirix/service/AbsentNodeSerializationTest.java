package io.sirix.service;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.service.json.serialize.JsonLimitedSerializer;
import io.sirix.service.json.serialize.JsonRecordSerializer;
import io.sirix.service.json.serialize.JsonSerializer;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.serialize.XmlSerializer;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.ByteArrayOutputStream;
import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.LongFunction;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * JAPI-313: a serializer that is told to start at a node writes that node or refuses; it never
 * writes another one. Node 2 exists in the first revision and is removed in the second.
 */
final class AbsentNodeSerializationTest {
  private static final long REMOVED = 2;
  private static final long NEVER_THERE = 4711;

  @TempDir
  Path directory;

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  @Verifies("JAPI-313")
  void aJsonNodeTheRevisionDoesNotHoldIsRefused(final VersioningType versioning) {
    final Path path = directory.resolve("json");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("r").versioningApproach(versioning).build());
      try (final JsonResourceSession session = database.beginResourceSession("r")) {
        try (final JsonNodeTrx wtx = session.beginNodeTrx()) {
          wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[[\"gone\"],\"kept\"]"));
          wtx.moveTo(REMOVED);
          wtx.remove();
          wtx.commit();
        }
        for (final var serializer : jsonSerializers(session).entrySet()) {
          assertTrue(serializer.getValue().apply(REMOVED).apply(1).contains("gone"), serializer.getKey());
          assertRefused(serializer.getKey(), serializer.getValue());
        }
        try (final JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx(2)) {
          assertTrue(rtx.moveTo(4));
          final StringWriter out = new StringWriter();
          final var serializer = new JsonSerializer.Builder(rtx, out).startNodeKey(REMOVED).build();
          assertThrows(IllegalArgumentException.class, serializer::call);
          assertEquals(4, rtx.getNodeKey(), "a borrowed cursor is given back where it was");
          assertFalse(out.toString().contains("kept"), out.toString());
        }
      }
    }
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  @Verifies("JAPI-313")
  void anXmlNodeTheRevisionDoesNotHoldIsRefused(final VersioningType versioning) {
    final Path path = directory.resolve("xml");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("r").versioningApproach(versioning).build());
      try (final XmlResourceSession session = database.beginResourceSession("r")) {
        try (final XmlNodeTrx wtx = session.beginNodeTrx()) {
          wtx.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<a><gone/><kept/></a>"));
          wtx.moveTo(REMOVED);
          wtx.remove();
          wtx.commit();
        }
        final LongFunction<Read> xml = nodeKey -> revision -> {
          final ByteArrayOutputStream out = new ByteArrayOutputStream();
          XmlSerializer.newBuilder(session, out, revision).startNodeKey(nodeKey).build().call();
          return out.toString(StandardCharsets.UTF_8);
        };
        assertTrue(xml.apply(REMOVED).apply(1).contains("gone"));
        assertRefused("XmlSerializer", xml);
        try (final XmlNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx(2)) {
          assertFalse(rtx.moveTo(REMOVED));
        }
      }
    }
  }

  /** One read of the revision with the given number. */
  @FunctionalInterface
  private interface Read {
    String apply(int revision);
  }

  private static void assertRefused(final String name, final LongFunction<Read> serializer) {
    for (final long nodeKey : new long[] {REMOVED, NEVER_THERE, Long.MAX_VALUE}) {
      final var refusal =
          assertThrows(IllegalArgumentException.class, () -> serializer.apply(nodeKey).apply(2), name + " " + nodeKey);
      // A record page names its subtree root instead of the key.
      final String message = "record page root".equals(name)
          ? "Subtree root does not exist"
          : "Node " + nodeKey + " does not exist in revision 2";
      assertEquals(message, refusal.getMessage(), name);
    }
  }

  private static Map<String, LongFunction<Read>> jsonSerializers(final JsonResourceSession session) {
    final Map<String, LongFunction<Read>> serializers = new LinkedHashMap<>();
    serializers.put("characters", nodeKey -> revision -> {
      final StringWriter out = new StringWriter();
      JsonSerializer.newBuilder(session, out, revision).startNodeKey(nodeKey).build().call();
      return out.toString();
    });
    serializers.put("bytes", nodeKey -> revision -> {
      final ByteArrayOutputStream out = new ByteArrayOutputStream();
      JsonSerializer.newBuilder(session, out, revision).startNodeKey(nodeKey).build().call();
      return out.toString(StandardCharsets.UTF_8);
    });
    serializers.put("metadata", nodeKey -> revision -> {
      final StringWriter out = new StringWriter();
      JsonSerializer.newBuilder(session, out, revision).startNodeKey(nodeKey).withMetaData(true).build().call();
      return out.toString();
    });
    serializers.put("limited", nodeKey -> revision -> {
      final StringWriter out = new StringWriter();
      JsonSerializer.newBuilder(session, out, revision).startNodeKey(nodeKey).numberOfNodes(9).build().call();
      return out.toString();
    });
    serializers.put("limited serializer", nodeKey -> revision -> {
      final StringWriter out = new StringWriter();
      JsonLimitedSerializer.newBuilder(session, out, revision).startNodeKey(nodeKey).build().call();
      return out.toString();
    });
    serializers.put("record page root", nodeKey -> revision -> {
      final StringWriter out = new StringWriter();
      JsonRecordSerializer.newBuilder(session, 5, out, revision).rootNodeKey(nodeKey).build().call();
      return out.toString();
    });
    return serializers;
  }
}
