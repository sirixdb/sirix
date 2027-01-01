package io.sirix.diff.importing;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.axis.DescendantAxis;
import io.sirix.diff.algorithm.fmse.FMSE;
import io.sirix.diff.algorithm.fmse.json.JsonFMSE;
import io.sirix.node.NodeKind;
import io.sirix.service.InsertPosition;
import io.sirix.service.json.serialize.JsonSerializer;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.serialize.XmlSerializer;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.settings.VersioningType;

import java.io.ByteArrayOutputStream;
import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** Stores a document, imports another one over it, and tells which node holds which text. */
public final class ImportFixture {

  private static final String STORED = "stored";

  private static final String IMPORTED = "imported";

  private ImportFixture() {}

  /**
   * The node of a text, or of a number or a truth value in JSON, the element, object or array around
   * it, and the section: for XML what is around the element of the text, for JSON the same as the
   * parent.
   */
  public record Place(long key, long parent, long section) {
  }

  /**
   * The places of all texts, before and after the import. The second "yes" of a document is "yes#2".
   */
  public record Identity(Map<String, Place> before, Map<String, Place> after) {
  }

  /** Imports an XML document and checks both revisions. */
  public static Identity xml(final Path directory, final VersioningType versioning, final String stored,
      final String imported, final UnaryOperator<XmlNodeTrx> writers, final UnaryOperator<XmlNodeReadOnlyTrx> readers) {
    return xml(directory, versioning, stored, imported, writers, readers, () -> {
    });
  }

  /** The same, and runs a task between the last step of the script and the commit. */
  public static Identity xml(final Path directory, final VersioningType versioning, final String stored,
      final String imported, final UnaryOperator<XmlNodeTrx> writers, final UnaryOperator<XmlNodeReadOnlyTrx> readers,
      final Runnable afterwards) {
    return xml(directory, versioning, stored, imported, writers, readers, afterwards, FMSE::createInstance);
  }

  /** Imports with an id attribute. */
  public static Identity xmlWithId(final Path directory, final String stored, final String imported) {
    return xml(directory, VersioningType.SLIDING_SNAPSHOT, stored, imported, UnaryOperator.identity(),
        UnaryOperator.identity(), () -> {
        }, () -> FMSE.createWithIdentifier(new QNm("id")));
  }

  private static Identity xml(final Path directory, final VersioningType versioning, final String stored,
      final String imported, final UnaryOperator<XmlNodeTrx> writers, final UnaryOperator<XmlNodeReadOnlyTrx> readers,
      final Runnable afterwards, final Supplier<FMSE> importer) {
    final Path file = directory.resolve("xml");
    Databases.createXmlDatabase(new DatabaseConfiguration(file));
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(file)) {
      for (final String resource : new String[] {STORED, IMPORTED}) {
        database.createResource(configuration(resource, versioning));
        try (final XmlResourceSession session = database.beginResourceSession(resource);
            final XmlNodeTrx writer = session.beginNodeTrx()) {
          new XmlShredder.Builder(writer, XmlShredder.createStringReader(resource.equals(STORED)
              ? stored
              : imported), InsertPosition.AS_FIRST_CHILD).commitAfterwards().build().call();
        }
      }
      try (final XmlResourceSession session = database.beginResourceSession(STORED);
          final XmlResourceSession source = database.beginResourceSession(IMPORTED)) {
        try (final XmlNodeReadOnlyTrx reader = source.beginNodeReadOnlyTrx();
            final XmlNodeTrx writer = session.beginNodeTrx();
            final FMSE fmse = importer.get()) {
          final var target = writers.apply(writer);
          fmse.diff(target, readers.apply(reader));
          afterwards.run();
        }
        assertEquals(stored, serialize(session, 1));
        assertEquals(imported, serialize(session, 2));
        return new Identity(places(session, 1), places(session, 2));
      }
    } finally {
      Databases.removeDatabase(file);
    }
  }

  /** Imports a JSON document and checks both revisions. */
  public static Identity json(final Path directory, final VersioningType versioning, final String stored,
      final String imported, final UnaryOperator<JsonNodeTrx> writers,
      final UnaryOperator<JsonNodeReadOnlyTrx> readers) {
    return json(directory, versioning, stored, imported, writers, readers, () -> {
    });
  }

  /** The same, and runs a task between the last step of the script and the commit. */
  public static Identity json(final Path directory, final VersioningType versioning, final String stored,
      final String imported, final UnaryOperator<JsonNodeTrx> writers, final UnaryOperator<JsonNodeReadOnlyTrx> readers,
      final Runnable afterwards) {
    final Path file = directory.resolve("json");
    Databases.createJsonDatabase(new DatabaseConfiguration(file));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(file)) {
      for (final String resource : new String[] {STORED, IMPORTED}) {
        database.createResource(configuration(resource, versioning));
        try (final JsonResourceSession session = database.beginResourceSession(resource);
            final JsonNodeTrx writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(resource.equals(STORED)
              ? stored
              : imported));
        }
      }
      try (final JsonResourceSession session = database.beginResourceSession(STORED);
          final JsonResourceSession source = database.beginResourceSession(IMPORTED)) {
        try (final JsonNodeReadOnlyTrx reader = source.beginNodeReadOnlyTrx();
            final JsonNodeTrx writer = session.beginNodeTrx();
            final JsonFMSE fmse = JsonFMSE.createInstance()) {
          final var target = writers.apply(writer);
          fmse.diff(target, readers.apply(reader));
          afterwards.run();
        }
        assertEquals(stored, serialize(session, 1));
        assertEquals(imported, serialize(session, 2));
        return new Identity(places(session, 1), places(session, 2));
      }
    } finally {
      Databases.removeDatabase(file);
    }
  }

  private static ResourceConfiguration configuration(final String resource, final VersioningType versioning) {
    return ResourceConfiguration.newBuilder(resource)
                                .versioningApproach(versioning)
                                .hashType(HashType.ROLLING)
                                .buildPathSummary(true)
                                .build();
  }

  private static String serialize(final XmlResourceSession session, final int revision) {
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    XmlSerializer.newBuilder(session, out, revision).build().call();
    return out.toString(StandardCharsets.UTF_8);
  }

  private static String serialize(final JsonResourceSession session, final int revision) {
    final StringWriter out = new StringWriter();
    new JsonSerializer.Builder(session, out, revision).build().call();
    return out.toString();
  }

  private static Map<String, Place> places(final XmlResourceSession session, final int revision) {
    final Map<String, Place> places = new LinkedHashMap<>();
    try (final XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
      for (final var axis = new DescendantAxis(reader); axis.hasNext();) {
        final long key = axis.nextLong();
        if (reader.getKind() == NodeKind.TEXT) {
          final String text = reader.getValue();
          final long parent = reader.getParentKey();
          reader.moveTo(parent);
          put(places, text, new Place(key, parent, reader.getParentKey()));
          reader.moveTo(key);
        }
      }
    }
    return places;
  }

  private static Map<String, Place> places(final JsonResourceSession session, final int revision) {
    final Map<String, Place> places = new LinkedHashMap<>();
    try (final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
      for (final var axis = new DescendantAxis(reader); axis.hasNext();) {
        final long key = axis.nextLong();
        final String value = switch (reader.getKind()) {
          case STRING_VALUE, OBJECT_NAMED_STRING -> reader.getValue();
          case NUMBER_VALUE, OBJECT_NAMED_NUMBER -> reader.getNumberValue().toString();
          case BOOLEAN_VALUE, OBJECT_NAMED_BOOLEAN -> Boolean.toString(reader.getBooleanValue());
          default -> "";
        };
        if (!value.isEmpty()) {
          put(places, value, new Place(key, reader.getParentKey(), reader.getParentKey()));
        }
      }
    }
    return places;
  }

  private static void put(final Map<String, Place> places, final String text, final Place place) {
    String name = text;
    for (int i = 2; places.containsKey(name); i++) {
      name = text + '#' + i;
    }
    places.put(name, place);
  }
}
