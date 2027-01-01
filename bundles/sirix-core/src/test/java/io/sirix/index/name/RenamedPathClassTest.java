/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.index.name;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.ArrayValue;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.access.trx.node.json.objectvalue.ObjectRecordValue;
import io.sirix.access.trx.node.json.objectvalue.ObjectValue;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.node.NodeKind;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.function.Consumer;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * A rename can give the key of the old name to the new one. The path class of the old name is the
 * renamed one no longer, and a node that gets the old name again has a class of its own (FMT-504).
 */
@Verifies("FMT-504")
final class RenamedPathClassTest {

  @TempDir
  Path directory;

  private static List<String> classes(final PathSummaryReader summary) {
    final List<String> classes = new ArrayList<>();
    for (long key = 1; key <= summary.getMaxNodeKey(); key++) {
      if (summary.moveTo(key) && summary.getPathKind() != NodeKind.ARRAY) {
        final QNm name = summary.getName();
        classes.add('{' + name.getNamespaceURI() + '}' + name + '=' + summary.getReferences());
      }
    }
    classes.sort(null);
    return classes;
  }

  private void inJson(final Consumer<JsonResourceSession> body) {
    Databases.clearGlobalCaches();
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(directory.resolve("json"));
        final JsonResourceSession session = database.beginResourceSession("data")) {
      body.accept(session);
    }
  }

  private static ObjectRecordValue<?> value(final String kind) {
    return switch (kind) {
      case "object" -> new ObjectValue();
      case "array" -> new ArrayValue();
      case "number" -> new NumberValue(1);
      default -> throw new IllegalArgumentException(kind);
    };
  }

  private static void insertField(final JsonNodeTrx writer, final String name, final String kind) {
    writer.moveToDocumentRoot();
    assertTrue(writer.moveToFirstChild());
    writer.insertObjectRecordAsFirstChild(name, value(kind));
  }

  @ParameterizedTest
  @CsvSource({"object,false", "object,true", "array,false", "array,true", "number,false", "number,true"})
  void aFieldWithTheOldNameHasItsOwnClass(final String kind, final boolean newWriter) {
    final Path path = directory.resolve("json");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("data").buildPathSummary(true).build());
    }
    inJson(session -> {
      try (final JsonNodeTrx writer = session.beginNodeTrx()) {
        session.getWtxIndexController(writer.getRevisionNumber())
               .createIndexes(Set.of(IndexDefs.createPathIdxDef(Set.of(), 0, IndexDef.DbType.JSON)), writer);
        writer.insertObjectAsFirstChild();
        insertField(writer, "Aa", kind);
        writer.commit();
        if (!newWriter) {
          renameAndInsert(writer, kind);
        }
      }
    });
    if (newWriter) {
      inJson(session -> {
        try (final JsonNodeTrx writer = session.beginNodeTrx()) {
          renameAndInsert(writer, kind);
        }
      });
    }
    inJson(session -> {
      try (final PathSummaryReader summary = session.openPathSummary()) {
        assertEquals(List.of("{}Aa=1", "{}C#=1"), classes(summary));
      }
    });
  }

  private static void renameAndInsert(final JsonNodeTrx writer, final String kind) {
    writer.moveToDocumentRoot();
    writer.moveToFirstChild();
    assertTrue(writer.moveToFirstChild());
    writer.setObjectKeyName("C#");
    insertField(writer, "Aa", kind);
    writer.commit();
  }

  private void inXml(final Consumer<XmlResourceSession> body) {
    Databases.clearGlobalCaches();
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(directory.resolve("xml"));
        final XmlResourceSession session = database.beginResourceSession("data")) {
      body.accept(session);
    }
  }

  private static void renameAndInsert(final XmlNodeTrx writer, final QNm name) {
    writer.moveToDocumentRoot();
    writer.moveToFirstChild();
    assertTrue(writer.moveToFirstChild());
    writer.setName(name);
    writer.moveToParent();
    writer.insertElementAsFirstChild(new QNm("Aa"));
    writer.commit();
  }

  private void xml(final String document, final QNm name, final boolean newWriter, final List<String> expected) {
    final Path path = directory.resolve("xml");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("data").buildPathSummary(true).build());
    }
    inXml(session -> {
      try (final XmlNodeTrx writer = session.beginNodeTrx()) {
        session.getWtxIndexController(writer.getRevisionNumber())
               .createIndexes(Set.of(IndexDefs.createPathIdxDef(Set.of(), 0, IndexDef.DbType.XML)), writer);
        writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(document), XmlNodeTrx.Commit.No);
        writer.commit();
        if (!newWriter) {
          renameAndInsert(writer, name);
        }
      }
    });
    if (newWriter) {
      inXml(session -> {
        try (final XmlNodeTrx writer = session.beginNodeTrx()) {
          renameAndInsert(writer, name);
        }
      });
    }
    inXml(session -> {
      try (final PathSummaryReader summary = session.openPathSummary()) {
        assertEquals(expected, classes(summary));
      }
    });
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void anElementWithTheOldNameHasItsOwnClass(final boolean newWriter) {
    xml("<r><Aa/></r>", new QNm("BB"), newWriter, List.of("{}Aa=1", "{}BB=1", "{}r=1"));
  }

  /**
   * The renamed element joins a class that exists, and its new prefix gets the key of the old name.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aPrefixCanTakeTheKeyOfTheOldName(final boolean newWriter) {
    xml("<r xmlns:BB=\"u\" xmlns:q=\"u\"><Aa/><q:b/></r>", new QNm("u", "BB", "b"), newWriter,
        List.of("{u}BB:=1", "{u}q:=1", "{u}q:b=2", "{}Aa=1", "{}r=1"));
  }
}
