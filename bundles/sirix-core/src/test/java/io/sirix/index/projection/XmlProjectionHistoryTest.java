/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.index.projection;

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
import io.sirix.service.InsertPosition;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.File;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Random histories of XML edits. After each commit the rows of every index are compared with the
 * rows that {@link XmlProjectionOracle} computes from the document, and with those of an index
 * built fresh at that revision; at the end all older revisions are compared again.
 */
@Verifies("TXN-916")
@Verifies("FMT-312")
final class XmlProjectionHistoryTest {

  private static final int HISTORIES = 60;
  private static final int COMMITS = 5;
  private static final String SHARED_DICTIONARIES = "sirix.projection.globalDict";

  @TempDir
  private File directory;

  private int sharedDictionaries;

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void everyRevisionHasTheRowsOfItsDocument(final VersioningType versioning) {
    for (int seed = 0; seed < HISTORIES; seed++) {
      history(versioning, seed, false);
    }
  }

  /** A column with many different texts has one dictionary for all its row groups. */
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void everyRevisionHasTheRowsOfItsDocumentWithSharedDictionaries(final VersioningType versioning) {
    for (int seed = HISTORIES; seed < HISTORIES + HISTORIES / 3; seed++) {
      history(versioning, seed, true);
    }
    assertTrue(sharedDictionaries > HISTORIES / 6, "most indexes have a shared dictionary: " + sharedDictionaries);
  }

  private void history(final VersioningType versioning, final int seed, final boolean shared) {
    final Random random = new Random(915_000L + seed * 4L + versioning.ordinal());
    final XmlRandomEdits edits = new XmlRandomEdits(random);
    final List<IndexDef> definitions = definitions(random);
    final StringBuilder history = new StringBuilder(versioning + " seed " + seed + ": ");
    final var file = directory.toPath().resolve(versioning + "-" + seed);
    Databases.createXmlDatabase(new DatabaseConfiguration(file));
    try (final var database = Databases.openXmlDatabase(file)) {
      database.createResource(ResourceConfiguration.newBuilder("r")
                                                   .versioningApproach(versioning)
                                                   .buildPathSummary(true)
                                                   .useDeweyIDs(seed % 2 == 0)
                                                   .build());
      try (final XmlResourceSession session = database.beginResourceSession("r")) {
        final String document = edits.document(history);
        if (shared) {
          loadWithSharedDictionaries(session, definitions, document, seed % 3 == 0);
        } else {
          load(session, definitions, document, seed % 3 == 0);
        }
        check(session, 1, definitions, history);
        for (int revision = 2; revision <= COMMITS + 1; revision++) {
          try (final XmlNodeTrx trx = session.beginNodeTrx()) {
            for (int edit = 1 + random.nextInt(4); edit > 0; edit--) {
              edits.apply(trx, history);
            }
            trx.commit();
          }
          history.append("| ");
          check(session, revision, definitions, history);
        }
        for (int revision = 1; revision <= COMMITS + 1; revision++) {
          check(session, revision, definitions, history);
        }
      }
    }
  }

  /** The index keeps the kind of its columns, so the property counts for the load alone. */
  private void loadWithSharedDictionaries(final XmlResourceSession session, final List<IndexDef> definitions,
      final String document, final boolean armed) {
    final String before = System.getProperty(SHARED_DICTIONARIES);
    System.setProperty(SHARED_DICTIONARIES, "always");
    try {
      load(session, definitions, document, armed);
    } finally {
      if (before == null) {
        System.clearProperty(SHARED_DICTIONARIES);
      } else {
        System.setProperty(SHARED_DICTIONARIES, before);
      }
    }
    if (ProjectionIndexBuilder.globalDictionaryColumnsBuilt() > 0) {
      sharedDictionaries++;
    }
  }

  private static void load(final XmlResourceSession session, final List<IndexDef> definitions, final String document,
      final boolean armed) {
    try (final XmlNodeTrx trx = session.beginNodeTrx()) {
      final var controller = (XmlIndexController) session.getWtxIndexController(trx.getRevisionNumber());
      if (armed) {
        controller.createProjectionIndexesAtLoadStart(Set.copyOf(definitions), trx, -1);
      }
      new XmlShredder.Builder(trx, XmlShredder.createStringReader(document), InsertPosition.AS_FIRST_CHILD).build()
                                                                                                           .call();
      if (!armed) {
        controller.createIndexes(Set.copyOf(definitions), trx);
      }
      trx.commit();
    }
  }

  private static void check(final XmlResourceSession session, final int revision, final List<IndexDef> definitions,
      final StringBuilder history) {
    for (final IndexDef definition : definitions) {
      final String where = definition.getProjectionRootPath() + " in revision " + revision + " of " + history;
      XmlProjectionOracle.assertIndex(session, revision, definition, where);
      final List<byte[]> fresh = new ArrayList<>();
      try (final var trx = session.beginNodeReadOnlyTrx(revision);
          final var paths = session.openPathSummary(revision)) {
        new ProjectionIndexBuilder(definition, paths, fresh::add).build(trx);
        XmlProjectionOracle.assertPayloads(XmlProjectionOracle.rows(trx, definition), definition, fresh,
            (_, _) -> fail("an index built without a writer has its texts in each row group"), "built fresh, " + where);
      }
    }
  }

  private static List<IndexDef> definitions(final Random random) {
    final String[] records = {"/rs/r", "//r", "/rs/*", "//r/d", "//d//r"};
    final List<IndexDef> definitions = new ArrayList<>();
    for (int id = 0; id <= random.nextInt(2); id++) {
      final String record = records[random.nextInt(records.length)];
      definitions.add(IndexDefs.createProjectionIdxDef(path(record),
          List.of(path(record + "/@id"), path(record + "/n"), path(record + "/s"), path(record + "/d/e"),
              path(record + "//n"), path(record + "//@s"), path(record + "/*")),
          List.of(Type.LON, Type.STR, Type.DEC, Type.DBL, Type.STR, Type.DATI, Type.LON), id, IndexDef.DbType.XML));
    }
    return definitions;
  }

  private static Path<QNm> path(final String path) {
    return Path.parse(path, PathParser.Type.XML);
  }
}
