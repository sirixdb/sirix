/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.node.SirixDeweyID;
import io.sirix.page.row.RowPageModel;
import io.sirix.page.row.ShapeFixture;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** FMT-260 for the pages of stores of XML: every fragment of every revision comes back as it was, from the reader and from a model of the format. */
@Verifies("FMT-260")
final class RowPageXmlStoreRoundTripTest {

  private static final String RESOURCE = "resource";
  private static final int COMMITS = 25;

  @TempDir
  Path directory;

  private ForcedForms forms;

  /** The test takes the slotted form of each page and makes the row form itself. */
  @BeforeEach
  void keepThePagesSlotted() {
    forms = ForcedForms.slotted();
  }

  @AfterEach
  void letTheWriterChoose() {
    forms.close();
    Databases.clearGlobalCaches();
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void everyStoredPageComesBack(final VersioningType versioning) throws IOException {
    everyStoredPageComesBack(versioning, false);
  }

  /** With the label that each node really gets; a page has each of its records, or the node form. */
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void everyStoredPageWithLabelsComesBack(final VersioningType versioning) throws IOException {
    everyStoredPageComesBack(versioning, true);
  }

  private void everyStoredPageComesBack(final VersioningType versioning, final boolean labels) throws IOException {
    write(versioning, labels);
    final Path resource = directory.resolve("db").resolve("resources").resolve(RESOURCE);
    final RowPageRoundTrip roundTrip = new RowPageRoundTrip();
    final TreeSet<String> sections = new TreeSet<>();
    final Map<Integer, Integer> kinds = new TreeMap<>();
    StoredDocumentPages.visit(resource, (page, _) -> {
      final byte[] image = roundTrip.require(page, 1 << 20);
      final RowPageImage read = RowPageCheck.check(image, roundTrip.shapes());
      final RowPageModel model = RowPageModel.read(Arrays.copyOf(read.body(), read.bodyBytes()), read.pageKey(),
          ShapeFixture.shapes(roundTrip.shapes()));
      sections.addAll(model.sections);
      model.records.forEach((slot, record) -> {
        assertArrayEquals(page.getSlotAsByteArray(slot), record);
        kinds.merge((int) record[0], 1, Integer::sum);
        final byte[] label = page.getDeweyIdAsByteArray(slot);
        assertEquals(labels && record[0] != 5 && record[0] != 9, label != null && label.length > 0);
        if (label != null && label.length > 0) {
          assertEquals(Arrays.stream(new SirixDeweyID(label).getDivisionValues()).skip(1).boxed().toList(),
              model.labels.get(slot));
        }
      });
    });
    assertTrue(roundTrip.pages > COMMITS && roundTrip.records > 5_000, roundTrip::toString);
    assertEquals(new TreeSet<>(Arrays.asList(1, 2, 3, 5, 7, 8, 9, 13)), kinds.keySet(), kinds::toString);
    assertTrue(sections.contains("listed") && sections.contains("dictionary") && sections.contains("labels") == labels, sections::toString);
  }

  private void write(final VersioningType versioning, final boolean labels) {
    Databases.createXmlDatabase(new DatabaseConfiguration(directory.resolve("db")));
    final XmlHistory history = new XmlHistory(3, false);
    try (Database<XmlResourceSession> database = Databases.openXmlDatabase(directory.resolve("db"))) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).versioningApproach(versioning).useDeweyIDs(labels).build());
      try (XmlResourceSession session = database.beginResourceSession(RESOURCE); XmlNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(history.document(300)));
        for (int commit = 0; commit < COMMITS; commit++) {
          for (int change = 0; change < 6; change++) {
            history.change(writer);
          }
          writer.commit();
        }
      }
    }
  }
}
