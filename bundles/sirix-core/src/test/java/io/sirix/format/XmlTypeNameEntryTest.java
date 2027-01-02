/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.format;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.format.ParentPageStores.StoredPage;
import io.sirix.node.NodeKind;
import io.sirix.page.NamePage;
import io.sirix.page.PageKind;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * FMT-505: an XML resource has the type name once, and a commit writes no name that did not change.
 */
@Verifies("FMT-505")
final class XmlTypeNameEntryTest {

  private static final String TYPE = "xs:untyped";
  private static final List<NodeKind> DICTIONARIES =
      List.of(NodeKind.ELEMENT, NodeKind.ATTRIBUTE, NodeKind.NAMESPACE, NodeKind.PROCESSING_INSTRUCTION);
  private static final List<Long> ONCE = List.of(1L, 1L, 1L, 1L);
  private static final String DOCUMENT = "<r a=\"1\"><b>text</b><?p content?></r>";

  @TempDir
  Path directory;

  @AfterEach
  void forget() {
    Databases.clearGlobalCaches();
  }

  private interface Body {
    void run(XmlResourceSession session);
  }

  private void inSession(final Body body) {
    Databases.clearGlobalCaches();
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(directory.resolve("store"));
        final XmlResourceSession session = database.beginResourceSession(ParentPageStores.RESOURCE)) {
      body.run(session);
    }
  }

  private void create(final VersioningType versioning) {
    final Path path = directory.resolve("store");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder(ParentPageStores.RESOURCE)
                                                   .versioningApproach(versioning)
                                                   .maxNumberOfRevisionsToRestore(3)
                                                   .build());
    }
  }

  private static void load(final XmlNodeTrx writer) {
    writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(DOCUMENT), XmlNodeTrx.Commit.No);
    writer.commit();
  }

  private static void changeText(final XmlNodeTrx writer, final String text) {
    writer.moveToDocumentRoot();
    writer.moveToFirstChild();
    writer.moveToFirstChild();
    writer.moveToFirstChild();
    writer.setValue(text);
    writer.commit();
  }

  private static List<Long> counts(final XmlResourceSession session, final int revision) {
    final List<Long> counts = new ArrayList<>();
    try (final XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
      reader.moveToFirstChild();
      DICTIONARIES.forEach(kind -> counts.add(reader.getNameCount(TYPE, kind)));
    }
    return counts;
  }

  /** The counts in revision 0, which has no node that could be asked. */
  private static List<Long> countsAtTheDocument(final XmlResourceSession session) {
    final List<Long> counts = new ArrayList<>();
    try (final XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(0)) {
      final StorageEngineReader storage = reader.getStorageEngineReader();
      final NamePage names = storage.getNamePage(storage.getActualRevisionRootPage());
      DICTIONARIES.forEach(kind -> counts.add(names.getCount(names.keyForName(TYPE, kind, storage), kind, storage)));
    }
    return counts;
  }

  private void checkEveryRevision(final int newest) {
    inSession(session -> {
      assertEquals(newest, session.getMostRecentRevisionNumber());
      for (int revision = 1; revision <= newest; revision++) {
        assertEquals(ONCE, counts(session, revision), "revision " + revision);
      }
    });
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void aHistoryHasTheNameOnce(final VersioningType versioning) {
    create(versioning);
    inSession(session -> {
      try (final XmlNodeTrx writer = session.beginNodeTrx()) {
        writer.insertElementAsFirstChild(new QNm("lost"));
        writer.rollback();
        writer.moveToDocumentRoot();
        load(writer);
        changeText(writer, "second");
      }
      try (final XmlNodeTrx writer = session.beginNodeTrx()) {
        changeText(writer, "third");
        writer.revertTo(1);
        writer.commit();
        changeText(writer, "fifth");
      }
    });
    checkEveryRevision(5);
    inSession(session -> {
      try (final XmlNodeTrx writer = session.beginNodeTrx()) {
        writer.truncateTo(2);
      }
      try (final XmlNodeTrx writer = session.beginNodeTrx()) {
        changeText(writer, "third again");
      }
    });
    checkEveryRevision(3);
  }

  /** The creation of the resource enters the name; a commit may return to what it wrote. */
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void aReturnToRevisionZeroKeepsTheName(final VersioningType versioning) {
    create(versioning);
    inSession(session -> assertEquals(ONCE, countsAtTheDocument(session)));
    inSession(session -> {
      try (final XmlNodeTrx writer = session.beginNodeTrx()) {
        load(writer);
        writer.revertTo(0);
        load(writer);
      }
    });
    checkEveryRevision(2);
    inSession(session -> {
      try (final XmlNodeTrx writer = session.beginNodeTrx()) {
        writer.truncateTo(0);
      }
      assertEquals(ONCE, countsAtTheDocument(session));
      try (final XmlNodeTrx writer = session.beginNodeTrx()) {
        load(writer);
      }
    });
    checkEveryRevision(1);
  }

  /** A namespace may have the same text; its nodes are counted beside the one of the resource. */
  @Test
  void aNamespaceWithTheTextOfTheTypeIsCountedBesideIt() {
    create(VersioningType.SLIDING_SNAPSHOT);
    inSession(session -> {
      try (final XmlNodeTrx writer = session.beginNodeTrx()) {
        writer.insertElementAsFirstChild(new QNm("r"));
        writer.insertElementAsFirstChild(new QNm(TYPE, "p", "b"));
        writer.commit();
        writer.remove();
        writer.commit();
      }
      assertEquals(List.of(1L, 1L, 2L, 1L), counts(session, 1));
      assertEquals(ONCE, counts(session, 2));
    });
  }

  /** The name page and everything below it stay where they are when no name changes. */
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void aCommitWithoutANewNameWritesNoNames(final VersioningType versioning) throws IOException {
    create(versioning);
    inSession(session -> {
      try (final XmlNodeTrx writer = session.beginNodeTrx()) {
        load(writer);
        changeText(writer, "second");
      }
      try (final XmlNodeTrx writer = session.beginNodeTrx()) {
        changeText(writer, "third");
      }
    });
    Databases.clearGlobalCaches();
    final List<Integer> namePages = new ArrayList<>(List.of(0, 0, 0, 0));
    for (final StoredPage page : ParentPageStores.pages(directory.resolve("store"))) {
      if (page.kind() == PageKind.NAMEPAGE) {
        namePages.set(page.revision(), namePages.get(page.revision()) + 1);
      }
    }
    assertEquals(List.of(0, 0), namePages.subList(2, 4), "name pages of the commits 2 and 3");
  }
}
