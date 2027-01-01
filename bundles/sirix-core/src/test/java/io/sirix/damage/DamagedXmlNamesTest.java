/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.damage;

import io.sirix.access.Databases;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.axis.DescendantAxis;
import io.sirix.axis.IncludeSelf;
import io.sirix.damage.StoredPageDamage.Frame;
import io.sirix.exception.SirixCorruptionException;
import io.sirix.index.name.CollidingNamesStore;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.node.NodeKind;
import io.sirix.page.NamePage;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The stored names of an XML resource, one changed bit in each byte of their pages in turn: the
 * keys of the path classes, the entries of the dictionaries with their counts, and the name pages.
 * Every revision answers as before or fails with the error that names the page.
 */
final class DamagedXmlNamesTest {

  private static final String RESOURCE = "data";
  private static final int NAME_PAGE = 2;
  private static final List<NodeKind> DICTIONARIES =
      List.of(NodeKind.ELEMENT, NodeKind.ATTRIBUTE, NodeKind.NAMESPACE, NodeKind.PROCESSING_INSTRUCTION);

  @TempDir
  Path directory;

  @AfterEach
  void dropCaches() {
    Databases.clearGlobalCaches();
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  @Verifies("FMT-504")
  @Verifies("FMT-505")
  void noChangedByteGivesAnotherName(final VersioningType versioning) throws IOException {
    final Path store = directory.resolve("store");
    final CollidingNamesStore history = new CollidingNamesStore(versioning, store);
    history.create();
    for (int step = 0; step < 3; step++) {
      history.step();
    }
    final int newest = history.newestRevision();
    final Path data = StoredPageDamage.dataFile(store, RESOURCE);
    final List<Frame> pages = new ArrayList<>(StoredPageDamage.frames(data, NAME_PAGE));
    assertEquals(newest + 1, pages.size(), "each revision has changed a name");
    pages.addAll(StoredPageDamage.frames(data, StoredPageDamage.RECORD_PAGE));

    final List<String> expected = answers(store, newest, List.of());
    assertEquals(expected.size(), expected.stream().distinct().count(), "the revisions differ");
    final List<Frame> unread = new ArrayList<>();
    for (final Frame page : pages) {
      int refused = 0;
      for (int octet = 0; octet < Integer.BYTES + page.length(); octet++) {
        final int bit = octet * Byte.SIZE + octet % Byte.SIZE;
        StoredPageDamage.flipBit(data, page, bit);
        final List<String> answers = answers(store, newest, List.of(page));
        for (int revision = 0; revision <= newest; revision++) {
          final String answer = answers.get(revision);
          if (answer.isEmpty()) {
            refused++;
          } else {
            assertEquals(expected.get(revision), answer, page + ", octet " + octet + ", revision " + revision);
          }
        }
        StoredPageDamage.flipBit(data, page, bit);
      }
      if (refused == 0) {
        unread.add(page);
      }
    }
    // The map of DeweyIDs, which the creation of the resource writes and a resource without them
    // leaves.
    assertEquals(1, unread.size(), () -> "pages that no revision reads: " + unread);
    assertEquals(expected, answers(store, newest, List.of()), "the store is as it was");
  }

  /** What each revision says about its names, or nothing if one of the damaged pages stopped it. */
  private static List<String> answers(final Path store, final int newest, final List<Frame> damaged) {
    final List<String> answers = new ArrayList<>();
    try (Database<XmlResourceSession> database = Databases.openXmlDatabase(store);
        XmlResourceSession session = database.beginResourceSession(RESOURCE)) {
      for (int revision = 0; revision <= newest; revision++) {
        Databases.getGlobalBufferManager().clearAllCaches();
        try {
          answers.add(names(session, revision));
        } catch (final RuntimeException failure) {
          if (damaged.isEmpty()) {
            throw failure;
          }
          assertEquals(damaged.getFirst().offset(), damagedPage(failure),
              () -> "the failure names the page: " + failure);
          answers.add("");
        }
      }
    }
    Databases.clearGlobalCaches();
    return answers;
  }

  private static long damagedPage(final RuntimeException failure) {
    for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
      if (cause instanceof final SirixCorruptionException corruption) {
        return corruption.getPageKey();
      }
    }
    return -1;
  }

  private static String names(final XmlResourceSession session, final int revision) {
    final StringBuilder answer = new StringBuilder("revision ").append(revision);
    try (XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision);
        PathSummaryReader summary = session.openPathSummary(revision)) {
      final StorageEngineReader storage = reader.getStorageEngineReader();
      final NamePage names = storage.getNamePage(storage.getActualRevisionRootPage());
      for (final NodeKind kind : DICTIONARIES) {
        answer.append(", ").append(names.getCount(names.keyForName("xs:untyped", kind, storage), kind, storage));
      }
      for (final DescendantAxis axis = new DescendantAxis(reader, IncludeSelf.NO); axis.hasNext();) {
        axis.nextLong();
        name(answer, reader);
        for (int i = 0, count = reader.getAttributeCount(); i < count; i++) {
          reader.moveToAttribute(i);
          name(answer, reader);
          reader.moveToParent();
        }
      }
      for (final DescendantAxis axis = new DescendantAxis(summary, IncludeSelf.NO); axis.hasNext();) {
        answer.append("\nclass ").append(axis.nextLong()).append(' ').append(summary.getName().getNamespaceURI());
        answer.append(' ').append(summary.getName()).append(' ').append(summary.getReferences());
      }
    }
    return answer.toString();
  }

  private static void name(final StringBuilder answer, final XmlNodeReadOnlyTrx reader) {
    answer.append("\nnode ").append(reader.getNodeKey()).append(' ').append(reader.getName().getNamespaceURI());
    answer.append(' ').append(reader.getName()).append(' ').append(reader.getType());
  }
}
