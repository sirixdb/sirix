/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.budget;

import io.sirix.access.Databases;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.format.ParentPageStores;
import io.sirix.format.ParentPageStores.StoredPage;
import io.sirix.format.ParentPageStores.Transactions;
import io.sirix.page.ForcedForms;
import io.sirix.page.PageKind;
import io.sirix.page.row.ShapeFixture;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-271: a resource whose pages name no shape stores nothing of the shape table: no page of it, and
 * no slot in a revision root. One commit that adds a shape is the control: one page and one slot more.
 */
@Verifies("FMT-271")
@Verifies("FMT-266")
final class ShapeTableUnusedWorkBudgetTest {

  private static final int REVISIONS = 6;

  @TempDir
  Path directory;

  private ForcedForms forms;

  /** The shapes here are those of the test. */
  @BeforeEach
  void keepThePagesSlotted() {
    forms = ForcedForms.slotted();
  }

  @AfterEach
  void letTheWriterChoose() {
    forms.close();
  }

  @AfterEach
  void closeStores() {
    Databases.clearGlobalCaches();
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void aResourceWithoutShapesStoresNothingOfTheTable(final VersioningType versioning) throws IOException {
    final Path path = directory.resolve("store");
    ParentPageStores.create(path, versioning, 3, 600);
    ParentPageStores.run(path, 600, REVISIONS, Transactions.ONE, 0, 0);
    final List<StoredPage> before = ParentPageStores.pages(path);
    assertEquals(0, count(before, PageKind.SHAPE_TABLE_PAGE));
    assertTrue(count(before, PageKind.REVISIONROOTPAGE) >= REVISIONS);
    for (final StoredPage page : before) {
      if (page.kind() == PageKind.REVISIONROOTPAGE) {
        assertEquals(0, slotsFrom13(page), "revision " + page.revision());
      }
    }

    commit(path, false);
    final List<StoredPage> plain = ParentPageStores.pages(path);
    assertEquals(0, count(plain, PageKind.SHAPE_TABLE_PAGE));
    commit(path, true);
    final List<StoredPage> withShape = ParentPageStores.pages(path);
    assertEquals(1, count(withShape, PageKind.SHAPE_TABLE_PAGE));
    assertEquals(1 << 14 - 8, slotsFrom13(newestRoot(withShape)));
    commit(path, false);
    final List<StoredPage> after = ParentPageStores.pages(path);
    assertEquals(1, count(after, PageKind.SHAPE_TABLE_PAGE), "a commit without a new shape writes no table page");
    assertEquals(1 << 14 - 8, slotsFrom13(newestRoot(after)));
  }

  private static void commit(final Path path, final boolean addShape) throws IOException {
    final String resource;
    try (final Stream<Path> resources = Files.list(path.resolve("resources"))) {
      resource = resources.findFirst().orElseThrow().getFileName().toString();
    }
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        final JsonResourceSession session = database.beginResourceSession(resource);
        final JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.moveToDocumentRoot();
      assertTrue(writer.moveToFirstChild());
      writer.insertNullValueAsFirstChild();
      if (addShape) {
        assertEquals(0, ShapeFixture.add(writer.getStorageEngineWriter().shapeAppender(), ShapeFixture.named(1)));
      }
      writer.commit();
    }
    Databases.clearGlobalCaches();
  }

  private static StoredPage newestRoot(final List<StoredPage> pages) {
    StoredPage newest = null;
    for (final StoredPage page : pages) {
      if (page.kind() == PageKind.REVISIONROOTPAGE && (newest == null || page.revision() > newest.revision())) {
        newest = page;
      }
    }
    if (newest == null) {
      throw new AssertionError("no revision root");
    }
    return newest;
  }

  private static long count(final List<StoredPage> pages, final PageKind kind) {
    return pages.stream().filter(page -> page.kind() == kind).count();
  }

  /** The bits of slots 13 to 15: kind, version, flags, the length of the bitmap in 2 bytes, the bitmap. */
  private static int slotsFrom13(final StoredPage root) {
    final byte[] image = root.image();
    assertEquals(2, image[3] + image[4], "bytes of the bitmap");
    return image[6] & 0xE0;
  }
}
