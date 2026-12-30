package io.sirix.format;

import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.hot.page.HOTIndirectPage;
import io.sirix.io.IOStorage;
import io.sirix.io.StorageType;
import io.sirix.io.bytepipe.ByteHandlerPipeline;
import io.sirix.node.Bytes;
import io.sirix.page.PageKind;
import io.sirix.page.PagePersister;
import io.sirix.page.PageReference;
import io.sirix.page.SerializationType;
import io.sirix.page.interfaces.Page;
import io.sirix.service.json.serialize.JsonSerializer;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;

import java.io.IOException;
import java.io.StringWriter;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Small stores with a known series of commits, and a walk over the pages their data file holds.
 * Shared by the tests of the stored form of child references (FMT-230, VER-305, TXN-619).
 */
public final class ParentPageStores {

  public static final String RESOURCE = "resource";

  /** Page kinds whose body holds child references. */
  private static final Set<PageKind> PARENTS =
      EnumSet.of(PageKind.NAMEPAGE, PageKind.INDIRECTPAGE, PageKind.REVISIONROOTPAGE, PageKind.PATHSUMMARYPAGE,
          PageKind.CASPAGE, PageKind.PATHPAGE, PageKind.DEWEYIDPAGE, PageKind.HOT_INDIRECT_PAGE, PageKind.VECTORPAGE,
          PageKind.PROJECTIONPAGE, PageKind.VALIDTIMEPAGE, PageKind.TEMPORAL_AGGREGATEPAGE, PageKind.CHANGE_LOGPAGE, PageKind.VALUE_PAGE);

  private ParentPageStores() {}

  /**
   * One page image of the data file.
   *
   * @param offset the offset of its frame, which is the key a reference stores for it
   * @param kind its page kind
   * @param image the page image, without the length prefix of the frame
   * @param revision the revision whose commit wrote it; 0 is the empty revision of a new resource
   */
  public record StoredPage(long offset, PageKind kind, byte[] image, int revision) {
  }

  /** Whether a commit of the series opens a new write transaction. */
  public enum Transactions {
    ONE, ONE_PER_COMMIT
  }

  /**
   * Create a JSON store whose only resource holds an array of {@code objects} objects, with a CAS
   * index over their numbers, and commit it as revision 1.
   */
  public static void create(final Path databasePath, final VersioningType versioning, final int window,
      final int objects) {
    create(databasePath, versioning, window, objects, true);
  }

  /**
   * {@link #create(Path, VersioningType, int, int)} for a resource that is read with or without
   * verification.
   */
  public static void create(final Path databasePath, final VersioningType versioning, final int window,
      final int objects, final boolean verifyChecksumsOnRead) {
    Databases.createJsonDatabase(new DatabaseConfiguration(databasePath));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(databasePath)) {
      // An empty pipeline keeps the stored image equal to the page image, so a frame names its kind.
      // The storage is named because its default differs between platforms.
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                   .versioningApproach(versioning)
                                                   .maxNumberOfRevisionsToRestore(window)
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .byteHandlerPipeline(new ByteHandlerPipeline())
                                                   .verifyChecksumsOnRead(verifyChecksumsOnRead)
                                                   .build());
      try (JsonResourceSession session = database.beginResourceSession(RESOURCE);
          JsonNodeTrx wtx = session.beginNodeTrx()) {
        final StringBuilder json = new StringBuilder(objects * 24).append('[');
        for (int index = 0; index < objects; index++) {
          json.append(index == 0
              ? ""
              : ",").append("{\"p\":").append(index).append(",\"q\":\"s").append(index).append("\"}");
        }
        wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json.append(']').toString()),
            JsonNodeTrx.Commit.NO);
        final IndexDef definition = IndexDefs.createCASIdxDef(false, Type.INT,
            Set.of(new PathParser("/[]/p", PathParser.Type.JSON).parse()), 0, IndexDef.DbType.JSON);
        session.getWtxIndexController(wtx.getRevisionNumber()).createIndexes(Set.of(definition), wtx);
        wtx.commit();
      }
    }
  }

  /**
   * Commit revisions 2 to {@code lastRevision}. Every commit changes a string of the first object, so
   * one leaf page changes in every revision, and a number and a string elsewhere; every third appends
   * an object and every fourth removes one. Revision {@code revertAt} is a revert to revision 2, and
   * the store is closed and opened again before revision {@code reopenAt}; 0 leaves either out.
   */
  public static void run(final Path databasePath, final int objects, final int lastRevision,
      final Transactions transactions, final int revertAt, final int reopenAt) {
    int revision = 2;
    while (revision <= lastRevision) {
      try (Database<JsonResourceSession> database = Databases.openJsonDatabase(databasePath);
          JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
        JsonNodeTrx wtx = session.beginNodeTrx();
        try {
          do {
            if (revision == revertAt) {
              wtx.revertTo(2);
            } else {
              change(wtx, objects, revision);
            }
            wtx.commit();
            revision++;
            if (transactions == Transactions.ONE_PER_COMMIT) {
              wtx.close();
              wtx = session.beginNodeTrx();
            }
          } while (revision <= lastRevision && revision != reopenAt);
        } catch (final RuntimeException | Error failure) {
          // Close refuses a transaction with pending changes; do not let that hide the failure.
          try {
            wtx.rollback();
          } catch (final RuntimeException rollbackFailure) {
            failure.addSuppressed(rollbackFailure);
          }
          throw failure;
        } finally {
          wtx.close();
        }
      }
    }
  }

  /**
   * Commit revisions 2 to {@code lastRevision}, each of which changes the string of every
   * {@code stride}-th object. With a stride below the number of objects a leaf page holds, every leaf
   * page of the document changes in every revision.
   */
  public static void runDense(final Path databasePath, final int lastRevision, final int stride) {
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(databasePath);
        JsonResourceSession session = database.beginResourceSession(RESOURCE);
        JsonNodeTrx wtx = session.beginNodeTrx()) {
      for (int revision = 2; revision <= lastRevision; revision++) {
        moveToArray(wtx);
        boolean more = wtx.moveToFirstChild();
        for (int position = 0; more; position++) {
          if (position % stride == 0) {
            final long object = wtx.getNodeKey();
            assertTrue(wtx.moveToFirstChild());
            while (!"q".equals(wtx.getName().getLocalName())) {
              assertTrue(wtx.moveToRightSibling());
            }
            if (!wtx.isStringValue()) {
              assertTrue(wtx.moveToFirstChild());
            }
            wtx.setStringValue("dense " + revision);
            wtx.moveTo(object);
          }
          more = wtx.moveToRightSibling();
        }
        wtx.commit();
      }
    }
  }

  private static void change(final JsonNodeTrx wtx, final int objects, final int revision) {
    // Removals never take the array below this many objects.
    final int stable = objects / 2;
    moveToValue(wtx, 0, "q");
    wtx.setStringValue("first in " + revision);
    moveToValue(wtx, 1 + (revision * 7) % (stable - 1), "p");
    wtx.setNumberValue(100_000 + revision);
    moveToValue(wtx, 1 + (revision * 13 + 5) % (stable - 1), "q");
    wtx.setStringValue("changed in " + revision);
    if (revision % 3 == 0) {
      moveToArray(wtx);
      wtx.insertSubtreeAsLastChild(JsonShredder.createStringReader("{\"p\":" + (200_000 + revision) + "}"),
          JsonNodeTrx.Commit.NO);
    }
    if (revision % 4 == 0) {
      moveToObject(wtx, 1 + revision % 50);
      wtx.remove();
    }
  }

  private static void moveToArray(final JsonNodeTrx wtx) {
    wtx.moveToDocumentRoot();
    assertTrue(wtx.moveToFirstChild());
  }

  private static void moveToObject(final JsonNodeTrx wtx, final int position) {
    moveToArray(wtx);
    assertTrue(wtx.moveToFirstChild());
    for (int i = 0; i < position; i++) {
      assertTrue(wtx.moveToRightSibling());
    }
  }

  private static void moveToValue(final JsonNodeTrx wtx, final int position, final String field) {
    moveToObject(wtx, position);
    assertTrue(wtx.moveToFirstChild());
    while (!field.equals(wtx.getName().getLocalName())) {
      assertTrue(wtx.moveToRightSibling());
    }
    // A field with a primitive value may be one node; otherwise the value is the child of the key.
    if (!wtx.isNumberValue() && !wtx.isStringValue()) {
      assertTrue(wtx.moveToFirstChild());
    }
  }

  /** The JSON of every revision, element {@code r - 1} for revision {@code r}. */
  public static List<String> contents(final Path databasePath) {
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(databasePath);
        JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
      final int last = session.getMostRecentRevisionNumber();
      final List<String> contents = new ArrayList<>(last);
      for (int revision = 1; revision <= last; revision++) {
        final StringWriter out = new StringWriter();
        JsonSerializer.newBuilder(session, out, revision).build().call();
        contents.add(out.toString());
      }
      return contents;
    }
  }

  /** The configuration a page decoder needs. */
  public static ResourceConfiguration configuration(final Path databasePath) {
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(databasePath);
        JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
      return session.getResourceConfig();
    }
  }

  /** Every page image of the data file, in file order. A commit ends with its revision root. */
  public static List<StoredPage> pages(final Path databasePath) throws IOException {
    final byte[] file =
        Files.readAllBytes(databasePath.resolve("resources").resolve(RESOURCE).resolve("data").resolve("sirix.data"));
    final ByteBuffer buffer = ByteBuffer.wrap(file).order(ByteOrder.nativeOrder());
    final List<StoredPage> pages = new ArrayList<>();
    int revision = 0;
    long position = IOStorage.DATA_REGION_START;
    while (position + Integer.BYTES <= file.length) {
      final int length = buffer.getInt((int) position);
      if (length <= 0 || position + Integer.BYTES + length > file.length) {
        // Alignment padding or the preallocated tail.
        position += 8;
        continue;
      }
      final byte[] image =
          Arrays.copyOfRange(file, (int) position + Integer.BYTES, (int) position + Integer.BYTES + length);
      final PageKind kind = PageKind.getKind(image[0]);
      pages.add(new StoredPage(position, kind, image, revision));
      if (kind == PageKind.REVISIONROOTPAGE) {
        revision++;
      }
      position = (position + Integer.BYTES + length + 7) & ~7L;
    }
    return pages;
  }

  public static boolean holdsChildReferences(final PageKind kind) {
    return PARENTS.contains(kind);
  }

  /**
   * The child references a stored page holds, in slot order, as its reader returns them. Empty for a
   * page kind without child references.
   */
  public static List<PageReference> children(final ResourceConfiguration configuration, final StoredPage stored)
      throws IOException {
    if (!PARENTS.contains(stored.kind())) {
      return List.of();
    }
    final Page page =
        new PagePersister().deserializePage(configuration, Bytes.wrapForRead(stored.image()), SerializationType.DATA);
    final List<PageReference> children = new ArrayList<>();
    if (page instanceof HOTIndirectPage hot) {
      for (int child = 0; child < hot.getNumChildren(); child++) {
        children.add(hot.getChildReference(child));
      }
      return children;
    }
    for (final PageReference reference : page.getReferences()) {
      if (reference != null) {
        children.add(reference);
      }
    }
    return children;
  }
}
