package io.sirix.page;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.User;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.node.ByteArrayBytesIn;
import io.sirix.node.Bytes;
import io.sirix.node.BytesIn;
import io.sirix.node.BytesOut;
import io.sirix.page.interfaces.Page;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.Constants;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/** FMT-246: a stored length is compared with the bytes that remain before it is used. */
@Verifies("FMT-246")
final class MetadataPageLengthsConformanceTest {

  private static final String RESOURCE = "records";

  private static final String MESSAGE = "the message of this commit";

  /** Lengths no page can hold: one that a VM cannot allocate, one it could, and negative ones. */
  private static final int[] IMPOSSIBLE = {Integer.MAX_VALUE, 1 << 30, Integer.MIN_VALUE, -1};

  @TempDir
  Path temporary;

  private Database<JsonResourceSession> database;

  private JsonResourceSession session;

  private JsonNodeReadOnlyTrx transaction;

  private StorageEngineReader reader;

  @BeforeEach
  void openStore() {
    final Path path = temporary.resolve("database");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    database =
        Databases.openJsonDatabase(path, new User("someone", UUID.fromString("c1a5b0f2-0000-4000-8000-000000000001")));
    database.createResource(ResourceConfiguration.newBuilder(RESOURCE).useDeweyIDs(true).build());
    session = database.beginResourceSession(RESOURCE);
    try (final JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[{\"a\":[1,2]},{\"b\":true}]"),
          JsonNodeTrx.Commit.NO);
      writer.commit(MESSAGE);
    }
    transaction = session.beginNodeReadOnlyTrx();
    reader = transaction.getStorageEngineReader();
  }

  @AfterEach
  void closeStore() {
    transaction.close();
    session.close();
    database.close();
    Databases.clearGlobalCaches();
  }

  @Test
  @DisplayName("an impossible length of a commit message is refused by name")
  void commitMessage() {
    final byte[] image = image(PageKind.REVISIONROOTPAGE, reader.getActualRevisionRootPage());
    final int text = indexOf(image, MESSAGE);
    assertEquals(MESSAGE.length(), ByteBuffer.wrap(image).order(ByteOrder.LITTLE_ENDIAN).getInt(text - 4));
    assertLengthRefused(PageKind.REVISIONROOTPAGE, image, text - 4, "commit message");
  }

  @Test
  @DisplayName("a commit message without a character is read back as one")
  void emptyCommitMessage() {
    try (final JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.commit("");
    }
    Databases.clearGlobalCaches();
    try (final JsonNodeReadOnlyTrx reopened = session.beginNodeReadOnlyTrx()) {
      assertEquals("", reopened.getStorageEngineReader().getActualRevisionRootPage().getCommitMessage());
    }
  }

  @Test
  @DisplayName("an impossible length of the user's name is refused")
  void userName() {
    final byte[] image = image(PageKind.REVISIONROOTPAGE, reader.getActualRevisionRootPage());
    assertLengthRefused(PageKind.REVISIONROOTPAGE, image, indexOf(image, "someone") - 4, "string length");
  }

  @Test
  @DisplayName("each length field of a name page is refused by name")
  void namePage() {
    final byte[] image = image(PageKind.NAMEPAGE, reader.getNamePage(reader.getActualRevisionRootPage()));
    final int[] fields = namePageLengths(image);
    final int maxNodeKeys = fields[0];
    final int levels = fields[1];
    final int bitmaps = fields[2];
    final int firstBitmap = fields[3];

    assertLengthRefused(PageKind.NAMEPAGE, image, maxNodeKeys, "maximum node keys");
    assertLengthRefused(PageKind.NAMEPAGE, image, levels, "levels of indirect pages");
    assertLengthRefused(PageKind.NAMEPAGE, image, bitmaps, "live-key bitmaps");
    assertLengthRefused(PageKind.NAMEPAGE, image, firstBitmap, "live-key bitmap");
  }

  /**
   * Where the length fields of a name page stand: maximum node keys, levels, number of live-key
   * bitmaps and, from there on, the size of each bitmap.
   */
  private static int[] namePageLengths(final byte[] image) {
    final BytesIn<?> walk = input(image);
    walk.skip(2);
    PageUtils.createDelegate(walk, SerializationType.DATA);
    final int maxNodeKeys = (int) walk.position();
    walk.skip((long) walk.readInt() * Long.BYTES);
    walk.skip((long) walk.readInt() * (Integer.BYTES + Long.BYTES));
    final int levels = (int) walk.position();
    walk.skip(walk.readInt());
    final int bitmaps = (int) walk.position();
    final int[] fields = new int[3 + walk.readInt()];
    fields[0] = maxNodeKeys;
    fields[1] = levels;
    fields[2] = bitmaps;
    for (int i = 3; i < fields.length; i++) {
      fields[i] = (int) walk.position();
      walk.skip(walk.readInt());
    }
    assertEquals(0, walk.remaining());
    return fields;
  }

  /** The bytes of a live-key bitmap belong to the format of its library, which FMT-246 leaves out. */
  private static boolean touchesABitmap(final int[] lengths, final byte[] image, final int offset) {
    for (int i = 3; i < lengths.length; i++) {
      final int begin = lengths[i] + Integer.BYTES;
      final int end = begin + ByteBuffer.wrap(image).order(ByteOrder.LITTLE_ENDIAN).getInt(lengths[i]);
      if (offset + Integer.BYTES > begin && offset < end) {
        return true;
      }
    }
    return false;
  }

  @Test
  @DisplayName("no four bytes of a metadata page make a reader allocate what the page cannot hold")
  void anyFourBytes() {
    final RevisionRootPage root = reader.getActualRevisionRootPage();
    final List<Page> pages = new ArrayList<>(List.of(root, reader.getNamePage(root), reader.getPathSummaryPage(root)));
    addStored(pages, root.getDeweyIdPageReference(), () -> reader.getDeweyIDPage(root));
    addStored(pages, root.getCASPageReference(), () -> reader.getCASPage(root));
    addStored(pages, root.getPathPageReference(), () -> reader.getPathPage(root));
    addStored(pages, root.getVectorPageReference(), () -> reader.getVectorPage(root));
    assertTrue(pages.size() >= 4, "the store holds metadata pages of several kinds: " + pages.size());
    for (final Page page : pages) {
      final PageKind kind = PageKind.getKind(page.getClass());
      final byte[] image = image(kind, page);
      final int[] lengths = kind == PageKind.NAMEPAGE
          ? namePageLengths(image)
          : new int[0];
      for (int offset = 1; offset <= image.length - Integer.BYTES; offset++) {
        if (touchesABitmap(lengths, image, offset)) {
          continue;
        }
        for (final int value : IMPOSSIBLE) {
          final byte[] changed = with(image, offset, value);
          try {
            kind.deserializePage(session.getResourceConfig(), input(changed), SerializationType.DATA);
          } catch (final NegativeArraySizeException | OutOfMemoryError | StackOverflowError failure) {
            fail(kind + " with " + value + " at byte " + offset, failure);
          } catch (final RuntimeException _) {
            // The page is refused; other tests say how each field names itself.
          }
        }
      }
    }
  }

  private static void addStored(final List<Page> pages, final PageReference reference, final Supplier<Page> read) {
    if (reference.getKey() != Constants.NULL_ID_LONG) {
      pages.add(read.get());
    }
  }

  @Test
  @DisplayName("strings and numbers with an impossible length are refused by both byte sources")
  void stringsAndNumbers() {
    for (final int length : new int[] {Integer.MAX_VALUE, 5, -2}) {
      final byte[] bytes = with(new byte[8], 0, length);
      final var bytesValue = Bytes.wrapForRead(bytes);
      assertThrows(IllegalStateException.class, bytesValue::readBigInteger);
      final var byteArrayBytesIn = new ByteArrayBytesIn(bytes);
      assertThrows(IllegalStateException.class, byteArrayBytesIn::readBigInteger);
      final var bytesValue2 = Bytes.wrapForRead(bytes);
      assertThrows(IllegalStateException.class, bytesValue2::readUtf8);
    }
    // A number has at least one byte.
    final var bytesValue3 = Bytes.wrapForRead(new byte[8]);
    assertThrows(IllegalStateException.class, bytesValue3::readBigInteger);
    final var byteArrayBytesInValue = new ByteArrayBytesIn(new byte[8]);
    assertThrows(IllegalStateException.class, byteArrayBytesInValue::readBigInteger);
    final byte[] exact = with(new byte[8], 0, 4);
    assertEquals(0, Bytes.wrapForRead(exact).readBigInteger().signum());
    assertEquals(0, new ByteArrayBytesIn(exact).readBigInteger().signum());
    assertEquals(4, Bytes.wrapForRead(exact).readUtf8().length());
    // This source keeps the length as a varint: 3 fits behind its byte, 4 does not.
    assertEquals(3, new ByteArrayBytesIn(new byte[] {3, 'a', 'b', 'c'}).readUtf8().length());
    final var byteArrayBytesInValue2 = new ByteArrayBytesIn(new byte[] {4, 'a', 'b', 'c'});
    assertThrows(IllegalStateException.class, byteArrayBytesInValue2::readUtf8);
  }

  private void assertLengthRefused(final PageKind kind, final byte[] image, final int offset, final String named) {
    final int stored = ByteBuffer.wrap(image).order(ByteOrder.LITTLE_ENDIAN).getInt(offset);
    kind.deserializePage(session.getResourceConfig(), input(image), SerializationType.DATA);
    for (final int value : new int[] {Integer.MAX_VALUE, image.length - offset - Integer.BYTES + 1, Integer.MIN_VALUE,
        -7}) {
      assertNotEquals(stored, value, "the case changes the field");
      final var resourceConfig = session.getResourceConfig();
      final var inputValue = input(with(image, offset, value));
      final IllegalStateException refusal = assertThrows(IllegalStateException.class,
          () -> kind.deserializePage(resourceConfig, inputValue, SerializationType.DATA), named + " " + value);
      assertTrue(refusal.getMessage().contains(named), refusal.getMessage());
    }
  }

  private byte[] image(final PageKind kind, final Page page) {
    try (final BytesOut<?> sink = Bytes.elasticHeapByteBuffer()) {
      kind.serializePage(session.getResourceConfig(), sink, page, SerializationType.DATA);
      return sink.toByteArray();
    }
  }

  private static BytesIn<?> input(final byte[] image) {
    final BytesIn<?> input = Bytes.wrapForRead(image);
    input.readByte();
    return input;
  }

  private static byte[] with(final byte[] image, final int offset, final int value) {
    final byte[] changed = image.clone();
    ByteBuffer.wrap(changed).order(ByteOrder.LITTLE_ENDIAN).putInt(offset, value);
    return changed;
  }

  private static int indexOf(final byte[] image, final String text) {
    final byte[] wanted = text.getBytes(StandardCharsets.UTF_8);
    for (int offset = 0; offset <= image.length - wanted.length; offset++) {
      if (ByteBuffer.wrap(image, offset, wanted.length).equals(ByteBuffer.wrap(wanted))) {
        return offset;
      }
    }
    throw new AssertionError(text + " is not in the page");
  }
}
