/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */

package io.sirix.node.xml;

import io.brackit.query.atomic.QNm;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.Database;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.counts.CountModel;
import io.sirix.node.Bytes;
import io.sirix.node.BytesIn;
import io.sirix.node.BytesOut;
import io.sirix.node.NodeKind;
import io.sirix.settings.Fixed;
import net.openhft.hashing.LongHashFunction;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-501 for the stream image of a processing instruction: the singleton reader
 * {@link PINode#readFrom} and the writer {@code NodeKind.PROCESSING_INSTRUCTION.serialize} are the
 * two halves of one format, so the reader has to consume exactly the fields the writer wrote, under
 * every legal pair of {@code descendantCounts} and {@code hashKind}.
 *
 * <p>
 * A processing instruction is a leaf: its image carries neither a node hash nor a descendant count.
 * The reader is held to that by position rather than by inspection — two records are written one
 * after the other into one sink and read back through one reused reader, so a reader that takes a
 * field too many or too few is caught on the first record's end position and again on the second
 * record's fields.
 *
 * <p>
 * {@code hashKind} ROLLING without counts is refused by CONF-110, so the grid of the two settings
 * has three legal cells.
 *
 * <p>
 * That image is what a slot filed under the raw-record sentinel kind holds, and such a slot is read
 * through this reader instead of being bound to its page.
 * {@link #aLargeProcessingInstructionSurvivesAReopen()} reaches one through the public API.
 */
final class PISingletonReaderTest {

  private static final LongHashFunction HASH_FUNCTION = LongHashFunction.xx3();

  private static final long NULL_KEY = Fixed.NULL_NODE_KEY.getStandardProperty();

  /** The first record: a processing instruction between two siblings. */
  private static final long FIRST_KEY = 99L;

  /** The second record: different in every field, so a desynced reader cannot pass by accident. */
  private static final long SECOND_KEY = 1002L;

  private static final byte[] FIRST_VALUE = "version=\"1.0\"".getBytes(StandardCharsets.UTF_8);

  /** An empty content is legal and makes the payload-length field of the second record zero. */
  private static final byte[] SECOND_VALUE = new byte[0];

  /** A processing instruction is a leaf, so its child-count field is zero in both records. */
  private static final long CHILD_COUNT = 0L;

  /**
   * A content that makes the record be stored generically. The node factory reserves
   * {@code 64 + content.length} heap bytes for the flyweight write, so from a content of 960 bytes on
   * the record passes the 1023-byte per-record cap and is built as a plain node instead, which the
   * commit writes with the record persister into a slot of the raw-record sentinel kind. The generic
   * image is the content plus 19 bytes, so from 1005 bytes on the record moves to an overflow page,
   * which is read through the persister rather than through this reader.
   */
  private static final String LARGE_CONTENT = "c".repeat(980);

  @TempDir
  Path temporary;

  @ParameterizedTest(name = "counts={0} hashes={1}")
  @CsvSource({"true,NONE", "false,NONE", "true,ROLLING"})
  @DisplayName("FMT-501: the singleton reader of a processing instruction consumes exactly the written image")
  void theReaderConsumesExactlyTheWrittenImage(final boolean counts, final HashType hashKind) {
    final ResourceConfiguration config =
        new ResourceConfiguration.Builder("resource").hashKind(hashKind).descendantCounts(counts).build();
    final PINode first = new PINode(FIRST_KEY, 13L, 2, 3, 100L, 98L, NULL_KEY, NULL_KEY, CHILD_COUNT, 0L, 0L, 5L, 14,
        15, 13, FIRST_VALUE, false, HASH_FUNCTION, (byte[]) null, new QNm("first"));
    final PINode second = new PINode(SECOND_KEY, 1000L, 3, 4, NULL_KEY, 1001L, NULL_KEY, NULL_KEY, CHILD_COUNT, 0L, 0L,
        7L, -1, 31, -1, SECOND_VALUE, false, HASH_FUNCTION, (byte[]) null, new QNm("second"));
    // A hash a caller set on the record: the image has no field for it, so no reader may consume one.
    first.setHash(0x1122334455667788L);
    second.setHash(0x0102030405060708L);

    final BytesOut<?> sink = Bytes.elasticOffHeapByteBuffer();
    NodeKind.PROCESSING_INSTRUCTION.serialize(sink, first, config);
    final long firstEnd = sink.writePosition();
    NodeKind.PROCESSING_INSTRUCTION.serialize(sink, second, config);
    final long secondEnd = sink.writePosition();

    final PINode reused = new PINode(0L, HASH_FUNCTION);
    final BytesIn<?> source = sink.asBytesIn();

    reused.readFrom(source, FIRST_KEY, null, HASH_FUNCTION, config);
    check(reused, FIRST_KEY, 13L, 100L, 98L, 5L, 14, 15, 13, 2, 3, CHILD_COUNT, FIRST_VALUE, "the first record");
    assertEquals(firstEnd, source.position(), "the reader consumed exactly the first record");

    reused.readFrom(source, SECOND_KEY, null, HASH_FUNCTION, config);
    check(reused, SECOND_KEY, 1000L, NULL_KEY, 1001L, 7L, -1, 31, -1, 3, 4, CHILD_COUNT, SECOND_VALUE,
        "the second record");
    assertEquals(secondEnd, source.position(), "the reader consumed exactly the second record");
  }

  /**
   * Through the public API: a processing instruction too large for the flyweight form is stored
   * generically, and a cursor move onto it goes through {@link PINode#readFrom}
   * ({@code moveToFirstChild} to {@code AbstractNodeReadOnlyTrx.moveTo} to {@code moveToSingleton} to
   * {@code populateSingleton}), so the record reads back unchanged only if that reader matches the
   * writer.
   */
  @Test
  @DisplayName("FMT-501: a large processing instruction reads back unchanged after a cold reopen")
  void aLargeProcessingInstructionSurvivesAReopen() throws Exception {
    final CountModel model = CountModel.XML;
    final Path database =
        model.create(Files.createDirectories(temporary.resolve("db")), CountModel.Settings.COUNTS_ROLLING);

    try (final Database<?> db = model.open(database);
        final ResourceSession<?, ?> session = model.session(db);
        final NodeTrx writer = session.beginNodeTrx()) {
      final XmlNodeTrx xmlWriter = (XmlNodeTrx) writer;
      xmlWriter.insertElementAsFirstChild(new QNm("r"));
      xmlWriter.insertPIAsFirstChild("t", LARGE_CONTENT);
      xmlWriter.commit();
    }

    Databases.clearGlobalCaches();
    try (final Database<?> db = model.open(database);
        final ResourceSession<?, ?> session = model.session(db);
        final NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
      final XmlNodeReadOnlyTrx xmlReader = (XmlNodeReadOnlyTrx) reader;
      xmlReader.moveToDocumentRoot();
      assertTrue(xmlReader.moveToFirstChild(), "the root element");
      assertTrue(xmlReader.moveToFirstChild(), "the processing instruction");
      assertEquals(NodeKind.PROCESSING_INSTRUCTION, xmlReader.getKind(), "kind");
      assertEquals("t", xmlReader.getName().getLocalName(), "target");
      assertEquals(LARGE_CONTENT, xmlReader.getValue(), "content");
      assertEquals(0L, xmlReader.getDescendantCount(), "a processing instruction is a leaf");
    }
  }

  @SuppressWarnings("java:S107")
  private static void check(final PINode node, final long nodeKey, final long parentKey, final long rightSiblingKey,
      final long leftSiblingKey, final long pathNodeKey, final int prefixKey, final int localNameKey, final int uriKey,
      final int previousRevision, final int lastModifiedRevision, final long childCount, final byte[] value,
      final String context) {
    assertEquals(nodeKey, node.getNodeKey(), context + ": nodeKey");
    assertEquals(parentKey, node.getParentKey(), context + ": parentKey");
    assertEquals(rightSiblingKey, node.getRightSiblingKey(), context + ": rightSiblingKey");
    assertEquals(leftSiblingKey, node.getLeftSiblingKey(), context + ": leftSiblingKey");
    assertEquals(NULL_KEY, node.getFirstChildKey(), context + ": firstChildKey");
    assertEquals(NULL_KEY, node.getLastChildKey(), context + ": lastChildKey");
    assertEquals(pathNodeKey, node.getPathNodeKey(), context + ": pathNodeKey");
    assertEquals(prefixKey, node.getPrefixKey(), context + ": prefixKey");
    assertEquals(localNameKey, node.getLocalNameKey(), context + ": localNameKey");
    assertEquals(uriKey, node.getURIKey(), context + ": uriKey");
    assertEquals(previousRevision, node.getPreviousRevisionNumber(), context + ": previousRevisionNumber");
    assertEquals(lastModifiedRevision, node.getLastModifiedRevisionNumber(), context + ": lastModifiedRevisionNumber");
    assertEquals(childCount, node.getChildCount(), context + ": childCount");
    assertEquals(0L, node.getDescendantCount(), context + ": a processing instruction is a leaf");
    assertFalse(node.isCompressed(), context + ": isCompressed");
    assertArrayEquals(value, node.getRawValue(), context + ": value");
  }
}
