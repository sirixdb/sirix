/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.function.xml.diff;

import io.brackit.query.atomic.QNm;
import io.sirix.access.trx.node.AbstractResourceSession;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.query.node.XmlDBNode;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * QRY-902: {@code xn:diff} borrows the session of the resource. What the query context reads before
 * and after it stays usable, and the call keeps no transaction open.
 */
@Verifies("QRY-902")
final class XmlDiffSessionTest {

  private static final String DIFF = "xn:diff('replay','resource',1,2)";

  @TempDir
  Path directory;

  private XmlDiffReplay replay;
  private XmlResourceSession session;

  @BeforeEach
  void open() {
    replay = new XmlDiffReplay(directory);
    session = replay.create("resource", "<r><a/></r>");
    try (final XmlNodeTrx writer = session.beginNodeTrx()) {
      writer.moveTo(2);
      writer.insertElementAsRightSibling(new QNm("b"));
      writer.commit();
    }
  }

  @AfterEach
  void close() {
    replay.close();
  }

  private String nameOfFirstChild(final String document) {
    return ((XmlDBNode) replay.query(document)).getFirstChild().getFirstChild().getName().toString();
  }

  @ParameterizedTest
  @ValueSource(strings = {"xn:doc('replay','resource',1)", "xn:doc('replay','resource',2)",
      "xn:open('replay','resource',xs:dateTime('2999-01-01T00:00:00'))"})
  void aDocumentReadBeforeADiffIsReadableAfterIt(final String document) {
    assertEquals("a", nameOfFirstChild(document));
    replay.query(DIFF);
    assertEquals("a", nameOfFirstChild(document));
    replay.query(DIFF);
    assertEquals("a", nameOfFirstChild(document));
  }

  @Test
  void repeatedDiffsAnswerTheSameAndKeepNothingOpen() {
    final String first = replay.diff("resource", 1, 2);
    final int transactions = session.activeTrxCount();
    final int readers = ((AbstractResourceSession<?, ?>) session).activeStorageEngineReaderCount();
    for (int i = 0; i < 20; i++) {
      assertEquals(first, replay.diff("resource", 1, 2));
    }
    assertFalse(session.isClosed());
    assertEquals(0, transactions);
    assertEquals(0, readers);
    assertEquals(0, session.activeTrxCount());
    assertEquals(0, ((AbstractResourceSession<?, ?>) session).activeStorageEngineReaderCount());
  }

  @Test
  void aRefusedDiffLeavesTheSessionUsableAndNothingOpen() {
    assertThrows(RuntimeException.class, () -> replay.diff("resource", 1, 9));
    assertThrows(RuntimeException.class, () -> replay.diff("resource", 9, 1));
    assertEquals(0, session.activeTrxCount());
    assertEquals(0, ((AbstractResourceSession<?, ?>) session).activeStorageEngineReaderCount());
    assertEquals("a", nameOfFirstChild("xn:doc('replay','resource',1)"));
  }

  @Test
  void aWriterOpenDuringADiffCanCommit() {
    try (final XmlNodeTrx writer = session.beginNodeTrx()) {
      writer.moveTo(1);
      writer.setName(new QNm("s"));
      replay.query(DIFF);
      writer.commit();
    }
    assertEquals(3, session.getMostRecentRevisionNumber());
  }
}
