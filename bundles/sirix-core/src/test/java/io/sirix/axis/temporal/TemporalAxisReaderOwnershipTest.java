package io.sirix.axis.temporal;

import io.sirix.JsonTestHelper;
import io.sirix.access.trx.node.AbstractResourceSession;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.axis.AbstractTemporalAxis;
import io.sirix.axis.IncludeSelf;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;

/**
 * QRY-804 for the axes that answer one reader per revision: a reader they hand out stays open, one
 * of a revision without the node, or that cannot be moved to it, is closed again.
 */
final class TemporalAxisReaderOwnershipTest {

  /** The axes, started at a node that revision 2 alone holds, or at one that every revision holds. */
  enum Navigation {
    FIRST, PREVIOUS, NEXT, LAST, PAST, FUTURE, ALL_TIMES;

    AbstractTemporalAxis<JsonNodeReadOnlyTrx, JsonNodeTrx> from(final JsonResourceSession session,
        final JsonNodeReadOnlyTrx start) {
      return switch (this) {
        case FIRST -> new FirstAxis<>(session, start);
        case PREVIOUS -> new PreviousAxis<>(session, start);
        case NEXT -> new NextAxis<>(session, start);
        case LAST -> new LastAxis<>(session, start);
        case PAST -> new PastAxis<>(session, start, IncludeSelf.NO);
        case FUTURE -> new FutureAxis<>(session, start, IncludeSelf.NO);
        case ALL_TIMES -> new AllTimeAxis<>(session, start);
      };
    }
  }

  private JsonResourceSession session;
  private JsonNodeReadOnlyTrx start;
  private long arrayKey;
  private long passingKey;

  /** Revision 1 is {@code [1]}, revision 2 {@code [2,1]} and revision 3 {@code [1]} again. */
  @BeforeEach
  void createRevisions() {
    JsonTestHelper.deleteEverything();
    session =
        JsonTestHelper.getDatabase(JsonTestHelper.PATHS.PATH1.getFile()).beginResourceSession(JsonTestHelper.RESOURCE);
    try (JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[1]"), JsonNodeTrx.Commit.NO);
      writer.commit();
      writer.moveToDocumentRoot();
      writer.moveToFirstChild();
      arrayKey = writer.getNodeKey();
      writer.insertNumberValueAsFirstChild(2);
      passingKey = writer.getNodeKey();
      writer.commit();
      writer.moveTo(passingKey);
      writer.remove();
      writer.commit();
    }
    start = session.beginNodeReadOnlyTrx(2);
  }

  @AfterEach
  void closeEverything() {
    JsonTestHelper.closeEverything();
  }

  private int storageReaders() {
    return ((AbstractResourceSession<?, ?>) session).activeStorageEngineReaderCount();
  }

  @ParameterizedTest
  @EnumSource(Navigation.class)
  @Verifies("QRY-804")
  void aRevisionWithoutTheNodeLeavesNoReader(final Navigation navigation) {
    assertTrue(start.moveTo(passingKey));
    final int transactions = session.activeTrxCount();
    final int storageReaders = storageReaders();
    final var axis = navigation.from(session, start);
    int handedOut = 0;
    while (axis.hasNext()) {
      assertEquals(2, axis.next().getRevisionNumber());
      handedOut++;
    }
    assertEquals(navigation == Navigation.ALL_TIMES
        ? 1
        : 0, handedOut);
    assertEquals(transactions + handedOut, session.activeTrxCount());
    assertEquals(storageReaders + handedOut, storageReaders());
  }

  @ParameterizedTest
  @CsvSource({"FIRST,1", "PREVIOUS,1", "NEXT,3", "LAST,3", "PAST,1", "FUTURE,3", "ALL_TIMES,1 2 3"})
  @Verifies("QRY-804")
  void aReaderOnTheNodeIsHandedOutOpen(final Navigation navigation, final String revisions) {
    assertTrue(start.moveTo(arrayKey));
    final int transactions = session.activeTrxCount();
    final var axis = navigation.from(session, start);
    final List<String> answered = new ArrayList<>();
    while (axis.hasNext()) {
      final JsonNodeReadOnlyTrx reader = axis.next();
      assertFalse(reader.isClosed());
      assertEquals(arrayKey, reader.getNodeKey());
      answered.add(Integer.toString(reader.getRevisionNumber()));
    }
    assertEquals(revisions, String.join(" ", answered));
    assertEquals(transactions + answered.size(), session.activeTrxCount());
  }

  @ParameterizedTest
  @EnumSource(Navigation.class)
  @Verifies("QRY-804")
  void aReaderThatCannotBeMovedIsClosed(final Navigation navigation) {
    assertTrue(start.moveTo(arrayKey));
    final IllegalStateException unreadable = new IllegalStateException("unreadable node");
    final IllegalStateException unclosable = new IllegalStateException("the close reports an error, too");
    final JsonResourceSession failing = mock(JsonResourceSession.class, delegatesTo(session));
    doAnswer(begin -> {
      final JsonNodeReadOnlyTrx opened = session.beginNodeReadOnlyTrx(begin.<Integer>getArgument(0));
      final JsonNodeReadOnlyTrx reader = mock(JsonNodeReadOnlyTrx.class, delegatesTo(opened));
      doThrow(unreadable).when(reader).moveTo(anyLong());
      doAnswer(close -> {
        opened.close();
        throw unclosable;
      }).when(reader).close();
      return reader;
    }).when(failing).beginNodeReadOnlyTrx(anyInt());
    final int transactions = session.activeTrxCount();
    final int storageReaders = storageReaders();

    assertSame(unreadable, assertThrows(IllegalStateException.class, navigation.from(failing, start)::hasNext));

    assertArrayEquals(new Throwable[] {unclosable}, unreadable.getSuppressed());
    assertEquals(transactions, session.activeTrxCount());
    assertEquals(storageReaders, storageReaders());
  }
}
