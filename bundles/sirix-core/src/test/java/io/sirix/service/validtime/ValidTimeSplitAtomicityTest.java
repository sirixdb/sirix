package io.sirix.service.validtime;

import static io.sirix.service.validtime.JsonSplitExample.expand;
import static io.sirix.service.validtime.JsonSplitExample.portion;
import static io.sirix.service.validtime.JsonSplitExample.setCity;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.brackit.query.jdm.Type;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.access.trx.node.HashType;
import io.sirix.access.trx.node.json.InternalJsonNodeTrx;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.WritePrecondition;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.exception.SirixPreconditionFailedException;
import io.sirix.exception.SirixUsageException;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

/**
 * One call is one revision or nothing: faults inside the batch, refusals, pending changes,
 * conflicts.
 */
final class ValidTimeSplitAtomicityTest {
  private static final String R1 = "{'id':'r1','validFrom':'Jan','validTo':'Jul','city':'Berlin'}";
  private static final String R2 = "{'id':'r2','city':'Berlin','validFrom':'Jan','validTo':null}";
  private static final String R3 = "{'id':'r3','validTo':'Jul','city':'Berlin'}";
  private static final String THREE = "[" + R1 + "," + R2 + "," + R3 + "]";
  private static final long[] KEYS = {2, 7, 12};

  @TempDir
  Path directory;

  /** Not a runtime exception: the guard has to hold for every kind of failure. */
  private static final class InjectedError extends Error {
    private static final long serialVersionUID = 1;
  }

  /** A writer that fails after its {@code failing}-th change of the document. */
  private static final class FaultyWriter {
    private final JsonNodeTrx wtx;
    private final int failing;
    private final boolean before;
    private int changes;

    FaultyWriter(final JsonNodeTrx wtx, final int failing, final boolean before) {
      this.wtx = wtx;
      this.failing = failing;
      this.before = before;
    }

    InternalJsonNodeTrx proxy() {
      return (InternalJsonNodeTrx) Proxy.newProxyInstance(getClass().getClassLoader(),
          new Class<?>[] {InternalJsonNodeTrx.class}, (ignored, method, arguments) -> {
            final String name = method.getName();
            final boolean isChange = name.startsWith("copySubtree") || name.startsWith("insert")
                || name.startsWith("replace") || name.startsWith("set") || name.equals("remove");
            if (isChange && ++changes == failing && before) {
              throw new InjectedError();
            }
            final Object result;
            try {
              result = method.invoke(wtx, arguments);
            } catch (final InvocationTargetException failure) {
              throw failure.getCause();
            }
            if (isChange && changes == failing) {
              throw new InjectedError();
            }
            return result;
          });
    }
  }

  private static <T> T proxy(final Class<T> type, final InvocationHandler handler) {
    return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, handler));
  }

  private JsonRecords store() {
    return new JsonRecords(directory.resolve("database"), expand(THREE), builder -> builder.hashType(HashType.ROLLING));
  }

  private static ValidTimeSplitResult split(final JsonNodeTrx wtx, final boolean isUpdate) {
    return isUpdate
        ? ValidTimeSplit.update(wtx, KEYS, 0, 3, portion("Mar", "Jun"), setCity("Munich"))
        : ValidTimeSplit.delete(wtx, KEYS, 0, 3, portion("Mar", "Jun"));
  }

  private static void assertNothingHappened(final JsonRecords records) {
    assertEquals(1, records.session.getMostRecentRevisionNumber());
    try (JsonNodeReadOnlyTrx rtx = records.session.beginNodeReadOnlyTrx()) {
      assertEquals(expand(THREE), StoredJson.read(rtx, 1).toString());
    }
  }

  // Failures after the first change

  @ParameterizedTest
  @CsvSource({"true,false", "true,true", "false,false", "false,true"})
  @Verifies("VTP-403")
  @Verifies("VTP-401")
  void aFailureAtAnyChangeOfTheBatchLeavesNothingButARollback(final boolean isUpdate, final boolean before) {
    try (JsonRecords records = store()) {
      final FaultyWriter counting = new FaultyWriter(records.wtx, -1, before);
      split(counting.proxy(), isUpdate);
      records.wtx.rollback();
      // Three records with two copies and two edges each, and a removal or a patch with two edges.
      assertEquals(isUpdate
          ? 21
          : 15, counting.changes);
      for (int failing = 1; failing <= counting.changes; failing++) {
        final InternalJsonNodeTrx faulty = new FaultyWriter(records.wtx, failing, before).proxy();
        assertThrows(InjectedError.class, () -> split(faulty, isUpdate));
        assertRollbackOnly(records.wtx);
        assertNothingHappened(records);
        records.wtx.rollback();
        assertNothingHappened(records);
        assertEquals(expand(THREE), StoredJson.read(records.wtx, 1).toString());
      }
      // The writer works again, and the first keys it gives are the ones of a writer that never failed.
      assertEquals(16, split(records.wtx, isUpdate).getRecords().getFirst().getPieces().getFirst().getNodeKey());
      records.wtx.commit();
      assertEquals(2, records.session.getMostRecentRevisionNumber());
    }
  }

  private static void assertRollbackOnly(final JsonNodeTrx wtx) {
    assertTrue(
        String.valueOf(assertThrows(SirixUsageException.class, wtx::commit).getMessage()).contains("rollback-only"));
    assertThrows(SirixUsageException.class, () -> wtx.commit("a message"));
    wtx.moveTo(1);
    assertThrows(SirixUsageException.class, wtx::insertObjectAsFirstChild);
    assertThrows(SirixUsageException.class, () -> split(wtx, true));
  }

  /** The last record has no such member, so that two records are split already. */
  @Test
  @Verifies("VTP-403")
  @Verifies("VTP-203")
  void aPatchThatDoesNotApplyLeavesNothingButARollback() {
    try (JsonRecords records = store()) {
      final ValidTimeSplitPatch patch =
          ValidTimeSplitPatch.forJson("[{\"op\":\"replace\",\"path\":\"/validity\",\"value\":1}]");
      final ValidTimeSplitPatch onlyInTwo =
          ValidTimeSplitPatch.forJson("[{\"op\":\"test\",\"path\":\"/id\",\"value\":\"r1\"}]");
      for (final ValidTimeSplitPatch each : new ValidTimeSplitPatch[] {patch, onlyInTwo}) {
        final ValidTimeSplitException refusal = assertThrows(ValidTimeSplitException.class,
            () -> ValidTimeSplit.update(records.wtx, KEYS, 0, 3, portion("Mar", "Jun"), each));
        assertEquals(ValidTimeSplitError.VTP0007, refusal.getCode());
        assertTrue(String.valueOf(refusal.getMessage())
                         .contains("node key " + (each == patch
                             ? 2
                             : 7)));
        assertRollbackOnly(records.wtx);
        records.wtx.rollback();
        assertNothingHappened(records);
      }
      assertDoesNotThrow(() -> split(records.wtx, true));
    }
  }

  @Test
  @Verifies("VTP-403")
  void closingTheWriterAfterAFailureLeavesTheRevisionToTheNextWriter() {
    try (JsonRecords records = store()) {
      assertThrows(InjectedError.class, () -> split(new FaultyWriter(records.wtx, 9, false).proxy(), true));
      records.wtx.rollback();
      records.wtx.close();
      try (JsonNodeTrx next = records.session.beginNodeTrx()) {
        assertEquals(expand(THREE), StoredJson.read(next, 1).toString());
        assertEquals(6, split(next, true).getCreated());
        next.commit();
      }
      try (JsonNodeReadOnlyTrx rtx = records.session.beginNodeReadOnlyTrx()) {
        assertEquals(2, rtx.getRevisionNumber());
        assertEquals(9, StoredJson.childKeys(rtx, 1).size());
      }
      records.reopenWriter();
    }
  }

  // One revision

  @Test
  @Verifies("VTP-401")
  void allRecordsBecomeVisibleTogetherInOneRevision() {
    try (JsonRecords records = store()) {
      split(records.wtx, true);
      assertNothingHappened(records);
      records.wtx.commit();
      assertEquals(2, records.session.getMostRecentRevisionNumber());
    }
  }

  @Test
  @Verifies("VTP-401")
  void aSplitThatAffectsNothingLeavesNothingToCommit() {
    try (JsonRecords records = store()) {
      final long mutations = records.wtx.getMutationSequence();
      ValidTimeSplit.delete(records.wtx, new long[] {2, 12}, 0, 2, portion("Jul", null));
      assertEquals(mutations, records.wtx.getMutationSequence());
      assertEquals(6, split(records.wtx, true).getCreated()); // still without a pending change
    }
  }

  @Test
  @Verifies("VTP-502")
  void aSplitThatAffectsNothingOpensNoReader() {
    try (JsonRecords records = store()) {
      final AtomicInteger readers = new AtomicInteger();
      final JsonResourceSession session = proxy(JsonResourceSession.class, (ignored, method, arguments) -> {
        if (method.getName().equals("beginNodeReadOnlyTrx")) {
          readers.incrementAndGet();
        }
        return method.invoke(records.wtx.getResourceSession(), arguments);
      });
      final InternalJsonNodeTrx writer = proxy(InternalJsonNodeTrx.class,
          (ignored, method, arguments) -> method.getName().equals("getResourceSession")
              ? session
              : method.invoke(records.wtx, arguments));
      ValidTimeSplit.delete(writer, new long[] {2, 12}, 0, 2, portion("Jul", null));
      assertEquals(0, readers.get());
      ValidTimeSplit.delete(writer, KEYS, 0, 3, portion("Mar", "Jun"));
      assertTrue(readers.get() > 0, "the counter is live");
    }
  }

  /** A writer that commits after every second change, or as often as a timer can. */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  @Verifies("VTP-401")
  void anAutomaticCommitDoesNotCutTheCall(final boolean isCounted) throws InterruptedException {
    try (JsonRecords records = store()) {
      records.wtx.close();
      try (JsonNodeTrx wtx = isCounted
          ? records.session.beginNodeTrx(2)
          : records.session.beginNodeTrx(1, TimeUnit.MILLISECONDS)) {
        final InternalJsonNodeTrx slow = slow(wtx);
        final ValidTimeSplitResult result = split(slow, true);
        assertEquals(6, result.getCreated());
        assertFalse(result.isCommitted());
        // Whatever published it, revision 1 is followed by the complete result.
        if (wtx.getRevisionNumber() == 2) {
          wtx.commit();
        }
        try (JsonNodeReadOnlyTrx rtx = records.session.beginNodeReadOnlyTrx(2)) {
          assertEquals(9, StoredJson.childKeys(rtx, 1).size());
          assertFalse(StoredJson.read(rtx, 1).toString().contains("\"validTo\":null,\"validFrom\""));
          assertEquals(3, StoredJson.read(rtx, 1).toString().split("Munich", -1).length - 1);
        }
        wtx.rollback();
      }
      records.reopenWriter();
    }
  }

  /** Gives a timer the time to run between any two changes, and fails if it published something. */
  private static InternalJsonNodeTrx slow(final JsonNodeTrx wtx) {
    return (InternalJsonNodeTrx) Proxy.newProxyInstance(ValidTimeSplitAtomicityTest.class.getClassLoader(),
        new Class<?>[] {InternalJsonNodeTrx.class}, (ignored, method, arguments) -> {
          if (method.getName().startsWith("copySubtree") || method.getName().startsWith("replace")) {
            TimeUnit.MILLISECONDS.sleep(3);
            assertEquals(1, wtx.getResourceSession().getMostRecentRevisionNumber());
          }
          try {
            return method.invoke(wtx, arguments);
          } catch (final InvocationTargetException failure) {
            throw failure.getCause();
          }
        });
  }

  // Pending changes

  @Test
  @Verifies("VTP-401")
  void aWriterWithAPendingChangeIsRefusedAndKeepsIt() {
    try (JsonRecords records = store()) {
      final JsonNodeTrx wtx = records.wtx;
      assertPending(records, writer -> {
        writer.moveTo(6);
        writer.replaceObjectRecordValue(new StringValue("Hamburg"));
      });
      assertPending(records, writer -> {
        writer.moveTo(12);
        writer.remove();
      });
      assertPending(records, writer -> split(writer, false));
      assertPending(records,
          writer -> writer.getResourceSession()
                          .getWtxIndexController(writer.getRevisionNumber())
                          .createIndexes(
                              Set.of(IndexDefs.createCASIdxDef(false, Type.STR, Set.of(), 0, IndexDef.DbType.JSON)),
                              writer));
      assertPending(records, writer -> writer.revertTo(1));
      // After a commit the same writer can go on.
      split(wtx, true);
      assertEquals(ValidTimeSplitError.VTP0008,
          assertThrows(ValidTimeSplitException.class, () -> split(wtx, true)).getCode());
      wtx.commit();
      assertEquals(2, ValidTimeSplit.delete(wtx, new long[] {2}, 0, 1, portion("Apr", "May")).getBaseRevision());
      wtx.commit();
      assertEquals(3, records.session.getMostRecentRevisionNumber());
      wtx.revertTo(1);
      wtx.commit();
      assertEquals(4, split(wtx, false).getBaseRevision());
    }
  }

  /** A pipelined commit hardens in the background while the writer already has its next revision. */
  @ParameterizedTest
  @EnumSource(value = AfterCommitState.class, names = "CLOSE", mode = EnumSource.Mode.EXCLUDE)
  @Verifies("VTP-401")
  void everyWriterThatStaysOpenCanSplitAgainAfterItsCommit(final AfterCommitState afterCommit) {
    try (JsonRecords records = store()) {
      records.wtx.close();
      try (JsonNodeTrx wtx = records.session.beginNodeTrx(afterCommit)) {
        assertEquals(1, split(wtx, true).getBaseRevision());
        assertThrows(ValidTimeSplitException.class, () -> split(wtx, true));
        wtx.commit();
        final ValidTimeSplitResult second = ValidTimeSplit.delete(wtx, new long[] {2}, 0, 1, portion("Apr", "May"));
        assertEquals(2, second.getBaseRevision());
        assertEquals(3, second.getRevision());
        wtx.commit();
      }
      assertEquals(3, records.session.getMostRecentRevisionNumber());
      records.reopenWriter();
      assertEquals(10, StoredJson.childKeys(records.wtx, 1).size());
    }
  }

  /** Such a writer hands its pages over every few changes without publishing a revision. */
  @Test
  @Verifies("VTP-401")
  void aChangeIsStillPendingAfterItsPagesWereWritten() {
    try (JsonRecords records = store()) {
      records.wtx.close();
      try (JsonNodeTrx wtx = records.session.beginNodeTrx(3, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH)) {
        for (int change = 1; change <= 12; change++) {
          wtx.moveTo(1);
          wtx.insertObjectAsFirstChild();
          assertEquals(ValidTimeSplitError.VTP0008,
              assertThrows(ValidTimeSplitException.class, () -> split(wtx, true)).getCode());
        }
        assertEquals(1, records.session.getMostRecentRevisionNumber());
        wtx.commit();
        assertEquals(6, split(wtx, true).getCreated());
        wtx.rollback();
      }
      records.reopenWriter();
    }
  }

  private static void assertPending(final JsonRecords records, final Consumer<JsonNodeTrx> change) {
    change.accept(records.wtx);
    final long mutations = records.wtx.getMutationSequence();
    final String pending = StoredJson.read(records.wtx, 1).toString();
    assertEquals(ValidTimeSplitError.VTP0008,
        assertThrows(ValidTimeSplitException.class, () -> split(records.wtx, true)).getCode());
    assertEquals(mutations, records.wtx.getMutationSequence());
    assertEquals(pending, StoredJson.read(records.wtx, 1).toString());
    records.wtx.moveTo(1);
    assertDoesNotThrow(records.wtx::insertObjectAsFirstChild); // it is not rollback-only
    records.wtx.rollback();
    split(records.wtx, true); // after a rollback nothing is pending
    records.wtx.rollback();
  }

  @Test
  @Verifies("VTP-603")
  void aWriterThatIsGoneIsNotUsed() {
    try (JsonRecords records = store()) {
      records.wtx.close();
      assertThrows(IllegalStateException.class, () -> split(records.wtx, true));
      records.reopenWriter();
    }
  }

  // Concurrent changes

  @Test
  @Verifies("VTP-402")
  void aChangeToASelectedRecordIsFoundByTheConditionalCheckAndAnUnrelatedOneIsNot() {
    try (JsonRecords records =
        new JsonRecords(directory.resolve("database"), expand("[" + R1 + "," + R2 + "," + R3 + ",0,{'other':0}]"))) {
      final int read = 1;
      final long incarnation = records.session.getResourceConfig().getIncarnationId();
      records.wtx.moveTo(StoredJson.key(records.wtx, 1, "/4/other"));
      records.wtx.setNumberValue(1);
      records.wtx.commit();
      check(records.wtx, incarnation, read);

      records.wtx.moveTo(6);
      records.wtx.setStringValue("Hamburg");
      records.wtx.commit();
      assertThrows(SirixPreconditionFailedException.class, () -> check(records.wtx, incarnation, read));
      assertEquals(3, records.session.getMostRecentRevisionNumber());

      // The check leaves the writer clean, whether it passed or not.
      check(records.wtx, incarnation, 3);
      assertEquals(6, split(records.wtx, true).getCreated());
      records.wtx.commit();
      assertEquals(4, records.session.getMostRecentRevisionNumber());
    }
  }

  private static void check(final JsonNodeTrx wtx, final long incarnation, final int revision) {
    for (final long record : KEYS) {
      wtx.checkPrecondition(WritePrecondition.subtreeUnchanged(incarnation, revision, record));
    }
  }

  // The cursor

  @Test
  void theCursorReturnsToItsNodeOrToTheDocumentRoot() {
    try (JsonRecords records = store()) {
      records.wtx.moveTo(6);
      split(records.wtx, true);
      assertEquals(6, records.wtx.getNodeKey());
      records.wtx.rollback();
      records.wtx.moveTo(6);
      assertSame(ValidTimeSplitResult.Operation.DELETE, split(records.wtx, false).getOperation());
      assertEquals(0, records.wtx.getNodeKey());
    }
  }
}
