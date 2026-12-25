package io.sirix.service.validtime;

import static io.sirix.service.validtime.JsonSplitExample.portion;
import static io.sirix.service.validtime.XmlRecords.expand;
import static io.sirix.service.validtime.XmlRecords.setCity;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.brackit.query.atomic.QNm;
import io.sirix.access.trx.node.HashType;
import io.sirix.access.trx.node.xml.InternalXmlNodeTrx;
import io.sirix.api.WritePrecondition;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.exception.SirixPreconditionFailedException;
import io.sirix.exception.SirixUsageException;
import io.sirix.index.XmlIndexOracle;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

/**
 * One call on XML records is one revision or nothing: faults inside the batch, refusals, pending
 * changes, conflicts.
 */
final class XmlValidTimeSplitAtomicityTest {
  /** The records have the node keys 2, 7 and 11, and the first new one is 15. */
  private static final String THREE = "<r><c validFrom='Jan' validTo='Jul'><city>Berlin</city></c>"
      + "<c validFrom='Jan'><city>Berlin</city></c><c validTo='Jul'><city>Berlin</city></c></r>";
  /**
   * The same with bounds as child elements; the keys are 2, 9 and 14, and the first new one is 19.
   */
  private static final String THREE_WITH_ELEMENTS =
      "<r><c><validFrom>Jan</validFrom><validTo>Jul</validTo><city>Berlin</city></c>"
          + "<c><validFrom>Jan</validFrom><city>Berlin</city></c><c><city>Berlin</city><validTo>Jul</validTo></c></r>";

  @TempDir
  Path directory;

  /** Not a runtime exception: the guard has to hold for every kind of failure. */
  private static final class InjectedError extends Error {
    private static final long serialVersionUID = 1;
  }

  private static InternalXmlNodeTrx proxy(final InvocationHandler handler) {
    return (InternalXmlNodeTrx) Proxy.newProxyInstance(XmlValidTimeSplitAtomicityTest.class.getClassLoader(),
        new Class<?>[] {InternalXmlNodeTrx.class}, (proxy, method, arguments) -> {
          try {
            return handler.invoke(proxy, method, arguments);
          } catch (final InvocationTargetException failure) {
            throw failure.getCause();
          }
        });
  }

  private static boolean isChange(final String method) {
    return method.startsWith("copySubtree") || method.startsWith("insert") || method.startsWith("set")
        || method.equals("remove");
  }

  /** A writer that fails at its {@code failing}-th change of the document, and counts them. */
  private static InternalXmlNodeTrx faulty(final XmlNodeTrx wtx, final AtomicInteger changes, final int failing,
      final boolean before) {
    return proxy((ignored, method, arguments) -> {
      final boolean isFailing = isChange(method.getName()) && changes.incrementAndGet() == failing;
      if (isFailing && before) {
        throw new InjectedError();
      }
      final Object result = method.invoke(wtx, arguments);
      if (isFailing) {
        throw new InjectedError();
      }
      return result;
    });
  }

  private XmlRecords store(final boolean attributes) {
    return new XmlRecords(directory.resolve("database"), attributes
        ? THREE
        : THREE_WITH_ELEMENTS,
        builder -> (attributes
            ? builder
            : builder.validTimePaths("validFrom", "validTo")).hashType(HashType.ROLLING));
  }

  private static long[] keys(final XmlRecords records) {
    return StoredXml.read(records.wtx, 1).contains("<validFrom>")
        ? new long[] {2, 9, 14}
        : new long[] {2, 7, 11};
  }

  private static ValidTimeSplitResult split(final XmlNodeTrx wtx, final long[] keys, final boolean isUpdate) {
    return isUpdate
        ? ValidTimeSplit.update(wtx, keys, 0, 3, portion("Mar", "Jun"), setCity("Munich"))
        : ValidTimeSplit.delete(wtx, keys, 0, 3, portion("Mar", "Jun"));
  }

  private static void assertNothingHappened(final XmlRecords records, final String document) {
    assertEquals(1, records.session.getMostRecentRevisionNumber());
    try (XmlNodeReadOnlyTrx rtx = records.session.beginNodeReadOnlyTrx()) {
      assertEquals(expand(document), StoredXml.read(rtx, 1));
    }
  }

  private static void assertRollbackOnly(final XmlNodeTrx wtx, final long[] keys) {
    assertTrue(
        String.valueOf(assertThrows(SirixUsageException.class, wtx::commit).getMessage()).contains("rollback-only"));
    assertThrows(SirixUsageException.class, () -> wtx.commit("a message"));
    wtx.moveTo(1);
    assertThrows(SirixUsageException.class, () -> wtx.insertElementAsFirstChild(new QNm("x")));
    assertThrows(SirixUsageException.class, () -> split(wtx, keys, true));
  }

  // Failures after the first change

  @ParameterizedTest
  @CsvSource({"true,true,false", "true,true,true", "true,false,false", "true,false,true", "false,true,false",
      "false,true,true", "false,false,false", "false,false,true"})
  @Verifies("VTP-403")
  @Verifies("VTP-401")
  void aFailureAtAnyChangeOfTheBatchLeavesNothingButARollback(final boolean attributes, final boolean isUpdate,
      final boolean before) {
    final String document = attributes
        ? THREE
        : THREE_WITH_ELEMENTS;
    try (XmlRecords records = store(attributes)) {
      final long[] keys = keys(records);
      final AtomicInteger counted = new AtomicInteger();
      split(faulty(records.wtx, counted, -1, before), keys, isUpdate);
      records.wtx.rollback();
      // Three records with two copies and two edges each, and a removal or a patch with two edges. A new
      // element is two changes, one for its text: one on a copy of each open record, and one more on the
      // record itself.
      assertEquals((isUpdate
          ? 21
          : 15)
          + (attributes
              ? 0
              : isUpdate
                  ? 4
                  : 2),
          counted.get());
      for (int failing = 1; failing <= counted.get(); failing++) {
        final InternalXmlNodeTrx faulty = faulty(records.wtx, new AtomicInteger(), failing, before);
        assertThrows(InjectedError.class, () -> split(faulty, keys, isUpdate));
        assertRollbackOnly(records.wtx, keys);
        assertNothingHappened(records, document);
        records.wtx.rollback();
        assertNothingHappened(records, document);
        assertEquals(expand(document), StoredXml.read(records.wtx, 1));
      }
      // The writer works again, and the first key it gives is the one of a writer that never failed.
      assertEquals(attributes
          ? 15
          : 19, split(records.wtx, keys, isUpdate).getRecords().getFirst().getPieces().getFirst().getNodeKey());
      records.wtx.commit();
      assertEquals(2, records.session.getMostRecentRevisionNumber());
    }
  }

  /** The second record has another city, so that the first one is split already. */
  @Test
  @Verifies("VTP-403")
  @Verifies("VTP-203")
  void aPatchThatDoesNotApplyLeavesNothingButARollback() {
    final String document = THREE.replaceFirst("(?s)Berlin(.*?)Berlin", "Berlin$1Hamburg");
    try (XmlRecords records = new XmlRecords(directory.resolve("database"), document)) {
      final long[] keys = keys(records);
      final ValidTimeSplitPatch patch =
          ValidTimeSplitPatch.forXml("[{\"op\":\"test\",\"path\":\"city\",\"value\":\"Berlin\"}]");
      final ValidTimeSplitException refusal = assertThrows(ValidTimeSplitException.class,
          () -> ValidTimeSplit.update(records.wtx, keys, 0, 3, portion("Mar", "Jun"), patch));
      assertEquals(ValidTimeSplitError.VTP0007, refusal.getCode());
      assertTrue(String.valueOf(refusal.getMessage()).contains("node key 7"), refusal.getMessage());
      assertRollbackOnly(records.wtx, keys);
      records.wtx.rollback();
      assertNothingHappened(records, document);
      assertDoesNotThrow(() -> split(records.wtx, keys, true));
    }
  }

  // One revision

  @Test
  @Verifies("VTP-401")
  void allRecordsBecomeVisibleTogetherInOneRevision() {
    try (XmlRecords records = store(true)) {
      split(records.wtx, keys(records), true);
      assertNothingHappened(records, THREE);
      records.wtx.commit();
      assertEquals(2, records.session.getMostRecentRevisionNumber());
      try (XmlNodeReadOnlyTrx rtx = records.session.beginNodeReadOnlyTrx()) {
        assertEquals(9, StoredXml.childKeys(rtx, 1).size());
      }
    }
  }

  @Test
  @Verifies("VTP-401")
  @Verifies("VTP-502")
  void aSplitThatAffectsNothingLeavesNothingToCommitAndOpensNoReader() {
    try (XmlRecords records = store(true)) {
      final long[] keys = {2, 11};
      final long mutations = records.wtx.getMutationSequence();
      final AtomicInteger readers = new AtomicInteger();
      final XmlResourceSession session = (XmlResourceSession) Proxy.newProxyInstance(getClass().getClassLoader(),
          new Class<?>[] {XmlResourceSession.class}, (ignored, method, arguments) -> {
            if (method.getName().equals("beginNodeReadOnlyTrx")) {
              readers.incrementAndGet();
            }
            return method.invoke(records.session, arguments);
          });
      final InternalXmlNodeTrx writer =
          proxy((ignored, method, arguments) -> method.getName().equals("getResourceSession")
              ? session
              : method.invoke(records.wtx, arguments));
      ValidTimeSplit.delete(writer, keys, 0, 2, portion("Jul", null));
      assertEquals(0, readers.get());
      assertEquals(mutations, records.wtx.getMutationSequence());
      ValidTimeSplit.delete(writer, keys, 0, 2, portion("Mar", "Jun"));
      assertTrue(readers.get() > 0, "the counter is live");
    }
  }

  /** A writer that commits after every second change, or as often as a timer can. */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  @Verifies("VTP-401")
  void anAutomaticCommitDoesNotCutTheCall(final boolean isCounted) {
    try (XmlRecords records = store(true)) {
      final long[] keys = keys(records);
      records.wtx.close();
      try (XmlNodeTrx wtx = isCounted
          ? records.session.beginNodeTrx(2)
          : records.session.beginNodeTrx(1, TimeUnit.MILLISECONDS)) {
        final InternalXmlNodeTrx slow = proxy((ignored, method, arguments) -> {
          if (isChange(method.getName())) {
            TimeUnit.MILLISECONDS.sleep(3); // time for a timer to run between any two changes
            assertEquals(1, records.session.getMostRecentRevisionNumber());
          }
          return method.invoke(wtx, arguments);
        });
        assertEquals(6, split(slow, keys, true).getCreated());
        // Whatever published it, revision 1 is followed by the complete result.
        if (wtx.getRevisionNumber() == 2) {
          wtx.commit();
        }
        try (XmlNodeReadOnlyTrx rtx = records.session.beginNodeReadOnlyTrx(2)) {
          assertEquals(9, StoredXml.childKeys(rtx, 1).size());
          assertEquals(3, StoredXml.read(rtx, 1).split("Munich", -1).length - 1);
        }
        wtx.rollback();
      }
      records.reopenWriter();
    }
  }

  // Pending changes

  @Test
  @Verifies("VTP-401")
  void aWriterWithAPendingChangeIsRefusedAndKeepsIt() {
    try (XmlRecords records = store(true)) {
      final long[] keys = keys(records);
      assertPending(records, writer -> {
        writer.moveTo(6);
        writer.setValue("Hamburg");
      });
      assertPending(records, writer -> {
        writer.moveTo(11);
        writer.remove();
      });
      assertPending(records, writer -> split(writer, keys, false));
      assertPending(records, writer -> records.session.getWtxIndexController(writer.getRevisionNumber())
                                                      .createIndexes(XmlIndexOracle.definitions(), writer));
      assertPending(records, writer -> writer.revertTo(1));
      // After a commit the same writer can go on.
      split(records.wtx, keys, true);
      assertEquals(ValidTimeSplitError.VTP0008,
          assertThrows(ValidTimeSplitException.class, () -> split(records.wtx, keys, true)).getCode());
      records.wtx.commit();
      assertEquals(2,
          ValidTimeSplit.delete(records.wtx, new long[] {2}, 0, 1, portion("Apr", "May")).getBaseRevision());
      records.wtx.commit();
      assertEquals(3, records.session.getMostRecentRevisionNumber());
    }
  }

  private static void assertPending(final XmlRecords records, final Consumer<XmlNodeTrx> change) {
    final long[] keys = keys(records);
    change.accept(records.wtx);
    final long mutations = records.wtx.getMutationSequence();
    final String pending = StoredXml.nodes(records.wtx);
    assertEquals(ValidTimeSplitError.VTP0008,
        assertThrows(ValidTimeSplitException.class, () -> split(records.wtx, keys, true)).getCode());
    assertEquals(mutations, records.wtx.getMutationSequence());
    assertEquals(pending, StoredXml.nodes(records.wtx));
    records.wtx.moveTo(1);
    assertDoesNotThrow(() -> records.wtx.insertElementAsFirstChild(new QNm("x"))); // it is not rollback-only
    records.wtx.rollback();
    split(records.wtx, keys, true); // after a rollback nothing is pending
    records.wtx.rollback();
  }

  // Concurrent changes

  @Test
  @Verifies("VTP-402")
  void aChangeToASelectedRecordIsFoundByTheConditionalCheckAndAnUnrelatedOneIsNot() {
    try (XmlRecords records =
        new XmlRecords(directory.resolve("database"), THREE.replace("</r>", "<gap/><other>0</other></r>"))) {
      final long[] keys = keys(records);
      final long incarnation = records.session.getResourceConfig().getIncarnationId();
      records.wtx.moveTo(StoredXml.key(records.wtx, "other"));
      records.wtx.moveToFirstChild();
      records.wtx.setValue("1");
      records.wtx.commit();
      check(records.wtx, keys, incarnation, 1);

      records.wtx.moveTo(6);
      records.wtx.setValue("Hamburg");
      records.wtx.commit();
      assertThrows(SirixPreconditionFailedException.class, () -> check(records.wtx, keys, incarnation, 1));
      assertEquals(3, records.session.getMostRecentRevisionNumber());

      // The check leaves the writer clean, whether it passed or not.
      check(records.wtx, keys, incarnation, 3);
      assertEquals(6, split(records.wtx, keys, true).getCreated());
      records.wtx.commit();
      assertEquals(4, records.session.getMostRecentRevisionNumber());
    }
  }

  private static void check(final XmlNodeTrx wtx, final long[] keys, final long incarnation, final int revision) {
    for (final long record : keys) {
      wtx.checkPrecondition(WritePrecondition.subtreeUnchanged(incarnation, revision, record));
    }
  }

  // The cursor

  @Test
  void theCursorReturnsToItsNodeOrToTheDocumentRoot() {
    try (XmlRecords records = store(true)) {
      final long[] keys = keys(records);
      records.wtx.moveTo(6);
      split(records.wtx, keys, true);
      assertEquals(6, records.wtx.getNodeKey());
      records.wtx.rollback();
      records.wtx.moveTo(6);
      split(records.wtx, keys, false);
      assertEquals(0, records.wtx.getNodeKey());
    }
  }
}
