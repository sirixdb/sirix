/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.node.xml;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.access.trx.page.NodeStorageEngineReader;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.cache.Allocators;
import io.sirix.cache.MemorySegmentAllocator;
import io.sirix.index.IndexType;
import io.sirix.node.NodeKind;
import io.sirix.node.SirixDeweyID;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.node.interfaces.FlyweightNode;
import io.sirix.node.interfaces.Node;
import io.sirix.node.interfaces.ValueNode;
import io.sirix.node.xml.ElementNode;
import io.sirix.page.ForcedForms;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.row.RowFormDiagnostics;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import com.sun.management.ThreadMXBean;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.lang.management.ManagementFactory;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-272, rule 8, for copies of records of XML: what {@link StorageEngineReader#getRecord} gives for a key of a row page is
 * the node that it gives for the same key of a slotted page, wherever the reader has gone since. It says so when its page
 * was given back before it was asked, and has everything once it was unbound, changed, written or copied.
 */
@Verifies("FMT-272")
@Isolated
final class XmlRowCopyConformanceTest {

  private static final String RESOURCE = "resource";
  /** Two pages with the copies, and a third to which the reader goes. */
  private static final long KEYS = 2_048;
  private static final int OF_A_KIND = 8;
  private static final long OTHER_BYTES = 0xA5A5_A5A5_A5A5_A5A5L;
  private static final long MORE_THAN_A_PAGE = 1L << 20;
  /** No question needs so many reads of a page. */
  private static final int MOST_READS = 100_000;
  /** The kinds whose copies read their page later. That of a namespace has everything at once. */
  private static final Set<NodeKind> KINDS = EnumSet.of(NodeKind.ELEMENT, NodeKind.ATTRIBUTE, NodeKind.TEXT,
      NodeKind.COMMENT, NodeKind.PROCESSING_INSTRUCTION);

  @TempDir
  Path directory;

  private Database<XmlResourceSession> slottedDatabase;
  private Database<XmlResourceSession> rowDatabase;
  private XmlResourceSession slottedSession;
  private XmlResourceSession rowSession;
  private XmlNodeReadOnlyTrx slotted;
  private XmlNodeReadOnlyTrx rows;

  private static String document() {
    final Random random = new Random(11);
    final StringBuilder document = new StringBuilder("<all xmlns:p=\"urn:p\">");
    for (int i = 0; i < 260; i++) {
      document.append("<p:entry id=\"").append(i).append("\" p:state=\"s").append(random.nextInt(4)).append("\" xmlns:q=\"urn:q\">")
              .append("<name>n").append(random.nextInt(900)).append("</name><!--c").append(i % 7).append("-->")
              .append("<?show page ").append(random.nextInt(50)).append("?><q:empty/>tail ").append(random.nextInt(1_000))
              .append("</p:entry>");
    }
    return document.append("</all>").toString();
  }

  private static void write(final Path path) {
    write(path, VersioningType.FULL);
  }

  private static void write(final Path path, final VersioningType versioning) {
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                   .versioningApproach(versioning)
                                                   .hashType(HashType.ROLLING)
                                                   .useDeweyIDs(true)
                                                   .build());
      try (final XmlResourceSession session = database.beginResourceSession(RESOURCE);
          final XmlNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(document()));
      }
    }
  }

  @BeforeEach
  void open() {
    final Path slottedPath = directory.resolve("slotted");
    final Path rowPath = directory.resolve("rows");
    try (final ForcedForms _ = ForcedForms.slotted()) {
      write(slottedPath);
    }
    try (final ForcedForms _ = ForcedForms.rows()) {
      write(rowPath);
    }
    Databases.clearGlobalCaches();
    slottedDatabase = Databases.openXmlDatabase(slottedPath);
    rowDatabase = Databases.openXmlDatabase(rowPath);
    slottedSession = slottedDatabase.beginResourceSession(RESOURCE);
    rowSession = rowDatabase.beginResourceSession(RESOURCE);
    slotted = slottedSession.beginNodeReadOnlyTrx();
    rows = rowSession.beginNodeReadOnlyTrx();
    // A cursor holds the page that it stands on. The pages of the copies are to go, so it stands behind them.
    assertTrue(rows.moveTo(KEYS + 5));
  }

  @AfterEach
  void close() {
    slotted.close();
    rows.close();
    slottedSession.close();
    rowSession.close();
    slottedDatabase.close();
    rowDatabase.close();
    Databases.clearGlobalCaches();
  }

  private static DataRecord record(final XmlNodeReadOnlyTrx cursor, final long key) {
    return cursor.getStorageEngineReader().getRecord(key, IndexType.DOCUMENT, -1);
  }

  /** The node from the slotted form, which refers to no page. */
  private DataRecord expected(final long key) {
    final DataRecord node = record(slotted, key);
    if (node instanceof FlyweightNode copy) {
      copy.unbind();
    }
    return node;
  }

  /** A few nodes of each kind, of both pages. */
  private List<Long> keys() {
    final int[] ofKind = new int[256];
    final List<Long> keys = new ArrayList<>();
    final Set<NodeKind> missing = EnumSet.copyOf(KINDS);
    for (long key = 1; key < KEYS; key++) {
      if (record(rows, key) instanceof FlyweightNode copy && copy.isBound()) {
        final NodeKind kind = (NodeKind) copy.getKind();
        final int seen = ofKind[kind.getId() & 0xFF]++;
        if (seen < OF_A_KIND / 2 || seen % 97 == 0) {
          keys.add(key);
        }
        missing.remove(kind);
      }
    }
    assertEquals(Set.of(), missing, "kinds without a record in a row");
    return keys;
  }

  private static List<Method> accessors(final DataRecord node) {
    return Stream.of(node.getClass().getMethods())
                 .filter(method -> method.getParameterCount() == 0 && !method.isBridge()
                     && method.getName().matches("(get|has|is).*")
                     && !Set.of("isBound", "isWriteSingleton", "getSlotIndex", "getOwnerPage").contains(method.getName()))
                 .filter(method -> {
                   final Class<?> type = method.getReturnType();
                   return type.isPrimitive() && type != void.class || type == String.class || type == byte[].class
                       || type == List.class || type.isEnum() || type == SirixDeweyID.class;
                 })
                 .sorted(Comparator.comparing(Method::getName))
                 .toList();
  }

  private static String call(final Method accessor, final Object node) {
    try {
      return switch (accessor.invoke(node)) {
        case null -> "null";
        case byte[] bytes -> Arrays.toString(bytes);
        case Collection<?> values -> values.toString();
        case final Object value -> value.toString();
      };
    } catch (final InvocationTargetException e) {
      if (e.getCause() instanceof IllegalStateException refusal) {
        throw refusal;
      }
      return e.getCause().getClass().getName();
    } catch (final IllegalAccessException e) {
      throw new AssertionError(e);
    }
  }

  private static String answers(final DataRecord node) {
    final StringBuilder answers = new StringBuilder();
    for (final Method accessor : accessors(node)) {
      answers.append(accessor.getName()).append('=').append(call(accessor, node)).append('\n');
    }
    return answers.toString();
  }

  private static byte[] image(final DataRecord node) {
    final MemorySegment image = MemorySegment.ofArray(new byte[1_024]);
    return image.asSlice(0, ((FlyweightNode) node).serializeToHeap(image, 0, true)).toArray(ValueLayout.JAVA_BYTE);
  }

  /** The reader goes to another page, the pages of the copies are given back, and their memory gets other bytes. */
  private void giveBackThePages() {
    giveBackThePages(rows);
  }

  private static void giveBackThePages(final XmlNodeReadOnlyTrx rows) {
    final NodeStorageEngineReader reader = (NodeStorageEngineReader) rows.getStorageEngineReader();
    final Set<KeyValueLeafPage> pages = new HashSet<>();
    for (long key = 1; key < KEYS; key += 1_024) {
      record(rows, key);
      pages.add(reader.getCurrentPage());
    }
    record(rows, KEYS + 5);
    giveBackAllPages();
    pages.forEach(page -> assertTrue(page.isClosed(), "page " + page.getPageKey() + " is still there"));
  }

  /** All pages but that of the last record are given back, and their memory gets other bytes. */
  private static void giveBackAllPages() {
    giveBackAllPages(OTHER_BYTES);
  }

  /** @param longs what the memory has then, one after the other and again from the first */
  private static void giveBackAllPages(final long... longs) {
    Databases.clearGlobalCaches();
    final MemorySegmentAllocator allocator = Allocators.getInstance();
    final List<MemorySegment> frames = new ArrayList<>();
    for (int bytes = 1 << 12; bytes <= 1 << 18; bytes <<= 1) {
      for (int i = 0; i < 8; i++) {
        final MemorySegment frame = allocator.allocate(bytes);
        for (long at = 0; at < bytes; at += Long.BYTES) {
          frame.set(ValueLayout.JAVA_LONG_UNALIGNED, at, longs[(int) (at >>> 3) % longs.length]);
        }
        frames.add(frame);
      }
    }
    frames.forEach(allocator::release);
  }

  @Test
  void eachAccessorIsRightWhenItIsAskedFirstAndTheReaderHasGone() {
    for (final long key : keys()) {
      final DataRecord expected = expected(key);
      for (final long next : new long[] {key ^ 1, KEYS + 5}) {
        for (final Method accessor : accessors(expected)) {
          final String what = expected.getKind() + " " + key + ": " + accessor.getName() + " after " + next;
          final DataRecord copy = record(rows, key);
          assertTrue(((FlyweightNode) copy).isBound());
          assertNotSame(copy, record(rows, next));
          assertEquals(call(accessor, expected), call(accessor, copy), what);
          assertEquals(call(accessor, expected), call(accessor, copy), what + " once more");
          assertEquals(answers(expected), answers(copy), "everything after " + what);
        }
      }
    }
  }

  private static void askForTextOrKeys(final DataRecord copy) {
    if (copy instanceof ValueNode valued) {
      valued.getRawValue();
    } else if (copy instanceof ElementNode element) {
      element.getAttributeKeys();
    }
  }

  /** What was not read before the page went is refused, and nothing is answered from memory that belongs to others. */
  @Test
  void aCopySaysThatItsPageWasGivenBackAndGivesNoOtherAnswer() {
    final List<Long> keys = keys();
    final List<DataRecord> fresh = new ArrayList<>();
    final List<DataRecord> asked = new ArrayList<>();
    for (final long key : keys) {
      fresh.add(record(rows, key));
      final DataRecord copy = record(rows, key);
      askForTextOrKeys(copy);
      asked.add(copy);
    }
    giveBackThePages();
    final List<DataRecord> expected = keys.stream().map(this::expected).toList();
    final Set<NodeKind> refused = refusedOrRight(expected, fresh);
    refused.addAll(refusedOrRight(expected, asked));
    assertEquals(KINDS, refused);
  }

  /** @return the kinds of the copies that said at least once that their page was given back */
  private static Set<NodeKind> refusedOrRight(final List<DataRecord> nodes, final List<DataRecord> copies) {
    final Set<NodeKind> refused = EnumSet.noneOf(NodeKind.class);
    for (int i = 0; i < copies.size(); i++) {
      final DataRecord copy = copies.get(i);
      final DataRecord expected = nodes.get(i);
      final String node = expected.getKind() + " " + expected.getNodeKey();
      assertEquals(expected.getNodeKey(), copy.getNodeKey());
      assertEquals(expected.getKind(), copy.getKind());
      for (final Method accessor : accessors(expected)) {
        final String answer;
        try {
          answer = call(accessor, copy);
        } catch (final IllegalStateException refusal) {
          assertTrue(refusal.getMessage().contains("was given back"), node + ": " + refusal);
          refused.add((NodeKind) expected.getKind());
          continue;
        }
        assertEquals(call(accessor, expected), answer, node + ": " + accessor.getName());
      }
    }
    return refused;
  }

  /** Somebody has asked the page for its slots since it was loaded. The records are still those of a page of rows. */
  @Test
  void aCopyGivesNoOtherAnswerWhenItsPageHadGotSlotsBefore() {
    final List<Long> keys = keys();
    final List<DataRecord> expected = keys.stream().map(this::expected).toList();
    final NodeStorageEngineReader reader = (NodeStorageEngineReader) rows.getStorageEngineReader();
    final List<DataRecord> copies = new ArrayList<>();
    for (final long key : keys) {
      record(rows, key);
      final KeyValueLeafPage page = reader.getCurrentPage();
      assertTrue(page.holdsRows());
      page.getSlottedPage();
      record(rows, KEYS + 5);
      copies.add(record(rows, key));
    }
    giveBackThePages();
    refusedOrRight(expected, copies);
  }

  /** Rule 6: the page has rows out of the newer fragment, and the record comes from the older one, which has slots. */
  @Test
  void aCopyGivesNoOtherAnswerWhenItIsFromASlottedFragmentOfAPageOfRows() {
    final Path path = directory.resolve("fragments");
    try (final ForcedForms _ = ForcedForms.slotted()) {
      write(path, VersioningType.INCREMENTAL);
    }
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(path);
        final XmlResourceSession session = database.beginResourceSession(RESOURCE)) {
      final List<Long> keys = keys();
      try (final ForcedForms _ = ForcedForms.rows(); final XmlNodeTrx writer = session.beginNodeTrx()) {
        for (long page = 0; page < KEYS; page += 1_024) {
          final long from = page;
          writer.moveTo(keys.stream().filter(key -> key > from && record(rows, key).getKind() == NodeKind.TEXT).findFirst()
                            .orElseThrow());
          writer.setValue("changed");
        }
        writer.commit();
      }
      Databases.clearGlobalCaches();
      try (final XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
        reader.moveTo(KEYS + 5);
        final List<DataRecord> expected = new ArrayList<>();
        final List<DataRecord> copies = new ArrayList<>();
        for (final long key : keys) {
          final DataRecord node = record(reader, key);
          ((FlyweightNode) node).unbind();
          expected.add(node);
          assertTrue(((NodeStorageEngineReader) reader.getStorageEngineReader()).getCurrentPage().holdsRows());
          copies.add(record(reader, key));
        }
        giveBackThePages(reader);
        refusedOrRight(expected, copies);
      }
    }
  }

  /** What can be asked of a node like this. */
  private static Map<String, Function<DataRecord, String>> questions(final DataRecord node) {
    final Map<String, Function<DataRecord, String>> questions = new TreeMap<>();
    for (final Method accessor : accessors(node)) {
      questions.put(accessor.getName(), asked -> call(accessor, asked));
    }
    questions.put("unbind", asked -> {
      ((FlyweightNode) asked).unbind();
      return answers(asked);
    });
    questions.put("snapshot", asked -> answers(((FlyweightNode) asked).toSnapshot()));
    questions.put("image", asked -> Arrays.toString(image(asked)));
    questions.put("text", Object::toString);
    return questions;
  }

  /**
   * Another thread can give the page back while a copy reads it. This gives it back at each place where a question reads the page, one
   * after the other, once with other bytes in its memory and once with those that it had, so that only the page says that it is gone. Both
   * for a copy that nobody has asked and for one that has given its text or its keys already, which it does not read again.
   */
  @Test
  void aCopySaysThatItsPageWasGivenBackWhileItWasRead() {
    assertTrue(RowFormDiagnostics.ENABLED, "nobody would be told of a read");
    for (final long key : oneOfEachKind()) {
      final DataRecord expected = expected(key);
      final Set<String> interrupted = new HashSet<>();
      questions(expected).forEach((name, question) -> {
        final String answer = question.apply(expected(key));
        for (int way = 0; way < 4; way++) {
          final boolean overwritten = (way & 1) != 0;
          final boolean isAskedBefore = way > 1;
          int read = 1;
          while (isRefusedAtRead(key, read, overwritten, isAskedBefore, question, answer, expected.getKind() + " " + key + ", " + name)) {
            interrupted.add(name);
            read++;
          }
        }
      });
      assertTrue(interrupted.containsAll(Set.of("getParentKey", "getPreviousRevisionNumber", "getLastModifiedRevisionNumber",
          "getDeweyID", "unbind", "snapshot", "image", "text")), expected.getKind() + ": " + interrupted);
    }
  }

  /**
   * A label is as long as its page says. When other memory says it, no array of that length is made before that is noticed. The
   * memory has what a reader takes for labels of 2^30 bytes, at each of the places where the eight ints of the labels can be.
   */
  @Test
  void aLabelThatIsGivenBackWhileItWasReadMakesNoArrayOfAnyLength() {
    assertTrue(RowFormDiagnostics.ENABLED, "nobody would be told of a read");
    final ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    int given = 0;
    for (final long key : oneOfEachKind()) {
      for (int place = 0; place < Long.BYTES; place++) {
        final long[] longs = new long[Long.BYTES];
        final int free = (place + 4) % longs.length; // behind the ints of the labels
        longs[place] = 32L << 48; // an offset has 32 bits
        longs[(place + 2) % longs.length] = (long) free * Long.BYTES << 32; // where the offsets are
        longs[free] = 1L << 62; // the label is from 0 to 2^30
        for (int read = 1; read < 100; read++) {
          final Node copy = (Node) record(rows, key);
          record(rows, KEYS + 5);
          final int[] left = {read};
          final long[] since = {0};
          RowFormDiagnostics.atPageRead(() -> {
            if (--left[0] == 0) {
              giveBackAllPages(longs);
              since[0] = threads.getCurrentThreadAllocatedBytes();
            }
          });
          try {
            copy.getDeweyIDAsBytes();
          } catch (final IllegalStateException _) {
            // As it has to be.
          } finally {
            RowFormDiagnostics.atPageRead(null);
          }
          if (left[0] > 0) {
            break;
          }
          given++;
          final long taken = threads.getCurrentThreadAllocatedBytes() - since[0];
          assertTrue(taken < MORE_THAN_A_PAGE, "node " + key + ", given back at read " + read + ", place " + place + ": " + taken + " bytes");
        }
      }
    }
    assertTrue(given > 100, "given back " + given + " times");
  }

  /** @return false if the question has its answer before it reads the page so often */
  private boolean isRefusedAtRead(final long key, final int read, final boolean overwritten, final boolean isAskedBefore,
      final Function<DataRecord, String> question, final String answer, final String what) {
    final String node = what + ", given back at read " + read + ", overwritten " + overwritten + ", asked before " + isAskedBefore;
    final DataRecord copy = record(rows, key);
    if (isAskedBefore) {
      askForTextOrKeys(copy);
    }
    record(rows, KEYS + 5);
    final int[] left = {read};
    RowFormDiagnostics.atPageRead(() -> {
      if (--left[0] == 0) {
        if (overwritten) {
          giveBackAllPages();
        } else {
          Databases.clearGlobalCaches();
        }
      }
      if (left[0] < -MOST_READS) {
        throw new AssertionError(node + ": it reads the memory of another page without an end");
      }
    });
    try {
      assertEquals(answer, question.apply(copy), node);
      assertTrue(left[0] > 0, node);
      return false;
    } catch (final IllegalStateException refusal) {
      assertTrue(left[0] <= 0 && String.valueOf(refusal.getMessage()).contains("was given back"), node + ": " + refusal);
      return true;
    } finally {
      RowFormDiagnostics.atPageRead(null);
    }
  }

  private List<Long> oneOfEachKind() {
    final Set<NodeKind> seen = EnumSet.noneOf(NodeKind.class);
    return keys().stream().filter(key -> seen.add((NodeKind) record(rows, key).getKind())).toList();
  }

  /** A write transaction makes its nodes free of the page at once: they have everything when it is gone. */
  @Test
  void aNodeOfAWriteTransactionHasEverythingWhenItsPageIsGone() {
    final List<Long> keys = keys();
    try (final XmlNodeTrx writer = rowSession.beginNodeTrx()) {
      writer.moveTo(KEYS + 5);
      final StorageEngineReader reader = writer.getStorageEngineReader();
      final List<DataRecord> nodes = new ArrayList<>();
      for (final long key : keys) {
        final DataRecord node = reader.getRecord(key, IndexType.DOCUMENT, -1);
        assertFalse(((FlyweightNode) node).isBound(), node.getKind() + " " + key);
        nodes.add(node);
      }
      reader.getRecord(KEYS + 5, IndexType.DOCUMENT, -1);
      giveBackThePages();
      for (int i = 0; i < nodes.size(); i++) {
        assertEquals(answers(expected(keys.get(i))), answers(nodes.get(i)), "node " + keys.get(i));
        assertArrayEquals(image(expected(keys.get(i))), image(nodes.get(i)), "node " + keys.get(i));
      }
    }
  }

  /** Whoever fills a node anew does not want its old page to be read, nor to be asked for. */
  @Test
  void aCopyWhoseBindingWasClearedDoesNotReadThePage() {
    final List<DataRecord> copies = new ArrayList<>();
    keys().forEach(key -> copies.add(record(rows, key)));
    giveBackThePages();
    for (final DataRecord copy : copies) {
      ((FlyweightNode) copy).clearBinding();
      assertFalse(((FlyweightNode) copy).isBound());
      final Node node = (Node) copy;
      node.setPreviousRevision(21);
      node.setLastModifiedRevision(22);
      node.setParentKey(23);
      assertEquals(21, node.getPreviousRevisionNumber());
      assertEquals(22, node.getLastModifiedRevisionNumber());
      assertEquals(23, node.getParentKey());
    }
  }

  private static List<Function<DataRecord, DataRecord>> waysToFree() {
    return List.of(node -> {
      ((FlyweightNode) node).unbind();
      return node;
    }, node -> {
      answers(node);
      ((FlyweightNode) node).unbind();
      return node;
    }, node -> {
      image(node);
      ((FlyweightNode) node).unbind();
      return node;
    }, node -> ((FlyweightNode) node).toSnapshot(), node -> {
      answers(node);
      return ((FlyweightNode) node).toSnapshot();
    });
  }

  @Test
  void aCopyThatWasMadeFreeAnswersWhenItsPageIsGone() {
    final List<Long> keys = keys();
    final List<Function<DataRecord, DataRecord>> ways = waysToFree();
    final List<DataRecord> free = new ArrayList<>();
    for (final long key : keys) {
      for (final Function<DataRecord, DataRecord> way : ways) {
        final DataRecord node = way.apply(record(rows, key));
        assertFalse(((FlyweightNode) node).isBound(), node.getKind() + " " + key);
        free.add(node);
      }
    }
    giveBackThePages();
    for (int i = 0; i < free.size(); i++) {
      final long key = keys.get(i / ways.size());
      final String node = "node " + key + " made free by way " + i % ways.size();
      assertEquals(answers(expected(key)), answers(free.get(i)), node);
      assertArrayEquals(image(expected(key)), image(free.get(i)), node);
    }
  }

  private static Map<String, Consumer<DataRecord>> changes(final DataRecord node) {
    final Map<String, Consumer<DataRecord>> changes = new TreeMap<>();
    for (final Method method : node.getClass().getMethods()) {
      if (method.getParameterCount() != 1 || method.isBridge()
          || !method.getName().matches("set.*|insert(Attribute|Namespace)|remove(Attribute|Namespace)")) {
        continue;
      }
      final Class<?> type = method.getParameterTypes()[0];
      if (type != long.class && type != int.class) {
        continue;
      }
      final Object value = type == int.class
          ? (Object) 77
          : Long.valueOf(switch (method.getName()) {
            case "removeAttribute" -> ((ElementNode) node).getAttributeKey(0); // one that it has, or none
            case "removeNamespace" -> ((ElementNode) node).getNamespaceKey(0);
            default -> node.getNodeKey() + 3;
          });
      changes.put(method.getName(), changed -> {
        try {
          method.invoke(changed, value);
        } catch (final ReflectiveOperationException e) {
          throw new AssertionError(e);
        }
      });
    }
    if (node instanceof ValueNode) {
      changes.put("value", changed -> ((ValueNode) changed).setRawValue("other".getBytes(StandardCharsets.UTF_8)));
    }
    if (node instanceof ElementNode) {
      changes.put("no attributes", changed -> ((ElementNode) changed).clearAttributeKeys());
      changes.put("no namespaces", changed -> ((ElementNode) changed).clearNamespaceKeys());
    }
    return changes;
  }

  /** A changed copy has its new value and all others of the page, which may be gone then. */
  @Test
  void aCopyIsFreeAfterEachChangeAndHasTheOtherFieldsOfItsPage() {
    final List<DataRecord> changed = new ArrayList<>();
    final List<DataRecord> expected = new ArrayList<>();
    final List<String> names = new ArrayList<>();
    for (final long key : keys()) {
      for (final Map.Entry<String, Consumer<DataRecord>> change : changes(expected(key)).entrySet()) {
        final DataRecord slot = expected(key);
        final DataRecord copy = record(rows, key);
        final String before = answers(slot);
        change.getValue().accept(slot);
        change.getValue().accept(copy);
        final String name = slot.getKind() + " " + key + ": " + change.getKey();
        if (!before.equals(answers(slot))) {
          assertFalse(((FlyweightNode) copy).isBound(), name + " left it bound");
        } else {
          ((FlyweightNode) copy).unbind(); // the kind does not have what was set
        }
        assertEquals(answers(expected(key)), answers(record(rows, key)), name + " changed the page");
        expected.add(slot);
        changed.add(copy);
        names.add(name);
      }
    }
    giveBackThePages();
    for (int i = 0; i < changed.size(); i++) {
      assertEquals(answers(expected.get(i)), answers(changed.get(i)), names.get(i));
      assertArrayEquals(image(expected.get(i)), image(changed.get(i)), names.get(i));
    }
  }

  /** Two nodes are the same whether their fields were read yet or not. */
  @Test
  void aCopyIsEqualToTheSameNodeAndSaysTheSameOfItself() {
    final List<Long> keys = keys();
    assertEquals(keys.size(), keys.stream().map(key -> record(rows, key).hashCode()).distinct().count(), "two nodes with one hash code");
    for (final long key : keys) {
      final DataRecord expected = expected(key);
      final String node = expected.getKind() + " " + key;
      assertEquals(expected.hashCode(), record(rows, key).hashCode(), node);
      assertEquals(expected.toString(), record(rows, key).toString(), node);
      assertEquals(record(rows, key), expected, node);
      assertEquals(expected, record(rows, key), node);
      assertEquals(record(rows, key), record(rows, key), node);
      for (final long other : keys) {
        assertEquals(key == other, record(rows, key).equals(record(rows, other)), node + " and " + other);
      }
    }
  }
}
