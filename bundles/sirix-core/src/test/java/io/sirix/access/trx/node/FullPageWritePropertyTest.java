package io.sirix.access.trx.node;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.ArrayValue;
import io.sirix.access.trx.node.json.objectvalue.BooleanValue;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.access.trx.node.json.objectvalue.ObjectRecordValue;
import io.sirix.access.trx.node.json.objectvalue.ObjectValue;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.Database;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.counts.CountOracle;
import io.sirix.index.IndexType;
import io.sirix.settings.StringCompressionType;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;

import java.io.IOException;
import java.math.BigInteger;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.function.Predicate;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-912: whatever the size of the values and however full the pages, each write of a random
 * history takes effect at once, in the commit and after a reopen. The model is a plain tree of
 * records.
 *
 * <p>
 * Moves of XML subtrees with DeweyIDs are left to the tests of the requirements on DeweyIDs.
 */
@Verifies("TXN-912")
final class FullPageWritePropertyTest {

  private static final String RESOURCE = "full-page-histories";

  /** The largest record in a page, the widths of a stored length, and sizes far beyond a page. */
  private static final int[] LENGTH_LIMITS =
      {0, 63, 127, 128, 990, 1_000, 1_010, 1_023, 8_191, 16_383, 32_767, 65_535, 100_000};

  enum Kind {
    INSERT, SET_VALUE, RENAME, MOVE, REMOVE, COMMIT, REOPEN
  }

  /** What the lengths of most values are chosen for. */
  enum Lengths {
    /** Around {@link #LENGTH_LIMITS}. */
    LIMITS,
    /** Near the largest record that a page holds. */
    LARGEST_INLINE,
    /** So that 1,024 records take about the 256 KiB a page has at most. */
    FULL_PAGE,
    /** From 0 to 100,000. */
    ANY
  }

  /**
   * @param position chooses the record an edit applies to
   * @param seed chooses everything else
   * @param repeat how many edits of this kind follow each other
   */
  record Step(Kind kind, int position, int seed, int repeat) {
  }

  record Settings(VersioningType versioning, int window, StringCompressionType compression, boolean hashes,
      boolean childCounts, boolean deweyIds) {
  }

  /**
   * @param autoCommit changes between two automatic commits, or 0 for none
   * @param initial records inserted first, in one transaction
   */
  record Scenario(boolean xml, Settings settings, int autoCommit, AfterCommitState afterCommit, Lengths lengths,
      int initial, List<Step> steps) {
  }

  @Provide
  Arbitrary<Scenario> scenarios() {
    final Arbitrary<Kind> kinds = Arbitraries.of(Kind.INSERT, Kind.SET_VALUE, Kind.SET_VALUE, Kind.SET_VALUE,
        Kind.RENAME, Kind.MOVE, Kind.REMOVE, Kind.COMMIT, Kind.REOPEN);
    final Arbitrary<Step> steps = Combinators.combine(kinds, Arbitraries.integers().between(0, 2_000),
        Arbitraries.integers().between(0, 1_000_000), Arbitraries.of(1, 1, 4, 30)).as(Step::new);
    final Arbitrary<Settings> settings = Combinators.combine(Arbitraries.of(VersioningType.class),
        Arbitraries.of(1, 2, 3, 4), Arbitraries.of(StringCompressionType.class), Arbitraries.of(true, false),
        Arbitraries.of(true, true, false), Arbitraries.of(true, false, false)).as(Settings::new);
    return Combinators.combine(Arbitraries.of(true, false), settings, Arbitraries.of(0, 0, 3, 40),
        Arbitraries.of(AfterCommitState.KEEP_OPEN, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH,
            AfterCommitState.KEEP_OPEN_ASYNC_COMMIT),
        Arbitraries.of(Lengths.class), Arbitraries.of(0, 20, 200, 1_100), steps.list().ofMinSize(1).ofMaxSize(30))
                      .as(Scenario::new);
  }

  @Property(tries = 40)
  void everyWriteTakesEffect(@ForAll("scenarios") final Scenario scenario) throws IOException {
    System.out.println("Full-page history: " + scenario);
    if (scenario.xml()) {
      new History<>(scenario, new Xml()).run();
    } else {
      new History<>(scenario, new Json()).run();
    }
  }

  static void runOverflowHeapRegression() throws IOException {
    final Scenario scenario =
        new Scenario(true, new Settings(VersioningType.INCREMENTAL, 1, StringCompressionType.FSST, false, true, true),
            3, AfterCommitState.KEEP_OPEN, Lengths.LIMITS, 1_100,
            List.of(new Step(Kind.REMOVE, 30, 365_526, 4), new Step(Kind.REMOVE, 6, 667_817, 30)));
    new History<>(scenario, new Xml()).run(Runtime.getRuntime().maxMemory() / 2);
  }

  /** What a record of the model is. */
  enum Type {
    OBJECT, ARRAY, STRING, NUMBER, BOOLEAN, ELEMENT, ATTRIBUTE, TEXT, COMMENT, INSTRUCTION;

    private boolean isContainer() {
      return this == OBJECT || this == ARRAY || this == ELEMENT;
    }
  }

  /** One record of the model. */
  private static final class Entry {
    private final Type type;
    private final List<Entry> children = new ArrayList<>();
    private Entry parent;
    private long key;
    /** {@code null} for a record without a name. */
    private String name;
    /** {@code null} for a container. */
    private Object value;
    private String deweyId;

    private Entry(final Type type, final Entry parent) {
      this.type = type;
      this.parent = parent;
    }

    private boolean isWithin(final Entry ancestor) {
      for (Entry entry = this; entry != null; entry = entry.parent) {
        if (entry == ancestor) {
          return true;
        }
      }
      return false;
    }
  }

  /** Runs one scenario against the store and the model. */
  private static final class History<S extends ResourceSession<R, W>, R extends NodeReadOnlyTrx & NodeCursor, W extends NodeTrx & NodeCursor> {
    private final Scenario scenario;
    private final Format<S, R, W> format;
    /** Every record but the root, in no particular order. */
    private final List<Entry> entries = new ArrayList<>();
    private Entry root;
    /** No name twice: inserting an attribute that exists changes its value instead. */
    private int names;

    private History(final Scenario scenario, final Format<S, R, W> format) {
      this.scenario = scenario;
      this.format = format;
    }

    private void run() throws IOException {
      run(Long.MAX_VALUE);
    }

    private void run(final long maxLiveHeapBytes) throws IOException {
      final Path directory = Files.createTempDirectory("sirix-full-page-");
      final Path path = directory.resolve("db");
      try {
        format.create(path);
        try (final var database = format.open(path)) {
          database.createResource(resource(scenario.settings()));
        }
        int next = 0;
        do {
          next = write(path, next, maxLiveHeapBytes);
          Databases.clearGlobalCaches();
          read(path);
        } while (next < scenario.steps().size());
      } finally {
        format.remove(path);
        Files.deleteIfExists(directory);
      }
    }

    private static ResourceConfiguration resource(final Settings settings) {
      return ResourceConfiguration.newBuilder(RESOURCE)
                                  .versioningApproach(settings.versioning())
                                  .maxNumberOfRevisionsToRestore(settings.window())
                                  .stringCompressionType(settings.compression())
                                  .hashType(settings.hashes()
                                      ? HashType.ROLLING
                                      : HashType.NONE)
                                  .descendantCounts(settings.hashes())
                                  .storeChildCount(settings.childCounts())
                                  .useDeweyIDs(settings.deweyIds())
                                  .build();
    }

    /** Applies the steps up to the next reopen in one write transaction. */
    private int write(final Path path, final int first, final long maxLiveHeapBytes) {
      int next = first;
      try (final var database = format.open(path);
          final S session = database.beginResourceSession(RESOURCE);
          final W wtx = scenario.autoCommit() == 0
              ? session.beginNodeTrx()
              : session.beginNodeTrx(scenario.autoCommit(), scenario.afterCommit())) {
        if (root == null) {
          root = new Entry(format.rootType(), null);
          root.key = format.insertRoot(wtx);
          final Random random = new Random(scenario.initial());
          for (int i = 0; i < scenario.initial(); i++) {
            insert(wtx, random.nextInt(2_000), random);
            if (maxLiveHeapBytes != Long.MAX_VALUE && (i + 1) % 100 == 0) {
              checkLiveHeap(maxLiveHeapBytes, i + 1);
            }
          }
        } else {
          checkAll(wtx, "in the new transaction");
        }
        while (next < scenario.steps().size()) {
          final Step step = scenario.steps().get(next++);
          if (step.kind() == Kind.REOPEN) {
            break;
          }
          if (step.kind() == Kind.COMMIT) {
            wtx.commit();
            checkAll(wtx, "after the commit of step " + next);
            continue;
          }
          final Random random = new Random(step.seed());
          for (int i = 0; i < step.repeat(); i++) {
            apply(wtx, step.kind(), step.position() + 7 * i, random);
          }
          checkAll(wtx, "after step " + next);
        }
        wtx.commit();
        if (maxLiveHeapBytes != Long.MAX_VALUE) {
          checkLiveHeap(maxLiveHeapBytes, scenario.initial());
        }
      }
      return next;
    }

    private static void checkLiveHeap(final long bound, final int records) {
      System.gc();
      final Runtime runtime = Runtime.getRuntime();
      final long used = runtime.totalMemory() - runtime.freeMemory();
      assertTrue(used < bound, "Live heap after " + records + " initial records: " + used + " B, bound " + bound);
      System.out.println("Live heap after " + records + " initial records: " + used + " B");
    }

    private void read(final Path path) {
      try (final var database = format.open(path);
          final S session = database.beginResourceSession(RESOURCE);
          final R rtx = session.beginNodeReadOnlyTrx()) {
        checkAll(rtx, "after a reopen");
      }
    }

    private void apply(final W wtx, final Kind kind, final int position, final Random random) {
      switch (kind) {
        case INSERT -> insert(wtx, position, random);
        case SET_VALUE -> setValue(wtx, position, random);
        case RENAME -> rename(wtx, position, random);
        case MOVE -> move(wtx, position, random);
        case REMOVE -> remove(wtx, position);
        default -> throw new IllegalArgumentException(kind.toString());
      }
    }

    private void insert(final W wtx, final int position, final Random random) {
      // Few containers with many children each: their records change with every insert.
      final Entry found = find(position, candidate -> candidate.type.isContainer());
      final Entry parent = found == null || random.nextInt(3) > 0
          ? root
          : found;
      final Entry entry = new Entry(format.typeBelow(parent, random), parent);
      if (format.isNamed(entry)) {
        entry.name = name(random);
      }
      entry.value = value(entry, random);
      assertTrue(wtx.moveTo(parent.key));
      entry.key = format.insertAsFirstChild(wtx, entry);
      if (entry.type != Type.ATTRIBUTE) {
        parent.children.add(0, entry);
      }
      entries.add(entry);
      entry.deweyId = deweyId(wtx, entry);
      checkNear(wtx, entry, random);
    }

    private Object value(final Entry entry, final Random random) {
      return switch (entry.type) {
        case OBJECT, ARRAY, ELEMENT -> null;
        case BOOLEAN -> !Boolean.TRUE.equals(entry.value);
        // More than 64 bits always, so that the store returns the type the model holds.
        case NUMBER ->
          BigInteger.ONE.shiftLeft(70 + 4 * Math.min(length(random), 5_000)).add(BigInteger.valueOf(random.nextInt()));
        case STRING, ATTRIBUTE, COMMENT, INSTRUCTION -> text(random, 0);
        // An empty text is no record.
        case TEXT -> text(random, 1);
      };
    }

    private void setValue(final W wtx, final int position, final Random random) {
      final Entry entry = find(position, candidate -> candidate.value != null);
      if (entry == null) {
        return;
      }
      entry.value = value(entry, random);
      assertTrue(wtx.moveTo(entry.key));
      format.setValue(wtx, entry);
      assertEquals(entry.key, wtx.getNodeKey(), "the cursor stays");
      assertEquals(entry.value, format.valueOf(wtx, entry), "right after the change, without a move");
      checkNear(wtx, entry, random);
    }

    private void rename(final W wtx, final int position, final Random random) {
      final Entry entry = find(position, candidate -> candidate.name != null);
      if (entry == null) {
        return;
      }
      entry.name = name(random);
      assertTrue(wtx.moveTo(entry.key));
      format.rename(wtx, entry.name);
      checkNear(wtx, entry, random);
    }

    private void move(final W wtx, final int position, final Random random) {
      // An element holds one text at most, so no two texts ever meet and merge.
      final Entry entry = find(position, candidate -> candidate.type != Type.ATTRIBUTE && candidate.type != Type.TEXT);
      if (entry == null || !format.canMove(scenario.settings())) {
        return;
      }
      final Entry former = entry.parent;
      final Entry target = find(random.nextInt(2_000), candidate -> candidate.type == former.type
          && !candidate.isWithin(entry) && !candidate.children.contains(entry));
      if (target != null && random.nextBoolean()) {
        assertTrue(wtx.moveTo(target.key));
        format.moveToFirstChild(wtx, entry.key);
        former.children.remove(entry);
        target.children.add(0, entry);
        entry.parent = target;
      } else {
        final Entry sibling = former.children.get(random.nextInt(former.children.size()));
        if (sibling == entry) {
          return;
        }
        assertTrue(wtx.moveTo(sibling.key));
        format.moveToRightSibling(wtx, entry.key);
        former.children.remove(entry);
        former.children.add(former.children.indexOf(sibling) + 1, entry);
      }
      refreshDeweyIds(wtx, entry);
      checkNear(wtx, entry, random);
      check(wtx, former, "after the call, the former parent");
    }

    private void remove(final W wtx, final int position) {
      final Entry entry = find(position, candidate -> candidate.children.isEmpty() && !hasAttributes(candidate));
      if (entry == null) {
        return;
      }
      assertTrue(wtx.moveTo(entry.key));
      format.remove(wtx);
      entry.parent.children.remove(entry);
      entries.remove(entry);
      check(wtx, entry.parent, "after a removal");
      assertFalse(wtx.moveTo(entry.key), "the removed record is gone");
    }

    private boolean hasAttributes(final Entry element) {
      return entries.stream().anyMatch(candidate -> candidate.type == Type.ATTRIBUTE && candidate.parent == element);
    }

    private Entry find(final int position, final Predicate<Entry> fits) {
      for (int i = 0; i < entries.size(); i++) {
        final Entry entry = entries.get((position + i) % entries.size());
        if (fits.test(entry)) {
          return entry;
        }
      }
      return null;
    }

    private int length(final Random random) {
      return switch (scenario.lengths()) {
        case LIMITS ->
          Math.clamp(LENGTH_LIMITS[random.nextInt(LENGTH_LIMITS.length)] + random.nextInt(-3, 4), 0, 100_000);
        case LARGEST_INLINE -> random.nextInt(930, 1_040);
        case FULL_PAGE -> random.nextInt(150, 350);
        case ANY -> random.nextInt(8) == 0
            ? random.nextInt(100_001)
            : random.nextInt(1_100);
      };
    }

    private String text(final Random random, final int shortest) {
      final int length = Math.max(shortest, length(random));
      final StringBuilder text = new StringBuilder(length + 16);
      final boolean compressible = random.nextBoolean();
      while (text.length() < length) {
        if (compressible) {
          text.append("value").append(random.nextInt(1_000)).append(' ');
        } else {
          text.append((char) ('a' + random.nextInt(26)));
        }
      }
      text.setLength(length);
      return text.toString();
    }

    private String name(final Random random) {
      final String unique = "name" + names++;
      return random.nextInt(20) == 0
          ? unique + "n".repeat(length(random))
          : unique;
    }

    private String deweyId(final NodeReadOnlyTrx trx, final Entry entry) {
      if (!scenario.settings().deweyIds()) {
        return null;
      }
      assertTrue(((NodeCursor) trx).moveTo(entry.key));
      return trx.getDeweyID().toString();
    }

    private void refreshDeweyIds(final W wtx, final Entry entry) {
      entry.deweyId = deweyId(wtx, entry);
      for (final Entry child : entry.children) {
        refreshDeweyIds(wtx, child);
      }
    }

    private void checkNear(final W wtx, final Entry entry, final Random random) {
      check(wtx, entry, "after the call");
      check(wtx, entry.parent, "after the call, the parent");
      final int index = entry.parent.children.indexOf(entry);
      if (index > 0) {
        check(wtx, entry.parent.children.get(index - 1), "after the call, the left sibling");
      }
      if (index >= 0 && index + 1 < entry.parent.children.size()) {
        check(wtx, entry.parent.children.get(index + 1), "after the call, the right sibling");
      }
      check(wtx, entries.get(random.nextInt(entries.size())), "after the call, another record");
    }

    private <T extends NodeReadOnlyTrx & NodeCursor> void checkAll(final T trx, final String context) {
      check(trx, root, context);
      for (final Entry entry : entries) {
        check(trx, entry, context);
      }
      if (scenario.settings().hashes()) {
        RollingHashOracle.assertStoredHashesEqualFullRehash(key -> trx instanceof NodeTrx writer
            ? writer.getStorageEngineWriter().getRecord(key, IndexType.DOCUMENT, -1)
            : trx.getStorageEngineReader().getRecord(key, IndexType.DOCUMENT, -1), context);
        CountOracle.assertExact(trx, context);
      }
    }

    private <T extends NodeReadOnlyTrx & NodeCursor> void check(final T trx, final Entry entry, final String where) {
      final String context = where + ": record " + entry.key;
      assertTrue(trx.moveTo(entry.key), context);
      if (entry.name != null) {
        assertEquals(entry.name, trx.getName().getLocalName(), context);
      }
      if (entry.value != null) {
        assertEquals(entry.value, format.valueOf(trx, entry), context);
      }
      if (entry.deweyId != null) {
        assertEquals(entry.deweyId, trx.getDeweyID().toString(), context);
      }
      if (entry.parent == null) {
        return;
      }
      assertEquals(entry.parent.key, trx.getParentKey(), context);
      if (entry.type != Type.ATTRIBUTE) {
        final List<Entry> siblings = entry.parent.children;
        final int index = siblings.indexOf(entry);
        assertEquals(keyAt(siblings, index - 1), trx.getLeftSiblingKey(), context);
        assertEquals(keyAt(siblings, index + 1), trx.getRightSiblingKey(), context);
        assertEquals(keyAt(entry.children, 0), trx.getFirstChildKey(), context);
      }
    }

    private static long keyAt(final List<Entry> siblings, final int index) {
      return index >= 0 && index < siblings.size()
          ? siblings.get(index).key
          : -1L;
    }
  }

  /** The calls of one data model. */
  private interface Format<S extends ResourceSession<R, W>, R extends NodeReadOnlyTrx & NodeCursor, W extends NodeTrx & NodeCursor> {
    void create(Path path);

    Database<S> open(Path path);

    void remove(Path path);

    Type rootType();

    long insertRoot(W wtx);

    /** Chooses what to insert below a container. */
    Type typeBelow(Entry parent, Random random);

    boolean isNamed(Entry entry);

    boolean canMove(Settings settings);

    long insertAsFirstChild(W wtx, Entry entry);

    void setValue(W wtx, Entry entry);

    void rename(W wtx, String name);

    void moveToFirstChild(W wtx, long key);

    void moveToRightSibling(W wtx, long key);

    void remove(W wtx);

    Object valueOf(NodeReadOnlyTrx trx, Entry entry);
  }

  private static final class Json implements Format<JsonResourceSession, JsonNodeReadOnlyTrx, JsonNodeTrx> {
    private static final Type[] TYPES = {Type.STRING, Type.STRING, Type.STRING, Type.STRING, Type.STRING, Type.NUMBER,
        Type.BOOLEAN, Type.OBJECT, Type.ARRAY};

    @Override
    public void create(final Path path) {
      Databases.createJsonDatabase(new DatabaseConfiguration(path));
    }

    @Override
    public Database<JsonResourceSession> open(final Path path) {
      return Databases.openJsonDatabase(path);
    }

    @Override
    public void remove(final Path path) {
      Databases.removeDatabase(path);
    }

    @Override
    public Type rootType() {
      return Type.OBJECT;
    }

    @Override
    public long insertRoot(final JsonNodeTrx wtx) {
      return wtx.insertObjectAsFirstChild().getNodeKey();
    }

    @Override
    public Type typeBelow(final Entry parent, final Random random) {
      return TYPES[random.nextInt(TYPES.length)];
    }

    @Override
    public boolean isNamed(final Entry entry) {
      return entry.parent.type == Type.OBJECT;
    }

    @Override
    public boolean canMove(final Settings settings) {
      return true;
    }

    @Override
    public long insertAsFirstChild(final JsonNodeTrx wtx, final Entry entry) {
      if (entry.name != null) {
        final ObjectRecordValue<?> value = switch (entry.type) {
          case OBJECT -> new ObjectValue();
          case ARRAY -> new ArrayValue();
          case NUMBER -> new NumberValue((Number) entry.value);
          case BOOLEAN -> new BooleanValue((Boolean) entry.value);
          default -> new StringValue((String) entry.value);
        };
        return wtx.insertObjectRecordAsFirstChild(entry.name, value).getNodeKey();
      }
      return (switch (entry.type) {
        case OBJECT -> wtx.insertObjectAsFirstChild();
        case ARRAY -> wtx.insertArrayAsFirstChild();
        case NUMBER -> wtx.insertNumberValueAsFirstChild((Number) entry.value);
        case BOOLEAN -> wtx.insertBooleanValueAsFirstChild((Boolean) entry.value);
        default -> wtx.insertStringValueAsFirstChild((String) entry.value);
      }).getNodeKey();
    }

    @Override
    public void setValue(final JsonNodeTrx wtx, final Entry entry) {
      switch (entry.type) {
        case NUMBER -> wtx.setNumberValue((Number) entry.value);
        case BOOLEAN -> wtx.setBooleanValue((Boolean) entry.value);
        default -> wtx.setStringValue((String) entry.value);
      }
    }

    @Override
    public void rename(final JsonNodeTrx wtx, final String name) {
      wtx.setObjectKeyName(name);
    }

    @Override
    public void moveToFirstChild(final JsonNodeTrx wtx, final long key) {
      wtx.moveSubtreeToFirstChild(key);
    }

    @Override
    public void moveToRightSibling(final JsonNodeTrx wtx, final long key) {
      wtx.moveSubtreeToRightSibling(key);
    }

    @Override
    public void remove(final JsonNodeTrx wtx) {
      wtx.remove();
    }

    @Override
    public Object valueOf(final NodeReadOnlyTrx trx, final Entry entry) {
      final JsonNodeReadOnlyTrx reader = (JsonNodeReadOnlyTrx) trx;
      return switch (entry.type) {
        case NUMBER -> reader.getNumberValue();
        case BOOLEAN -> reader.getBooleanValue();
        default -> reader.getValue();
      };
    }
  }

  private static final class Xml implements Format<XmlResourceSession, XmlNodeReadOnlyTrx, XmlNodeTrx> {
    private static final Type[] TYPES = {Type.ATTRIBUTE, Type.ATTRIBUTE, Type.ATTRIBUTE, Type.TEXT, Type.TEXT,
        Type.COMMENT, Type.COMMENT, Type.INSTRUCTION, Type.ELEMENT, Type.ELEMENT};

    @Override
    public void create(final Path path) {
      Databases.createXmlDatabase(new DatabaseConfiguration(path));
    }

    @Override
    public Database<XmlResourceSession> open(final Path path) {
      return Databases.openXmlDatabase(path);
    }

    @Override
    public void remove(final Path path) {
      Databases.removeDatabase(path);
    }

    @Override
    public Type rootType() {
      return Type.ELEMENT;
    }

    @Override
    public long insertRoot(final XmlNodeTrx wtx) {
      return wtx.insertElementAsFirstChild(new QNm("root")).getNodeKey();
    }

    @Override
    public Type typeBelow(final Entry parent, final Random random) {
      final Type type = TYPES[random.nextInt(TYPES.length)];
      return type == Type.TEXT && parent.children.stream().anyMatch(child -> child.type == Type.TEXT)
          ? Type.COMMENT
          : type;
    }

    @Override
    public boolean isNamed(final Entry entry) {
      return entry.type == Type.ELEMENT || entry.type == Type.ATTRIBUTE || entry.type == Type.INSTRUCTION;
    }

    @Override
    public boolean canMove(final Settings settings) {
      return !settings.deweyIds();
    }

    @Override
    public long insertAsFirstChild(final XmlNodeTrx wtx, final Entry entry) {
      final String value = (String) entry.value;
      return (switch (entry.type) {
        case ELEMENT -> wtx.insertElementAsFirstChild(new QNm(entry.name));
        case ATTRIBUTE -> wtx.insertAttribute(new QNm(entry.name), value);
        case INSTRUCTION -> wtx.insertPIAsFirstChild(entry.name, value);
        case COMMENT -> wtx.insertCommentAsFirstChild(value);
        default -> wtx.insertTextAsFirstChild(value);
      }).getNodeKey();
    }

    @Override
    public void setValue(final XmlNodeTrx wtx, final Entry entry) {
      wtx.setValue((String) entry.value);
    }

    @Override
    public void rename(final XmlNodeTrx wtx, final String name) {
      wtx.setName(new QNm(name));
    }

    @Override
    public void moveToFirstChild(final XmlNodeTrx wtx, final long key) {
      wtx.moveSubtreeToFirstChild(key);
    }

    @Override
    public void moveToRightSibling(final XmlNodeTrx wtx, final long key) {
      wtx.moveSubtreeToRightSibling(key);
    }

    @Override
    public void remove(final XmlNodeTrx wtx) {
      wtx.remove();
    }

    @Override
    public Object valueOf(final NodeReadOnlyTrx trx, final Entry entry) {
      return trx.getValue();
    }
  }
}
