/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.budget;

import com.sun.management.ThreadMXBean;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexType;
import io.sirix.io.IOStorage;
import io.sirix.io.Reader;
import io.sirix.io.StorageProvider;
import io.sirix.io.StorageProviders;
import io.sirix.io.StorageType;
import io.sirix.io.Writer;
import io.sirix.node.NodeKind;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.PageReference;
import io.sirix.page.interfaces.Page;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.Constants;
import io.sirix.settings.VersioningType;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import java.util.stream.Stream;

/**
 * Counts what a change of a stored document costs: the table <em>What an update costs</em> of docs/ROW_FORM_BUILD.md. It uses what a
 * commit from before the row form has too, so that the same source counts both.
 *
 * <pre>
 *   RowUpdateCounts STORE   DIRECTORY CONTRACTS|ORDERS|FILE RECORDS
 *   RowUpdateCounts BYTES   DIRECTORY VERSIONING CASES CHANGES
 *   RowUpdateCounts SERIES  DIRECTORY VERSIONING ONE|PAGE COMMITS
 *   RowUpdateCounts COUNT   DIRECTORY VERSIONING CASES CHANGES
 *   RowUpdateCounts READS   DIRECTORY VERSIONING CASES CHANGES COMMITS
 *   RowUpdateCounts LATENCY DIRECTORY VERSIONING CASES CHANGES SECONDS
 * </pre>
 *
 * <p>
 * {@code STORE} writes the document once for each versioning type. The others work on a copy, so each case begins with the same pages.
 * {@code CASES} and {@code CHANGES}, the number of records that one commit changes, are lists with commas. {@code BYTES} prints for each
 * case the stored bytes, the pages written and read and the bytes allocated, and {@code SERIES} the pages of 200 small commits in a row.
 * {@code COUNT} has to run under {@code valgrind --tool=callgrind --instr-atstart=no --separate-threads=yes} with
 * {@code -XX:TieredStopAtLevel=1 -XX:ActiveProcessorCount=1}; it writes the dumps {@code CASE/CHANGES/change}, {@code /commit} and
 * {@code /read}. {@code READS} runs under the same conditions and counts the read alone, after each of so many commits to one store: the
 * dump {@code CASE/CHANGES/N} is the read after commit {@code N}, so that the work of a first run can be told from that of any other.
 * {@code LATENCY} prints the median and the 99th percentile of the time of a change with its commit, for the first
 * 100 commits of the process and after it has run for so many seconds.
 * </p>
 */
public final class RowUpdateCounts {

  /** What is done to a record. */
  enum Case {
    /** Another number of the same class. */
    NUMBER,
    /** Another text of the same length. */
    TEXT,
    /** A number that needs more or fewer bytes. */
    WIDTH,
    /** A text in place of a number, and a number in place of that text. */
    TYPE,
    /** A new record behind the last one. */
    APPEND,
    /** A new record in the middle. */
    INSERT,
    /** A record less. */
    DELETE,
    /** Another name for a field of the record. */
    RENAME,
    /** One more field. */
    FIELD
  }

  private static final String RESOURCE = "resource";
  private static final String PROVIDER = "FILE_CHANNEL";
  private static final int PAGE_BITS = Constants.NDP_NODE_COUNT_EXPONENT;
  private static final int FIRST_COMMITS = 100;
  private static final long LARGE = 5_000_000_000_000L;
  private static final ThreadMXBean THREADS = (ThreadMXBean) ManagementFactory.getThreadMXBean();

  private RowUpdateCounts() {}

  // ----- The documents

  /** The records of a document, each as the text of a JSON object. */
  private static List<String> records(final String data, final int records) throws IOException {
    return switch (data) {
      case "CONTRACTS" -> contracts(records);
      case "ORDERS" -> orders(records);
      case "FILE" -> {
        try (Stream<String> lines = Files.lines(Path.of(System.getProperty("row.write.file")))) {
          yield lines.limit(records).toList();
        }
      }
      default -> throw new IllegalArgumentException("no data named " + data);
    };
  }

  /** Flat records of one shape, each with a text that no other one has. Their pages are near the limit of the choice. */
  static List<String> contracts(final int records) {
    final Random random = new Random(1);
    final String[] states = {"open", "signed", "closed"};
    final List<String> contracts = new ArrayList<>(records);
    for (int i = 0; i < records; i++) {
      contracts.add("{\"id\":" + i + ",\"supplier\":\"S-" + (1_000 + random.nextInt(500)) + "\",\"amount\":" + random.nextInt(1_000_000)
          + ",\"from\":\"2024-" + (10 + random.nextInt(3)) + "-" + (10 + random.nextInt(18)) + "T00:00:00Z\",\"state\":\""
          + states[random.nextInt(states.length)] + "\",\"active\":" + random.nextBoolean() + ",\"note\":\"contract " + random.nextInt()
          + "\"}");
    }
    return contracts;
  }

  /** Records with a list of one to four objects, so that there are a few shapes. */
  static List<String> orders(final int records) {
    final Random random = new Random(3);
    final String[] states = {"new", "paid", "sent", "done"};
    final List<String> orders = new ArrayList<>(records);
    for (int i = 0; i < records; i++) {
      final StringBuilder order = new StringBuilder(256).append("{\"order\":").append(100_000 + i);
      order.append(",\"customer\":\"C").append(10_000 + random.nextInt(900)).append("\",\"placed\":\"2025-0").append(1 + random.nextInt(9));
      order.append('-').append(10 + random.nextInt(18)).append("T1").append(random.nextInt(10)).append(":3").append(random.nextInt(10));
      order.append(":00Z\",\"state\":\"").append(states[random.nextInt(states.length)]).append("\",\"items\":[");
      final int items = 1 + random.nextInt(4);
      for (int item = 0; item < items; item++) {
        order.append(item == 0
            ? "{\"article\":\"A-"
            : ",{\"article\":\"A-").append(1_000 + random.nextInt(3_000)).append("\",\"pieces\":").append(1 + random.nextInt(20));
        order.append(",\"price\":").append(random.nextInt(500)).append('.').append(10 + random.nextInt(89)).append('}');
      }
      orders.add(order.append("]}").toString());
    }
    return orders;
  }

  // ----- The pages that go to the storage and come from it

  /** A stored page: what it holds, its bytes, and the older pages with which a reader has to lay it together. */
  record Written(String holds, long offset, int fragments) {
  }

  /** Stands between the engine and the file, and notes each page. */
  static final class Pages implements StorageProvider, AutoCloseable {
    private final List<Written> written = new ArrayList<>();
    private int read;

    @Override
    public void close() {
      providers().remove(PROVIDER, this);
    }

    @Override
    public String getName() {
      return PROVIDER;
    }

    @Override
    public boolean isAvailable() {
      return true;
    }

    @Override
    public IOStorage createStorage(final ResourceConfiguration configuration) {
      final IOStorage storage = StorageType.FILE_CHANNEL.getInstance(configuration);
      return proxy(IOStorage.class, storage, (_, _, result) -> switch (result) {
        case final Writer writer -> proxy(Writer.class, writer, this::note);
        case final Reader reader -> proxy(Reader.class, reader, this::note);
        case null, default -> result;
      });
    }

    private synchronized Object note(final String method, final Object[] arguments, final Object result) {
      if (method.equals("write")) {
        final PageReference reference = (PageReference) arguments[1];
        written.add(new Written(holds((Page) arguments[2]), reference.getKey(), reference.getPageFragments().size()));
      }
      switch (result) {
        case final Page _ -> read++;
        case final Page[] batch -> read += (int) Arrays.stream(batch).filter(page -> page != null).count();
        case final CompletableFuture<?> later -> {
          return later.thenApply(page -> note("", arguments, page));
        }
        case null, default -> {
          // No page was read.
        }
      }
      return result;
    }

    private static String holds(final Page page) {
      if (page instanceof final KeyValueLeafPage leaf) {
        return leaf.getIndexType() == IndexType.DOCUMENT
            ? "data"
            : leaf.getIndexType().toString();
      }
      return page.getClass().getSimpleName();
    }

    synchronized List<Written> takeWritten() {
      final List<Written> taken = List.copyOf(written);
      written.clear();
      return taken;
    }

    synchronized int takeRead() {
      final int taken = read;
      read = 0;
      return taken;
    }
  }

  @FunctionalInterface
  private interface Results {
    Object of(String method, Object[] arguments, Object result);
  }

  private static <T> T proxy(final Class<T> type, final T target, final Results results) {
    return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, (_, method, arguments) -> {
      try {
        return results.of(method.getName(), arguments, method.invoke(target, arguments));
      } catch (final InvocationTargetException failure) {
        throw failure.getCause();
      }
    }));
  }

  @SuppressWarnings("unchecked")
  private static Map<String, StorageProvider> providers() {
    try {
      final Field field = StorageProviders.class.getDeclaredField("PROVIDERS");
      field.setAccessible(true);
      return (Map<String, StorageProvider>) field.get(null);
    } catch (final ReflectiveOperationException failure) {
      throw new IllegalStateException("no way to the storage providers", failure);
    }
  }

  /** Notes the pages of the resources that are opened from now on. */
  static Pages install() {
    final Pages pages = new Pages();
    if (providers().putIfAbsent(PROVIDER, pages) != null) {
      throw new IllegalStateException("something else stands in front of the file already");
    }
    return pages;
  }

  /** The bytes of a page with its length, up to the place of the next one. */
  static long bytes(final FileChannel file, final Written page) throws IOException {
    final ByteBuffer length = ByteBuffer.allocate(Integer.BYTES).order(ByteOrder.nativeOrder());
    file.read(length, page.offset());
    return Integer.BYTES + length.getInt(0) + 7 & ~7L;
  }

  // ----- The stores

  private static void store(final Path directory, final String data, final int records) throws IOException {
    store(directory, records(data, records), VersioningType.values());
  }

  /** Write the document once for each versioning type. */
  static void store(final Path directory, final List<String> lines, final VersioningType... versionings) throws IOException {
    Files.createDirectories(directory);
    Files.write(directory.resolve("records"), lines);
    for (final VersioningType versioning : versionings) {
      final Path file = directory.resolve(versioning.name());
      Databases.createJsonDatabase(new DatabaseConfiguration(file));
      try (Database<JsonResourceSession> database = Databases.openJsonDatabase(file)) {
        database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                     .versioningApproach(versioning)
                                                     .maxNumberOfRevisionsToRestore(3)
                                                     .storageType(StorageType.FILE_CHANNEL)
                                                     .build());
        try (JsonResourceSession session = database.beginResourceSession(RESOURCE);
            JsonNodeTrx writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[" + String.join(",", lines) + "]"), JsonNodeTrx.Commit.NO);
          writer.commit();
        }
      }
      System.out.println(versioning + " " + Files.size(data(file)));
    }
  }

  private static Path copy(final Path directory) throws IOException {
    final Path target = Files.createTempDirectory("row-update-counts").resolve("db");
    try (Stream<Path> files = Files.walk(directory)) {
      for (final Path file : files.toList()) {
        Files.copy(file, target.resolve(directory.relativize(file).toString()));
      }
    }
    return target;
  }

  private static void delete(final Path directory) throws IOException {
    try (Stream<Path> files = Files.walk(directory.getParent())) {
      for (final Path file : files.sorted(Comparator.reverseOrder()).toList()) {
        Files.delete(file);
      }
    }
  }

  // ----- The changes

  /** A copy of a store that is open for changes. */
  static final class Store implements AutoCloseable {
    private final Path file;
    private final Database<JsonResourceSession> database;
    private final JsonResourceSession session;
    private final JsonNodeTrx writer;
    private final List<String> lines;
    private final long array;
    /** For each record its key, that of its first field with a number, and that of its first one with a text. */
    private final long[] records;
    private final long[] numbers;
    private final long[] texts;
    private int commits;

    FileChannel pages() throws IOException {
      return FileChannel.open(data(file));
    }

    int records() {
      return records.length;
    }

    void commit() {
      writer.commit();
    }

    /** The records whose first number is on the page with the number in the middle. */
    int[] ofOnePage() {
      final long page = numbers[numbers.length / 2] >>> PAGE_BITS;
      return IntStream.range(0, numbers.length).filter(record -> numbers[record] >>> PAGE_BITS == page).toArray();
    }

    Store(final Path directory, final VersioningType versioning) throws IOException {
      file = copy(directory.resolve(versioning.name()));
      lines = Files.readAllLines(directory.resolve("records"));
      database = Databases.openJsonDatabase(file);
      session = database.beginResourceSession(RESOURCE);
      writer = session.beginNodeTrx();
      records = new long[lines.size()];
      numbers = new long[lines.size()];
      texts = new long[lines.size()];
      writer.moveToDocumentRoot();
      writer.moveToFirstChild();
      array = writer.getNodeKey();
      writer.moveToFirstChild();
      int record = 0;
      do {
        records[record] = writer.getNodeKey();
        numbers[record] = field(NodeKind.OBJECT_NAMED_NUMBER);
        texts[record++] = field(NodeKind.OBJECT_NAMED_STRING);
      } while (writer.moveToRightSibling());
      Databases.getGlobalBufferManager().clearAllCaches();
    }

    private long field(final NodeKind kind) {
      final long record = writer.getNodeKey();
      long found = -1;
      for (boolean there = writer.moveToFirstChild(); there && found < 0; there = writer.moveToRightSibling()) {
        found = writer.getKind() == kind
            ? writer.getNodeKey()
            : -1;
      }
      writer.moveTo(record);
      return found;
    }

    /** The records of the next commit, spread over the whole document. */
    int[] next(final int changes) {
      final int[] next = new int[Math.min(changes, records.length)];
      final int first = commits++ * 131;
      for (int i = 0; i < next.length; i++) {
        next[i] = (int) ((first + (long) i * records.length / next.length) % records.length);
      }
      return next;
    }

    /** Change a record. A case that needs a number writes one in the place of anything else. */
    void change(final Case wanted, final int record) {
      writer.moveTo(numbers[record]);
      final Case change = (wanted == Case.NUMBER || wanted == Case.WIDTH) && writer.getKind() != NodeKind.OBJECT_NAMED_NUMBER
          ? Case.TYPE
          : wanted;
      switch (change) {
        case NUMBER -> {
          writer.moveTo(numbers[record]);
          writer.setNumberValue(next(writer.getNumberValue()));
        }
        case TEXT -> {
          writer.moveTo(texts[record]);
          writer.setStringValue(next(writer.getValue()));
        }
        case WIDTH -> {
          writer.moveTo(numbers[record]);
          writer.setNumberValue(writer.getNumberValue().longValue() == LARGE
              ? 7
              : LARGE);
        }
        case TYPE -> {
          writer.moveTo(numbers[record]);
          writer.replaceObjectRecordValue(writer.getKind() == NodeKind.OBJECT_NAMED_NUMBER
              ? new StringValue("none")
              : new NumberValue(7));
          numbers[record] = writer.getNodeKey();
        }
        case APPEND -> {
          writer.moveTo(array);
          writer.insertSubtreeAsLastChild(JsonShredder.createStringReader(lines.get(record)), JsonNodeTrx.Commit.NO);
        }
        case INSERT -> {
          writer.moveTo(records[record]);
          writer.insertSubtreeAsRightSibling(JsonShredder.createStringReader(lines.get(record)), JsonNodeTrx.Commit.NO);
        }
        case DELETE -> {
          writer.moveTo(records[record]);
          writer.remove();
        }
        case RENAME -> {
          writer.moveTo(numbers[record]);
          writer.setObjectKeyName(writer.getName().getLocalName().equals("renamed")
              ? "another"
              : "renamed");
        }
        case FIELD -> {
          writer.moveTo(records[record]);
          writer.insertObjectRecordAsLastChild("added" + commits, new NumberValue(7));
        }
      }
    }

    private static Number next(final Number value) {
      return switch (value) {
        case final Integer number -> number ^ 1;
        case final Long number -> number ^ 1L;
        case final BigDecimal number -> number.add(number.ulp());
        default -> value.doubleValue() + 1;
      };
    }

    private static String next(final String text) {
      if (text.isEmpty()) {
        return "";
      }
      final char last = text.charAt(text.length() - 1);
      return text.substring(0, text.length() - 1) + (last == 'x'
          ? 'y'
          : 'x');
    }

    /** Reads the fields of a record with a new reader, as the first one after a commit. */
    long read(final int record) {
      long sum = 0;
      try (JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
        if (!reader.moveTo(records[record])) {
          reader.moveTo(records[record + 1]);
        }
        for (boolean there = reader.moveToFirstChild(); there; there = reader.moveToRightSibling()) {
          sum += reader.getNodeKey() + switch (reader.getKind()) {
            case OBJECT_NAMED_NUMBER -> reader.getNumberValue().intValue();
            case OBJECT_NAMED_STRING -> reader.getValue().length();
            default -> 0;
          };
        }
      }
      return sum;
    }

    @Override
    public void close() throws IOException {
      writer.close();
      session.close();
      database.close();
      delete(file);
    }
  }

  /** How often a case can be repeated on one store, so that each commit finds the records it changes. */
  static int commits(final Case change, final int changes, final int records, final int wanted) {
    return change == Case.DELETE
        ? Math.max(1, Math.min(wanted, records / (2 * changes)))
        : wanted;
  }

  private static int wanted(final int changes) {
    return changes == 1
        ? 12
        : 3;
  }

  // ----- What is counted

  private static long allocated() {
    return THREADS.getTotalThreadAllocatedBytes();
  }

  private static void bytes(final Path directory, final VersioningType versioning, final Case[] cases, final int[] sizes)
      throws Exception {
    final Pages pages = install(); // for the life of the process
    for (final Case change : cases) {
      for (final int changes : sizes) {
        long[] sums = null;
        int rounds = 0;
        // The first store brings the classes of the case, and with them what is made once for a process.
        for (int run = 0; run < 2; run++) {
          try (Store store = new Store(directory, versioning); FileChannel file = store.pages()) {
            rounds = commits(change, changes, store.records.length, wanted(changes));
            sums = new long[10];
            for (int round = 0; round < rounds; round++) {
              commit(store, change, changes, pages, file, sums);
            }
          }
        }
        final StringBuilder line = new StringBuilder("@B " + versioning + " " + change + " " + changes);
        for (final long sum : sums) {
          line.append(' ').append(Math.round((double) sum / rounds));
        }
        System.out.println(line);
      }
    }
  }

  private static Path data(final Path database) throws IOException {
    try (Stream<Path> files = Files.walk(database)) {
      return files.filter(path -> path.endsWith("sirix.data")).findFirst().orElseThrow();
    }
  }

  /** Bytes of data, of shapes, of other pages; pages of data and of others; allocated by change, commit, read; pages read before and after. */
  private static void commit(final Store store, final Case change, final int changes, final Pages pages, final FileChannel file,
      final long[] sums) throws IOException {
    final int[] next = store.next(changes);
    pages.takeWritten();
    pages.takeRead();
    final long before = allocated();
    for (final int record : next) {
      store.change(change, record);
    }
    final long changed = allocated();
    store.writer.commit();
    final long committed = allocated();
    sums[8] += pages.takeRead();
    for (final Written page : pages.takeWritten()) {
      final int kind = page.holds().equals("data")
          ? 0
          : page.holds().contains("Shape")
              ? 1
              : 2;
      sums[kind] += bytes(file, page);
      sums[kind == 0
          ? 3
          : 4]++;
    }
    sums[5] += changed - before;
    sums[6] += committed - changed;
    final long start = allocated();
    store.read(next[0]);
    sums[7] += allocated() - start;
    sums[9] += pages.takeRead();
  }

  /** The pages of data of many commits in a row that change one record, or one record of a page after the other. */
  private static void series(final Path directory, final VersioningType versioning, final boolean one, final int commits)
      throws Exception {
    try (Pages pages = install(); Store store = new Store(directory, versioning); FileChannel file = store.pages()) {
      final int[] ofPage = store.ofOnePage();
      final StringBuilder each = new StringBuilder();
      long data = 0;
      long other = 0;
      int whole = 0;
      int longest = 0;
      for (int commit = 0; commit < commits; commit++) {
        store.change(Case.NUMBER, ofPage[one
            ? 0
            : commit % ofPage.length]);
        pages.takeWritten();
        store.writer.commit();
        for (final Written written : pages.takeWritten()) {
          final long bytes = bytes(file, written);
          if (written.holds().equals("data")) {
            data += bytes;
            each.append(' ').append(bytes).append('/').append(written.fragments());
            whole += written.fragments() == 0
                ? 1
                : 0;
            longest = Math.max(longest, written.fragments() + 1);
          } else {
            other += bytes;
          }
        }
      }
      Databases.getGlobalBufferManager().clearAllCaches();
      pages.takeRead();
      final long before = allocated();
      store.read(ofPage[0]);
      System.out.println("@S " + versioning + " " + (one
          ? "ONE"
          : "PAGE") + " records " + ofPage.length + " data " + data + " other " + other + " whole " + whole + " fragments " + longest
          + " read " + pages.takeRead() + " allocated " + (allocated() - before) + " each" + each);
    }
  }

  /** The dumps of valgrind, for native code of the first compiler. What its threads do is left out when the dumps are added up. */
  private static void count(final Path directory, final VersioningType versioning, final Case[] cases, final int[] sizes)
      throws Exception {
    for (final Case change : cases) {
      for (final int changes : sizes) {
        final int runs = changes < 1_000
            ? 3
            : 1;
        for (int run = 0; run < runs; run++) {
          warm(directory, versioning, change, changes);
        }
        try (Store store = new Store(directory, versioning)) {
          final int rounds = commits(change, changes, store.records.length, changes == 1
              ? 5
              : changes < 1_000
                  ? 2
                  : 1);
          final String name = change + "/" + changes;
          System.out.println("@R " + name + " " + rounds);
          System.gc();
          control("--instr=on");
          for (int round = 0; round < rounds; round++) {
            final int[] next = store.next(changes);
            control("--dump=between");
            for (final int record : next) {
              store.change(change, record);
            }
            control("--dump=" + name + "/change");
            store.writer.commit();
            control("--dump=" + name + "/commit");
            store.read(next[0]);
            control("--dump=" + name + "/read");
          }
          control("--instr=off");
        }
      }
    }
  }

  /** The first read after each of many commits to one store, as a dump of its own. Nothing is collected in between if the heap is large enough. */
  private static void countReads(final Path directory, final VersioningType versioning, final Case[] cases, final int[] sizes,
      final int commits) throws Exception {
    for (final Case change : cases) {
      for (final int changes : sizes) {
        warm(directory, versioning, change, changes);
        try (Store store = new Store(directory, versioning)) {
          System.gc();
          for (int commit = 1; commit <= commits(change, changes, store.records.length, commits); commit++) {
            final int[] next = store.next(changes);
            for (final int record : next) {
              store.change(change, record);
            }
            store.writer.commit();
            control("--instr=on");
            control("--dump=between");
            store.read(next[0]);
            control("--dump=" + change + "/" + changes + "/" + commit);
            control("--instr=off");
          }
        }
      }
    }
  }

  private static void warm(final Path directory, final VersioningType versioning, final Case change, final int changes)
      throws IOException {
    try (Store store = new Store(directory, versioning)) {
      final int rounds = commits(change, changes, store.records.length, changes == 1
          ? 20
          : changes < 1_000
              ? 3
              : 1);
      for (int round = 0; round < rounds; round++) {
        final int[] next = store.next(changes);
        for (final int record : next) {
          store.change(change, record);
        }
        store.writer.commit();
        store.read(next[0]);
      }
    }
  }

  private static void control(final String command) throws IOException, InterruptedException {
    RowReadCounts.control(command);
  }

  /** Times of a change with its commit. A store in which a case cannot go on is replaced by a new copy, which is not timed. */
  private static void latency(final Path directory, final VersioningType versioning, final Case[] cases, final int[] sizes,
      final int seconds) throws Exception {
    if (cases.length != 1 || sizes.length != 1) {
      throw new IllegalArgumentException("the first commits of a process are those of one case");
    }
    final Case change = cases[0];
    final int changes = sizes[0];
    final long[] first = new long[FIRST_COMMITS];
    times(directory, versioning, change, changes, first);
    final long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds);
    final long[] later = new long[FIRST_COMMITS];
    do {
      times(directory, versioning, change, changes, later);
    } while (System.nanoTime() < end);
    final long[] compiled = new long[changes == 1
        ? 10 * FIRST_COMMITS
        : FIRST_COMMITS];
    times(directory, versioning, change, changes, compiled);
    print(versioning + " " + change + " " + changes + " first", first);
    print(versioning + " " + change + " " + changes + " compiled", compiled);
  }

  private static void times(final Path directory, final VersioningType versioning, final Case change, final int changes,
      final long[] times) throws IOException {
    int done = 0;
    while (done < times.length) {
      try (Store store = new Store(directory, versioning)) {
        final int rounds = Math.min(times.length - done, commits(change, changes, store.records.length, times.length));
        for (int round = 0; round < rounds; round++) {
          final int[] next = store.next(changes);
          final long start = System.nanoTime();
          for (final int record : next) {
            store.change(change, record);
          }
          store.writer.commit();
          times[done++] = System.nanoTime() - start;
        }
      }
    }
  }

  private static void print(final String what, final long[] times) {
    Arrays.sort(times);
    System.out.println("@L " + what + " median " + times[times.length / 2] / 1_000 + " us, 99th percentile "
        + times[(int) Math.ceil(times.length * 0.99) - 1] / 1_000 + " us, " + times.length + " commits");
  }

  public static void main(final String[] arguments) throws Exception {
    final Path directory = Path.of(arguments[1]);
    if (arguments[0].equals("STORE")) {
      store(directory, arguments[2], Integer.parseInt(arguments[3]));
      return;
    }
    final VersioningType versioning = VersioningType.valueOf(arguments[2]);
    if (arguments[0].equals("SERIES")) {
      series(directory, versioning, arguments[3].equals("ONE"), Integer.parseInt(arguments[4]));
      return;
    }
    final Case[] cases = Stream.of(arguments[3].split(",")).map(Case::valueOf).toArray(Case[]::new);
    final int[] sizes = Stream.of(arguments[4].split(",")).mapToInt(Integer::parseInt).toArray();
    switch (arguments[0]) {
      case "BYTES" -> bytes(directory, versioning, cases, sizes);
      case "COUNT" -> count(directory, versioning, cases, sizes);
      case "READS" -> countReads(directory, versioning, cases, sizes, Integer.parseInt(arguments[5]));
      case "LATENCY" -> latency(directory, versioning, cases, sizes, Integer.parseInt(arguments[5]));
      default -> throw new IllegalArgumentException("no work named " + arguments[0]);
    }
  }
}
