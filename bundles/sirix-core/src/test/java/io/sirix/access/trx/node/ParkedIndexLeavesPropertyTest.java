/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node;

import io.brackit.query.jdm.Type;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.access.trx.page.StorageEpochTestSupport;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.axis.DescendantAxis;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.IndexType;
import io.sirix.index.cas.CASFilter;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.io.StorageType;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import io.sirix.utils.SirixFiles;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.ShrinkingMode;
import net.jqwik.api.Tuple;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-710: the same random history in two stores. Both flush at the same random moments; one of
 * them writes its changed index leaves out too, the other one never does. Both read the same at
 * every step, and store the same. What the indexes of the first one must give is computed from its nodes.
 */
final class ParkedIndexLeavesPropertyTest {

  private static final String RESOURCE = "parked";

  /** Members of the first revision; their texts fill several leaves of the CAS index. */
  private static final int MEMBERS = 700;

  /** The ids and the times of a store are its own, and their compressed length varies. A leaf has thousands. */
  private static final int OWN_BYTES_PER_REVISION = 64;

  enum Action {
    PARK, INSERT, REMOVE, SET, RENAME, READ, COMMIT, ROLLBACK, REVERT, REOPEN
  }

  /** @param pick chooses the members and the texts */
  record Step(Action action, int amount, long pick) {
  }

  @Property(tries = 24, shrinking = ShrinkingMode.OFF)
  @Verifies("TXN-710")
  void anIndexLeafComesBackAsItWas(@ForAll final VersioningType versioning, @ForAll("steps") final List<Step> steps)
      throws IOException {
    final Path directory = Files.createTempDirectory("sirix-parked");
    try (final Store parked = new Store(directory.resolve("parked"), versioning, true);
        final Store resident = new Store(directory.resolve("resident"), versioning, false)) {
      // Every history has a leaf that was written out, whatever the random steps are.
      final Step change = new Step(Action.SET, 40, steps.getFirst().pick);
      final Step park = new Step(Action.PARK, 0, 0);
      parked.apply(change);
      resident.apply(change);
      parked.apply(park);
      resident.apply(park);
      for (final Step step : steps) {
        parked.apply(step);
        resident.apply(step);
        if (step.action == Action.READ || step.action == Action.COMMIT) {
          assertEquals(resident.content(), parked.content(), () -> "after " + step + " of " + steps);
          parked.checkIndexes();
        }
      }
      parked.apply(park);
      resident.apply(park);
      parked.commit();
      resident.commit();
      assertEquals(resident.revisions(), parked.revisions(), () -> "revisions after " + steps);
      assertEquals(resident.bytes(), parked.bytes(), OWN_BYTES_PER_REVISION * (double) parked.revisions().size(),
          () -> "bytes in the store after " + steps);
      assertTrue(parked.leavesParked > 0, "no leaf was ever written out");
    } finally {
      SirixFiles.recursiveRemove(directory);
    }
  }

  @Provide
  static Arbitrary<List<Step>> steps() {
    final Arbitrary<Action> actions =
        Arbitraries.frequency(Tuple.of(8, Action.PARK), Tuple.of(4, Action.INSERT), Tuple.of(4, Action.REMOVE),
            Tuple.of(3, Action.SET), Tuple.of(2, Action.RENAME), Tuple.of(3, Action.READ), Tuple.of(3, Action.COMMIT),
            Tuple.of(1, Action.ROLLBACK), Tuple.of(1, Action.REVERT), Tuple.of(1, Action.REOPEN));
    return Combinators.combine(actions, Arbitraries.integers().between(1, 60), Arbitraries.longs())
                      .as(Step::new)
                      .list()
                      .ofMinSize(6)
                      .ofMaxSize(24);
  }

  private static final class Store implements AutoCloseable {
    private final Path path;
    private final boolean parks;
    private Database<JsonResourceSession> database;
    private JsonResourceSession session;
    private JsonNodeTrx wtx;
    private List<Long> members = new ArrayList<>();
    private List<Long> committed = new ArrayList<>();
    private int leavesParked;

    Store(final Path path, final VersioningType versioning, final boolean parks) {
      this.path = path;
      this.parks = parks;
      Databases.createJsonDatabase(new DatabaseConfiguration(path));
      try (final var created = Databases.openJsonDatabase(path)) {
        created.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                    .storageType(StorageType.FILE_CHANNEL)
                                                    .versioningApproach(versioning)
                                                    .hashType(HashType.ROLLING)
                                                    .build());
      }
      open();
      wtx.insertObjectAsFirstChild();
      session.getWtxIndexController(wtx.getRevisionNumber())
             .createIndexes(Set.of(IndexDefs.createNameIdxDef(0, IndexDef.DbType.JSON),
                 IndexDefs.createPathIdxDef(Set.of(), 0, IndexDef.DbType.JSON),
                 IndexDefs.createCASIdxDef(false, Type.STR, Set.of(), 0, IndexDef.DbType.JSON)), wtx);
      final Random random = new Random(7);
      for (int member = 0; member < MEMBERS; member++) {
        insert(random);
      }
      commit();
    }

    private void open() {
      database = Databases.openJsonDatabase(path);
      session = database.beginResourceSession(RESOURCE);
      wtx = session.beginNodeTrx();
    }

    void apply(final Step step) {
      final Random random = new Random(step.pick);
      switch (step.action) {
        case PARK -> {
          if (parks) {
            StorageEpochTestSupport.parkIndexLeaves(wtx);
            leavesParked += StorageEpochTestSupport.parkedIndexLeaves(wtx);
          } else {
            StorageEpochTestSupport.flush(wtx);
          }
        }
        case INSERT -> {
          for (int i = 0; i < step.amount; i++) {
            insert(random);
          }
        }
        case REMOVE -> {
          for (int i = 0; i < step.amount && !members.isEmpty(); i++) {
            wtx.moveTo(members.remove(random.nextInt(members.size())));
            wtx.remove();
          }
        }
        case SET -> {
          for (int i = 0; i < step.amount && !members.isEmpty(); i++) {
            wtx.moveTo(members.get(random.nextInt(members.size())));
            wtx.setStringValue(text(random));
          }
        }
        case RENAME -> {
          for (int i = 0; i < step.amount && !members.isEmpty(); i++) {
            final long member = members.get(random.nextInt(members.size()));
            wtx.moveTo(member);
            wtx.setObjectKeyName("r" + member);
          }
        }
        case READ -> {
          // The caller compares.
        }
        case COMMIT -> commit();
        case ROLLBACK -> {
          wtx.rollback();
          members = new ArrayList<>(committed);
        }
        case REVERT -> {
          wtx.rollback();
          wtx.revertTo(1);
          members = new ArrayList<>(membersOf(wtx));
        }
        case REOPEN -> {
          close();
          Databases.clearGlobalCaches();
          open();
          members = new ArrayList<>(committed);
        }
      }
    }

    private void insert(final Random random) {
      wtx.moveToDocumentRoot();
      wtx.moveToFirstChild();
      wtx.insertObjectRecordAsFirstChild("m" + wtx.getMaxNodeKey(), new StringValue(text(random)));
      members.add(wtx.getNodeKey());
    }

    /** Long texts with a common beginning; some of them occur more than once. */
    private static String text(final Random random) {
      final StringBuilder text = new StringBuilder("common beginning ").append(random.nextInt(4)).append(' ');
      final Random letters = new Random(random.nextInt(2_000));
      for (int i = 0; i < 300; i++) {
        text.append((char) ('a' + letters.nextInt(26)));
      }
      return text.toString();
    }

    void commit() {
      wtx.commit();
      committed = new ArrayList<>(members);
    }

    private static List<Long> membersOf(final JsonNodeReadOnlyTrx rtx) {
      final List<Long> members = new ArrayList<>();
      rtx.moveToDocumentRoot();
      rtx.moveToFirstChild();
      if (rtx.moveToFirstChild()) {
        do {
          members.add(rtx.getNodeKey());
        } while (rtx.moveToRightSibling());
      }
      return members;
    }

    List<String> content() {
      return content(wtx, session.getWtxIndexController(wtx.getRevisionNumber()), wtx.getStorageEngineWriter());
    }

    List<List<String>> revisions() {
      final List<List<String>> revisions = new ArrayList<>();
      for (int revision = 1; revision <= session.getMostRecentRevisionNumber(); revision++) {
        try (final JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx(revision)) {
          revisions.add(content(rtx, session.getRtxIndexController(revision), rtx.getStorageEngineReader()));
        }
      }
      return revisions;
    }

    private static List<String> content(final JsonNodeReadOnlyTrx rtx,
        final IndexController<JsonNodeReadOnlyTrx, ?> controller, final StorageEngineReader reader) {
      final List<String> content = new ArrayList<>();
      rtx.moveToDocumentRoot();
      for (final var axis = new DescendantAxis(rtx); axis.hasNext();) {
        content.add(axis.nextLong() + " " + rtx.getName() + " " + rtx.getHash() + " " + (rtx.isStringValue()
            ? rtx.getValue()
            : ""));
      }
      for (final IndexType type : List.of(IndexType.NAME, IndexType.PATH, IndexType.CAS)) {
        for (final Iterator<NodeReferences> hits = open(controller, reader, type); hits.hasNext();) {
          content.add(type + " " + hits.next().getNodeKeys());
        }
      }
      return content;
    }

    private static Iterator<NodeReferences> open(final IndexController<JsonNodeReadOnlyTrx, ?> controller,
        final StorageEngineReader reader, final IndexType type) {
      final IndexDef definition = controller.getIndexes()
                                            .getIndexDefs()
                                            .stream()
                                            .filter(index -> index.getType() == type)
                                            .findFirst()
                                            .orElseThrow();
      return switch (type) {
        case NAME -> controller.openNameIndex(reader, definition, controller.createNameFilter(Set.of()));
        case PATH -> controller.openPathIndex(reader, definition, null);
        default -> controller.openCASIndex(reader, definition, (CASFilter) null);
      };
    }

    /** Every member is in every index, and nothing else is. */
    void checkIndexes() {
      final Set<Long> expected = new TreeSet<>(members);
      final var controller = session.getWtxIndexController(wtx.getRevisionNumber());
      for (final IndexType type : List.of(IndexType.NAME, IndexType.PATH, IndexType.CAS)) {
        final Set<Long> found = new TreeSet<>();
        for (final Iterator<NodeReferences> hits =
            open(controller, wtx.getStorageEngineWriter(), type); hits.hasNext();) {
          hits.next().getNodeKeys().forEach(found::add);
        }
        assertEquals(expected, found, () -> "members in the " + type + " index");
      }
    }

    /** Up to the last byte that is not zero: the file itself grows ahead of what is written, in steps. */
    long bytes() throws IOException {
      final Path data;
      try (final var files = Files.walk(path)) {
        data = files.filter(file -> file.getFileName().toString().equals("sirix.data")).findFirst().orElseThrow();
      }
      final byte[] bytes = Files.readAllBytes(data);
      int end = bytes.length;
      while (end > 0 && bytes[end - 1] == 0) {
        end--;
      }
      return end;
    }

    @Override
    public void close() {
      session.close();
      database.close();
    }
  }
}
