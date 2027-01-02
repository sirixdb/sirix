package io.sirix.index.path.summary;

import io.sirix.api.StorageEngineReader;
import io.sirix.api.StorageEngineWriter;
import io.sirix.cache.PageContainer;
import io.sirix.node.DeltaVarIntCodec;
import io.sirix.node.LE;
import io.sirix.node.NodeKind;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.node.interfaces.NameNode;
import io.sirix.node.interfaces.StructNode;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.NodeFieldLayout;
import io.sirix.page.PageLayout;
import io.sirix.settings.Constants;
import io.sirix.settings.Fixed;
import it.unimi.dsi.fastutil.longs.Long2LongOpenHashMap;
import it.unimi.dsi.fastutil.longs.LongOpenHashSet;
import org.jspecify.annotations.Nullable;

import java.lang.foreign.MemorySegment;
import java.util.concurrent.atomic.AtomicLong;

import static java.util.Objects.requireNonNull;

/**
 * Finds out whether a member that came into an object repeats a name of it, for the flag of its
 * path class (TXN-915).
 *
 * <p>
 * Nearly every member is answered by one number for each path class: the highest key of an object
 * that got a member of the class from this transaction. An object with a higher key has none from
 * this transaction, and none from an earlier one if the object or the class is new. That covers
 * every import and every pass over the objects of a document. Only a member that comes into an
 * older object, in a class with older members, makes the other members count: they are read once to
 * look for the one name, a second time to keep the classes of all of them, and not again.
 *
 * <p>
 * An object of this class belongs to one {@link PathSummaryWriter}, which a transaction replaces at
 * each commit, rollback and revert. So what it remembers never outlives the revision it was true
 * for.
 */
public final class RepeatedNames {

  private static final AtomicLong MEMBERS_READ = new AtomicLong();
  private static final AtomicLong STEPS_IN_LONG_WAY = new AtomicLong();

  /**
   * All memory. A record is checked against the end of its page once, not with each of its four
   * reads.
   */
  private static final MemorySegment MEMORY = MemorySegment.NULL.reinterpret(Long.MAX_VALUE);

  /** More bytes than lie between the start of a record and the end of the last field that is read. */
  static final int RECORD_REACH = 320;

  private static final long NO_START = -1L;

  private static final int LAST_SLOT = Constants.NDP_NODE_COUNT - 1;

  private static final int ARRAY_MEMBER = NodeKind.OBJECT_NAMED_ARRAY.getId();

  private static final long NULL_KEY = Fixed.NULL_NODE_KEY.getStandardProperty();

  /** So many objects can be filled in turns without reading their members again. */
  private static final int KEPT_OBJECTS = 4;

  private static final int ABSENT = 0;
  private static final int PRESENT = 1;
  /** A member lies on a page that this transaction has not changed. */
  private static final int OUT_OF_REACH = 2;

  private final StorageEngineWriter storage;
  private final PathSummaryReader paths;
  /** Nodes and path classes from these keys on were made by this transaction. */
  private final long firstNewNode;
  private final long firstNewPath;

  /**
   * Path class to the {@link #mark} of the highest object that got a member of it; 0, the document,
   * if none did. One less than the mark of an object says that it lost its member again: it and every
   * object above it have none, and nothing is said about the one below it.
   */
  private final Long2LongOpenHashMap highestObject = new Long2LongOpenHashMap();

  /** The objects whose members were read, and the path classes of the members if that is known. */
  private final long[] readObjects = new long[KEPT_OBJECTS];
  private final @Nullable LongOpenHashSet[] readClasses = new LongOpenHashSet[KEPT_OBJECTS];
  /** The same objects: whether a member was out of reach. It stays so until the commit. */
  private final boolean[] readInVain = new boolean[KEPT_OBJECTS];
  private int readCount;
  private int oldest;
  private long membersRead;

  /** The page of the member that is read, while members are read. */
  private long pageOfLog = NULL_KEY;
  private @Nullable KeyValueLeafPage changed;
  private @Nullable KeyValueLeafPage complete;

  /** The last member that was taken out of an object, which has no other one of its class. */
  private long takenClass = NULL_KEY;
  private long takenFrom = NULL_KEY;

  /** Members read to find a repeated name, by all transactions. One update for each walk. */
  public static long membersRead() {
    return MEMBERS_READ.get();
  }

  /**
   * The steps that the short loop over the members does not take. One for each change to other 64
   * records, and one for each member that is left to the long way: the first, one of another kind
   * than the one before it, a record at the end of its page or changed by the transaction. One more
   * for each of these that the methods of the page read, as it is full or the record lies at its end.
   */
  public static long stepsInLongWay() {
    return STEPS_IN_LONG_WAY.get();
  }

  /**
   * @param storage the transaction's storage
   * @param paths its path summary
   * @param maxNodeKey the highest node key before this transaction
   * @param maxPathKey the highest key of a path class before this transaction
   */
  RepeatedNames(final StorageEngineWriter storage, final PathSummaryReader paths, final long maxNodeKey,
      final long maxPathKey) {
    this.storage = requireNonNull(storage);
    this.paths = requireNonNull(paths);
    firstNewNode = maxNodeKey + 1;
    firstNewPath = maxPathKey + 1;
  }

  /**
   * A member came into an object and is linked there. Its class counts it already.
   *
   * @param path the path class of the member's name
   * @param objectKey the object
   * @param memberKey the member
   * @param lookup what the caller knows
   * @return whether the class needs the flag and has none yet
   */
  boolean memberAdded(final PathNode path, final long objectKey, final long memberKey, final MemberLookup lookup) {
    if (path.isNameRepeated()) {
      return false;
    }
    final long pathKey = path.getNodeKey();
    final long highest = highestObject.get(pathKey);
    final boolean repeated = path.getReferences() > 1 && lookup != MemberLookup.ABSENT_NOW
        && isRepeated(pathKey, objectKey, memberKey, highest, lookup == MemberLookup.ABSENT_BEFORE);
    highestObject.put(pathKey, Math.max(highest, mark(objectKey)));
    if (takenClass == pathKey && takenFrom == objectKey) {
      takenClass = NULL_KEY;
    }
    for (int i = 0; i < readCount; i++) {
      final LongOpenHashSet classes = readClasses[i];
      if (readObjects[i] == objectKey && classes != null) {
        classes.add(pathKey);
      }
    }
    return repeated;
  }

  private boolean isRepeated(final long pathKey, final long objectKey, final long memberKey, final long highest,
      final boolean lookedUp) {
    final long mark = mark(objectKey);
    if (highest == mark) {
      return true;
    }
    if (highest < mark && (objectKey >= firstNewNode || pathKey >= firstNewPath || lookedUp)) {
      return false;
    }
    if (takenClass == pathKey && takenFrom == objectKey) {
      return false;
    }
    return lookAtMembers(pathKey, objectKey, memberKey) != ABSENT;
  }

  /**
   * A member came into an object that this transaction makes, one member after the other, as an
   * import does. Needs no count of the class.
   *
   * @return whether the object had a member of this class already
   */
  boolean memberOfNewObject(final long pathKey, final long objectKey) {
    final long mark = mark(objectKey);
    return highestObject.put(pathKey, mark) == mark;
  }

  /** Two numbers for each object, so that the one below it is none of another object. */
  private static long mark(final long objectKey) {
    return objectKey << 1;
  }

  /**
   * A member is about to leave an object. Without the flag the object has no other one of the class.
   */
  void memberRemoved(final PathNode path, final long objectKey) {
    if (path.isNameRepeated()) {
      return;
    }
    final long pathKey = path.getNodeKey();
    takenClass = pathKey;
    takenFrom = objectKey;
    final long mark = mark(objectKey);
    if (highestObject.get(pathKey) == mark) {
      highestObject.put(pathKey, mark - 1);
    }
    for (int i = 0; i < readCount; i++) {
      final LongOpenHashSet classes = readClasses[i];
      if (readObjects[i] == objectKey && classes != null) {
        classes.remove(pathKey);
      }
    }
  }

  /**
   * A member stays in its object and got another class or its class another name, because something
   * above it or the member itself was moved or renamed. Its object keeps the repetitions it had,
   * which the caller takes over from the old class; what is remembered here are the new names.
   */
  void memberReclassified(final long pathKey, final long objectKey) {
    highestObject.put(pathKey, Math.max(highestObject.get(pathKey), mark(objectKey)));
    readCount = 0;
  }

  private int lookAtMembers(final long pathKey, final long objectKey, final long memberKey) {
    for (int i = 0; i < readCount; i++) {
      if (readObjects[i] != objectKey) {
        continue;
      }
      if (readInVain[i]) {
        return OUT_OF_REACH;
      }
      LongOpenHashSet classes = readClasses[i];
      if (classes == null) {
        classes = new LongOpenHashSet();
        if (readMembers(memberKey, classes) == OUT_OF_REACH) {
          readInVain[i] = true;
          return OUT_OF_REACH;
        }
        readClasses[i] = classes;
      }
      return classes.contains(pathKey)
          ? PRESENT
          : ABSENT;
    }
    final int slot;
    if (readCount < KEPT_OBJECTS) {
      slot = readCount++;
    } else {
      slot = oldest;
      oldest = (oldest + 1) % KEPT_OBJECTS;
    }
    readObjects[slot] = objectKey;
    readClasses[slot] = null;
    final int found = readMembers(memberKey, null);
    readInVain[slot] = found == OUT_OF_REACH;
    return found;
  }

  /**
   * Read the members on both sides of a new one straight from the pages of the transaction's log. The
   * new member is on such a page, and so is each neighbour that it was linked to.
   *
   * @param newKey the member that just came
   * @param all takes the path class of each other member; {@code null} to look for the name of the
   *        new one only
   */
  private int readMembers(final long newKey, final @Nullable LongOpenHashSet all) {
    final long before = membersRead;
    final int result = takePage(newKey >> Constants.NDP_NODE_COUNT_EXPONENT)
        ? readBothSides(newKey, all)
        : OUT_OF_REACH;
    pageOfLog = NULL_KEY;
    changed = null;
    complete = null;
    MEMBERS_READ.addAndGet(membersRead - before);
    return result;
  }

  private int readBothSides(final long newKey, final @Nullable LongOpenHashSet all) {
    final int slot = StorageEngineReader.recordPageOffset(newKey);
    final KeyValueLeafPage page = requireNonNull(changed);
    final DataRecord record = page.getRecord(slot);
    final int name;
    final long left;
    final long right;
    final long at = record == null
        ? uncheckedStart(page, slot)
        : NO_START;
    if (at != NO_START) {
      final long head = MEMORY.get(LE.LONG, at);
      final int kindId = (int) head & 0xFF;
      final long fields = at + 1 + NodeFieldLayout.fieldCountForKind(kindId);
      name = DeltaVarIntCodec.decodeSignedFromSegment(MEMORY,
          fields + (head >>> shiftOf(NodeFieldLayout.nameKeyFieldIndexForKind(kindId)) & 0xFF));
      left = DeltaVarIntCodec.decodeNearKeyFromSegment(MEMORY,
          fields + (head >>> shiftOf(NodeFieldLayout.leftSiblingKeyFieldIndexForKind(kindId)) & 0xFF), newKey);
      right = DeltaVarIntCodec.decodeNearKeyFromSegment(MEMORY,
          fields + (head >>> shiftOf(NodeFieldLayout.rightSiblingKeyFieldIndexForKind(kindId)) & 0xFF), newKey);
    } else if (record == null) {
      STEPS_IN_LONG_WAY.addAndGet(1);
      name = page.getSlotNameKey(slot);
      left = page.getSlotSiblingKey(slot, false);
      right = page.getSlotSiblingKey(slot, true);
    } else {
      name = ((NameNode) record).getLocalNameKey();
      left = ((StructNode) record).getLeftSiblingKey();
      right = ((StructNode) record).getRightSiblingKey();
    }
    int result = ABSENT;
    if (left != NULL_KEY) {
      result = follow(left, false, name, all);
    }
    if (result == ABSENT && right != NULL_KEY) {
      result = follow(right, true, name, all);
    }
    return result;
  }

  /**
   * Read one member after the other. Two members of an object have one path class if they have one
   * name, and comparing the stored bytes of the name needs no decoding.
   */
  private int follow(final long start, final boolean right, final int wantedName, final @Nullable LongOpenHashSet all) {
    final long encodedName = DeltaVarIntCodec.encodedSigned(wantedName);
    final int behindName = Long.numberOfLeadingZeros(encodedName | 1L) & -Byte.SIZE;
    final long wantedBytes = encodedName << behindName;
    long key = start;
    long read = 0;
    long stepsLong = 0;
    // What stays the same for many members is kept beside the loop: each of them costs four reads.
    // Nothing writes to the pages meanwhile, and the log keeps them in memory until the commit.
    KeyValueLeafPage changedPage = null;
    KeyValueLeafPage completePage = null;
    long wordOfSlots = -1L;
    long inChanged = 0L;
    long inComplete = 0L;
    long changedAt = 0L;
    long completeAt = 0L;
    long changedLast = Long.MIN_VALUE;
    long completeLast = Long.MIN_VALUE;
    long plain = 0L;
    int kindOfFields = -1;
    int fieldsAt = 0;
    int nameShift = 0;
    int pathShift = 0;
    int nextShift = 0;
    int result = ABSENT;
    do {
      if (key >> 6 != wordOfSlots) {
        final long pageKey = key >> Constants.NDP_NODE_COUNT_EXPONENT;
        if (pageKey != pageOfLog && !takePage(pageKey)) {
          result = OUT_OF_REACH;
          break;
        }
        wordOfSlots = key >> 6;
        stepsLong++;
        changedPage = requireNonNull(changed);
        completePage = requireNonNull(complete);
        final int word = StorageEngineReader.recordPageOffset(key) >>> 6;
        inChanged = changedPage.getInlineRecords(word);
        inComplete = completePage.getInlineRecords(word);
        if (inChanged != 0) {
          changedAt = changedPage.getSlottedPage().address();
          changedLast = lastStart(changedPage.getSlottedPage());
        }
        if (inComplete != 0) {
          completeAt = completePage.getSlottedPage().address();
          completeLast = lastStart(completePage.getSlottedPage());
        }
        plain = all == null && changedPage.hasNoRecordObjects() && completePage.hasNoRecordObjects()
            ? inComplete & ~inChanged
            : 0L;
      }
      // Nearly every member is like the one before it. This short loop keeps all it needs in registers;
      // what it does not know is left to the long way below.
      while (key >> 6 == wordOfSlots && (plain >>> key & 1L) != 0) {
        final long at = completeAt + PageLayout.getRecordOffset(MEMORY, completeAt, (int) key & LAST_SLOT);
        if (at > completeLast) {
          break;
        }
        final long head = MEMORY.get(LE.LONG, at);
        if (((int) head & 0xFF) != kindOfFields) {
          break;
        }
        read++;
        final long fields = at + fieldsAt;
        if (MEMORY.get(LE.LONG, fields + (head >>> nameShift & 0xFF)) << behindName == wantedBytes) {
          membersRead += read;
          STEPS_IN_LONG_WAY.addAndGet(stepsLong);
          return PRESENT;
        }
        key = DeltaVarIntCodec.decodeNearKeyFromSegment(MEMORY, fields + (head >>> nextShift & 0xFF), key);
      }
      if (key == NULL_KEY) {
        break;
      }
      if (key >> 6 != wordOfSlots) {
        continue;
      }
      final int slot = StorageEngineReader.recordPageOffset(key);
      // The changed half of a page need not hold the records that did not change.
      KeyValueLeafPage page = requireNonNull(changedPage);
      boolean inline = (inChanged >>> key & 1L) != 0;
      long pageAt = changedAt;
      long last = changedLast;
      DataRecord record = page.getRecord(slot);
      if (record == null && !inline) {
        page = requireNonNull(completePage);
        inline = (inComplete >>> key & 1L) != 0;
        pageAt = completeAt;
        last = completeLast;
        record = page.getRecord(slot);
      }
      read++;
      stepsLong++;
      final int kindId;
      final boolean isWanted;
      final long pathKey;
      final long next;
      final long at;
      if (record == null && inline && (at = pageAt + PageLayout.getRecordOffset(MEMORY, pageAt, slot)) <= last) {
        // The kind and the places of the first seven fields, which all named records have: one read.
        final long head = MEMORY.get(LE.LONG, at);
        kindId = (int) head & 0xFF;
        if (kindId != kindOfFields) {
          final int name = NodeFieldLayout.nameKeyFieldIndexForKind(kindId);
          if (name < 0) {
            result = OUT_OF_REACH;
            break;
          }
          kindOfFields = kindId;
          fieldsAt = 1 + NodeFieldLayout.fieldCountForKind(kindId);
          nameShift = shiftOf(name);
          pathShift = shiftOf(NodeFieldLayout.pathNodeKeyFieldIndexForKind(kindId));
          nextShift = shiftOf(right
              ? NodeFieldLayout.rightSiblingKeyFieldIndexForKind(kindId)
              : NodeFieldLayout.leftSiblingKeyFieldIndexForKind(kindId));
        }
        final long fields = at + fieldsAt;
        isWanted = MEMORY.get(LE.LONG, fields + (head >>> nameShift & 0xFF)) << behindName == wantedBytes;
        pathKey = all == null
            ? NULL_KEY
            : DeltaVarIntCodec.decodeNearKeyFromSegment(MEMORY, fields + (head >>> pathShift & 0xFF), key);
        next = DeltaVarIntCodec.decodeNearKeyFromSegment(MEMORY, fields + (head >>> nextShift & 0xFF), key);
      } else if (record == null && page.getSlotNodeKindId(slot) != 0) {
        // The page is full and keeps this record beside it, or it is one of the last records of the page.
        stepsLong++;
        kindId = page.getSlotNodeKindId(slot);
        isWanted = page.getSlotNameKey(slot) == wantedName;
        pathKey = page.getObjectKeyPathNodeKeyFromSlot(slot, key);
        next = page.getSlotSiblingKey(slot, right);
      } else {
        if (!(record instanceof final StructNode member) || !(record instanceof final NameNode name)) {
          result = OUT_OF_REACH;
          break;
        }
        kindId = member.getKind().getId();
        isWanted = name.getLocalNameKey() == wantedName;
        pathKey = name.getPathNodeKey();
        next = right
            ? member.getRightSiblingKey()
            : member.getLeftSiblingKey();
      }
      if (all != null) {
        all.add(kindId == ARRAY_MEMBER
            ? classOfArray(pathKey)
            : pathKey);
      } else if (isWanted) {
        result = PRESENT;
        break;
      }
      key = next;
    } while (key != NULL_KEY);
    membersRead += read;
    STEPS_IN_LONG_WAY.addAndGet(stepsLong);
    return result;
  }

  /**
   * Where the record of the new member starts, or {@link #NO_START} if it is to be read by the page's
   * methods. The transaction has just written it: it lies in the page or is an object, and comes
   * beside a full page only with the commit.
   */
  private static long uncheckedStart(final KeyValueLeafPage page, final int slot) {
    assert (page.getInlineRecords(slot >>> 6) >>> slot & 1L) != 0 : "the record of a new member lies in its page";
    final MemorySegment records = page.getSlottedPage();
    final long at = records.address() + PageLayout.getRecordOffset(MEMORY, records.address(), slot);
    return at <= lastStart(records)
        ? at
        : NO_START;
  }

  /**
   * Where the last record may start of which every field that is read lies in the page. One behind it
   * is read by the methods of the page, which check each access.
   */
  static long lastStart(final MemorySegment page) {
    return page.isNative()
        ? page.address() + page.byteSize() - RECORD_REACH
        : Long.MIN_VALUE;
  }

  /**
   * Which bits of the first eight bytes of a record say where a field starts behind the field table.
   */
  private static int shiftOf(final int field) {
    return (field + 1) << 3;
  }

  /** Take both halves of a page of the document, if this transaction has changed it. */
  private boolean takePage(final long pageKey) {
    final PageContainer pages = storage.getChangedDocumentPage(pageKey);
    if (pages == null) {
      return false;
    }
    pageOfLog = pageKey;
    changed = (KeyValueLeafPage) pages.getModified();
    complete = (KeyValueLeafPage) pages.getComplete();
    assert changed.isFullyMaterialized() && complete.isFullyMaterialized() : "the log holds expanded pages only";
    assert !changed.holdsRows() && !complete.holdsRows() : "a transaction takes the rows of a page into slots";
    return true;
  }

  /**
   * An array member names the class of its elements' array, one level below the class of its name.
   */
  private long classOfArray(final long arrayPathKey) {
    return requireNonNull(paths.getPathNodeForPathNodeKey(arrayPathKey)).getParentKey();
  }
}
