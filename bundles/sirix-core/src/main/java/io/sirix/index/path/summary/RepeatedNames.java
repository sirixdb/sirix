package io.sirix.index.path.summary;

import io.sirix.api.StorageEngineReader;
import io.sirix.api.StorageEngineWriter;
import io.sirix.cache.PageContainer;
import io.sirix.index.IndexType;
import io.sirix.node.DeltaVarIntCodec;
import io.sirix.node.LE;
import io.sirix.node.NodeKind;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.node.interfaces.NameNode;
import io.sirix.node.interfaces.StructNode;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.NodeFieldLayout;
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
 * path class (TXN-914).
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

  /** Path class to the highest key of an object that got a member of it; -1 if none did. */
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
    highestObject.defaultReturnValue(NULL_KEY);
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
    if (highest < objectKey) {
      highestObject.put(pathKey, objectKey);
    }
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
    if (highest == objectKey) {
      return true;
    }
    if (highest < objectKey && (objectKey >= firstNewNode || pathKey >= firstNewPath || lookedUp)) {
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
    return highestObject.put(pathKey, objectKey) == objectKey;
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
    if (highestObject.get(pathKey) == objectKey) {
      highestObject.put(pathKey, objectKey - 1);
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
    if (highestObject.get(pathKey) < objectKey) {
      highestObject.put(pathKey, objectKey);
    }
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
        if (readMembers(memberKey, NULL_KEY, classes) == OUT_OF_REACH) {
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
    final int found = readMembers(memberKey, pathKey, null);
    readInVain[slot] = found == OUT_OF_REACH;
    return found;
  }

  /**
   * Read the path classes of the members on both sides of a new one straight from the pages of the
   * transaction's log. The new member is on such a page, and so is each neighbour that it was linked
   * to.
   *
   * @param newKey the member that just came
   * @param wantedPath the class to look for, or {@code NULL_KEY}
   * @param all takes the class of each member, or {@code null}
   */
  private int readMembers(final long newKey, final long wantedPath, final @Nullable LongOpenHashSet all) {
    final long before = membersRead;
    if (!takePage(newKey >> Constants.NDP_NODE_COUNT_EXPONENT)) {
      return OUT_OF_REACH;
    }
    int result = ABSENT;
    final long left = siblingOf(newKey, false);
    final long right = siblingOf(newKey, true);
    if (left != NULL_KEY) {
      result = follow(left, false, wantedPath, all);
    }
    if (result == ABSENT && right != NULL_KEY) {
      result = follow(right, true, wantedPath, all);
    }
    pageOfLog = NULL_KEY;
    changed = null;
    complete = null;
    MEMBERS_READ.addAndGet(membersRead - before);
    return result;
  }

  /** A sibling of the new member, whose record is in the changed half of the page taken last. */
  private long siblingOf(final long key, final boolean right) {
    final int slot = StorageEngineReader.recordPageOffset(key);
    final KeyValueLeafPage page = requireNonNull(changed);
    DataRecord record = page.getRecord(slot);
    if (record == null) {
      if (page.getSlotNodeKindId(slot) != 0) {
        return page.getSlotSiblingKey(slot, right);
      }
      record = storage.getRecord(key, IndexType.DOCUMENT, -1);
    }
    final StructNode member = (StructNode) record;
    return right
        ? member.getRightSiblingKey()
        : member.getLeftSiblingKey();
  }

  private int follow(final long start, final boolean right, final long wantedPath,
      final @Nullable LongOpenHashSet all) {
    long key = start;
    long read = 0;
    // What stays the same for many members is kept beside the loop: each of them costs four reads.
    KeyValueLeafPage changedPage = null;
    KeyValueLeafPage completePage = null;
    long wordOfSlots = -1L;
    long inChanged = 0L;
    long inComplete = 0L;
    int kindOfFields = -1;
    int pathField = -1;
    int nextField = -1;
    int fieldCount = 0;
    int result = ABSENT;
    do {
      if (key >> 6 != wordOfSlots) {
        final long pageKey = key >> Constants.NDP_NODE_COUNT_EXPONENT;
        if (pageKey != pageOfLog && !takePage(pageKey)) {
          result = OUT_OF_REACH;
          break;
        }
        wordOfSlots = key >> 6;
        changedPage = requireNonNull(changed);
        completePage = requireNonNull(complete);
        final int word = StorageEngineReader.recordPageOffset(key) >>> 6;
        inChanged = changedPage.getInlineRecords(word);
        inComplete = completePage.getInlineRecords(word);
      }
      final int slot = StorageEngineReader.recordPageOffset(key);
      // The changed half of a page need not hold the records that did not change.
      KeyValueLeafPage page = requireNonNull(changedPage);
      boolean inline = (inChanged >>> key & 1L) != 0;
      DataRecord record = page.getRecord(slot);
      if (record == null && !inline) {
        page = requireNonNull(completePage);
        inline = (inComplete >>> key & 1L) != 0;
        record = page.getRecord(slot);
      }
      final int kindId;
      final long pathKey;
      final long next;
      if (record == null && inline) {
        // The kind and the places of the first seven fields, which all named records have: one read.
        final MemorySegment bytes = page.getSlottedPage();
        final int base = page.getInlineRecordStart(slot);
        final long head = bytes.get(LE.LONG, base);
        kindId = (int) head & 0xFF;
        if (kindId != kindOfFields) {
          kindOfFields = kindId;
          pathField = NodeFieldLayout.pathNodeKeyFieldIndexForKind(kindId);
          nextField = right
              ? NodeFieldLayout.rightSiblingKeyFieldIndexForKind(kindId)
              : NodeFieldLayout.leftSiblingKeyFieldIndexForKind(kindId);
          fieldCount = NodeFieldLayout.fieldCountForKind(kindId);
        }
        if (pathField < 0 || nextField < 0) {
          result = OUT_OF_REACH;
          break;
        }
        final int fields = base + 1 + fieldCount;
        pathKey = DeltaVarIntCodec.decodeNearKeyFromSegment(bytes, fields + placeOf(head, pathField), key);
        next = DeltaVarIntCodec.decodeNearKeyFromSegment(bytes, fields + placeOf(head, nextField), key);
      } else if (record == null && page.getSlotNodeKindId(slot) != 0) {
        // A long value has its record next to the page, which is in memory as well.
        kindId = page.getSlotNodeKindId(slot);
        pathKey = page.getObjectKeyPathNodeKeyFromSlot(slot, key);
        next = page.getSlotSiblingKey(slot, right);
      } else {
        if (record == null) {
          record = storage.getRecord(key, IndexType.DOCUMENT, -1);
        }
        if (!(record instanceof final StructNode member) || !(record instanceof final NameNode name)) {
          result = OUT_OF_REACH;
          break;
        }
        kindId = member.getKind().getId();
        pathKey = name.getPathNodeKey();
        next = right
            ? member.getRightSiblingKey()
            : member.getLeftSiblingKey();
      }
      read++;
      final long namePath = kindId == ARRAY_MEMBER
          ? classOfArray(pathKey)
          : pathKey;
      if (namePath == NULL_KEY) {
        result = OUT_OF_REACH;
        break;
      }
      if (all != null) {
        all.add(namePath);
      } else if (namePath == wantedPath) {
        result = PRESENT;
        break;
      }
      key = next;
    } while (key != NULL_KEY);
    membersRead += read;
    return result;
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
    return true;
  }

  /** Where a field starts behind the field table, out of the first eight bytes of its record. */
  private static int placeOf(final long head, final int field) {
    return (int) (head >>> ((field + 1) << 3)) & 0xFF;
  }

  /**
   * An array member names the class of its elements' array, one level below the class of its name.
   */
  private long classOfArray(final long arrayPathKey) {
    final PathNode array = paths.getPathNodeForPathNodeKey(arrayPathKey);
    return array == null
        ? NULL_KEY
        : array.getParentKey();
  }
}
