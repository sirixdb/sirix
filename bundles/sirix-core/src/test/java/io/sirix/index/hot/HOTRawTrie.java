/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.budget.ZeroAllocationBudget;
import io.sirix.cache.PageContainer;
import io.sirix.exception.SirixIOException;
import io.sirix.index.IndexType;
import io.sirix.index.hot.page.HOTIndirectPage;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.page.PageConstants;
import io.sirix.page.PageReference;
import io.sirix.page.ProjectionIndexPage;
import io.sirix.page.interfaces.Page;
import io.sirix.settings.VersioningType;
import org.jspecify.annotations.Nullable;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.TreeMap;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * One HOT index of any kind, written with raw keys and values, beside a sorted map which takes the
 * same operations. {@link #check()} compares the two and validates the trie.
 *
 * <p>
 * The kinds with opaque values replace a value and read an empty one as deleted. The posting kinds
 * unite the postings of a key; there a value is a set of node keys below 65,536.
 * </p>
 */
final class HOTRawTrie implements AutoCloseable {
  /** The largest value which fits a leaf page: 64 KiB less the two length fields of an entry. */
  static final int LARGEST_VALUE = 65_532;

  private static final String RESOURCE = "raw-hot-trie";

  private final IndexType kind;
  /** How many bytes the slots of a leaf may take, or 0 if the page is the limit. */
  private final int leafLimit;
  private final Path databasePath;
  private final NavigableMap<byte[], byte[]> model = new TreeMap<>(Arrays::compareUnsigned);
  private final Map<Integer, NavigableMap<byte[], byte[]>> published = new TreeMap<>();
  private Database<JsonResourceSession> database;
  private JsonResourceSession session;
  private JsonNodeTrx transaction;
  private RawWriter writer;

  HOTRawTrie(final Path databasePath, final IndexType kind, final VersioningType versioning) {
    this(databasePath, kind, versioning, 0);
  }

  HOTRawTrie(final Path databasePath, final IndexType kind, final VersioningType versioning, final int leafLimit) {
    this.leafLimit = leafLimit;
    this.databasePath = databasePath;
    this.kind = kind;
    assertTrue(Databases.createJsonDatabase(new DatabaseConfiguration(databasePath)));
    database = Databases.openJsonDatabase(databasePath);
    assertTrue(
        database.createResource(ResourceConfiguration.newBuilder(RESOURCE).versioningApproach(versioning).build()));
    open();
  }

  private void open() {
    session = database.beginResourceSession(RESOURCE);
    transaction = session.beginNodeTrx();
    writer = new RawWriter(transaction.getStorageEngineWriter(), kind, leafLimit);
  }

  /** The smallest key of {@code length} bytes which holds the bits of {@code hex}. */
  static byte[] key(final String hex) {
    return HexFormat.of().parseHex(hex);
  }

  /** A value of {@code size} bytes which tells {@code fill} at both ends. */
  static byte[] value(final int size, final int fill) {
    final byte[] value = new byte[size];
    if (size > 0) {
      value[0] = (byte) fill;
      value[size - 1] = (byte) (fill >>> 8 | 1);
    }
    return value;
  }

  static byte[] postings(final int count, final int first, final int step) {
    final NodeReferences references = new NodeReferences();
    for (int i = 0; i < count; i++) {
      references.addNodeKey(first + (long) i * step & 0xFFFF);
    }
    return NodeReferencesSerializer.serialize(references);
  }

  void put(final byte[] key, final byte[] value) {
    writer.put(key, value);
    if (kind.hasOpaqueValues()) {
      model.put(key, value);
    } else {
      model.merge(key, value, HOTRawTrie::united);
    }
  }

  /**
   * Operations in their order, separated by white space, with a check after each: a key and the size
   * of its value, or C for a commit.
   */
  void play(final String operations) {
    int fill = 0;
    for (final String operation : operations.strip().split("\\s+")) {
      if (operation.equals("C")) {
        commit();
        continue;
      }
      final String[] put = operation.split("/");
      put(key(put[0]), value(Integer.parseInt(put[1]), ++fill));
      check();
    }
  }

  /** The put has to fail and to leave the index as it was. */
  void refuse(final byte[] key, final byte[] value) {
    assertThrows(RuntimeException.class, () -> writer.put(key, value));
    check();
  }

  private static byte[] united(final byte[] first, final byte[] second) {
    final NodeReferences references = NodeReferencesSerializer.deserialize(first);
    for (final long nodeKey : NodeReferencesSerializer.deserialize(second).toSortedArray()) {
      references.addNodeKey(nodeKey);
    }
    return NodeReferencesSerializer.serialize(references);
  }

  /** Delete the value of a key, or for postings the smallest one. */
  void delete(final byte[] key) {
    if (kind.hasOpaqueValues()) {
      put(key, new byte[0]);
      return;
    }
    final byte[] stored = model.get(key);
    final long[] nodeKeys = stored == null
        ? new long[0]
        : NodeReferencesSerializer.deserialize(stored).toSortedArray();
    if (nodeKeys.length == 0) {
      assertFalse(writer.remove(key, 1), "there is no posting to remove");
      return;
    }
    assertTrue(writer.remove(key, nodeKeys[0]), "the posting is there");
    final NodeReferences rest = new NodeReferences();
    for (int i = 1; i < nodeKeys.length; i++) {
      rest.addNodeKey(nodeKeys[i]);
    }
    model.put(key, nodeKeys.length == 1
        ? new byte[0]
        : NodeReferencesSerializer.serialize(rest));
  }

  /** Commit, and compare the new revision with the map. */
  void commit() {
    transaction.commit();
    published.put(session.getMostRecentRevisionNumber(), new TreeMap<>(model));
    writer = new RawWriter(transaction.getStorageEngineWriter(), kind, leafLimit);
    check();
  }

  /** Close the database, read every published revision from disk and go on writing. */
  void reopen() {
    close();
    Databases.clearGlobalCaches();
    database = Databases.openJsonDatabase(databasePath);
    open();
    for (final Map.Entry<Integer, NavigableMap<byte[], byte[]>> revision : published.entrySet()) {
      try (JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision.getKey())) {
        compare(root(reader.getStorageEngineReader()), reader.getStorageEngineReader(), revision.getValue());
      }
    }
  }

  /** The trie of the open transaction is valid and holds what the map holds. */
  void check() {
    compare(writer.getRootReference(), transaction.getStorageEngineWriter(), model);
  }

  /** How many children the root node of the open transaction has. */
  int childrenOfRoot() {
    final Page root =
        transaction.getStorageEngineWriter().loadHOTPage(Objects.requireNonNull(writer.getRootReference()));
    return ((HOTIndirectPage) Objects.requireNonNull(root)).getNumChildren();
  }

  /** How many leaf pages the trie of the open transaction has. */
  int leaves() {
    return leaves(Objects.requireNonNull(writer.getRootReference()));
  }

  private int leaves(final PageReference reference) {
    if (!(transaction.getStorageEngineWriter().loadHOTPage(reference) instanceof HOTIndirectPage node)) {
      return 1;
    }
    int leaves = 0;
    for (int slot = 0; slot < node.getNumChildren(); slot++) {
      leaves += leaves(node.getChildReference(slot));
    }
    return leaves;
  }

  private void compare(final PageReference root, final StorageEngineReader reader,
      final NavigableMap<byte[], byte[]> expected) {
    final NavigableMap<byte[], byte[]> stored = new TreeMap<>(Arrays::compareUnsigned);
    if (root != null && reader.loadHOTPage(root) != null) {
      HOTInvariantValidator.validate(root, reader).assertOk();
      collect(root, reader, stored);
    }
    final NavigableMap<byte[], byte[]> live = new TreeMap<>(Arrays::compareUnsigned);
    expected.forEach((key, value) -> {
      if (!deleted(value)) {
        live.put(key, value);
      }
    });
    assertEquals(live.size(), stored.size(), "number of keys");
    live.forEach((key, value) -> assertArrayEquals(value, stored.get(key), () -> HexFormat.of().formatHex(key)));
  }

  /** Walk the leaves in order; a commit may drop the entry of a deleted key or keep it. */
  private void collect(final PageReference reference, final StorageEngineReader reader,
      final NavigableMap<byte[], byte[]> stored) {
    final Page page = Objects.requireNonNull(reader.loadHOTPage(reference));
    if (page instanceof HOTIndirectPage node) {
      assertOneBitsNameBranches(node);
      for (int slot = 0; slot < node.getNumChildren(); slot++) {
        collect(node.getChildReference(slot), reader, stored);
      }
      return;
    }
    final HOTLeafPage leaf = (HOTLeafPage) page;
    for (int slot = 0; slot < leaf.getEntryCount(); slot++) {
      final byte[] value = leaf.copyStoredValue(slot);
      if (!deleted(value)) {
        stored.put(leaf.getKey(slot), kind.hasOpaqueValues()
            ? value
            : NodeReferencesSerializer.serialize(NodeReferencesSerializer.deserialize(value)));
      }
    }
  }

  /**
   * FMT-309: a one in a partial key has a child in front, equal to it further up, with a zero there.
   */
  private static void assertOneBitsNameBranches(final HOTIndirectPage node) {
    for (int slot = 0; slot < node.getNumChildren(); slot++) {
      final int partial = node.getPartialKey(slot);
      for (int bit = Integer.highestOneBit(partial); bit != 0; bit = Integer.highestOneBit(partial & bit - 1)) {
        final int zeroSide = partial & -(bit << 1);
        boolean named = false;
        for (int front = 0; front < slot && !named; front++) {
          named = (node.getPartialKey(front) & -bit) == zeroSide;
        }
        assertTrue(named, "child " + slot + " with partial key " + Integer.toBinaryString(partial)
            + " has no branch at " + Integer.toBinaryString(bit));
      }
    }
  }

  private boolean deleted(final byte[] value) {
    return value.length == 0 || !kind.hasOpaqueValues() && NodeReferencesSerializer.isTombstone(value, 0, value.length);
  }

  private PageReference root(final StorageEngineReader reader) {
    for (final HOTIndexKind candidate : HOTIndexKind.values()) {
      if (candidate.indexType == kind) {
        return candidate.root(reader);
      }
    }
    throw new AssertionError(kind);
  }

  // ---- a trie put together by hand; every shape has to pass check() before it is written to

  /** A leaf with a value of {@code size} bytes under each key. */
  PageReference leaf(final int size, final String... keys) {
    final HOTLeafPage leaf =
        new HOTLeafPage(nextPageKey(), transaction.getStorageEngineWriter().getRevisionNumber(), kind);
    for (final String hex : keys) {
      final byte[] value = value(size, 1);
      assertTrue(leaf.put(key(hex), value), "an assembled leaf has to fit its page");
      model.put(key(hex), value);
    }
    return register(new PageReference(), leaf);
  }

  PageReference node(final int[] bits, final int[] partials, final PageReference... children) {
    int height = 1;
    for (final PageReference child : children) {
      if (transaction.getStorageEngineWriter().loadHOTPage(child) instanceof HOTIndirectPage indirect) {
        height = Math.max(height, indirect.getHeight() + 1);
      }
    }
    return register(new PageReference(), HOTBulkBuilder.assembleIndirect(bits, partials, children, height,
        transaction.getStorageEngineWriter().getRevisionNumber(), kind, this::nextPageKey));
  }

  /** The reference of the root of the open transaction. */
  PageReference rootReference() {
    return Objects.requireNonNull(writer.getRootReference());
  }

  /**
   * A node of the open transaction which no log holds, as a handler builds one before it publishes.
   */
  HOTIndirectPage assemble(final int[] bits, final int[] partials, final PageReference[] children, final int height) {
    return HOTBulkBuilder.assembleIndirect(bits, partials, children, height,
        transaction.getStorageEngineWriter().getRevisionNumber(), kind, this::nextPageKey);
  }

  /**
   * An empty leaf of the open transaction which no log holds, as a handler makes one; what it gets is
   * not in the map.
   */
  HOTLeafPage assembleLeaf() {
    return new HOTLeafPage(nextPageKey(), transaction.getStorageEngineWriter().getRevisionNumber(), kind);
  }

  /** The page of {@code reference} as the open transaction resolves it, read if it has to be. */
  Page page(final PageReference reference) {
    return transaction.getStorageEngineWriter().loadHOTPage(reference);
  }

  /** A put which the map does not take: one the writer is expected to refuse. */
  void putUnrecorded(final byte[] key, final byte[] value) {
    writer.put(key, value);
  }

  /** The commit is refused, because a put before it ended the transaction; answers with its cause. */
  Throwable refusedCommit() {
    return assertThrows(SirixIOException.class, transaction::commit).getCause();
  }

  /**
   * What the writer's own check of a node says about an assembled one, before and after it publishes.
   */
  boolean refusedByTheWriter(final PageReference node) throws ReflectiveOperationException {
    final Method check =
        AbstractHOTIndexWriter.class.getDeclaredMethod("nodeStructurallyMalformed", HOTIndirectPage.class);
    check.setAccessible(true);
    return (boolean) check.invoke(writer, transaction.getStorageEngineWriter().loadHOTPage(node));
  }

  /**
   * What the one private method {@code function} of the writer answers to {@code arguments}, asked as
   * {@link #refusedByTheWriter} asks the check of a node. A refusal of the method is thrown as it is.
   */
  @Nullable
  Object asked(final String function, final Object... arguments) throws ReflectiveOperationException {
    for (final Method method : AbstractHOTIndexWriter.class.getDeclaredMethods()) {
      if (method.getName().equals(function) && method.getParameterCount() == arguments.length) {
        method.setAccessible(true);
        try {
          return method.invoke(writer, arguments);
        } catch (final InvocationTargetException refused) {
          if (refused.getCause() instanceof RuntimeException failure) {
            throw failure;
          }
          throw refused;
        }
      }
    }
    throw new NoSuchMethodException(function);
  }

  /**
   * What the writer holds in its private field {@code field}: scratch space of its comparison, or the
   * route a part of which an insert is replacing.
   */
  @Nullable
  Object held(final String field) throws ReflectiveOperationException {
    final Field held = AbstractHOTIndexWriter.class.getDeclaredField(field);
    held.setAccessible(true);
    return held.get(writer);
  }

  /**
   * The writer's comparison of what an insert made with the part it replaces, as a measured path
   * (FMT-311 clause 6, CONV-306). For the publication hook: the pages of the insert hang on
   * {@code published} and are not in the log, and the writer still holds the route. A window returns
   * how many of its runs found a defect.
   */
  ZeroAllocationBudget.Workload comparison(final PageReference published) {
    try {
      final Field routeField = AbstractHOTIndexWriter.class.getDeclaredField("replacedRoute");
      routeField.setAccessible(true);
      final Object route = Objects.requireNonNull(routeField.get(writer), "no route is replaced here");
      final Method comparison = AbstractHOTIndexWriter.class.getDeclaredMethod("untouchedChildrenDefect",
          routeField.getType(), PageReference.class);
      comparison.setAccessible(true);
      final MethodHandle handle =
          MethodHandles.lookup()
                       .unreflect(comparison)
                       .asType(MethodType.methodType(Object.class, Object.class, Object.class, Object.class));
      final Object target = writer;
      final Object reference = published;
      return (operations, plantedObjects) -> {
        long defects = 0;
        try {
          for (int i = 0; i < operations; i++) {
            if (i < plantedObjects) {
              ZeroAllocationBudget.plant();
            }
            if ((Object) handle.invokeExact(target, route, reference) != null) {
              defects++;
            }
          }
        } catch (final Exception | Error failure) {
          throw failure;
        } catch (final Throwable failure) {
          throw new IllegalStateException("the comparison could not be run", failure);
        }
        return defects;
      };
    } catch (final ReflectiveOperationException failure) {
      throw new AssertionError("the comparison could not be reached", failure);
    }
  }

  /** Make the assembled trie the index, and commit it as its first revision. */
  void install(final PageReference assembled) {
    register(writer.getRootReference(),
        Objects.requireNonNull(transaction.getStorageEngineWriter().loadHOTPage(assembled)));
    check();
    commit();
  }

  private PageReference register(final PageReference reference, final Page page) {
    reference.setPage(page);
    transaction.getStorageEngineWriter().getLog().put(reference, PageContainer.getInstance(page, page));
    return reference;
  }

  private long nextPageKey() {
    return transaction.getStorageEngineWriter()
                      .<ProjectionIndexPage>prepareSecondaryIndexPage(IndexType.PROJECTION)
                      .incrementAndGetMaxHotPageKey(0);
  }

  @Override
  public void close() {
    if (!transaction.isClosed()) {
      transaction.rollback();
      transaction.close();
    }
    session.close();
    database.close();
  }

  /** The writer of the engine with a key that is its own serialized form. */
  private static final class RawWriter extends AbstractHOTIndexWriter<byte[]> {
    private byte[] keyBuffer = new byte[64];

    RawWriter(final StorageEngineWriter engine, final IndexType kind, final int leafLimit) {
      super(engine, kind, kind == IndexType.NAME
          ? PageConstants.JSON_NAME_INDEX_OFFSET
          : 0);
      if (leafLimit > 0) {
        limitLeaves((key, shared) -> leafLimit);
      }
      switch (kind) {
        case PATH -> initializePathIndex();
        case NAME -> initializeNameIndex();
        case CAS -> initializeCASIndex();
        case VALIDTIME -> initializeValidTimeIndex();
        case TEMPORAL_AGGREGATE -> initializeTemporalAggregateIndex();
        case CHANGE_LOG -> initializeChangeLogIndex();
        case PROJECTION -> {
          final ProjectionIndexPage page = engine.prepareSecondaryIndexPage(IndexType.PROJECTION);
          if (page.getIndirectPageReference(0).isVirginStructuralPlaceholder()) {
            page.createProjectionIndexTree(engine, 0, engine.getLog());
          }
          rootReference = page.getIndirectPageReference(0);
        }
        default -> throw new IllegalArgumentException(kind + " is not stored in a HOT trie");
      }
    }

    void put(final byte[] key, final byte[] value) {
      doIndex(key, key.length, value, value.length);
    }

    boolean remove(final byte[] key, final long nodeKey) {
      return doRemovePostingBit(key, key.length, nodeKey);
    }

    @Override
    protected byte[] getKeyBuffer() {
      return keyBuffer;
    }

    @Override
    protected void setKeyBuffer(final byte[] newBuffer) {
      keyBuffer = newBuffer;
    }

    @Override
    protected int serializeKey(final byte[] key, final byte[] buffer, final int offset) {
      System.arraycopy(key, 0, buffer, offset, key.length);
      return key.length;
    }
  }
}
