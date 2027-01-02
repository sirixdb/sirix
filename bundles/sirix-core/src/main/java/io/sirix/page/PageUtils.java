package io.sirix.page;

import io.sirix.index.hot.page.HOTIndirectPage;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.access.DatabaseType;
import io.sirix.access.ResourceConfiguration;
import io.sirix.cache.Allocators;
import io.sirix.cache.MemorySegmentAllocator;
import io.sirix.cache.TransactionIntentLog;
import io.sirix.index.IndexType;
import io.sirix.node.DeletedNode;
import io.sirix.node.SirixDeweyID;
import io.sirix.node.delegates.NodeDelegate;
import io.sirix.page.delegates.BitmapReferencesPage;
import io.sirix.node.BytesIn;
import io.sirix.api.StorageEngineReader;
import io.sirix.cache.PageContainer;
import io.sirix.page.delegates.FullReferencesPage;
import io.sirix.page.delegates.ReferencesPage4;
import io.sirix.page.interfaces.Page;
import io.sirix.settings.Constants;
import io.sirix.settings.Fixed;

import static io.sirix.cache.MemorySegmentAllocator.SIXTYFOUR_KB;

/**
 * Page utilities.
 *
 * @author Johannes Lichtenberger
 */
public final class PageUtils {

  /**
   * Private constructor to prevent instantiation.
   */
  private PageUtils() {
    throw new AssertionError("May never be instantiated!");
  }

  public static Page setReference(Page pageDelegate, int offset, PageReference pageReference) {
    final var hasToGrow = pageDelegate.setOrCreateReference(offset, pageReference);

    if (hasToGrow) {
      if (pageDelegate instanceof ReferencesPage4) {
        pageDelegate = new BitmapReferencesPage(Constants.INP_REFERENCE_COUNT, (ReferencesPage4) pageDelegate);
      } else {
        assert pageDelegate instanceof BitmapReferencesPage;
        pageDelegate = new FullReferencesPage((BitmapReferencesPage) pageDelegate);
      }
      pageDelegate.setOrCreateReference(offset, pageReference);
    }

    return pageDelegate;
  }

  public static Page createDelegate(BytesIn<?> in, SerializationType type) {
    final byte kind = in.readByte();
    return switch (kind) {
      case 0 -> new ReferencesPage4(in, type);
      case 1 -> new BitmapReferencesPage(Constants.INP_REFERENCE_COUNT, in, type);
      case 2 -> new FullReferencesPage(in, type);
      default -> throw new IllegalStateException();
    };
  }

  /**
   * Create the initial keyed-trie structure.
   *
   * @param databaseType The type of database.
   * @param reference reference from revision root
   * @param indexType the index type
   */
  static void createKeyedTrie(final DatabaseType databaseType, final PageReference reference, final IndexType indexType,
      final StorageEngineReader storageEngineReader, final TransactionIntentLog log) {
    switch (indexType) {
      case PATH, CAS, PROJECTION, VALIDTIME, TEMPORAL_AGGREGATE, CHANGE_LOG ->
        throw new IllegalArgumentException(indexType + " secondary indexes use HOT storage");
      default -> {
      }
    }
    // Create new record page.
    final ResourceConfiguration resourceConfiguration = storageEngineReader.getResourceSession().getResourceConfig();

    // Direct allocation (no pool)
    final MemorySegmentAllocator allocator = Allocators.getInstance();

    final KeyValueLeafPage recordPage = new KeyValueLeafPage(Fixed.ROOT_PAGE_KEY.getStandardProperty(), indexType,
        resourceConfiguration, storageEngineReader.getRevisionNumber(), allocator.allocate(SIXTYFOUR_KB),
        resourceConfiguration.areDeweyIDsStored
            ? allocator.allocate(SIXTYFOUR_KB)
            : null,
        false // Memory from allocator - release on close()
    );

    final SirixDeweyID id = resourceConfiguration.areDeweyIDsStored
        ? SirixDeweyID.newRootID()
        : null;

    if (indexType == IndexType.RECORD_TO_REVISIONS) {
      // The document root has no history. The page says so, because a page that says something of all
      // of its nodes is read without older fragments (FMT-241).
      recordPage.setRecord(new DeletedNode(new NodeDelegate(Fixed.DOCUMENT_NODE_KEY.getStandardProperty(), -1, null, -1,
          storageEngineReader.getRevisionNumber(), (SirixDeweyID) null)));
    } else {
      // Create a {@link DocumentRootNode}.
      recordPage.setRecord(databaseType.getDocumentNode(id));
    }

    log.put(reference, PageContainer.getInstance(recordPage, recordPage));
  }

  /**
   * Create the initial HOT (Height Optimized Trie) tree structure.
   *
   * <p>
   * Unlike the keyed trie which uses {@link KeyValueLeafPage}, this creates an {@link HOTLeafPage}
   * for cache-friendly secondary indexes.
   * </p>
   *
   * @param reference reference from revision root
   * @param indexType the index type (PATH, CAS, or NAME)
   * @param storageEngineReader the storage engine reader
   * @param log the transaction intent log
   */
  static void createHOTTree(PageReference reference, final IndexType indexType,
      final StorageEngineReader storageEngineReader, final TransactionIntentLog log) {
    switch (indexType) {
      case PATH, CAS, NAME, PROJECTION, VALIDTIME, TEMPORAL_AGGREGATE, CHANGE_LOG -> {
      }
      default -> throw new IllegalArgumentException(indexType + " does not use HOT secondary-index storage");
    }

    // Create new HOT leaf page (starts as a leaf, grows into trie on demand)
    final HOTLeafPage hotLeafPage =
        new HOTLeafPage(Fixed.ROOT_PAGE_KEY.getStandardProperty(), storageEngineReader.getRevisionNumber(), indexType);

    // Set page key on reference
    reference.setKey(Fixed.ROOT_PAGE_KEY.getStandardProperty());

    log.put(reference, PageContainer.getInstance(hotLeafPage, hotLeafPage));
  }

  /**
   * Fix up PageReferences in a loaded page by setting database and resource IDs. This follows the
   * PostgreSQL pattern where BufferTag components (tablespace_oid, database_oid, relation_oid) from
   * the read context are combined with on-disk block numbers to create full cache keys. Pages store
   * only page numbers; the database/resource context comes from the caller.
   *
   * @param page the page to fix up
   * @param databaseId the database ID to set
   * @param resourceId the resource ID to set
   */
  // Sonar S3776: runs for every page that is loaded and is kept as one compiled unit.
  // Splitting it changes what the compiler inlines there.
  @SuppressWarnings("java:S3776")
  public static void fixupPageReferenceIds(Page page, long databaseId, long resourceId) {
    if (page == null) {
      return;
    }

    // FullReferencesPage dominates the hot deserialization path for indirect
    // trees. Specialize it to walk the backing array directly — avoids the
    // Arrays.asList wrapper allocation + iterator object that the generic
    // getReferences() path pays per call. Profile showed fixupPageReferenceIds
    // at ~1% of the cold-scan worker time; the List alloc was most of it.
    if (page instanceof FullReferencesPage frp) {
      for (int i = 0, n = frp.getReferencesCount(); i < n; i++) {
        final PageReference ref = frp.referenceAt(i);
        if (ref != null) {
          ref.setDatabaseId(databaseId);
          ref.setResourceId(resourceId);
        }
      }
      return;
    }

    // Every step down an index that misses the cache reads one of these, and getReferences() makes a
    // list of its children.
    if (page instanceof HOTIndirectPage parent) {
      for (int i = 0, n = parent.getNumChildren(); i < n; i++) {
        final PageReference ref = parent.getChildReference(i);
        if (ref != null) {
          ref.setDatabaseId(databaseId);
          ref.setResourceId(resourceId);
        }
      }
      return;
    }

    // OverflowPage carries no references and its getReferences() THROWS — reaching it through the
    // generic path below built a full UnsupportedOperationException stack trace per side-overflow
    // read (6.3% of idx39's windowed-scan CPU). The skip is the contract stated cheaply.
    if (page instanceof OverflowPage) {
      return;
    }

    if (page instanceof HOTLeafPage leaf) {
      leaf.fixupSideReferenceIds(databaseId, resourceId);
      return;
    }

    // Some page types (like UberPage) don't have PageReferences to fix up
    try {
      var references = page.getReferences();
      if (references != null && !references.isEmpty()) {
        for (PageReference ref : references) {
          if (ref != null) {
            ref.setDatabaseId(databaseId);
            ref.setResourceId(resourceId);
          }
        }
      }
    } catch (UnsupportedOperationException e) {
      // This is expected for page types that don't have references (e.g., UberPage, KeyValueLeafPage)
      // Just skip the fixup for these pages
    }
  }
}
