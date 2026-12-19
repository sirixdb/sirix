/**
 * Copyright (c) 2011, University of Konstanz, Distributed Systems Group All rights reserved.
 *
 * Redistribution and use in source and binary forms, with or without modification, are permitted
 * provided that the following conditions are met: * Redistributions of source code must retain the
 * above copyright notice, this list of conditions and the following disclaimer. * Redistributions
 * in binary form must reproduce the above copyright notice, this list of conditions and the
 * following disclaimer in the documentation and/or other materials provided with the distribution.
 * * Neither the name of the University of Konstanz nor the names of its contributors may be used to
 * endorse or promote products derived from this software without specific prior written permission.
 *
 * THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND ANY EXPRESS OR
 * IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED WARRANTIES OF MERCHANTABILITY AND
 * FITNESS FOR A PARTICULAR PURPOSE ARE DISCLAIMED. IN NO EVENT SHALL <COPYRIGHT HOLDER> BE LIABLE
 * FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING,
 * BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE, DATA, OR PROFITS;
 * OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT,
 * STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE
 * OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
 */

package io.sirix.axis

import io.sirix.api.NodeCursor
import io.sirix.api.NodeReadOnlyTrx
import io.sirix.api.NodeTrx
import io.sirix.api.ResourceSession
import io.sirix.api.StorageEngineReader
import io.sirix.cache.IndexLogKey
import io.sirix.index.IndexType
import io.sirix.settings.Constants
import io.sirix.settings.Fixed
import it.unimi.dsi.fastutil.longs.LongArrayList
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean

/**
 * <h1>CoroutineDescendantAxis</h1>
 * <p>
 * Descendant axis which returns the same preorder sequence as [DescendantAxis] while issuing
 * the I/O for not-yet-cached record pages ahead of the actual traversal in a second read-only
 * trx. The traversal itself stays on the caller's cursor, so results are always in document
 * order and the axis never duplicates work in a producer.
 * </p>
 * <p>
 * The prefetch is driven by page boundaries: whenever a first child or a right sibling is
 * located on a record page which has not been touched yet, that page is read in the background.
 * While the main cursor still walks the current page, the background reader warms the shared
 * buffer cache. Pages which are already cached (the common case for the small test documents)
 * are never re-fetched, which keeps the warm-cache path as cheap as the serial axis.
 * </p>
 */
class CoroutineDescendantAxis<R, W> :
    AbstractAxis where R : NodeReadOnlyTrx, R : NodeCursor, W : NodeTrx, W : NodeCursor {
    /** Axis current resource session.  */
    private var resourceSession: ResourceSession<R, W>? = null

    /** Determines if it's the first call to hasNext().  */
    private var first = true

    /** Signals that the fields have been initialized by a constructor.  */
    private var initialized = false

    /** Stack for remembering next nodeKey in document order.  */
    private var rightSiblingKeyStack = LongArrayList()

    /** Right sibling key of the start node, used to detect the end of the traversal.  */
    private var startNodeRightSiblingKey = Fixed.NULL_NODE_KEY.standardProperty

    /** Lazily computed traversal state for the current reset.  */
    private var traversalInitialized = false

    /** Highest document record page which has been handed to the prefetcher.  */
    private var lastPrefetchedPageKey = -1L

    /** Background reader and executor, only created once a new page is actually crossed.  */
    private var prefetchReader: StorageEngineReader? = null
    private var prefetchExecutor: ExecutorService? = null
    private var prefetchUnsupported = false
    @Volatile
    private var prefetchShutdown = false
    private val prefetchBusy = AtomicBoolean(false)

    /**
     * Constructor initializing internal state.
     *
     * @param resourceSession to retrieve cursors for pages
     */
    constructor(resourceSession: ResourceSession<R, W>) : super(resourceSession.beginNodeReadOnlyTrx()) {
        this.resourceSession = resourceSession
        initialized = true
    }

    /**
     * Constructor initializing internal state.
     *
     * @param resourceSession to retrieve cursors for pages
     * @param includeSelf determines if current node is included or not
     */
    constructor(
        resourceSession: ResourceSession<R, W>,
        includeSelf: IncludeSelf
    ) : super(resourceSession.beginNodeReadOnlyTrx(), includeSelf) {
        this.resourceSession = resourceSession
        initialized = true
    }

    /**
     * Constructor initializing internal state.
     *
     * @param resourceSession to retrieve cursor for right page
     * @param includeSelf determines if current node is included or not
     * @param cursor to iterate through left page
     */
    constructor(resourceSession: ResourceSession<R, W>, includeSelf: IncludeSelf, cursor: NodeCursor) : super(
        cursor,
        includeSelf
    ) {
        this.resourceSession = resourceSession
        initialized = true
    }

    override fun reset(nodeKey: Long) {
        super.reset(nodeKey)
        if (!initialized) {
            // Called from the AbstractAxis constructor before our fields are set.
            return
        }
        first = true
        traversalInitialized = false
        rightSiblingKeyStack.clear()
        lastPrefetchedPageKey = -1L
    }

    override fun nextKey(): Long {
        val cursor = cursor

        if (!traversalInitialized) {
            traversalInitialized = true
            rightSiblingKeyStack.clear()
            startNodeRightSiblingKey = cursor.rightSiblingKey
            // Never prefetch the page the cursor already reads from.
            lastPrefetchedPageKey = recordPageKey(cursor.nodeKey)
        }

        if (first) {
            first = false
            return if (includeSelf() == IncludeSelf.YES) {
                cursor.nodeKey
            } else {
                val firstChildKey = cursor.firstChildKey
                maybePrefetch(firstChildKey)
                firstChildKey
            }
        }

        // Always follow first child if there is one.
        val firstChildKey = cursor.firstChildKey
        if (firstChildKey != Fixed.NULL_NODE_KEY.standardProperty) {
            val rightSiblingKey = cursor.rightSiblingKey
            if (rightSiblingKey != Fixed.NULL_NODE_KEY.standardProperty) {
                rightSiblingKeyStack.add(rightSiblingKey)
                maybePrefetch(rightSiblingKey)
            }
            maybePrefetch(firstChildKey)
            return firstChildKey
        }

        // Then follow right sibling if there is one.
        val rightSiblingKey = cursor.rightSiblingKey
        if (rightSiblingKey != Fixed.NULL_NODE_KEY.standardProperty) {
            if (rightSiblingKey == startNodeRightSiblingKey) {
                return done()
            }
            maybePrefetch(rightSiblingKey)
            return rightSiblingKey
        }

        // Then follow right sibling on the stack.
        while (!rightSiblingKeyStack.isEmpty) {
            val key = rightSiblingKeyStack.popLong()
            if (key == startNodeRightSiblingKey) {
                return done()
            }
            maybePrefetch(key)
            return key
        }

        return done()
    }

    /**
     * Compute Sirix' record page key for a given node key in the DOCUMENT index.
     */
    private fun recordPageKey(nodeKey: Long): Long {
        return nodeKey ushr Constants.INP_REFERENCE_COUNT_EXPONENT
    }

    /**
     * Schedule the record page of the given node for a background read if it has not been
     * requested yet. Same-page siblings and already prefetched pages are skipped, so the warm
     * cache path does not pay for the concurrency.
     */
    private fun maybePrefetch(nodeKey: Long) {
        if (nodeKey == Fixed.NULL_NODE_KEY.standardProperty) {
            return
        }

        val pageKey = recordPageKey(nodeKey)
        if (pageKey <= lastPrefetchedPageKey) {
            return
        }

        // Reserve the page immediately so repeated calls cannot enqueue duplicates.
        lastPrefetchedPageKey = pageKey
        ensurePrefetch()
        val executor = prefetchExecutor ?: return
        val reader = prefetchReader ?: return

        if (!prefetchBusy.compareAndSet(false, true)) {
            return
        }

        val revision = revisionNumber()
        try {
            executor.execute {
                try {
                    if (!prefetchShutdown) {
                        reader.getRecordPage(IndexLogKey(IndexType.DOCUMENT, pageKey, 0, revision))
                    }
                } catch (t: Throwable) {
                    // The reader may be closed concurrently with an in-flight prefetch.
                    // That is harmless because the main cursor still reads the page itself.
                    if (t is VirtualMachineError) {
                        throw t
                    }
                } finally {
                    prefetchBusy.set(false)
                }
            }
        } catch (_: RejectedExecutionException) {
            prefetchBusy.set(false)
        }
    }

    /**
     * Lazily create the background reader and its single daemon thread. Any failure disables
     * prefetching for this axis while keeping the traversal fully functional.
     */
    private fun ensurePrefetch() {
        if (prefetchUnsupported || prefetchReader != null) {
            return
        }
        val session = resourceSession ?: return

        try {
            val reader = session.createStorageEngineReader(revisionNumber())
            if (reader == null) {
                prefetchUnsupported = true
                return
            }
            prefetchShutdown = false
            prefetchReader = reader
            prefetchExecutor = Executors.newSingleThreadExecutor { runnable ->
                Thread(runnable, "CoroutineDescendantAxis-prefetch").apply { isDaemon = true }
            }
        } catch (_: Exception) {
            prefetchUnsupported = true
            closePrefetch()
        }
    }

    private fun revisionNumber(): Int {
        return (nodeCursor as? NodeReadOnlyTrx)?.revisionNumber
            ?: resourceSession?.mostRecentRevisionNumber
            ?: 0
    }

    /**
     * Signals that axis traversal is done, that is `hasNext()` must return false. Is callable
     * from subclasses which implement [.nextKey] to signal that the axis-traversal is done and
     * [.hasNext] must return false.
     *
     * @return null node key to indicate that the travesal is done
     */
    override fun done(): Long {
        first = true
        closePrefetch()
        return Fixed.NULL_NODE_KEY.standardProperty
    }

    override fun close() {
        closePrefetch()
    }

    private fun closePrefetch() {
        prefetchShutdown = true
        val executor = prefetchExecutor
        executor?.shutdownNow()
        prefetchExecutor = null
        if (executor != null) {
            try {
                executor.awaitTermination(200, TimeUnit.MILLISECONDS)
            } catch (_: InterruptedException) {
                Thread.currentThread().interrupt()
            }
        }
        try {
            prefetchReader?.close()
        } catch (_: Exception) {
            // Ignore close errors.
        }
        prefetchReader = null
        prefetchBusy.set(false)
    }
}
