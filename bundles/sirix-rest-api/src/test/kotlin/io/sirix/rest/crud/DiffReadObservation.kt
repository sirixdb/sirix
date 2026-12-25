package io.sirix.rest.crud

import java.nio.file.Path
import java.util.ServiceLoader

/**
 * Test-only binding for REST-309/310, following the planned-test convention. Bind the real cursor,
 * file and HTTP lifecycle events when the feature lands. A missing binding fails an enabled test.
 * Only tagged requests are observed. The adapter may live entirely in test code.
 */
internal interface DiffReadObservation {
    enum class Hold { NONE, START, COMPARISON, COMPOSITION, FINISHED }
    /** Count recovery and sibling-order comparison are disjoint from all other purposes. */
    enum class ReadPurpose { CLASSIFICATION, CHILD_COUNT_RECOVERY, SIBLING_ORDER, SIZING, SERIALIZATION }

    /**
     * Match one HTTP request by its X-Test-Observation header. Start counters at request dispatch.
     * Hold pauses its worker when it starts, on entry to comparison, after the first file during
     * composition, or when it finishes with its result validated.
     */
    fun observe(id: String, hold: Hold = Hold.NONE): Observation

    /** Independent fixture inspection of immutable storage spanning all ordered links, excluding root-only hashes. */
    fun hasOrderedSubtreeEvidence(database: Path, resource: String, old: Int, new: Int, key: Long): Boolean

    /**
     * Inspect immutable storage for sufficient REST-308 evidence establishing this parent's
     * in-place set without a request-time child-list scan. Equal root-only ROLLING hashes do
     * not qualify; comparing the fixture lists is not itself stored order-covering evidence.
     */
    fun hasSiblingOrderEvidence(database: Path, resource: String, old: Int, new: Int, key: Long): Boolean

    interface Observation : AutoCloseable {
        fun awaitHeld()
        fun release()
        fun awaitHttpClose()
        fun awaitFinished()
        fun snapshot(): Counters
    }

    /**
     * File keys are file names. Positionings include both revisions and unsuccessful seeks, and
     * each attributed one names the revision whose record it positioned a cursor on.
     * CHILD_COUNT_RECOVERY includes direct-child positions and parent restoration only; it must
     * never include descendant-size work. SIBLING_ORDER includes positions solely to compare a
     * parent's direct child lists, including ancestor parents outside a primitive request's scope.
     * Count allocation on the server workers for this request, including serialization and output
     * buffers. Exclude client decoding and the observer's own accounting. If the binding allocates
     * to trace cursor positions, collect allocation on an equivalent pass with that trace disabled.
     */
    data class Counters(
        val recordReads: Long,
        val positions: Map<Long, Long>,
        val positionsByRevisionAndPurpose: Map<Int, Map<ReadPurpose, Map<Long, Long>>>,
        val fileReads: Map<String, Int>,
        val diffNodesVisited: Long,
        val allocatedBytes: Long,
        val openReaders: Int,
        val filesWritten: Long,
        val comparisonStarted: Boolean,
        val httpClose: AtClose?,
        /** Every reader opened for the request, whether or not it is closed again. */
        val readersOpened: Int
    ) {
        /** The same positionings summed over both revisions, for claims that need no side. */
        val positionsByPurpose: Map<ReadPurpose, Map<Long, Long>>
            get() = ReadPurpose.entries.associateWith { purpose ->
                val merged = mutableMapOf<Long, Long>()
                for (side in positionsByRevisionAndPurpose.values)
                    for ((key, count) in side[purpose].orEmpty())
                        merged[key] = merged.getOrDefault(key, 0L) + count
                merged
            }
    }

    /** Captured by the binding at the server's HTTP close event, before waking the test thread. */
    data class AtClose(val recordReads: Long, val filesRead: Int)

    companion object {
        fun binding(): DiffReadObservation =
            ServiceLoader.load(DiffReadObservation::class.java).singleOrNull()
                ?: error("REST-309/310 need one test observation binding to the real server")
    }
}
