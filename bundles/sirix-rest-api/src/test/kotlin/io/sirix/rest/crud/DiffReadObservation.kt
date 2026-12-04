package io.sirix.rest.crud

import java.nio.file.Path
import java.util.ServiceLoader

/**
 * Test-only binding for REST-309/310, following the planned-test convention. Bind the real cursor,
 * file and HTTP lifecycle events when the feature lands. A missing binding fails an enabled test.
 * Only tagged requests are observed. The adapter may live entirely in test code.
 */
internal interface DiffReadObservation {
    enum class Hold { NONE, COMPARISON, COMPOSITION }
    enum class ReadPurpose { CLASSIFICATION, SIZING, SERIALIZATION }

    /**
     * Match one HTTP request by its X-Test-Observation header. Start counters at request dispatch.
     * Hold pauses its worker on entry to comparison, or after the first file during composition.
     */
    fun observe(id: String, hold: Hold = Hold.NONE): Observation

    /** Independent fixture inspection of immutable storage spanning all ordered links, excluding root-only hashes. */
    fun hasOrderedSubtreeEvidence(database: Path, resource: String, old: Int, new: Int, key: Long): Boolean

    interface Observation : AutoCloseable {
        fun awaitHeld()
        fun release()
        fun awaitHttpClose()
        fun awaitFinished()
        fun snapshot(): Counters
    }

    /**
     * File keys are file names. Positionings include both revisions and unsuccessful seeks.
     * Count allocation on the server workers for this request, including serialization and output
     * buffers. Exclude client decoding and the observer's own accounting. If the binding allocates
     * to trace cursor positions, collect allocation on an equivalent pass with that trace disabled.
     */
    data class Counters(
        val recordReads: Long,
        val positions: Map<Long, Long>,
        val positionsByPurpose: Map<ReadPurpose, Map<Long, Long>>,
        val fileReads: Map<String, Int>,
        val readsPerAbsentOperation: List<Int>,
        val diffNodesVisited: Long,
        val allocatedBytes: Long,
        val openReaders: Int,
        val filesWritten: Long,
        val comparisonStarted: Boolean,
        val httpClose: AtClose?
    )

    /** Captured by the binding at the server's HTTP close event, before waking the test thread. */
    data class AtClose(val recordReads: Long, val filesRead: Int)

    companion object {
        fun binding(): DiffReadObservation =
            ServiceLoader.load(DiffReadObservation::class.java).singleOrNull()
                ?: error("REST-309/310 need one test observation binding to the real server")
    }
}
