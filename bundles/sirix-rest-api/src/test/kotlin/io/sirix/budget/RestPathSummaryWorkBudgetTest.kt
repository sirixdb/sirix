package io.sirix.budget

import com.sun.management.ThreadMXBean
import io.sirix.access.DatabaseType
import io.sirix.access.Databases
import io.sirix.index.IndexType
import io.sirix.rest.crud.PathSummarySerializer
import io.sirix.rest.crud.PathSummaryStorageProbe
import io.sirix.rest.crud.RestPathSummaryFixture
import io.sirix.spec.Verifies
import io.sirix.utils.ReplayWorkDiagnostics
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import java.lang.management.ManagementFactory
import java.util.concurrent.atomic.AtomicLong

/** REST-504. Count record visits around real HTTP requests, with fixture writes outside the sample. */
@Verifies("REST-504")
internal class RestPathSummaryWorkBudgetTest : RestPathSummaryFixture() {
    private data class Visits(val summary: Long, val document: Long)
    private data class Sample(val rows: List<Row>, val visits: Visits)

    /** REST-504 requires no document visit, so the counter the samples compare needs its own control. */
    @BeforeEach
    fun aDocumentCursorReadIsCounted() {
        assertTrue(ReplayWorkDiagnostics.ENABLED, "document cursor work counter is disabled")
        json("documentCounterControl", """{"control":0}""")
        val before = ReplayWorkDiagnostics.documentVisits()
        withResource("json", "documentCounterControl") { session ->
            session.beginNodeReadOnlyTrx(1).use { document -> check(document.moveToFirstChild()) }
        }
        assertTrue(ReplayWorkDiagnostics.documentVisits() > before, "a document cursor read counted no visit")
    }

    @Test
    fun indexedReadWorkIsIndependentOfMultiplicityAndRetainedHistory() {
        val multiplicities = listOf(1, 32, 1024)
        val commits = listOf(1, 5, 17)
        for (count in multiplicities) {
            for (head in commits) {
                json("count${count}head$head", List(count) { """{"item":{"qty":0}}""" }.joinToString(",", "[", "]")) {
                    moveToDocumentRoot()
                    repeat(4) { check(moveToFirstChild()) }
                    repeat(head - 1) {
                        setNumberValue(it + 1)
                        commit()
                    }
                }
            }
        }
        val counter = RecordCounter()
        counter.observe().use { probe ->
            http {
                val cold = mutableMapOf<Int, Visits>()
                val warm = mutableMapOf<Int, Visits>()
                for (count in multiplicities) {
                    for (head in commits) {
                        val resource = "count${count}head$head"
                        for ((revision, query) in listOf(1 to "?revision=1", head to "")) {
                            if (head == 1 && query.isEmpty()) continue
                            Databases.clearGlobalCaches()
                            val label = "$resource revision=$revision"
                            val first = counter.measure(probe) { summary("json", resource, revision, query) }
                            val second = counter.measure(probe) { summary("json", resource, revision, query) }
                            assertEquals(first.rows, second.rows, label)
                            assertEquals(3, first.rows.size, label)
                            assertEquals(listOf(1L, count.toLong(), count.toLong()), first.rows.map { it.references }, label)
                            assertTrue(first.visits.summary >= first.rows.size,
                                "cold $label read ${first.visits.summary} path-summary records for ${first.rows.size} rows")
                            val selection = if (query.isEmpty()) head else 0
                            assertEquals(cold.getOrPut(selection) { first.visits }, first.visits, "cold $label")
                            assertEquals(warm.getOrPut(selection) { second.visits }, second.visits, "warm $label")
                        }
                    }
                }
            }
        }
    }

    @Test
    fun deepOutputDoesNotRewalkAncestorsFromStorage() {
        val depths = listOf(8, 32, 128)
        for (depth in depths) {
            val document = "{\"x\":".repeat(depth) + "0" + "}".repeat(depth)
            json("depth$depth", document)
        }

        val counter = RecordCounter()
        counter.observe().use { probe ->
            http {
                var baseVisits = 0L
                var baseDocumentVisits = 0L
                for (depth in depths) {
                    Databases.clearGlobalCaches()
                    val sample = counter.measure(probe) { summary("json", "depth$depth", 1) }
                    assertEquals(depth, sample.rows.size)
                    assertEquals(depth * (depth + 1) / 2, sample.rows.sumOf { it.segments.size })
                    assertTrue(sample.visits.summary >= depth,
                        "depth=$depth cold path-summary visits=${sample.visits.summary} below one per row")
                    if (depth == depths.first()) {
                        baseVisits = sample.visits.summary
                        baseDocumentVisits = sample.visits.document
                    }
                    assertEquals(baseDocumentVisits, sample.visits.document,
                        "depth=$depth document visits must stay independent of output depth")
                    // Allow one small fixture's worth of setup variation above proportional row work.
                    val bound = baseVisits * (depth / depths.first() + 1)
                    assertTrue(sample.visits.summary <= bound,
                        "depth=$depth path-summary visits=${sample.visits.summary} linear bound=$bound")
                }
            }
        }
    }

    @Test
    fun aDisabledIndexReadsNoIndexRecordsAndDoesNotScanTheDocument() {
        val multiplicities = listOf(1, 1024)
        for (count in multiplicities) {
            val document = List(count) { """{"item":{"qty":0}}""" }.joinToString(",", "[", "]")
            json("disabled$count", document, indexed = false)
        }
        val counter = RecordCounter()
        counter.observe().use { probe ->
            http {
                val visits = multiplicities.map { count ->
                    Databases.clearGlobalCaches()
                    val sample = counter.measure(probe) { summary("json", "disabled$count", 1) }
                    assertTrue(sample.rows.isEmpty())
                    assertEquals(0L, sample.visits.summary)
                    sample.visits.document
                }
                assertEquals(visits.first(), visits.last(), "document visits must stay independent of multiplicity")
            }
        }
    }

    /**
     * The rows of a loaded summary, measured on the calling thread: no allocation per document node, and
     * none beyond the emitted text for the ancestors a deep row repeats.
     */
    @Test
    fun rowAllocationsFollowTheEmittedText() {
        val multiplicities = listOf(1_000, 9_000)
        for (count in multiplicities) {
            json("wide$count", List(count) { """{"item":{"qty":0}}""" }.joinToString(",", "[", "]"))
        }
        val (few, many) = multiplicities.map { rowAllocations("wide$it") }
        assertEquals(few.chars, many.chars, "the same rows")
        assertTrue(many.bytes <= few.bytes + few.bytes / 4,
            "9000 occurrences allocated ${many.bytes} bytes, 1000 allocated ${few.bytes}")

        for (depth in listOf(8, 32, 128)) {
            json("nested$depth", "{\"x\":".repeat(depth) + "0" + "}".repeat(depth))
            val sample = rowAllocations("nested$depth")
            assertTrue(sample.bytes <= BYTES_PER_CHAR * sample.chars + FIXED_BYTES,
                "depth=$depth allocated ${sample.bytes} bytes for ${sample.chars} characters of rows")
        }
    }

    private data class Allocation(val chars: Int, val bytes: Long)

    /** The least that one of many runs allocates, so that class loading and compilation do not count. */
    private fun rowAllocations(resource: String): Allocation = withSummary("json", resource, 1) { reader ->
        val threads = ManagementFactory.getThreadMXBean() as ThreadMXBean
        var chars = 0
        var least = Long.MAX_VALUE
        repeat(200) {
            val out = StringBuilder()
            check(reader.moveToDocumentRoot())
            val before = threads.currentThreadAllocatedBytes
            PathSummarySerializer(reader, DatabaseType.JSON, out).serialize()
            least = minOf(least, threads.currentThreadAllocatedBytes - before)
            chars = out.length
        }
        println("PATH-SUMMARY-ALLOCATION $resource chars=$chars bytes=$least")
        Allocation(chars, least)
    }

    private companion object {
        const val BYTES_PER_CHAR = 8
        const val FIXED_BYTES = 4_096
    }

    private class RecordCounter {
        private val index = AtomicLong()

        fun observe(): PathSummaryStorageProbe = PathSummaryStorageProbe { _, key, type ->
            if (type == IndexType.PATH_SUMMARY && key > 0) index.incrementAndGet()
        }

        suspend fun measure(probe: PathSummaryStorageProbe, request: suspend () -> List<Row>): Sample {
            val previousQueries = probe.queryExecutions()
            val previousIndex = index.get()
            val previousDocument = ReplayWorkDiagnostics.documentVisits()
            val rows = request()
            assertEquals(previousQueries, probe.queryExecutions(), "summary executed a query")
            return Sample(rows, Visits(index.get() - previousIndex, ReplayWorkDiagnostics.documentVisits() - previousDocument))
        }
    }
}
