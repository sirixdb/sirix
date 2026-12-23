package io.sirix.rest.crud

import io.brackit.query.BrackitQueryContext
import io.brackit.query.Query
import io.sirix.access.Databases
import io.sirix.axis.DescendantAxis
import io.sirix.index.IndexType
import io.sirix.node.NodeKind
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

/** The storage observation is exercised independently of the unfinished REST response. */
internal class RestPathSummaryProbeConformance : RestPathSummaryFixture() {
    @Test
    fun coldIndexReadsAreObservedAndTheTestFaultIsRemoved() {
        json("probe", """{"first":0,"second":1,"third":2}""")
        val key = withSummary("json", "probe", 1) { reader ->
            val rows = DescendantAxis(reader)
            check(rows.hasNext())
            rows.nextLong()
        }
        Databases.clearGlobalCaches()
        val revisions = mutableSetOf<Int>()
        PathSummaryStorageProbe({ revision, record, index ->
            if (index == IndexType.PATH_SUMMARY && record == key) revisions.add(revision)
        }).use { probe ->
            withSummary("json", "probe", 1) { reader ->
                check(reader.moveTo(key))
                probe.injectUnsupportedKind(key)
                assertEquals(NodeKind.TEXT, reader.pathKind)
            }
            assertTrue(probe.unsupportedKindObserved())
            Query("1").execute(BrackitQueryContext())
            assertTrue(probe.queryExecutions() > 0)
        }
        assertEquals(setOf(1), revisions)
        Databases.clearGlobalCaches()
        withSummary("json", "probe", 1) { reader ->
            check(reader.moveTo(key))
            assertEquals(NodeKind.OBJECT_NAMED_OBJECT, reader.pathKind)
        }
    }
}
