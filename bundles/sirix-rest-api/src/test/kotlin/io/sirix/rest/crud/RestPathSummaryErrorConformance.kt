package io.sirix.rest.crud

import io.sirix.access.Databases
import io.sirix.exception.SirixIOException
import io.sirix.index.IndexType
import io.sirix.io.IOStorage
import io.sirix.node.NodeKind
import io.sirix.spec.Verifies
import io.sirix.utils.CommitTimestamps
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.nio.file.StandardOpenOption
import java.util.concurrent.atomic.AtomicBoolean

@Verifies("REST-503")
internal class RestPathSummaryErrorConformance : RestPathSummaryFixture() {
    @Test
    fun emptyIndexAndDisabledIndexReturnTheReadableRevision() {
        json("bootstrap")
        json("emptyIndex", "{}")
        json("disabled", """{"wouldBeIndexed":[1]}""", indexed = false)
        xml("bootstrap")
        xml("disabled", "<wouldBeIndexed/>", indexed = false)
        http {
            assertTrue(summary("xml", "bootstrap", 0).isEmpty())
            assertTrue(summary("xml", "disabled", 1).isEmpty())
            assertTrue(summary("xml", "disabled", 0, "?revision=0").isEmpty())
            assertTrue(summary("json", "bootstrap", 0).isEmpty())
            assertTrue(summary("json", "emptyIndex", 1).isEmpty())
            assertTrue(summary("json", "disabled", 1).isEmpty())
            assertTrue(summary("json", "disabled", 1, "?revision=01").isEmpty())
            assertTrue(summary("json", "disabled", 0, "?revision=0").isEmpty())
        }
        assertEquals(0, withResource("json", "bootstrap") { it.mostRecentRevisionNumber })
        assertEquals(1, withResource("json", "emptyIndex") { it.mostRecentRevisionNumber })
        assertEquals(1, withResource("json", "disabled") { it.mostRecentRevisionNumber })
    }

    @Test
    fun invalidParametersAndAbsentTargetsHaveExplicitErrors() {
        json("indexed", """{"indexed":1}""")
        json("disabled", """{"unindexed":1}""", indexed = false)
        http {
            val invalidQueries = listOf(
                "revision=", "revision", "revision=0&revision=1", "revision=1&revision=1",
                "revision=-1", "revision=abc", "revision=1.0", "revision=%2B1", "revision=%D9%A1",
                "revision=%201", "revision=2147483648", "revision=2", "revision=2147483647"
            )
            for (resource in listOf("indexed", "disabled")) {
                for (query in invalidQueries) {
                    assertError(get("/json/$resource/pathSummary?$query"), 400, "revision")
                }
                assertError(get("/bad%00name/$resource/pathSummary"), 400, "database")
                assertError(get("/json/bad%00name/pathSummary"), 400, "resource")
            }
            // The router cannot decode these, so no parameter can be named.
            for (undecodable in listOf("indexed/pathSummary?revision=%zz", "indexed/pathSummary?revision=%",
                "indexed/pathSummary?other=%zz", "%zz/pathSummary")) {
                assertError(get("/json/$undecodable"), 400, "percent-encoding")
            }
            assertError(get("/absent/indexed/pathSummary"), 404)
            assertError(get("/json/absent/pathSummary"), 404)
        }
        for (resource in listOf("indexed", "disabled")) {
            assertEquals(1, withResource("json", resource) { it.mostRecentRevisionNumber })
        }
    }

    @Test
    fun prunedRevisionCannotBecomeEmptySuccessOrSilentlySelectHead() {
        for (indexed in listOf(true, false)) {
            val resource = if (indexed) "indexed" else "disabled"
            json(resource, """{"old":1}""", indexed) {
                moveToDocumentRoot()
                check(moveToFirstChild())
                check(moveToFirstChild())
                setObjectKeyName("new")
                commit()
            }
            pruneRevisionOne(resource)
        }
        Databases.clearGlobalCaches()
        http {
            for (resource in listOf("indexed", "disabled")) {
                val message = assertError(get("/json/$resource/pathSummary?revision=1"), 410)
                assertTrue(Regex("""\b1\b""").containsMatchIn(message), message)
                val head = summary("json", resource, 2)
                if (resource == "indexed") assertEquals(listOf(key("new")), head.single().segments)
                else assertTrue(head.isEmpty())
            }
        }
        for (resource in listOf("indexed", "disabled")) {
            assertEquals(2, withResource("json", resource) { it.mostRecentRevisionNumber })
        }
    }

    @Test
    fun unexpectedStorageFailureReturnsSafeJsonWithoutPartialRows() {
        json("failure", """{"first":0,"second":1,"third":2}""")
        val sentinel = "sensitive storage diagnostic \"\\\n"
        val failures = listOf<() -> RuntimeException>(
            { IllegalStateException(sentinel) }, { IllegalArgumentException(sentinel) }, { SirixIOException(sentinel) }
        )
        for (failure in failures) for (damaged in 1L..3L) {
            val reached = AtomicBoolean()
            Databases.clearGlobalCaches()
            PathSummaryStorageProbe({ _, key, index ->
                if (index == IndexType.PATH_SUMMARY && key == damaged) {
                    reached.set(true)
                    throw failure()
                }
            }).use {
                http {
                    val message = assertError(get("/json/failure/pathSummary"), 500)
                    assertFalse(message.contains("sensitive storage diagnostic"), message)
                    assertFalse(message.contains(directory.toString()), message)
                    assertFalse(message.contains("Exception"), message)
                    assertFalse(message.contains("\tat "), message)
                }
            }
            assertTrue(reached.get(), "the test must exercise the injected storage failure")
        }
        assertEquals(1, withResource("json", "failure") { it.mostRecentRevisionNumber })
        http { assertEquals(3, summary("json", "failure", 1).size) }
    }

    @Test
    fun aStoredKindWithNoWireRepresentationFailsTheWholeSummary() {
        json("unknownKind", """{"first":0,"second":1,"third":2}""")
        xml("unknownKind", "<r><first/><second/></r>")
        // The kinds of the other format are as foreign to a resource as one no summary stores.
        for ((db, kind) in listOf("json" to NodeKind.TEXT, "json" to NodeKind.ELEMENT, "xml" to NodeKind.ARRAY)) {
            Databases.clearGlobalCaches()
            PathSummaryStorageProbe { _, _, _ -> }.use { probe ->
                probe.injectUnsupportedKind(2, kind)
                http { assertError(get("/$db/unknownKind/pathSummary"), 500) }
                assertTrue(probe.unsupportedKindObserved(), "the test must present an unsupported index kind")
            }
        }
        assertEquals(1, withResource("json", "unknownKind") { it.mostRecentRevisionNumber })
        http { assertEquals(3, summary("json", "unknownKind", 1).size) }
    }

    private fun pruneRevisionOne(resource: String) {
        val timestamp = withResource("json", resource) { session ->
            session.beginNodeReadOnlyTrx(1).use { it.revisionTimestamp }
        }
        val record = ByteBuffer.allocate(IOStorage.REVISIONS_FILE_RECORD_SIZE)
        IOStorage.writePrunedRevisionRecord(record, CommitTimestamps.toEpochMicros(timestamp))
        record.flip()
        val revisions = database("json").resolve("resources/$resource/data").resolve(IOStorage.REVISIONS_FILENAME)
        FileChannel.open(revisions, StandardOpenOption.WRITE).use { channel ->
            var offset = IOStorage.revisionsFileOffset(1)
            while (record.hasRemaining()) offset += channel.write(record, offset)
            channel.force(false)
        }
    }
}
