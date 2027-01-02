package io.sirix.rest.crud

import io.sirix.access.DatabasesInternals
import io.sirix.access.trx.node.HashType
import io.sirix.api.json.JsonResourceSession
import io.sirix.service.json.serialize.DiffReadWork
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.withContext
import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.net.Socket
import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.atomic.AtomicInteger

/** REST-310. A suite timeout diagnoses deadlock. No elapsed time enters a verdict. */
@PlannedDiffRead
@Timeout(120)
internal class DiffReadConcurrencyTest : DiffReadFixture() {
    private fun data(stored: Boolean) {
        for (resource in listOf("res", "other"))
            history((0 until 8192).joinToString(prefix = "[", postfix = "]"), HashType.NONE, stored, resource) {
                at(0); setNumberValue(-1); commit()
                at(1); setNumberValue(-2); commit()
            }
    }

    private fun routes(name: String, target: Int) = listOf(
        "/db/$name/diff?format=tree&first-revision=1&second-revision=$target",
        "/db/$name/diff?first-revision=1&second-revision=$target"
    )

    @Test
    fun heldComparisonCannotSerializeOtherRequests() {
        data(false)
        val probe = DiffReadObservation.binding()
        http {
            val paths = routes("res", 2) + routes("res", 3) + routes("other", 2)
            val serial = paths.associateWith {
                val response = get(it)
                assertEquals(200, response.statusCode(), it)
                response.body()!!.bytes
            }
            for (held in routes("res", 2)) coroutineScope {
                probe.observe("held", DiffReadObservation.Hold.COMPARISON).use { monitor ->
                    val task = async(Dispatchers.IO) {
                        client.get(port, "127.0.0.1", held).putHeader("X-Test-Observation", "held").send().coAwait()
                    }
                    try {
                        withContext(Dispatchers.IO) { monitor.awaitHeld() }
                        for (path in paths) assertArrayEquals(serial.getValue(path), get(path).body()!!.bytes, path)
                    } finally {
                        monitor.release()
                    }
                    assertArrayEquals(serial.getValue(held), task.await().body()!!.bytes)
                }
            }
        }
    }

    /** REST-308/310 and FMT-218: recompute once after retirement, releasing both readers each time. */
    @ParameterizedTest
    @ValueSource(ints = [1, 2])
    fun aTreeResultCrossingTruncateIsRecomputedAfterReleasingBothReaders(retirements: Int) {
        history("[0]", HashType.NONE, false) {
            at(0); setNumberValue(1); commit()
        }
        val closed = AtomicInteger()
        val stillOpen = AtomicInteger()
        val observer = object : DiffReadWork.Observer {
            override fun readerClosed() {
                val released = closed.incrementAndGet()
                if (released % 2 != 0 || released / 2 > retirements) return
                // Inspect the request's own session before its database handle can release readers.
                val database = DatabasesInternals.getOpenDatabases().getValue(databasePath.toRealPath()).single()
                val session = database.beginResourceSession("res") as JsonResourceSession
                val active = session.activeTrxCount()
                stillOpen.set(active)
                if (active != 0) return // History retirement must never wait for this request's own readers.
                session.beginNodeTrx().use { writer -> writer.truncateTo(1) }
                session.beginNodeTrx().use { writer ->
                    writer.at(0)
                    writer.setNumberValue(1 + released / 2)
                    writer.commit()
                }
            }
        }
        http {
            val path = tree("res", 1, 2)
            val before = get(path)
            assertEquals(200, before.statusCode(), before.bodyAsString())
            val crossed = DiffReadObservers.register("truncate-tree", observer).use {
                client.get(port, "127.0.0.1", path).putHeader("X-Test-Observation", "truncate-tree")
                    .send().coAwait()
            }
            assertEquals(0, stillOpen.get(), "both readers must be released before retiring history")
            val after = get(path)
            assertEquals(200, after.statusCode(), after.bodyAsString())
            assertTrue(before.bodyAsString() != after.bodyAsString(), "the reissued revision contains another value")
            if (retirements == 1) {
                assertEquals(200, crossed.statusCode(), crossed.bodyAsString())
                assertEquals(after.bodyAsJsonObject(), crossed.bodyAsJsonObject(), "do not serve the retired result")
            } else {
                assertEquals(500, crossed.statusCode(), crossed.bodyAsString())
                assertEquals(500, crossed.bodyAsJsonObject()?.getInteger("statusCode"))
            }
            assertEquals(4, closed.get(), "both readers are released on the original attempt and the single retry")
            assertRequestHandlesReleased(path)
        }
    }

    @Test
    fun closingComputedOrComposingRequestStopsWorkAndReleasesItsReaders() {
        for (stored in listOf(false, true)) {
            val name = if (stored) "recorded" else "res"
            history((0 until 8192).joinToString(prefix = "[", postfix = "]"), HashType.NONE, stored, name) {
                at(0); setNumberValue(-1); commit()
                at(1); setNumberValue(-2); commit()
            }
        }
        val probe = DiffReadObservation.binding()
        http(JsonObject().put("diffAccumulationMaxOperations", 99)) {
            val cases = routes("res", 3).map { it to DiffReadObservation.Hold.COMPARISON } +
                (routes("recorded", 3).first() to DiffReadObservation.Hold.COMPOSITION)
            val peer = routes("res", 2).first()
            val peerResult = requireNotNull(get(peer).body()).bytes
            for ((path, hold) in cases) {
                val serial = get(path)
                assertEquals(200, serial.statusCode(), path)
                probe.observe("cancel", hold).use { monitor ->
                    try {
                        Socket("127.0.0.1", port).use { socket ->
                            socket.getOutputStream().write(
                                "GET $path HTTP/1.1\r\nHost: localhost\r\nX-Test-Observation: cancel\r\n\r\n".toByteArray()
                            )
                            withContext(Dispatchers.IO) { monitor.awaitHeld() }
                        }
                        withContext(Dispatchers.IO) { monitor.awaitHttpClose() }
                        assertArrayEquals(peerResult, requireNotNull(get(peer).body()).bytes, "peer during cancellation")
                    } finally {
                        monitor.release()
                    }
                    withContext(Dispatchers.IO) { monitor.awaitFinished() }
                    val end = monitor.snapshot()
                    val atClose = requireNotNull(end.httpClose)
                    assertTrue(end.recordReads - atClose.recordReads in 0L..4096L, path)
                    assertEquals(atClose.filesRead, end.fileReads.values.sum(), path)
                    assertEquals(0, end.openReaders, path)
                    assertEquals(0L, end.filesWritten, path)
                }
                assertRequestHandlesReleased(path)
                assertArrayEquals(serial.body()!!.bytes, get(path).body()!!.bytes, path)
            }
        }
    }

    /**
     * REST-310: a connection closed before the worker starts reads no update-operations file, changes
     * none and releases what the request opened, for the recorded diff read and for the flat `/diff`
     * served from the compact sidecar or from the enriched cache. The next request gets the full response.
     */
    @Test
    fun closingBeforeTheWorkerStartsReadsNoUpdateOperationsFile() {
        history("[0]", HashType.NONE, true, "recorded") {
            at(0); setNumberValue(1); commit()
        }
        val operations = databasePath.resolve("resources/recorded/update-operations")
        val probe = DiffReadObservation.binding()
        http {
            for (path in listOf("/db/recorded/diff?format=tree&first-revision=1&second-revision=2",
                "/db/recorded/diff?first-revision=1&second-revision=2&include-data=false",
                "/db/recorded/diff?first-revision=1&second-revision=2&include-data=true")) {
                // Awaiting the whole request includes the enriched cache it publishes after responding.
                val serial = probe.observe("serial").use { monitor ->
                    val response = client.get(port, "127.0.0.1", path).putHeader("X-Test-Observation", "serial")
                        .send().coAwait()
                    withContext(Dispatchers.IO) { monitor.awaitFinished() }
                    response
                }
                assertEquals(200, serial.statusCode(), path)
                val before = contents(operations)
                // The file each request would read next must exist, or reading none proves nothing.
                val next = if (path.endsWith("include-data=true")) "diffFromRev1toRev2-enriched.json" else "diffFromRev1toRev2.json"
                assertTrue(next in before, "$path: $next must exist before the close")
                probe.observe("cancel", DiffReadObservation.Hold.START).use { monitor ->
                    try {
                        Socket("127.0.0.1", port).use { socket ->
                            socket.getOutputStream().write(
                                "GET $path HTTP/1.1\r\nHost: localhost\r\nX-Test-Observation: cancel\r\n\r\n".toByteArray()
                            )
                            withContext(Dispatchers.IO) { monitor.awaitHeld() }
                        }
                        withContext(Dispatchers.IO) { monitor.awaitHttpClose() }
                    } finally {
                        monitor.release()
                    }
                    withContext(Dispatchers.IO) { monitor.awaitFinished() }
                    val end = monitor.snapshot()
                    val atClose = requireNotNull(end.httpClose)
                    assertTrue(end.recordReads - atClose.recordReads in 0L..4096L, path)
                    assertEquals(atClose.filesRead, end.fileReads.values.sum(), path)
                    assertEquals(0, end.openReaders, path)
                    assertEquals(0L, end.filesWritten, path)
                }
                assertEquals(before, contents(operations), path)
                assertRequestHandlesReleased(path)
                assertEquals(serial.bodyAsJsonObject(), get(path).bodyAsJsonObject(), path)
            }
        }
    }

    private fun contents(directory: Path): Map<String, List<Byte>> = Files.list(directory).use { files ->
        files.toList().associate { it.fileName.toString() to Files.readAllBytes(it).asList() }
    }

    /**
     * Pending decision (REST-310 "every other resource", TXN-615): a finished request, cancelled or
     * not, has released the database handle it opened.
     */
    private fun assertRequestHandlesReleased(path: String) {
        assertTrue(DatabasesInternals.getOpenDatabases()[databasePath.toRealPath()].isNullOrEmpty(),
            "$path must release its request-owned database handle")
    }
}
