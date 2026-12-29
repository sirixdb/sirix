package io.sirix.rest.crud

import io.sirix.access.Databases
import io.sirix.io.fault.ForceFaults
import io.sirix.io.fault.ForceFaults.Loss
import io.sirix.rest.COMMIT_OUTCOME_REFUSED_MESSAGE
import io.sirix.rest.COMMIT_OUTCOME_UNKNOWN_MESSAGE
import io.sirix.spec.Verifies
import io.vertx.core.buffer.Buffer
import io.vertx.core.json.JsonObject
import io.vertx.ext.web.client.HttpResponse
import io.vertx.ext.web.client.WebClient
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.api.parallel.Isolated
import java.nio.file.Path

/**
 * TXN-705 through the HTTP routes, with a storage whose durability barriers fail one at a time.
 *
 * A request whose commit has an unknown outcome is not answered like a failed request: the answer
 * names the revision and its commit timestamp, and the history of the resource then says which
 * outcome occurred. A request that created what it wrote to removes it, and is answered with a
 * plain failure that may be repeated.
 */
@Tag("offline")
@Isolated
@Verifies("TXN-705")
@Verifies("REST-209")
class UnknownCommitOutcomeRestTest {
    @TempDir
    lateinit var directory: Path

    private lateinit var faults: ForceFaults

    @BeforeEach
    fun installFaults() {
        faults = ForceFaults.install(directory.toRealPath())
    }

    @AfterEach
    fun removeFaults() {
        faults.close()
    }

    @Test
    fun anUpdateWithAnUnknownOutcomeNamesTheRevisionAndTheHistoryResolvesIt() = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            faults.arm(0, Loss.KEPT)
            create(client, port, "reference")
            val before = faults.barriers()
            assertEquals(200, update(client, port, "reference").statusCode())
            val barriers = faults.barriers() - before
            assertTrue(barriers > 0, "an update issues a durability barrier")

            var unknownOutcomes = 0
            var committed = 0
            for (barrier in 1..barriers) {
                for (loss in arrayOf(Loss.KEPT, Loss.LOST)) {
                    val resource = "doc-$barrier-$loss"
                    faults.arm(0, Loss.KEPT)
                    create(client, port, resource)
                    faults.arm(barrier, loss)

                    val response = update(client, port, resource)

                    assertTrue(faults.fired(), "barrier $barrier of $barriers was never reached")
                    assertEquals(0, faults.barriersAfterFailure(), "a barrier followed the failed one: ${faults.trace()}")
                    faults.arm(0, Loss.KEPT)
                    val history = history(client, port, resource)
                    if (response.statusCode() == 200) {
                        // The failed barrier came after the commit point: the commit is acknowledged.
                        assertEquals(2, history.size, "the acknowledged revision is missing: $history")
                    } else {
                        unknownOutcomes++
                        assertEquals(500, response.statusCode(), response.bodyAsString())
                        val body = response.bodyAsJsonObject()!!
                        assertEquals(COMMIT_OUTCOME_UNKNOWN_MESSAGE, body.getString("message"))
                        assertEquals("unknown", body.getString("commitOutcome"))
                        assertEquals("db", body.getString("database"))
                        assertEquals(resource, body.getString("resource"))
                        assertEquals(2, body.getInteger("revision"))
                        val listed = history[2]
                        if (listed != null) {
                            committed++
                            assertEquals(body.getString("commitTimestamp"), listed, "revision 2 is another commit")
                        }
                    }
                    // What the history says is what the resource holds, and the next write builds on it.
                    val newest = history.keys.max()
                    assertEquals(if (newest == 2) "[[1],0]" else "[0]", read(client, port, resource))
                    assertEquals(200, update(client, port, resource).statusCode())
                    assertEquals(newest + 1, history(client, port, resource).keys.max())
                }
            }
            assertTrue(unknownOutcomes > 0, "no barrier of the update made its outcome unknown")
            assertTrue(committed in 1 until unknownOutcomes, "the faults must leave both outcomes: $committed")
        }
    }

    /**
     * Clause 7: overlapping requests keep the database instance open, and with it the fence. Until the
     * last of them ends, the history cannot tell whether the commit happened and says so, and every other
     * write is refused as one that changed nothing. The database handle of this test is such a request.
     */
    @Test
    fun whileAnotherRequestHoldsTheDatabaseTheHistoryDoesNotPretendToKnow() = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            faults.arm(0, Loss.KEPT)
            create(client, port, "doc")
            val unknown = Databases.openJsonDatabase(directory.resolve("sirix-data/db")).use {
                faults.arm(1, Loss.LOST)
                val failed = update(client, port, "doc")
                assertEquals("unknown", failed.bodyAsJsonObject()!!.getString("commitOutcome"), failed.bodyAsString())

                val undecided = historyResponse(client, port, "doc")
                assertEquals("unknown", undecided.getString("commitOutcome"), undecided.encode())
                assertEquals(1, undecided.getJsonArray("history").size())

                val refused = update(client, port, "doc")
                assertEquals(500, refused.statusCode())
                val body = refused.bodyAsJsonObject()!!
                assertEquals(COMMIT_OUTCOME_REFUSED_MESSAGE, body.getString("message"))
                assertEquals("refused", body.getString("commitOutcome"))
                assertEquals("doc", body.getString("resource"))
                assertEquals(failed.bodyAsJsonObject()!!.getString("commitTimestamp"), body.getString("commitTimestamp"))
                faults.arm(0, Loss.KEPT)
                body
            }

            // The last holder is gone: now the history knows, and the refused write can be sent again.
            val decided = historyResponse(client, port, "doc")
            assertFalse(decided.containsKey("commitOutcome"), decided.encode())
            assertFalse(decided.getJsonArray("history").any { (it as JsonObject).getInteger("revision") == unknown.getInteger("revision") })
            assertEquals(200, update(client, port, "doc").statusCode())
            assertEquals("[[1],0]", read(client, port, "doc"))
        }
    }

    /**
     * Clause 3: the beacons of the failed commit are readable, and still the history of the held
     * database ends at the published revision.
     */
    @Test
    fun whileAnotherRequestHoldsTheDatabaseTheHistoryDoesNotListTheUncertainRevision() = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            faults.arm(0, Loss.KEPT)
            create(client, port, "doc")
            Databases.openJsonDatabase(directory.resolve("sirix-data/db")).use {
                // The second barrier follows the write of the beacons.
                faults.arm(2, Loss.KEPT)
                val failed = update(client, port, "doc")
                assertEquals("unknown", failed.bodyAsJsonObject()!!.getString("commitOutcome"), failed.bodyAsString())

                val undecided = historyResponse(client, port, "doc")
                assertEquals("unknown", undecided.getString("commitOutcome"), undecided.encode())
                assertEquals(1, undecided.getJsonArray("history").size(), undecided.encode())
                assertEquals("[0]", read(client, port, "doc"))
                assertEquals(0, faults.barriersAfterFailure(), "barriers: ${faults.trace()}")
                faults.arm(0, Loss.KEPT)
            }

            // The instance has ended: the files decide, and they hold the revision.
            val decided = historyResponse(client, port, "doc")
            assertFalse(decided.containsKey("commitOutcome"), decided.encode())
            assertEquals(2, decided.getJsonArray("history").size(), decided.encode())
        }
    }

    @Test
    fun aCreationWithAnUnknownOutcomeIsRemovedAndAnsweredAsAPlainFailure() = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            faults.arm(0, Loss.KEPT)
            create(client, port, "reference")
            val barriers = faults.barriers()
            assertTrue(barriers > 0, "a creation issues a durability barrier")

            var removed = 0
            for (barrier in 1..barriers) {
                val resource = "doc-$barrier"
                faults.arm(barrier, Loss.LOST)

                val response = put(client, port, resource)

                assertTrue(faults.fired(), "barrier $barrier of $barriers was never reached")
                assertEquals(0, faults.barriersAfterFailure(), "a barrier followed the failed one: ${faults.trace()}")
                faults.arm(0, Loss.KEPT)
                if (response.statusCode() == 201) {
                    assertEquals("[0]", read(client, port, resource))
                    continue
                }
                removed++
                assertEquals(500, response.statusCode(), response.bodyAsString())
                assertFalse(response.bodyAsJsonObject()!!.containsKey("commitOutcome"), response.bodyAsString())
                Databases.openJsonDatabase(directory.resolve("sirix-data/db")).use {
                    assertFalse(it.existsResource(resource), "the failed creation left its resource behind")
                }
                // The plain failure is true: the same request can simply be sent again.
                create(client, port, resource)
                assertEquals("[0]", read(client, port, resource))
            }
            assertTrue(removed > 0, "no barrier of the creation failed the request")
        }
    }

    @Test
    fun aReplacementWithAnUnknownOutcomeKeepsItsTargetAndIsAnsweredAsAPlainFailure() = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            faults.arm(0, Loss.KEPT)
            create(client, port, "reference")
            val before = faults.barriers()
            assertEquals(200, put(client, port, "reference", "[1]").statusCode())
            val barriers = faults.barriers() - before
            assertTrue(barriers > 0, "a replacement issues a durability barrier")

            var kept = 0
            for (barrier in 1..barriers) {
                val resource = "doc-$barrier"
                faults.arm(0, Loss.KEPT)
                create(client, port, resource)
                faults.arm(barrier, Loss.LOST)

                val response = put(client, port, resource, "[1]")

                assertTrue(faults.fired(), "barrier $barrier of $barriers was never reached")
                assertEquals(0, faults.barriersAfterFailure(), "a barrier followed the failed one: ${faults.trace()}")
                faults.arm(0, Loss.KEPT)
                if (response.statusCode() == 200) {
                    assertEquals("[1]", read(client, port, resource))
                    continue
                }
                kept++
                assertEquals(500, response.statusCode(), response.bodyAsString())
                assertFalse(response.bodyAsJsonObject()!!.containsKey("commitOutcome"), response.bodyAsString())
                assertEquals("[0]", read(client, port, resource), "the target of the failed replacement changed")
                assertEquals(setOf(1), history(client, port, resource).keys)
                // The plain failure is true: the same request can simply be sent again.
                assertEquals(200, put(client, port, resource, "[1]").statusCode())
                assertEquals("[1]", read(client, port, resource))
            }
            assertTrue(kept > 0, "no barrier of the replacement failed the request")
        }
    }

    private suspend fun put(client: WebClient, port: Int, resource: String, document: String = "[0]"): HttpResponse<Buffer> =
        client.put(port, "127.0.0.1", "/db/$resource?hashType=NONE")
            .putHeader("content-type", "application/json")
            .sendBuffer(Buffer.buffer(document)).coAwait()

    private suspend fun create(client: WebClient, port: Int, resource: String) {
        val response = put(client, port, resource)
        assertEquals(201, response.statusCode(), response.bodyAsString())
    }

    private suspend fun update(client: WebClient, port: Int, resource: String): HttpResponse<Buffer> =
        client.post(port, "127.0.0.1", "/db/$resource?nodeId=1&insert=asFirstChild")
            .putHeader("content-type", "application/json")
            .sendBuffer(Buffer.buffer("[1]")).coAwait()

    private suspend fun read(client: WebClient, port: Int, resource: String): String {
        val response = client.get(port, "127.0.0.1", "/db/$resource").send().coAwait()
        assertEquals(200, response.statusCode(), response.bodyAsString())
        return response.bodyAsString()!!
    }

    /** The commit timestamp of each revision the history lists, by revision number. */
    private suspend fun history(client: WebClient, port: Int, resource: String): Map<Int, String> {
        val history = historyResponse(client, port, resource)
        assertFalse(history.containsKey("commitOutcome"), "no request holds the database: ${history.encode()}")
        return history.getJsonArray("history").associate {
            val entry = it as JsonObject
            entry.getInteger("revision") to entry.getString("revisionTimestamp")
        }
    }

    private suspend fun historyResponse(client: WebClient, port: Int, resource: String): JsonObject {
        val response = client.get(port, "127.0.0.1", "/db/$resource/history").send().coAwait()
        assertEquals(200, response.statusCode(), response.bodyAsString())
        return response.bodyAsJsonObject()!!
    }
}
