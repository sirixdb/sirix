package io.sirix.rest.crud

import io.sirix.access.DatabaseConfiguration
import io.sirix.access.Databases
import io.sirix.access.MutationGate
import io.sirix.access.trx.node.AbstractResourceSession
import io.sirix.query.json.BasicJsonDBStore
import io.sirix.rest.KotlinJsonStreamingShredder
import io.sirix.service.json.shredder.JsonShredder
import io.sirix.spec.Verifies
import io.vertx.core.Vertx
import io.vertx.core.buffer.Buffer
import io.vertx.core.http.HttpMethod
import io.vertx.core.http.PoolOptions
import io.vertx.ext.web.client.HttpResponse
import io.vertx.ext.web.client.WebClient
import io.vertx.ext.web.client.WebClientOptions
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeoutOrNull
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.EnumSource
import java.net.Socket
import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.TimeUnit

/**
 * REST-225: requests that wait for a writer, against the requests that need not wait. Each case first
 * sees its requests waiting, then requires the others to be answered, and only then ends the wait.
 */
@Tag("offline")
@Timeout(60)
class WaitingWriteRequestTest {
    @TempDir
    lateinit var directory: Path

    private companion object {
        const val HOST = "127.0.0.1"
        const val HELD = "held"
        const val OTHER = "other"

        /** More than any pool a server thread comes from has threads: 20 Vert.x workers, 64 for blocking coroutines. */
        const val MORE_THAN_ANY_POOL = 70

        /** A liveness limit for an answer that never comes; nothing waits for it to pass. */
        const val ANSWER_SECONDS = 15L
    }

    enum class Format(val contentType: String, val opening: String, val closing: String) {
        JSON("application/json", "[1,", "2]"),
        XML("application/xml", "<a><b/>", "</a>");

        val document get() = opening + closing
    }

    @ParameterizedTest
    @EnumSource(Format::class)
    @Verifies("REST-225")
    fun aDeleteOfTheDatabaseWaitsForARunningImportThatStillFinishes(format: Format) = serving { client, port ->
        importing(port, format, "db") { finish ->
            val delete = async { client.delete(port, HOST, "/db").send().coAwait() }
            awaitWaiting(1) { waitsForAHold(it, "acquireDatabase") }
            assertOthersAreAnswered(client, port)
            assertFalse(delete.isCompleted, "the delete takes effect after the import")

            assertEquals(201, finish())
            assertEquals(204, delete.await().statusCode())
            assertEquals(404, client.get(port, HOST, "/db").send().coAwait().statusCode())
        }
    }

    @Test
    @Verifies("REST-225")
    fun aDeleteOfTheResourceWaitsForARunningXmlImportThatStillFinishes() = serving { client, port ->
        // An XML import opens its session after the upload, so the delete finds none and waits.
        importing(port, Format.XML, "db") { finish ->
            val delete = async { client.delete(port, HOST, "/db/imported").send().coAwait() }
            awaitWaiting(1) { waitsForAHold(it, "acquireResource") }
            assertOthersAreAnswered(client, port)
            assertFalse(delete.isCompleted, "the delete takes effect after the import")

            assertEquals(201, finish())
            assertEquals(204, delete.await().statusCode())
        }
    }

    @Test
    @Verifies("REST-225")
    fun aDeleteOfTheResourceDoesNotStopARunningJsonImport() = serving { client, port ->
        // A JSON import reads its body with the session open, and an open session refuses a removal at once.
        importing(port, Format.JSON, "db") { finish ->
            await("the import never read its body") {
                Thread.getAllStackTraces().values.any { stack ->
                    isParked(stack) && stack.any { it.className.startsWith(KotlinJsonStreamingShredder::class.java.name) }
                }
            }
            val delete = answer("delete") { client.delete(port, HOST, "/db/imported").send().coAwait() }
            assertEquals(500, delete.statusCode())
            assertOthersAreAnswered(client, port)

            assertEquals(201, finish())
            assertEquals(204, client.delete(port, HOST, "/db/imported").send().coAwait().statusCode())
        }
    }

    @Test
    @Verifies("REST-225")
    fun othersAreAnsweredWhileManyDeletesOfOneResourceWait() = serving { client, port ->
        val deletes = MutationGate.acquireResource(directory.resolve("sirix-data/store"), HELD).use {
            val deletes = List(MORE_THAN_ANY_POOL) { async { client.delete(port, HOST, "/store/$HELD").send().coAwait() } }
            awaitWaiting(1) { waitsForAHold(it, "acquireResource") }
            assertOthersAreAnswered(client, port)
            assertEquals(0, deletes.count { it.isCompleted }, "the deletes wait for the hold")
            deletes
        }
        val statuses = deletes.awaitAll().map { it.statusCode() }
        assertEquals(1, statuses.count { it == 204 }, statuses.toString())
        assertEquals(MORE_THAN_ANY_POOL - 1, statuses.count { it == 404 }, statuses.toString())
    }

    @ParameterizedTest
    @EnumSource(Format::class)
    @Verifies("REST-225")
    fun anImportFinishesHoweverManyCreatesOfItsNameWait(format: Format) = serving { client, port ->
        importing(port, format, "db") { finish ->
            val waiting = List(MORE_THAN_ANY_POOL) {
                async {
                    client.put(port, HOST, "/db/imported").putHeader("Content-Type", format.contentType)
                        .sendBuffer(Buffer.buffer(format.document)).coAwait()
                }
            }
            awaitWaiting(32) { waitsForAHold(it, "acquireResource") }
            assertReadsAreAnswered(client, port)

            assertEquals(201, finish())
            assertEquals(List(MORE_THAN_ANY_POOL) { 200 }, waiting.awaitAll().map { it.statusCode() })
        }
    }

    @Test
    @Verifies("REST-225")
    fun othersAreAnsweredWhileManyUpdatesOfOneResourceWait() = serving { client, port ->
        val updates = holding(HELD) {
            val updates = List(MORE_THAN_ANY_POOL) { async { update(client, port, HELD, """{"n":$it}""") } }
            awaitWaiting(1, ::waitsForThePermit)
            assertOthersAreAnswered(client, port)
            assertEquals(0, updates.count { it.isCompleted }, "the updates wait for the writer")
            updates
        }
        assertEquals(List(MORE_THAN_ANY_POOL) { 200 }, updates.awaitAll().map { it.statusCode() })
        val stored = client.get(port, HOST, "/store/$HELD").send().coAwait().bodyAsJsonArray()!!
        assertEquals(1 + MORE_THAN_ANY_POOL, stored.size(), "every update got its turn")
    }

    @Test
    @Verifies("REST-225")
    fun othersAreAnsweredWhileManyUpdatingQueriesWait() = serving { client, port ->
        val queries = holding(HELD) {
            val queries = List(20) {
                async {
                    client.get(port, HOST, "/")
                        .addQueryParam("query", "insert json {\"n\":$it} into jn:doc('store','$HELD') at position 0")
                        .send().coAwait()
                }
            }
            awaitWaiting(20, ::waitsForThePermit)
            assertOthersAreAnswered(client, port)
            queries
        }
        assertEquals(List(20) { 200 }, queries.awaitAll().map { it.statusCode() })
    }

    @Test
    @Verifies("REST-225")
    fun othersAreAnsweredWhileARevertWaits() = serving { client, port ->
        val reverts = holding(HELD) {
            val reverts = List(MORE_THAN_ANY_POOL) {
                async {
                    client.post(port, HOST, "/store/$HELD/revert").putHeader("Content-Type", "application/json")
                        .sendBuffer(Buffer.buffer("""{"targetRevision":1}""")).coAwait()
                }
            }
            awaitWaiting(32, ::waitsForThePermit)
            assertReadsAreAnswered(client, port)
            reverts
        }
        assertTrue(reverts.awaitAll().all { it.statusCode() == 201 })
    }

    /** A read of every kind, and a write to a resource nobody holds. */
    private suspend fun assertOthersAreAnswered(client: WebClient, port: Int) {
        assertReadsAreAnswered(client, port)
        assertEquals(200, answer("update") { update(client, port, OTHER, "{}") }.statusCode())
    }

    private suspend fun assertReadsAreAnswered(client: WebClient, port: Int) {
        assertEquals(200, answer("health") { client.get(port, HOST, "/health").send().coAwait() }.statusCode())
        for (method in listOf(HttpMethod.GET, HttpMethod.HEAD)) {
            val response = answer("$method") {
                client.request(method, port, HOST, "/store/$OTHER").putHeader("Accept", "application/json").send().coAwait()
            }
            assertEquals(200, response.statusCode())
        }
        assertEquals(200, answer("path summary") {
            client.get(port, HOST, "/store/$OTHER/pathSummary").putHeader("Accept", "application/json").send().coAwait()
        }.statusCode())
    }

    private suspend fun <T> answer(request: String, send: suspend () -> T): T =
        checkNotNull(withTimeoutOrNull(TimeUnit.SECONDS.toMillis(ANSWER_SECONDS)) { send() }) {
            "$request was not answered while other requests waited for a writer"
        }

    private suspend fun update(client: WebClient, port: Int, resource: String, value: String): HttpResponse<Buffer> =
        client.post(port, HOST, "/store/$resource?nodeId=1&insert=asFirstChild").putHeader("Content-Type", "application/json")
            .sendBuffer(Buffer.buffer(value)).coAwait()

    /** Runs [block] while this test is the writer of [resource]. */
    private suspend fun <T> holding(resource: String, block: suspend () -> T): T =
        Databases.openJsonDatabase(directory.resolve("sirix-data/store")).use { database ->
            database.beginResourceSession(resource).use { session -> session.beginNodeTrx().use { block() } }
        }

    /**
     * Runs [block] while a `PUT` of [database]`/imported` has sent only the beginning of its body and
     * therefore holds the resource. The function [block] is given sends the rest and returns the status.
     */
    private suspend fun importing(port: Int, format: Format, database: String, block: suspend (suspend () -> Int) -> Unit) {
        Socket(HOST, port).use { socket ->
            socket.soTimeout = TimeUnit.SECONDS.toMillis(ANSWER_SECONDS).toInt()
            val output = socket.getOutputStream()
            output.write(
                ("PUT /$database/imported HTTP/1.1\r\nHost: $HOST\r\nContent-Type: ${format.contentType}\r\n" +
                    "Content-Length: ${format.document.length}\r\nConnection: close\r\n\r\n${format.opening}").toByteArray()
            )
            output.flush()
            val resources = directory.resolve("sirix-data/$database").resolve(DatabaseConfiguration.DatabasePaths.DATA.file)
            await("the import never created its resource") { Files.exists(resources.resolve("imported")) }
            block {
                output.write(format.closing.toByteArray())
                output.flush()
                checkNotNull(socket.getInputStream().bufferedReader().readLine()) { "the import was not answered" }
                    .split(' ')[1].toInt()
            }
        }
    }

    private suspend fun awaitWaiting(count: Int, waits: (Array<StackTraceElement>) -> Boolean) =
        await("fewer than $count requests wait for a writer") {
            Thread.getAllStackTraces().values.count(waits) >= count
        }

    private suspend fun await(failure: String, condition: () -> Boolean) {
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(ANSWER_SECONDS)
        while (!condition()) {
            check(System.nanoTime() < deadline) { failure }
            delay(1)
        }
    }

    private fun waitsForAHold(stack: Array<StackTraceElement>, method: String): Boolean =
        isParked(stack) && stack.any { it.className == MutationGate::class.java.name && it.methodName == method }

    private fun waitsForThePermit(stack: Array<StackTraceElement>): Boolean = isParked(stack) &&
        stack.any { it.className == AbstractResourceSession::class.java.name } &&
        stack.any { it.className == "java.util.concurrent.Semaphore" && it.methodName == "tryAcquire" }

    private fun isParked(stack: Array<StackTraceElement>): Boolean =
        stack.isNotEmpty() && stack[0].className == "jdk.internal.misc.Unsafe" && stack[0].methodName == "park"

    private fun serving(block: suspend CoroutineScope.(WebClient, Int) -> Unit) = runBlocking {
        BasicJsonDBStore.newBuilder().location(directory.resolve("sirix-data")).build().use { store ->
            store.create("store", HELD, "[{\"first\":true}]").close()
            store.lookup("store").add(OTHER, JsonShredder.createStringReader("[{\"first\":true}]"))
        }
        // The client has its own event loops, so it can observe a server whose loop does not answer.
        val clientVertx = Vertx.vertx()
        try {
            OfflineRestServer.withHttp(directory) { _, port ->
                val pool = PoolOptions().setHttp1MaxSize(2 * MORE_THAN_ANY_POOL)
                val client = WebClient.create(clientVertx, WebClientOptions().setIdleTimeout(60), pool)
                block(client, port)
            }
        } finally {
            clientVertx.close().coAwait()
        }
    }
}
