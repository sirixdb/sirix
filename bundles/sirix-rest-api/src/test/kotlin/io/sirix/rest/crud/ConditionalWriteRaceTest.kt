package io.sirix.rest.crud

import io.brackit.query.atomic.QNm
import io.sirix.access.DatabaseConfiguration
import io.sirix.access.Databases
import io.sirix.access.MutationGate
import io.sirix.access.ResourceConfiguration
import io.sirix.access.trx.node.HashType
import io.sirix.api.Database
import io.sirix.api.NodeCursor
import io.sirix.api.json.JsonNodeTrx
import io.sirix.api.xml.XmlNodeTrx
import io.sirix.rest.NoneAuth
import io.sirix.rest.coroutineHandler
import io.sirix.rest.crud.json.JsonHead
import io.sirix.rest.crud.json.JsonUpdate
import io.sirix.rest.crud.xml.XmlHead
import io.sirix.rest.crud.xml.XmlUpdate
import io.sirix.rest.routerFailureHandler
import io.sirix.service.json.serialize.JsonSerializer
import io.sirix.service.json.shredder.JsonShredder
import io.vertx.core.Vertx
import io.vertx.core.buffer.Buffer
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.vertx.ext.web.Router
import io.vertx.ext.web.client.HttpResponse
import io.vertx.ext.web.client.WebClient
import io.vertx.ext.web.handler.BodyHandler
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.kotlin.coroutines.dispatcher
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.Arguments
import org.junit.jupiter.params.provider.EnumSource
import org.junit.jupiter.params.provider.MethodSource
import java.io.StringWriter
import java.nio.file.Path
import java.util.concurrent.TimeUnit
import java.util.stream.Stream

/**
 * REST-204 under concurrent writers on one resource: requests that carry the same token race for the
 * single writer, and the check runs after writer admission, so exactly one of them can find its
 * target unchanged.
 *
 * Every round is deterministic in what it must observe, though not in who wins: all writers hold
 * the token before any of them writes, so the losers are refused whatever the interleaving.
 */
@Tag("offline")
@Timeout(180)
class ConditionalWriteRaceTest {
    @TempDir
    lateinit var location: Path

    enum class Format { JSON, XML }

    companion object {
        private const val WRITERS = 8
        private const val ROUNDS = 6

        @JvmStatic
        fun resources(): Stream<Arguments> = Stream.of(
            Arguments.of(Format.JSON, HashType.NONE),
            Arguments.of(Format.JSON, HashType.ROLLING),
            Arguments.of(Format.XML, HashType.NONE),
            Arguments.of(Format.XML, HashType.ROLLING)
        )
    }

    @ParameterizedTest
    @EnumSource(value = HashType::class, names = ["NONE", "ROLLING"])
    fun writersRacingForOneInsertionPointWithOneTokenLetExactlyOneWinPerRound(hashType: HashType) = runBlocking {
        createJson(hashType, """[{"round":0}]""")
        serve(Format.JSON) { client, port ->
            for (round in 1..ROUNDS) {
                val token = token(client, port)
                val responses = race { writer ->
                    insertFirst(client, port, 1L, """{"round":$round,"writer":$writer}""", token)
                }
                assertEquals(1, responses.count { it.statusCode() == 200 }, statuses(responses))
                assertEquals(WRITERS - 1, responses.count { it.statusCode() == 412 }, statuses(responses))
                val published = responses.single { it.statusCode() == 200 }.getHeader("ETag")
                for (refused in responses.filter { it.statusCode() == 412 }) {
                    assertEquals(published, refused.getHeader("ETag"), "REST-211: the refusal names the winner's head")
                }
            }
            // One element per round, newest first: no accepted insert was based on a superseded read.
            val rounds = JsonArray(serializeJson()).map { (it as JsonObject).getInteger("round") }
            assertEquals((ROUNDS downTo 0).toList(), rounds)
            assertEquals(1 + ROUNDS, headRevision(Format.JSON))
        }
    }

    @ParameterizedTest
    @EnumSource(value = HashType::class, names = ["NONE", "ROLLING"])
    fun withoutATokenEveryRacingWriteIsAcceptedOnTopOfTheOthers(hashType: HashType) = runBlocking {
        createJson(hashType, """[{"round":0}]""")
        serve(Format.JSON) { client, port ->
            // The control for the round above: the same race without a precondition is last-writer-wins.
            val responses = race { writer -> insertFirst(client, port, 1L, """{"round":1,"writer":$writer}""", null) }
            assertEquals(WRITERS, responses.count { it.statusCode() == 200 }, statuses(responses))
            assertEquals(1 + WRITERS, JsonArray(serializeJson()).size())
            assertEquals(1 + WRITERS, headRevision(Format.JSON))
        }
    }

    @ParameterizedTest
    @MethodSource("resources")
    fun deletesRacingForOneNodeWithOneTokenLetExactlyOneWin(format: Format, hashType: HashType) = runBlocking {
        if (format == Format.XML) createXml(hashType) else createJson(hashType, """[{"a":1},{"b":2}]""")
        serve(format) { client, port ->
            val token = token(client, port)
            val responses = race {
                client.delete(port, "localhost", "/db/res?nodeId=2").putHeader("If-Match", token).send().coAwait()
            }
            assertEquals(1, responses.count { it.statusCode() == 204 }, statuses(responses))
            // REST-204: a token whose node no longer exists is a failed precondition, not a 404.
            assertEquals(WRITERS - 1, responses.count { it.statusCode() == 412 }, statuses(responses))
            assertEquals(2, headRevision(format))
            assertFalse(exists(format, 2L))
        }
    }

    @ParameterizedTest
    @EnumSource(value = HashType::class, names = ["NONE", "ROLLING"])
    fun aCommitPlacedBeforeTheRemovalIsNotDestroyedByAConditionalDelete(hashType: HashType) = runBlocking {
        createJson(hashType, """[{"round":0}]""")
        serve(Format.JSON) { client, port ->
            val read = token(client, port)
            coroutineScope {
                val delete = async(Dispatchers.IO) {
                    client.delete(port, "localhost", "/db/res").putHeader("If-Match", read).send().coAwait()
                }
                // The hold stalls the removal where the engine itself takes it. TXN-311 leaves no
                // window before it: whatever commits while the delete waits here must be seen.
                MutationGate.acquireResource(location.resolve("db"), "res").use {
                    awaitWaiterOnTheResourceGate()
                    foreignCommit()
                }
                val refused = delete.await()
                assertEquals(412, refused.statusCode(), refused.bodyAsString())
                assertEquals(2, headRevision(Format.JSON), "the commit the delete never saw survives")
                assertEquals(token(client, port), refused.getHeader("ETag"), "REST-211: the head to re-read")
                assertEquals(2, JsonArray(serializeJson()).size(), "the delete removed nothing")
            }
        }
    }

    @ParameterizedTest
    @EnumSource(value = HashType::class, names = ["NONE", "ROLLING"])
    fun writersOnDisjointSubtreesNeverRefuseEachOther(hashType: HashType) = runBlocking {
        // One empty array per writer: node 1 is the outer array, nodes 2..9 are the writers' own arrays.
        createJson(hashType, (1..WRITERS).joinToString(",", "[", "]") { "[]" })
        serve(Format.JSON) { client, port ->
            val first = token(client, port)
            val responses = race { writer ->
                // REST-205: each writer chains on the token of its own last write and never re-reads,
                // so every token but the first is older than the head by the others' commits.
                var token = first
                val own = mutableListOf<HttpResponse<Buffer>>()
                for (round in 1..ROUNDS) {
                    val response = insertFirst(client, port, 2L + writer, """{"round":$round}""", token)
                    own.add(response)
                    token = response.getHeader("ETag") ?: break
                }
                own
            }.flatten()
            assertEquals(WRITERS * ROUNDS, responses.count { it.statusCode() == 200 }, statuses(responses))
            assertEquals(1 + WRITERS * ROUNDS, headRevision(Format.JSON))
            for (array in JsonArray(serializeJson())) {
                val rounds = (array as JsonArray).map { (it as JsonObject).getInteger("round") }
                assertEquals((ROUNDS downTo 1).toList(), rounds)
            }
        }
    }

    // ------------------------------------------------------------------------------------------
    // Fixture and helpers.
    // ------------------------------------------------------------------------------------------

    /** Runs [request] once per writer, all started before any of them is awaited. */
    private suspend fun <T> race(request: suspend (Int) -> T): List<T> = coroutineScope {
        (0 until WRITERS).map { writer -> async { request(writer) } }.awaitAll()
    }

    /** Waits until a second caller retains the resource gate: the delete reached it and blocked. */
    private fun awaitWaiterOnTheResourceGate() {
        val registry = MutationGate::class.java.getDeclaredField("RESOURCES")
        registry.isAccessible = true
        @Suppress("UNCHECKED_CAST")
        val entries = registry.get(null) as Map<Path, Any>
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60)
        while (System.nanoTime() - deadline < 0) {
            if (entries.values.any { retainers(it) > 1 }) {
                return
            }
            Thread.sleep(2)
        }
        throw AssertionError("the delete never reached the resource gate")
    }

    private fun retainers(entry: Any): Int {
        val users = entry.javaClass.getDeclaredField("users")
        users.isAccessible = true
        return users.getInt(entry)
    }

    /** Commits one revision through a session of its own, as another request would. */
    private fun foreignCommit() {
        Databases.openJsonDatabase(location.resolve("db")).use { db ->
            db.beginResourceSession("res").use { session ->
                session.beginNodeTrx().use { trx ->
                    trx.moveTo(1)
                    trx.insertSubtreeAsFirstChild(
                        JsonShredder.createStringReader("""{"round":1}"""), JsonNodeTrx.Commit.NO
                    )
                    trx.commit()
                }
            }
        }
    }

    private fun statuses(responses: List<HttpResponse<Buffer>>): String =
        responses.joinToString { "${it.statusCode()} ${it.bodyAsString().orEmpty().take(160)}" }

    private suspend fun insertFirst(
        client: WebClient, port: Int, nodeId: Long, body: String, token: String?
    ): HttpResponse<Buffer> {
        val request = client.post(port, "localhost", "/db/res?nodeId=$nodeId&insert=asFirstChild")
            .putHeader("Content-Type", "application/json")
        token?.let { request.putHeader("If-Match", it) }
        return request.sendBuffer(Buffer.buffer(body)).coAwait()
    }

    private suspend fun token(client: WebClient, port: Int): String =
        checkNotNull(client.head(port, "localhost", "/db/res").send().coAwait().getHeader("ETag")) { "HEAD returns the token" }

    private fun headRevision(format: Format): Int =
        openDatabase(format).use { db -> db.beginResourceSession("res").use { it.mostRecentRevisionNumber } }

    private fun exists(format: Format, nodeKey: Long): Boolean = openDatabase(format).use { db ->
        db.beginResourceSession("res").use { session ->
            session.beginNodeReadOnlyTrx().use { rtx -> (rtx as NodeCursor).moveTo(nodeKey) }
        }
    }

    private fun serializeJson(): String = Databases.openJsonDatabase(location.resolve("db")).use { db ->
        db.beginResourceSession("res").use { session ->
            val out = StringWriter()
            JsonSerializer.newBuilder(session, out).build().call()
            out.toString()
        }
    }

    private fun createJson(hashType: HashType, document: String) {
        Databases.createJsonDatabase(DatabaseConfiguration(location.resolve("db")))
        Databases.openJsonDatabase(location.resolve("db")).use { db ->
            db.createResource(ResourceConfiguration.newBuilder("res").hashType(hashType).build())
            db.beginResourceSession("res").use { session ->
                session.beginNodeTrx().use { trx ->
                    trx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document), JsonNodeTrx.Commit.NO)
                    trx.commit()
                }
            }
        }
    }

    /** `<r><a/><b/></r>` with `r` at node 1, `a` at 2 and `b` at 3. */
    private fun createXml(hashType: HashType) {
        Databases.createXmlDatabase(DatabaseConfiguration(location.resolve("db")))
        Databases.openXmlDatabase(location.resolve("db")).use { db ->
            db.createResource(ResourceConfiguration.newBuilder("res").hashType(hashType).build())
            db.beginResourceSession("res").use { session ->
                session.beginNodeTrx().use { trx: XmlNodeTrx ->
                    trx.insertElementAsFirstChild(QNm("r"))
                    trx.insertElementAsFirstChild(QNm("a"))
                    assertEquals(2L, trx.nodeKey)
                    trx.insertElementAsRightSibling(QNm("b"))
                    trx.commit()
                }
            }
        }
    }

    private fun openDatabase(format: Format): Database<*> =
        if (format == Format.XML) Databases.openXmlDatabase(location.resolve("db"))
        else Databases.openJsonDatabase(location.resolve("db"))

    private suspend fun serve(format: Format, block: suspend (WebClient, Int) -> Unit) {
        val vertx = Vertx.vertx()
        val client = WebClient.create(vertx)
        try {
            val user = NoneAuth.createUser()
            val scope = CoroutineScope(vertx.dispatcher())
            val router = Router.router(vertx)
            router.head("/:database/:resource")
                .coroutineHandler(scope) {
                    if (format == Format.JSON) JsonHead(location).handle(it) else XmlHead(location).handle(it)
                }
            router.delete("/:database/:resource")
                .handler { ctx -> ctx.put("user", user); ctx.next() }
                .coroutineHandler(scope) { DeleteHandler(location, NoneAuth).handle(it) }
            router.post("/:database/:resource")
                .handler(BodyHandler.create())
                .handler { ctx -> ctx.put("user", user); ctx.next() }
                .coroutineHandler(scope) {
                    if (format == Format.JSON) JsonUpdate(location).handle(it) else XmlUpdate(location).handle(it)
                }
            router.route().failureHandler(routerFailureHandler())
            val server = vertx.createHttpServer().requestHandler(router).listen(0).coAwait()
            try {
                block(client, server.actualPort())
            } finally {
                server.close().coAwait()
            }
        } finally {
            client.close()
            vertx.close().coAwait()
        }
    }
}
