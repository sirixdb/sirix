package io.sirix.rest.crud

import io.brackit.query.atomic.QNm
import io.sirix.access.DatabaseConfiguration
import io.sirix.access.Databases
import io.sirix.access.ResourceConfiguration
import io.sirix.access.trx.node.HashType
import io.sirix.api.Database
import io.sirix.api.NodeCursor
import io.sirix.api.NodeReadOnlyTrx
import io.sirix.api.json.JsonNodeTrx
import io.sirix.api.xml.XmlNodeTrx
import io.sirix.rest.NoneAuth
import io.sirix.rest.OpenApiResponses
import io.sirix.rest.coroutineHandler
import io.sirix.rest.crud.json.JsonUpdate
import io.sirix.rest.crud.xml.XmlUpdate
import io.sirix.rest.routerFailureHandler
import io.sirix.service.json.shredder.JsonShredder
import io.vertx.core.Vertx
import io.vertx.core.buffer.Buffer
import io.vertx.ext.web.Router
import io.vertx.ext.web.client.HttpResponse
import io.vertx.ext.web.client.WebClient
import io.vertx.ext.web.handler.BodyHandler
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.kotlin.coroutines.dispatcher
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.EnumSource
import java.nio.file.Path

/**
 * REST-218 (spec/REST-api.md#rest-218--missing-node-hash-precondition): an update or a node delete
 * of a non-root node of a resource that stores node hashes needs the node hash in `If-Match` (or
 * the legacy `ETag` header). A request carrying neither is a client error — 400 with the REST-209
 * error object — and commits nothing. It used to surface as a 500, because the missing header was
 * signalled by an IllegalStateException that no failure mapping covers.
 *
 * The handlers run behind the production [coroutineHandler] and [routerFailureHandler], so the
 * status is the one a client sees.
 */
@Tag("offline")
@Timeout(120)
class MissingNodePreconditionTest {
    @TempDir
    lateinit var location: Path

    enum class Format { JSON, XML }

    @ParameterizedTest
    @EnumSource(Format::class)
    fun deleteWithoutPreconditionHeaderIsBadRequestAndDeletesNothing(format: Format) = runBlocking {
        val target = createResource(format, HashType.ROLLING)
        serve(format) { client, port ->
            val response = client.delete(port, "localhost", "/db/res?nodeId=${target.key}").send().coAwait()
            assertHeaderRefusal(response, "missing")
        }
        assertUnchanged(format, target)
    }

    @ParameterizedTest
    @EnumSource(Format::class)
    fun updateWithoutPreconditionHeaderIsBadRequestAndCommitsNothing(format: Format) = runBlocking {
        val target = createResource(format, HashType.ROLLING)
        serve(format) { client, port ->
            val response = client.post(port, "localhost", "/db/res?nodeId=${target.key}&insert=asFirstChild")
                .sendBuffer(Buffer.buffer(if (format == Format.XML) "<b/>" else "{\"b\":2}")).coAwait()
            assertHeaderRefusal(response, "missing")
        }
        assertUnchanged(format, target)
    }

    /** The precondition is only required where hashes are stored: without them the same request succeeds. */
    @ParameterizedTest
    @EnumSource(Format::class)
    fun deleteWithoutHeaderIsAcceptedWhenTheResourceStoresNoHashes(format: Format) = runBlocking {
        val target = createResource(format, HashType.NONE)
        serve(format) { client, port ->
            val response = client.delete(port, "localhost", "/db/res?nodeId=${target.key}").send().coAwait()
            assertEquals(204, response.statusCode(), response.bodyAsString())
        }
    }

    @ParameterizedTest
    @EnumSource(Format::class)
    fun staleLegacyHashOnUpdateIdentifiesIfMatchAndCommitsNothing(format: Format) = runBlocking {
        val target = createResource(format, HashType.ROLLING)
        serve(format) { client, port ->
            val response = client.post(port, "localhost", "/db/res?nodeId=${target.key}&insert=asFirstChild")
                .putHeader("ETag", (target.hash + 1).toString())
                .sendBuffer(Buffer.buffer(if (format == Format.XML) "<b/>" else "{\"b\":2}")).coAwait()
            assertHeaderRefusal(response, "does not match")
        }
        assertUnchanged(format, target)
    }

    /** A stale hash leaves the same node available for a retry with its current hash. */
    @ParameterizedTest
    @EnumSource(Format::class)
    fun suppliedHashKeepsItsExistingOutcome(format: Format) = runBlocking {
        val target = createResource(format, HashType.ROLLING)
        serve(format) { client, port ->
            val path = "/db/res?nodeId=${target.key}"
            val stale = client.delete(port, "localhost", path)
                .putHeader("If-Match", "\"${target.hash + 1}\"").send().coAwait()
            assertHeaderRefusal(stale, "does not match")
            assertUnchanged(format, target)

            val matching = client.delete(port, "localhost", path)
                .putHeader("If-Match", "\"${target.hash}\"").send().coAwait()
            assertEquals(204, matching.statusCode(), matching.bodyAsString())
        }
    }

    private fun assertHeaderRefusal(response: HttpResponse<Buffer>, reason: String) {
        assertEquals(400, response.statusCode(), response.bodyAsString())
        assertEquals("application/json", response.getHeader("Content-Type"))
        val body = response.bodyAsJsonObject()
        assertEquals(400, body!!.getInteger("statusCode"))
        val message = body.getString("message")
        assertTrue(message.contains("If-Match"), message)
        assertTrue(message.contains(reason), message)
        assertTrue(message.contains("decimal"), "the accepted form is missing: $message")
        assertTrue(message.contains("ETag response header"), message)
    }

    /** The resource still has its single revision and the target node still exists. */
    private fun assertUnchanged(format: Format, target: Target) {
        openDatabase(format).use { db ->
            db.beginResourceSession("res").use { session ->
                assertEquals(1, session.mostRecentRevisionNumber)
                session.beginNodeReadOnlyTrx().use { rtx ->
                    assertTrue((rtx as NodeCursor).moveTo(target.key))
                    assertEquals(target.hash, (rtx as NodeReadOnlyTrx).hash)
                }
            }
        }
    }

    private class Target(val key: Long, val hash: Long)

    /** Commits one revision holding a root with one child; returns that child's key and hash. */
    private fun createResource(format: Format, hashType: HashType): Target {
        val config = DatabaseConfiguration(location.resolve("db"))
        if (format == Format.XML) Databases.createXmlDatabase(config) else Databases.createJsonDatabase(config)
        return openDatabase(format).use { db ->
            db.createResource(ResourceConfiguration.newBuilder("res").hashType(hashType).build())
            db.beginResourceSession("res").use { session ->
                session.beginNodeTrx().use { trx ->
                    val cursor = trx as NodeCursor
                    if (format == Format.XML) {
                        val xtx = trx as XmlNodeTrx
                        xtx.insertElementAsFirstChild(QNm("r"))
                        xtx.insertElementAsFirstChild(QNm("a"))
                    } else {
                        (trx as JsonNodeTrx).insertSubtreeAsFirstChild(
                            JsonShredder.createStringReader("""[{"a":1}]"""),
                            JsonNodeTrx.Commit.NO, JsonNodeTrx.CheckParentNode.YES, JsonNodeTrx.SkipRootToken.NO
                        )
                        cursor.moveToDocumentRoot()
                        cursor.moveToFirstChild()
                        cursor.moveToFirstChild()
                    }
                    val key = cursor.nodeKey
                    trx.commit()
                    session.beginNodeReadOnlyTrx().use { rtx ->
                        (rtx as NodeCursor).moveTo(key)
                        Target(key, (rtx as NodeReadOnlyTrx).hash)
                    }
                }
            }
        }
    }

    private fun openDatabase(format: Format): Database<*> =
        if (format == Format.XML) Databases.openXmlDatabase(location.resolve("db"))
        else Databases.openJsonDatabase(location.resolve("db"))

    private suspend fun serve(format: Format, block: suspend (WebClient, Int) -> Unit) {
        val vertx = Vertx.vertx()
        val client = OpenApiResponses.client(vertx)
        try {
            val user = NoneAuth.createUser()
            val scope = CoroutineScope(vertx.dispatcher())
            val router = Router.router(vertx)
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
