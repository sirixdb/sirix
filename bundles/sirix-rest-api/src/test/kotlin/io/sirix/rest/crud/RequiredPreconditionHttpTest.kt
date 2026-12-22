package io.sirix.rest.crud

import io.brackit.query.atomic.QNm
import io.sirix.access.DatabaseConfiguration
import io.sirix.access.Databases
import io.sirix.access.ResourceConfiguration
import io.sirix.api.Database
import io.sirix.api.NodeCursor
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
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.EnumSource
import java.nio.file.Path

/**
 * CONF-109 through REST-204 and REST-211: a resource that persists `requirePreconditions` answers a
 * mutating request without a precondition with 428 Precondition Required and the current token,
 * before any effect; the same request with that token succeeds, and an embedded Java write, which
 * the setting never binds, still succeeds.
 */
@Tag("offline")
@Timeout(120)
class RequiredPreconditionHttpTest {
    @TempDir
    lateinit var location: Path

    enum class Format { JSON, XML }

    @ParameterizedTest
    @EnumSource(Format::class)
    fun aMutationWithoutAPreconditionIs428AndCommitsNothing(format: Format) = runBlocking {
        val target = createResource(format)
        val token = "\"${ResourceConfiguration.formatIncarnationId(incarnationId())}.1\""
        serve(format) { client, port ->
            val update = client.post(port, "localhost", "/db/res?nodeId=$target&insert=asFirstChild")
                .sendBuffer(Buffer.buffer(if (format == Format.XML) "<n/>" else "{\"n\":0}")).coAwait()
            assertPreconditionRequired(update, token)
            val delete = client.delete(port, "localhost", "/db/res?nodeId=$target").send().coAwait()
            assertPreconditionRequired(delete, token)
            // The document root, addressed without a node, is a mutating request as well.
            val root = client.post(port, "localhost", "/db/res?insert=asFirstChild")
                .sendBuffer(Buffer.buffer(if (format == Format.XML) "<n/>" else "{\"n\":0}")).coAwait()
            assertPreconditionRequired(root, token)
            assertEquals(1, headRevision(format), "nothing was committed")

            val conditional = client.delete(port, "localhost", "/db/res?nodeId=$target")
                .putHeader("If-Match", update.getHeader("ETag")).send().coAwait()
            assertEquals(204, conditional.statusCode(), conditional.bodyAsString())
            assertEquals(2, headRevision(format))
        }
    }

    @ParameterizedTest
    @EnumSource(Format::class)
    fun anEmbeddedWriteIsNotBoundByTheSetting(format: Format) {
        val target = createResource(format)
        openDatabase(format).use { db ->
            db.beginResourceSession("res").use { session ->
                assertTrue(session.resourceConfig.requiresPreconditions())
                session.beginNodeTrx().use { trx ->
                    (trx as NodeCursor).moveTo(target)
                    if (trx is XmlNodeTrx) trx.remove() else (trx as JsonNodeTrx).remove()
                    trx.commit()
                }
                assertEquals(2, session.mostRecentRevisionNumber)
                session.beginNodeReadOnlyTrx().use { rtx -> assertFalse((rtx as NodeCursor).moveTo(target)) }
            }
        }
    }

    private fun assertPreconditionRequired(response: HttpResponse<Buffer>, token: String) {
        assertEquals(428, response.statusCode(), response.bodyAsString())
        assertEquals("application/json", response.getHeader("Content-Type"))
        val body = response.bodyAsJsonObject()!!
        assertEquals(428, body.getInteger("statusCode"), "REST-209 error object")
        assertTrue(body.getString("message").contains("If-Match"), body.getString("message"))
        assertEquals(token, response.getHeader("ETag"), "REST-211: the refusal names the token to send")
    }

    private fun incarnationId(): Long =
        ResourceConfiguration.deserialize(location.resolve("db").resolve("resources").resolve("res")).incarnationId

    private fun headRevision(format: Format): Int =
        openDatabase(format).use { db -> db.beginResourceSession("res").use { it.mostRecentRevisionNumber } }

    /** Commits one revision holding a root with one child; returns that child's key. */
    private fun createResource(format: Format): Long {
        val config = DatabaseConfiguration(location.resolve("db"))
        if (format == Format.XML) Databases.createXmlDatabase(config) else Databases.createJsonDatabase(config)
        return openDatabase(format).use { db ->
            db.createResource(ResourceConfiguration.newBuilder("res").requirePreconditions(true).build())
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
                    key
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
