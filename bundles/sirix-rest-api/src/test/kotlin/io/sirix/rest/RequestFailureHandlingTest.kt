package io.sirix.rest

import io.brackit.query.QueryException
import io.brackit.query.atomic.QNm
import io.sirix.exception.CommitOutcomeUnknownException
import io.sirix.exception.SirixCorruptionException
import io.sirix.exception.SirixIOException
import io.sirix.rest.crud.PreconditionFailureException
import io.sirix.spec.Verifies
import io.vertx.ext.web.handler.HttpException
import org.junit.jupiter.api.Tag
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import org.junit.jupiter.params.provider.ValueSource
import io.vertx.core.Vertx
import io.vertx.ext.web.Router
import io.vertx.ext.web.client.WebClient
import io.vertx.junit5.Timeout
import io.vertx.junit5.VertxExtension
import io.vertx.junit5.VertxTestContext
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.kotlin.coroutines.dispatcher
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.GlobalScope
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.extension.ExtendWith
import java.io.CharConversionException
import java.io.IOException
import java.time.Instant
import java.util.concurrent.TimeUnit
import javax.xml.stream.XMLStreamException

/**
 * Verifies the request-scoped failure mapping against [java.lang.Error]s using the EXACT
 * production units ([coroutineHandler] + [routerFailureHandler], the ones SirixVerticle's router
 * is built from — no Keycloak/TLS needed for that).
 *
 * An [AssertionError] thrown while serving a request (observed in production from
 * JsonLimitedSerializer during a GET, surfacing via an executeBlocking future awaited on the
 * event loop) used to escape the `catch (e: Exception)` bridge to the event-loop thread's
 * uncaught handler: the client got NO response (hang until timeout) and the failure bypassed the
 * failure handler entirely. It must map to a clean 500 — and the server must keep serving.
 */
@Tag("offline")
@ExtendWith(VertxExtension::class)
@DisplayName("Route error mapping for java.lang.Error")
class RequestFailureHandlingTest {

    @ParameterizedTest
    @ValueSource(ints = [401, 403, 409])
    @Timeout(value = 30, timeUnit = TimeUnit.SECONDS)
    fun wrappedHttpFailureRetainsStatus(status: Int, vertx: Vertx, testContext: VertxTestContext) {
        val router = Router.router(vertx)
        val scope = CoroutineScope(vertx.dispatcher())
        router.get("/wrapped").coroutineHandler(scope) {
            throw QueryException(
                QueryException(HttpException(status, "refused"), QNm("inner")), QNm("outer")
            )
        }
        router.route().failureHandler(routerFailureHandler())
        GlobalScope.launch(vertx.dispatcher()) {
            try {
                val server = vertx.createHttpServer().requestHandler(router).listen(0).coAwait()
                val client = WebClient.create(vertx)
                val response = client.get(server.actualPort(), "localhost", "/wrapped").send().coAwait()
                testContext.verify {
                    assertEquals(status, response.statusCode())
                    assertEquals(status, response.bodyAsJsonObject()!!.getInteger("statusCode"))
                    assertEquals("refused", response.bodyAsJsonObject()!!.getString("message"))
                    testContext.completeNow()
                }
            } catch (failure: Throwable) {
                testContext.failNow(failure)
            }
        }
    }

    @Test
    @Verifies("REST-209")
    @Verifies("FMT-248")
    fun unreadablePageIsAServerErrorThatNamesThePage(vertx: Vertx) = runBlocking {
        val page = SirixCorruptionException(4711, "Page at offset 4711 of resource 'r' in database 'd' cannot be read")
        val failures = mapOf(
            "/direct" to page,
            "/index" to IllegalStateException("wrapped", page),
            "/query" to QueryException(IllegalStateException("wrapped", page), QNm("outer")),
            "/argument" to IllegalArgumentException("wrapped", page)
        )
        val router = Router.router(vertx)
        failures.forEach { (path, failure) ->
            router.get(path).coroutineHandler(CoroutineScope(vertx.dispatcher())) { throw failure }
        }
        router.route().failureHandler(routerFailureHandler())
        val server = vertx.createHttpServer().requestHandler(router).listen(0).coAwait()
        val client = WebClient.create(vertx)
        try {
            for (path in failures.keys) {
                val response = client.get(server.actualPort(), "localhost", path).send().coAwait()
                assertEquals(500, response.statusCode(), path)
                assertEquals(500, response.bodyAsJsonObject()!!.getInteger("statusCode"), path)
                assertEquals(page.message, response.bodyAsJsonObject()!!.getString("message"), path)
            }
        } finally {
            client.close()
            server.close().coAwait()
        }
    }

    @Test
    fun errorMessageRoundTripsJsonEscapesAndUnicode(vertx: Vertx) = runBlocking {
        val message = "quote \" slash \\ controls " + (0..31).map { it.toChar() }.joinToString("") + " café 水"
        val router = Router.router(vertx)
        router.get("/bad").coroutineHandler(CoroutineScope(vertx.dispatcher())) {
            throw IllegalArgumentException(message)
        }
        router.route().failureHandler(routerFailureHandler())
        val server = vertx.createHttpServer().requestHandler(router).listen(0).coAwait()
        val client = WebClient.create(vertx)
        try {
            val response = client.get(server.actualPort(), "localhost", "/bad").send().coAwait()
            assertEquals(400, response.statusCode())
            assertEquals("application/json", response.getHeader("Content-Type"))
            assertEquals(400, response.bodyAsJsonObject()!!.getInteger("statusCode"))
            assertEquals(message, response.bodyAsJsonObject()!!.getString("message"))
        } finally {
            client.close()
            server.close().coAwait()
        }
    }

    @Test
    @Timeout(value = 30, timeUnit = TimeUnit.SECONDS)
    @DisplayName("AssertionError in a request handler maps to 500 and the event loop keeps serving")
    fun assertionErrorMapsTo500AndServerSurvives(vertx: Vertx, testContext: VertxTestContext) {
        val router = Router.router(vertx)
        val scope = CoroutineScope(vertx.dispatcher())
        router.get("/boom").coroutineHandler(scope) {
            throw AssertionError("injected: serializer invariant violated")
        }
        router.get("/ok").coroutineHandler(scope) { ctx ->
            ctx.response().end("ok")
        }
        router.route().failureHandler(routerFailureHandler())

        GlobalScope.launch(vertx.dispatcher()) {
            try {
                val server = vertx.createHttpServer().requestHandler(router).listen(0).coAwait()
                val client = WebClient.create(vertx)

                val boomResponse = client.get(server.actualPort(), "localhost", "/boom").send().coAwait()
                testContext.verify {
                    assertEquals(500, boomResponse.statusCode(), "an Error must map to a 500, not a hang")
                    val body = boomResponse.bodyAsJsonObject()
                    assertEquals(500, body!!.getInteger("statusCode"))
                    assertEquals("Internal server error", body.getString("message"))
                }

                // The same event loop must still serve requests — the Error must not have killed
                // or poisoned it.
                val okResponse = client.get(server.actualPort(), "localhost", "/ok").send().coAwait()
                testContext.verify {
                    assertEquals(200, okResponse.statusCode())
                    assertEquals("ok", okResponse.bodyAsString())
                    testContext.completeNow()
                }
            } catch (t: Throwable) {
                testContext.failNow(t)
            }
        }
    }

    @Test
    @Timeout(value = 30, timeUnit = TimeUnit.SECONDS)
    @DisplayName("Exception mapping is unchanged: IllegalArgumentException stays a 400")
    fun illegalArgumentStillMapsTo400(vertx: Vertx, testContext: VertxTestContext) {
        val router = Router.router(vertx)
        val scope = CoroutineScope(vertx.dispatcher())
        router.get("/bad").coroutineHandler(scope) {
            throw IllegalArgumentException("database names must not contain path separators")
        }
        router.route().failureHandler(routerFailureHandler())

        GlobalScope.launch(vertx.dispatcher()) {
            try {
                val server = vertx.createHttpServer().requestHandler(router).listen(0).coAwait()
                val client = WebClient.create(vertx)

                val response = client.get(server.actualPort(), "localhost", "/bad").send().coAwait()
                testContext.verify {
                    assertEquals(400, response.statusCode())
                    assertEquals(
                        "database names must not contain path separators",
                        response.bodyAsJsonObject()!!.getString("message")
                    )
                    testContext.completeNow()
                }
            } catch (t: Throwable) {
                testContext.failNow(t)
            }
        }
    }

    /**
     * TXN-705 / REST-209: a commit whose durability is unknown is not a client error and not a plain
     * failure. It answers 500 with the candidate revision and its commit timestamp, whether it is
     * thrown as itself, wrapped in the query error a store function raises (which alone maps to 400)
     * or under an explicit client status. A write that was refused because of an earlier commit is told
     * apart from the commit itself: it may be repeated, and the revision is not its own.
     */
    @ParameterizedTest
    @CsvSource("raw,false", "query,false", "http,false", "raw,true", "query,true", "http,true")
    @Timeout(value = 30, timeUnit = TimeUnit.SECONDS)
    @DisplayName("An unknown commit outcome answers 500 with the revision, however it is wrapped")
    fun unknownCommitOutcomeIsNeverAClientErrorOrAPlainFailure(
        wrapping: String,
        refusal: Boolean,
        vertx: Vertx,
        testContext: VertxTestContext
    ) {
        val timestamp = Instant.parse("2026-12-24T08:00:00.123456Z")
        val unknown = CommitOutcomeUnknownException("shop", "orders", 7, timestamp, refusal, IOException("fsync failed"))
        val router = Router.router(vertx)
        val scope = CoroutineScope(vertx.dispatcher())
        router.get("/commit").coroutineHandler(scope) {
            throw when (wrapping) {
                "query" -> QueryException(unknown, QNm("store failed"))
                "http" -> HttpException(400, unknown)
                else -> unknown
            }
        }
        router.route().failureHandler(routerFailureHandler())

        GlobalScope.launch(vertx.dispatcher()) {
            try {
                val server = vertx.createHttpServer().requestHandler(router).listen(0).coAwait()
                val client = WebClient.create(vertx)

                val response = client.get(server.actualPort(), "localhost", "/commit").send().coAwait()
                testContext.verify {
                    assertEquals(500, response.statusCode())
                    val body = response.bodyAsJsonObject()!!
                    assertEquals(500, body.getInteger("statusCode"))
                    assertEquals(
                        if (refusal) COMMIT_OUTCOME_REFUSED_MESSAGE else COMMIT_OUTCOME_UNKNOWN_MESSAGE,
                        body.getString("message")
                    )
                    assertEquals(if (refusal) "refused" else "unknown", body.getString("commitOutcome"))
                    assertEquals("shop", body.getString("database"))
                    assertEquals("orders", body.getString("resource"))
                    assertEquals(7, body.getInteger("revision"))
                    assertEquals(timestamp.toString(), body.getString("commitTimestamp"))
                    testContext.completeNow()
                }
            } catch (t: Throwable) {
                testContext.failNow(t)
            }
        }
    }

    /**
     * REST-211: a refused conditional write is 412 or 428 with the REST-209 error object and, when
     * one resource head is identified, its token in `ETag`; it is never reported as 400. A plain
     * IllegalStateException is an internal failure and stays a 500 with the generic message, so the
     * mapping does not turn genuine server errors into client errors.
     */
    @Test
    @Timeout(value = 30, timeUnit = TimeUnit.SECONDS)
    @DisplayName("A precondition failure keeps its status and token: IllegalStateException stays a 500")
    fun preconditionFailureKeepsStatusAndTokenWhileIllegalStateStays500(vertx: Vertx, testContext: VertxTestContext) {
        val router = Router.router(vertx)
        val scope = CoroutineScope(vertx.dispatcher())
        router.get("/failed").coroutineHandler(scope) {
            throw PreconditionFailureException(412, "The target changed.", "\"00000000000000ff.7\"")
        }
        router.get("/required").coroutineHandler(scope) {
            throw PreconditionFailureException(428, "A precondition is required.", "\"00000000000000ff.7\"")
        }
        router.get("/unidentified").coroutineHandler(scope) {
            // Wrapped, as a failure raised on a worker reaches the router; no single head is named.
            throw IllegalStateException(PreconditionFailureException(412, "No such resource.", null))
        }
        router.get("/internal").coroutineHandler(scope) {
            throw IllegalStateException("The target changed.")
        }
        router.route().failureHandler(routerFailureHandler())

        GlobalScope.launch(vertx.dispatcher()) {
            try {
                val server = vertx.createHttpServer().requestHandler(router).listen(0).coAwait()
                val client = WebClient.create(vertx)

                val failed = client.get(server.actualPort(), "localhost", "/failed").send().coAwait()
                val required = client.get(server.actualPort(), "localhost", "/required").send().coAwait()
                val unidentified = client.get(server.actualPort(), "localhost", "/unidentified").send().coAwait()
                val internal = client.get(server.actualPort(), "localhost", "/internal").send().coAwait()
                testContext.verify {
                    assertEquals(412, failed.statusCode())
                    assertEquals(412, failed.bodyAsJsonObject()!!.getInteger("statusCode"))
                    assertEquals("The target changed.", failed.bodyAsJsonObject()!!.getString("message"))
                    assertEquals("\"00000000000000ff.7\"", failed.getHeader("ETag"))
                    assertEquals(428, required.statusCode())
                    assertEquals(428, required.bodyAsJsonObject()!!.getInteger("statusCode"))
                    assertEquals("A precondition is required.", required.bodyAsJsonObject()!!.getString("message"))
                    assertEquals("\"00000000000000ff.7\"", required.getHeader("ETag"))
                    assertEquals(412, unidentified.statusCode())
                    assertEquals("No such resource.", unidentified.bodyAsJsonObject()!!.getString("message"))
                    assertEquals(null, unidentified.getHeader("ETag"))
                    assertEquals(500, internal.statusCode())
                    assertEquals(500, internal.bodyAsJsonObject()!!.getInteger("statusCode"))
                    assertEquals("Internal server error", internal.bodyAsJsonObject()!!.getString("message"))
                    assertEquals(null, internal.getHeader("ETag"))
                    testContext.completeNow()
                }
            } catch (t: Throwable) {
                testContext.failNow(t)
            }
        }
    }

    /** A refused document is the client's fault; a disk of the server that fails while it is read is not. */
    @Test
    @Timeout(value = 30, timeUnit = TimeUnit.SECONDS)
    @Verifies("REST-209")
    fun aRefusedXmlDocumentIsABadRequestAndAFailedReadIsNot(vertx: Vertx) = runBlocking {
        val router = Router.router(vertx)
        val scope = CoroutineScope(vertx.dispatcher())
        val refused = XMLStreamException("The entity is refused.")
        val undecodable = XMLStreamException("No such character.", CharConversionException("byte 1"))
        val unread = XMLStreamException("/data/upload", IOException("disk"))
        for ((path, failure) in listOf("refused" to refused, "undecodable" to undecodable, "unread" to unread)) {
            router.get("/$path").coroutineHandler(scope) { throw SirixIOException(failure) }
        }
        router.route().failureHandler(routerFailureHandler())
        val server = vertx.createHttpServer().requestHandler(router).listen(0).coAwait()
        val client = WebClient.create(vertx)
        val answers = listOf("refused", "undecodable", "unread").map { path ->
            val body = client.get(server.actualPort(), "localhost", "/$path").send().coAwait().bodyAsJsonObject()!!
            body.getInteger("statusCode") to body.getString("message")
        }
        assertEquals(listOf(400 to "The entity is refused.", 400 to "No such character.",
            500 to "Internal server error"), answers)
    }
}
