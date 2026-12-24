package io.sirix.rest

import io.brackit.query.QueryException
import io.brackit.query.atomic.QNm
import io.sirix.exception.CommitOutcomeUnknownException
import io.sirix.rest.crud.MissingPreconditionException
import io.vertx.ext.web.handler.HttpException
import org.junit.jupiter.api.Tag
import org.junit.jupiter.params.ParameterizedTest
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
import java.io.IOException
import java.time.Instant
import java.util.concurrent.TimeUnit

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
     * or under an explicit client status.
     */
    @ParameterizedTest
    @ValueSource(strings = ["raw", "query", "http"])
    @Timeout(value = 30, timeUnit = TimeUnit.SECONDS)
    @DisplayName("An unknown commit outcome answers 500 with the revision, however it is wrapped")
    fun unknownCommitOutcomeIsNeverAClientErrorOrAPlainFailure(
        wrapping: String,
        vertx: Vertx,
        testContext: VertxTestContext
    ) {
        val timestamp = Instant.parse("2026-12-24T08:00:00.123456Z")
        val unknown = CommitOutcomeUnknownException(7, timestamp, IOException("fsync failed"))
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
                    assertEquals(COMMIT_OUTCOME_UNKNOWN_MESSAGE, body.getString("message"))
                    assertEquals("unknown", body.getString("commitOutcome"))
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
     * REST-218 maps exactly one dedicated type to 400. A plain IllegalStateException — the type
     * the missing-header failure used to be — is an internal failure and stays a 500 with the
     * generic message, so the mapping does not turn genuine server errors into client errors.
     */
    @Test
    @Timeout(value = 30, timeUnit = TimeUnit.SECONDS)
    @DisplayName("Only the dedicated precondition type is a 400: IllegalStateException stays a 500")
    fun missingPreconditionIs400WhileIllegalStateStays500(vertx: Vertx, testContext: VertxTestContext) {
        val router = Router.router(vertx)
        val scope = CoroutineScope(vertx.dispatcher())
        router.get("/missing").coroutineHandler(scope) {
            throw MissingPreconditionException("Hash code is missing in If-Match (or legacy ETag) HTTP-Header.")
        }
        router.get("/internal").coroutineHandler(scope) {
            throw IllegalStateException("Hash code is missing in If-Match (or legacy ETag) HTTP-Header.")
        }
        router.route().failureHandler(routerFailureHandler())

        GlobalScope.launch(vertx.dispatcher()) {
            try {
                val server = vertx.createHttpServer().requestHandler(router).listen(0).coAwait()
                val client = WebClient.create(vertx)

                val missing = client.get(server.actualPort(), "localhost", "/missing").send().coAwait()
                val internal = client.get(server.actualPort(), "localhost", "/internal").send().coAwait()
                testContext.verify {
                    assertEquals(400, missing.statusCode())
                    assertEquals(400, missing.bodyAsJsonObject()!!.getInteger("statusCode"))
                    assertEquals(
                        "Hash code is missing in If-Match (or legacy ETag) HTTP-Header.",
                        missing.bodyAsJsonObject()!!.getString("message")
                    )
                    assertEquals(500, internal.statusCode())
                    assertEquals(500, internal.bodyAsJsonObject()!!.getInteger("statusCode"))
                    assertEquals("Internal server error", internal.bodyAsJsonObject()!!.getString("message"))
                    testContext.completeNow()
                }
            } catch (t: Throwable) {
                testContext.failNow(t)
            }
        }
    }
}
