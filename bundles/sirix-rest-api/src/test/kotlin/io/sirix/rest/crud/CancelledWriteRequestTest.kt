package io.sirix.rest.crud

import io.sirix.access.Databases
import io.sirix.query.json.BasicJsonDBStore
import io.sirix.rest.NoneAuth
import io.sirix.rest.coroutineHandler
import io.sirix.rest.crud.json.JsonCreate
import io.sirix.rest.crud.json.JsonUpdate
import io.sirix.rest.routerFailureHandler
import io.sirix.spec.Verifies
import io.vertx.core.Vertx
import io.vertx.core.buffer.Buffer
import io.vertx.core.http.HttpMethod
import io.vertx.ext.web.Router
import io.vertx.ext.web.RoutingContext
import io.vertx.ext.web.client.WebClient
import io.vertx.ext.web.handler.BodyHandler
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.ThreadContextElement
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
import java.util.concurrent.atomic.AtomicInteger
import kotlin.coroutines.AbstractCoroutineContextElement
import kotlin.coroutines.ContinuationInterceptor
import kotlin.coroutines.CoroutineContext

/** REST-225 clause 6: a write request that is cancelled before its thread begins with it changes nothing. */
@Tag("offline")
@Timeout(30)
class CancelledWriteRequestTest {
    @TempDir
    lateinit var location: Path

    /** @property entry which of the entries into a thread of [thread] is cancelled, counted from 1 */
    enum class WriteRequest(
        val method: HttpMethod, val route: String, val path: String, val entry: Int, val body: String?,
        val thread: CoroutineDispatcher = RequestDispatchers.writes, val handle: suspend (Path, RoutingContext) -> Unit
    ) {
        CREATE_DATABASE(HttpMethod.PUT, "/:database", "/new", 1, null, handle = { location, ctx -> JsonCreate(location).handle(ctx) }),
        CREATE_DATABASE_OF_A_RESOURCE(HttpMethod.PUT, "/:database/:resource", "/new/res", 1, "[7]", handle = { location, ctx -> JsonCreate(location).handle(ctx) }),
        REPLACE_RESOURCE(HttpMethod.PUT, "/:database/:resource", "/db/res", 2, "[7]", handle = { location, ctx -> JsonCreate(location).handle(ctx) }),
        UPDATE(HttpMethod.POST, "/:database/:resource", "/db/res?nodeId=1&insert=asFirstChild", 1, "7", handle = { location, ctx -> JsonUpdate(location).handle(ctx) }),
        UPDATING_QUERY(HttpMethod.POST, "/", "/", 1,
            """{"query":"insert json 7 into jn:doc('db','res') at position 0"}""", RequestDispatchers.queries,
            { location, ctx -> GetHandler(location, NoneAuth, NoneAuth).handle(ctx) }),
        REVERT(HttpMethod.POST, "/:database/:resource/revert", "/db/res/revert", 1, """{"targetRevision":1}""", handle = { location, ctx ->
            RevertHandler(location, NoneAuth).handle(ctx)
        }),
        DELETE_NODE(HttpMethod.DELETE, "/:database/:resource", "/db/res?nodeId=2", 1, null, handle = { location, ctx -> DeleteHandler(location).handle(ctx) }),
        DELETE_RESOURCE(HttpMethod.DELETE, "/:database/:resource", "/db/res", 1, null, handle = { location, ctx -> DeleteHandler(location).handle(ctx) }),
        DELETE_DATABASE(HttpMethod.DELETE, "/:database", "/db", 1, null, handle = { location, ctx -> DeleteHandler(location).handle(ctx) })
    }

    @ParameterizedTest
    @EnumSource(WriteRequest::class)
    @Verifies("REST-225")
    fun aRequestCancelledBeforeItHasAThreadChangesNothing(write: WriteRequest) = runBlocking {
        BasicJsonDBStore.newBuilder().location(location).build().use { it.create("db", "res", "[1]").close() }
        val vertx = Vertx.vertx()
        val client = WebClient.create(vertx)
        try {
            val job = Job()
            val cancellation = CancelAtWriteThread(job, write.thread, write.entry)
            val router = Router.router(vertx)
            val route = router.route(write.method, write.route)
            if (write.method == HttpMethod.POST) route.handler(BodyHandler.create(false))
            route.handler { ctx -> ctx.put("user", NoneAuth.createUser()); ctx.next() }
            route.coroutineHandler(CoroutineScope(job + cancellation)) { write.handle(location, it) }
            router.route().failureHandler(routerFailureHandler())
            val server = vertx.createHttpServer().requestHandler(router).listen(0, "127.0.0.1").coAwait()

            val request = client.request(write.method, server.actualPort(), "127.0.0.1", write.path)
                .putHeader("Content-Type", "application/json")
            val response = (if (write.body == null) request.send() else request.sendBuffer(Buffer.buffer(write.body))).coAwait()

            assertTrue(cancellation.entries.get() >= write.entry, "positive control: the request reached its thread")
            assertEquals(500, response.statusCode(), response.bodyAsString())
        } finally {
            client.close()
            vertx.close().coAwait()
        }
        assertFalse(Databases.existsDatabase(location.resolve("new")))
        assertTrue(Databases.existsDatabase(location.resolve("db")))
        Databases.openJsonDatabase(location.resolve("db")).use { database ->
            assertEquals(1, database.listResources().size)
            database.beginResourceSession("res").use { session ->
                assertEquals(1, session.mostRecentRevisionNumber)
                session.beginNodeReadOnlyTrx().use { reader ->
                    assertTrue(reader.moveTo(2))
                    assertEquals(1, reader.numberValue)
                }
            }
        }
    }

    /** Cancels [job] when a coroutine enters a thread of [thread] for the [entry]th time, before its code runs there. */
    private class CancelAtWriteThread(
        private val job: Job, private val thread: CoroutineDispatcher, private val entry: Int
    ) :
        ThreadContextElement<Unit>, AbstractCoroutineContextElement(Key) {
        companion object Key : CoroutineContext.Key<CancelAtWriteThread>

        val entries = AtomicInteger()

        override fun updateThreadContext(context: CoroutineContext) {
            if (context[ContinuationInterceptor] === thread && entries.incrementAndGet() == entry) {
                job.cancel(CancellationException("cancelled before the write began"))
            }
        }

        override fun restoreThreadContext(context: CoroutineContext, oldState: Unit) = Unit
    }
}
