package io.sirix.rest.crud

import io.sirix.access.trx.node.HashType
import io.sirix.rest.NoneAuth
import io.sirix.rest.coroutineHandler
import io.vertx.core.Promise
import io.vertx.core.Vertx
import io.vertx.ext.auth.authorization.AuthorizationProvider
import io.vertx.ext.auth.oauth2.OAuth2Auth
import io.vertx.ext.web.Router
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.kotlin.coroutines.dispatcher
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import org.mockito.Mockito.mock
import java.net.Socket
import java.nio.file.Path

/**
 * REST-310: a connection that closes while its request is being authenticated starts no computation.
 * A handler in front of the real ones stands for the authentication and is held until Vert.x has
 * marked the response as closed. The timeout diagnoses a deadlock only.
 */
@Timeout(120)
internal class DiffEarlyDisconnectTest : DiffReadFixture() {
    @Test
    fun aClientThatLeftDuringAuthenticationStartsNoComputation() {
        for (stored in listOf(false, true)) {
            history((0 until 5000).joinToString(prefix = "[", postfix = "]"), HashType.NONE, stored, "stored$stored") {
                at(0); setNumberValue(-1); commit()
            }
        }
        runBlocking {
            for (stored in listOf(false, true)) {
                val resource = "stored$stored"
                for (path in listOf("/db/$resource?revision=2&diffAgainst=1&withMetaData=all",
                    "/db/$resource/diff?first-revision=1&second-revision=2&format=tree",
                    "/db/$resource/diff?first-revision=1&second-revision=2")) {
                    val counters = leaveDuringAuthentication(path)
                    assertEquals(0L, counters.recordReads, path)
                    assertEquals(emptyMap<String, Int>(), counters.fileReads, path)
                    assertFalse(counters.comparisonStarted, path)
                    assertEquals(0, counters.readersOpened, path)
                    assertEquals(0L, counters.filesWritten, path)
                }
            }
        }
    }

    private suspend fun leaveDuringAuthentication(path: String): DiffReadObservation.Counters {
        val vertx = Vertx.vertx()
        try {
            val arrived = Promise.promise<Unit>()
            val scope = CoroutineScope(vertx.dispatcher())
            val authz = mock(AuthorizationProvider::class.java)
            val location: Path = databasePath.parent
            val router = Router.router(vertx)
            router.get("/:database/:resource*").coroutineHandler(scope) { ctx ->
                ctx.put("user", NoneAuth.createUser())
                arrived.complete()
                while (!ctx.response().closed()) delay(1)
                ctx.next()
            }
            router.get("/:database/:resource/diff").coroutineHandler(scope) { DiffHandler(location, authz).handle(it) }
            router.get("/:database/:resource").coroutineHandler(scope) {
                GetHandler(location, mock(OAuth2Auth::class.java), authz, 99).handle(it)
            }
            val server = vertx.createHttpServer().requestHandler(router).listen(0).coAwait()
            DiffReadObservation.binding().observe("left").use { monitor ->
                withContext(Dispatchers.IO) {
                    Socket("127.0.0.1", server.actualPort()).use { socket ->
                        socket.getOutputStream().write(
                            "GET $path HTTP/1.1\r\nHost: localhost\r\nX-Test-Observation: left\r\n\r\n".toByteArray())
                        arrived.future().toCompletionStage().toCompletableFuture().get()
                    }
                    monitor.awaitFinished()
                }
                return monitor.snapshot()
            }
        } finally {
            vertx.close().coAwait()
        }
    }
}
