package io.sirix.rest.crud

import io.vertx.ext.web.client.WebClient
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Deferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.runBlocking
import java.nio.file.Path

/**
 * One [OfflineRestServer] for all tries of a property, from construction until [stop].
 *
 * Create it in `@BeforeContainer`, never in a static initializer: the mutation lane runs a test class
 * many times in one JVM, and a server kept from an earlier run is stopped, so every later run would
 * fail and report each mutant as killed whatever it changes.
 */
class SharedOfflineServer(directory: Path) {
    private val endpoint = CompletableDeferred<Pair<WebClient, Int>>()
    private val finished = CompletableDeferred<Unit>()
    private val server: Deferred<Unit> = CoroutineScope(Dispatchers.IO).async {
        OfflineRestServer.withHttp(directory) { client, port ->
            endpoint.complete(client to port)
            finished.await()
        }
    }

    init {
        server.invokeOnCompletion { failure -> failure?.let(endpoint::completeExceptionally) }
    }

    /** The client and the port, once the server listens. */
    suspend fun endpoint(): Pair<WebClient, Int> = endpoint.await()

    fun stop() {
        finished.complete(Unit)
        runBlocking { server.await() }
    }
}
