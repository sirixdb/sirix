package io.sirix.rest

import io.sirix.rest.crud.OfflineRestServer
import io.sirix.service.json.serialize.JsonReadArbitraries
import io.sirix.service.json.serialize.JsonReadArbitraries.Case
import io.sirix.service.json.serialize.JsonReadModel
import io.sirix.spec.Verifies
import io.vertx.core.buffer.Buffer
import io.vertx.ext.web.client.WebClient
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Deferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.runBlocking
import net.jqwik.api.Arbitrary
import net.jqwik.api.ForAll
import net.jqwik.api.Property
import net.jqwik.api.Provide
import net.jqwik.api.Tag
import net.jqwik.api.lifecycle.AfterContainer
import net.jqwik.api.lifecycle.BeforeContainer
import org.junit.jupiter.api.Assertions.assertEquals
import java.nio.file.Files
import java.nio.file.Path

/**
 * REST-101 and REST-224 over random JSON documents, rich in empty containers, and random reads of
 * them: the response has the form `openapi.yaml` gives it, which [OpenApiResponses] checks on every
 * body, and holds the stored document as far as the limits of the read let it.
 */
@Tag("offline")
@Verifies("REST-101")
@Verifies("REST-224")
class OpenApiReadProperty {

    @Property(tries = 60)
    fun everyReadHasItsDocumentedFormAndTheStoredValue(@ForAll("cases") case: Case, @ForAll hashed: Boolean) = runBlocking {
        val (client, port) = endpoint.await()
        val stored = client.put(port, "127.0.0.1", "/db/res?hashType=${if (hashed) "ROLLING" else "NONE"}")
            .putHeader("Content-Type", "application/json").sendBuffer(Buffer.buffer(case.document)).coAwait()
        assertEquals(2, stored.statusCode() / 100, stored.bodyAsString())
        val model = JsonReadModel(case.document)
        for (read in case.reads) {
            val response = client.get(port, "127.0.0.1", "/db/res?${read.queryString()}").send().coAwait()
            assertEquals(200, response.statusCode(), response.bodyAsString())
            model.check(read, response.bodyAsString())
        }
    }

    @Provide
    fun cases(): Arbitrary<Case> = JsonReadArbitraries.cases()

    private companion object {
        // Set in startServer: the mutation lane runs the class again in the same JVM, and a
        // server of an earlier run is stopped.
        lateinit var endpoint: CompletableDeferred<Pair<WebClient, Int>>
        lateinit var finished: CompletableDeferred<Unit>
        lateinit var directory: Path
        lateinit var server: Deferred<Unit>

        /** One server for all tries: [OfflineRestServer] stops it when its block returns. */
        @JvmStatic
        @BeforeContainer
        fun startServer() {
            endpoint = CompletableDeferred()
            finished = CompletableDeferred()
            directory = Files.createTempDirectory("openapi-read")
            server = CoroutineScope(Dispatchers.IO).async {
                OfflineRestServer.withHttp(directory) { client, port ->
                    endpoint.complete(client to port)
                    finished.await()
                }
            }
            server.invokeOnCompletion { failure -> failure?.let(endpoint::completeExceptionally) }
        }

        @JvmStatic
        @AfterContainer
        fun stopServer() {
            finished.complete(Unit)
            runBlocking { server.await() }
            directory.toFile().deleteRecursively()
        }
    }
}
