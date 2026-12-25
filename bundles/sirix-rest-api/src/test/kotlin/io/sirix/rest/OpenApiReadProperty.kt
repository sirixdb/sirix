package io.sirix.rest

import io.sirix.rest.crud.OfflineRestServer
import io.vertx.core.buffer.Buffer
import io.vertx.ext.web.client.WebClient
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Deferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.runBlocking
import net.jqwik.api.Arbitraries
import net.jqwik.api.Arbitrary
import net.jqwik.api.Combinators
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
 * REST-101 over small random JSON documents, rich in empty containers: the response of a metadata
 * read has the form `openapi.yaml` gives it, whatever limits the read. [OpenApiResponses] validates
 * each body; the property only has to ask.
 *
 * `numberOfNodes` is left out: a cap that falls inside an object still yields malformed JSON with
 * metadata (REST-101, gap note), a serializer defect of its own.
 */
@Tag("offline")
class OpenApiReadProperty {

    @Property(tries = 150)
    fun aMetadataReadHasItsDocumentedForm(
        @ForAll("documents") document: String, @ForAll("reads") read: String, @ForAll hashed: Boolean
    ) = runBlocking {
        val (client, port) = endpoint.await()
        val stored = client.put(port, "127.0.0.1", "/db/res?hashType=${if (hashed) "ROLLING" else "NONE"}")
            .putHeader("Content-Type", "application/json").sendBuffer(Buffer.buffer(document)).coAwait()
        assertEquals(2, stored.statusCode() / 100, stored.bodyAsString())
        val response = client.get(port, "127.0.0.1", "/db/res?$read").send().coAwait()
        assertEquals(200, response.statusCode(), response.bodyAsString())
    }

    @Provide
    fun reads(): Arbitrary<String> = Combinators.combine(
        Arbitraries.of("nodeKey", "nodeKeyAndChildCount", "true"),
        Arbitraries.of("maxLevel", "maxChildren").injectNull(0.3),
        Arbitraries.integers().between(1, 8)
    ).`as` { metaData, limit, value -> "withMetaData=$metaData" + if (limit == null) "" else "&$limit=$value" }

    /** The root is a container: the statement is about containers and their members. */
    @Provide
    fun documents(): Arbitrary<String> = container(3)

    private fun value(depth: Int): Arbitrary<String> {
        val scalars = Arbitraries.of("1", "-2.5", "true", "null", "\"text\"", "\"\"", "\"\\\"{\"")
        return if (depth == 0) Arbitraries.oneOf(scalars, Arbitraries.of("{}", "[]"))
        else Arbitraries.oneOf(scalars, Arbitraries.lazy { container(depth - 1) })
    }

    private fun container(depth: Int): Arbitrary<String> {
        val values = value(depth).list().ofMaxSize(3)
        return Arbitraries.oneOf(
            values.map { it.joinToString(",", "[", "]") },
            values.map { members -> members.withIndex().joinToString(",", "{", "}") { (i, member) -> "\"k$i\":$member" } }
        )
    }

    private companion object {
        // Set in startServer(): one JVM can run this class more than once, as the mutation lane does.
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
