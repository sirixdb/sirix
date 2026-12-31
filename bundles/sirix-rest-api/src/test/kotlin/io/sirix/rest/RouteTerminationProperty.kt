package io.sirix.rest

import io.sirix.rest.crud.OfflineRestServer
import io.sirix.spec.Verifies
import io.vertx.ext.web.client.WebClient
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Deferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.runBlocking
import net.jqwik.api.Arbitraries
import net.jqwik.api.Arbitrary
import net.jqwik.api.Combinators
import net.jqwik.api.Example
import net.jqwik.api.ForAll
import net.jqwik.api.Property
import net.jqwik.api.Provide
import net.jqwik.api.Tag
import net.jqwik.api.lifecycle.AfterContainer
import net.jqwik.api.lifecycle.BeforeContainer
import org.junit.jupiter.api.Assertions.assertNull
import java.net.URLEncoder
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.nio.file.Path

/**
 * REST-209 over combined faults: whatever the path, parameters, headers, credentials and body of a
 * request are together, it is answered, and with a response the schema describes. The model is the
 * schema: it names the operations, their parameters and the only answers allowed.
 * [RouteTerminationTest] tries each fault alone, exhaustively.
 */
@Tag("offline")
internal class RouteTerminationProperty {

    @Property(tries = 600)
    @Verifies("REST-209")
    @Verifies("REST-101")
    fun aRequestWithAnyFaultsIsAnswered(@ForAll("requests") request: RouteProbe.Request) = runBlocking {
        val probe = probe.await()
        probe.restoreResources()
        assertNull(probe.failure(request)) { request.toString() }
    }

    @Example
    fun aFreshContainerServesRequests() = runBlocking {
        val operation = DocumentedOperation.all.first { it.id == "health" }
        assertNull(probe.await().failure(RouteProbe.Request(operation, "/health")))
    }

    @Provide
    fun requests(): Arbitrary<RouteProbe.Request> = Arbitraries.of(DocumentedOperation.all).flatMap { operation ->
        val segments = Arbitraries.of(RouteProbe.STORED.keys + RouteProbe.SEGMENTS)
        val resources = Arbitraries.of(listOf(RouteProbe.RESOURCE) + RouteProbe.SEGMENTS)
        val uris = Combinators.combine(segments, resources, pairs(operation.queryParameters, VALUES))
            .`as` { database, resource, query -> operation.uri(database, resource) + queryString(query) }
        val headerNames = operation.headerParameters + listOf("Accept", "Content-Type", "Authorization")
        val headers = pairs(headerNames, HEADER_VALUES + operation.bodyTypes)
        Combinators.combine(uris, headers, Arbitraries.of(RouteProbe.BODIES).injectNull(0.3))
            .`as` { uri, header, body -> RouteProbe.Request(operation, uri, header, body) }
    }

    private fun queryString(parameters: Map<String, String>): String =
        if (parameters.isEmpty()) ""
        else parameters.entries.joinToString("&", "?") { (name, value) -> "$name=${URLEncoder.encode(value, StandardCharsets.UTF_8)}" }

    /** Up to three of [names], each with one of [values]. */
    private fun pairs(names: List<String>, values: List<String>): Arbitrary<Map<String, String>> =
        if (names.isEmpty()) Arbitraries.just(emptyMap())
        else Arbitraries.maps(Arbitraries.of(names), Arbitraries.of(values)).ofMaxSize(minOf(3, names.size))

    private companion object {
        val VALUES = RouteProbe.VALUES + listOf("1", "2", "true", "1 to 3", "asFirstChild")
        val HEADER_VALUES = listOf(
            "", "*", "abc", ";;", "*/*", "text/csv", RouteProbe.JSON, RouteProbe.XML, "Bearer abc", "\"0000000000000001.1\""
        )

        lateinit var probe: CompletableDeferred<RouteProbe>
        lateinit var finished: CompletableDeferred<Unit>
        lateinit var directory: Path
        lateinit var server: Deferred<Unit>

        /** One server for all tries: [OfflineRestServer] stops it when its block returns. */
        @JvmStatic
        @BeforeContainer
        fun startServer() {
            probe = CompletableDeferred()
            finished = CompletableDeferred()
            directory = Files.createTempDirectory("route-termination")
            server = CoroutineScope(Dispatchers.IO).async {
                OfflineIdentityProvider.running { provider ->
                    val token = provider.accessToken(OfflineIdentityProvider.ALL_ROLES)
                    OfflineRestServer.withHttp(directory, provider.configuration()) { client: WebClient, port: Int ->
                        probe.complete(RouteProbe(client, port, directory, token))
                        finished.await()
                    }
                }
            }
            server.invokeOnCompletion { failure -> failure?.let(probe::completeExceptionally) }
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
