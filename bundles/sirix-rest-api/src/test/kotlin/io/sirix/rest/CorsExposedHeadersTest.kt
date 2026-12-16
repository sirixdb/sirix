package io.sirix.rest

import io.sirix.rest.crud.OfflineRestServer
import io.vertx.core.buffer.Buffer
import io.vertx.core.http.HttpMethod
import io.vertx.ext.web.client.HttpResponse
import io.vertx.ext.web.client.WebClient
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.io.TempDir
import org.yaml.snakeyaml.Yaml
import java.nio.file.Path
import java.util.Locale

/**
 * REST-220 over the HTTP routes (spec/REST-api.md#rest-220--cross-origin-header-access), in both
 * directions. A cross-origin browser lets a script read only the CORS-safelisted response headers
 * and the ones named in `Access-Control-Expose-Headers`, and lets it send only the request headers
 * the preflight's `Access-Control-Allow-Headers` admits. Every header the served `openapi.yaml`
 * declares must therefore be covered on its own side; the schema the server publishes is the
 * oracle, so a header documented later without being configured fails here. The allowed request
 * headers are a superset of the schema's header parameters, since a request also carries headers
 * the schema never declares as parameters.
 */
@Tag("offline")
@Timeout(120)
class CorsExposedHeadersTest {
    @TempDir
    lateinit var directory: Path

    /** Every header the published schema declares on a response is readable cross-origin. */
    @Test
    fun everyDocumentedResponseHeaderIsExposed() = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            val schema = client.get(port, HOST, "/openapi.yaml").send().coAwait()
            assertEquals(200, schema.statusCode())
            val documented = documentedResponseHeaders(schema.bodyAsString()!!)
            // Guard: the walk below must have reached the response headers it is meant to check.
            assertTrue("etag" in documented, "the schema walk found no ETag: $documented")
            assertTrue("sirix-diff-source" in documented, "the schema walk found no Sirix-Diff-Source: $documented")

            val response = client.get(port, HOST, "/health").putHeader("origin", ORIGIN).send().coAwait()
            assertEquals(200, response.statusCode())
            assertEquals(documented, exposed(response).intersect(documented),
                "Access-Control-Expose-Headers must name every documented response header")
        }
    }

    /** The ETag of a real read reaches a cross-origin caller, and the request needs no preflight change. */
    @Test
    fun theETagOfAResourceReadIsExposed() = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            val created = client.put(port, HOST, "/cors/doc?hashType=ROLLING")
                .putHeader("content-type", "application/json")
                .sendBuffer(Buffer.buffer("{\"v\":1}")).coAwait()
            assertEquals(201, created.statusCode(), created.bodyAsString())

            val read = client.head(port, HOST, "/cors/doc")
                .putHeader("accept", "application/json").putHeader("origin", ORIGIN).send().coAwait()
            assertEquals(200, read.statusCode())
            assertNotNull(read.getHeader("ETag"), "a hashed resource's HEAD carries an ETag")
            assertTrue("etag" in exposed(read), "ETag must be readable cross-origin")
        }
    }

    /**
     * Every header the published schema declares as a request parameter is sendable cross-origin. A
     * browser checks the headers it is about to send against the preflight's
     * `Access-Control-Allow-Headers`, so one missing from that list cannot be sent at all — and the
     * `ETag` a client may now read would be unusable for the conditional request it was read for
     * (REST-204, REST-217).
     */
    @Test
    fun everyDocumentedRequestHeaderIsAllowed() = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            val schema = client.get(port, HOST, "/openapi.yaml").send().coAwait()
            assertEquals(200, schema.statusCode())
            val documented = documentedRequestHeaders(schema.bodyAsString()!!)
            // Guard: the walk below must have reached the precondition headers it is meant to check.
            assertTrue("if-match" in documented, "the schema walk found no If-Match: $documented")
            assertTrue("if-none-match" in documented, "the schema walk found no If-None-Match: $documented")

            for (header in documented) {
                val preflight = preflight(client, port, header)
                assertTrue(
                    preflight.statusCode() < 300,
                    "the preflight for \"$header\" must be admitted, but was ${preflight.statusCode()}"
                )
                val allowed = allowedRequestHeaders(preflight)
                assertTrue(header in allowed, "Access-Control-Allow-Headers must name \"$header\", was: $allowed")
            }
        }
    }

    /**
     * The allow-list is a superset of the schema's header parameters: the headers a request needs as
     * transport stay sendable. Pruning the list to the declared parameters would stop a cross-origin
     * client from sending its bearer token or the media type of a body. The preflight below asks for
     * neither, so the answer is also shown to be the configured list rather than an echo.
     */
    @Test
    fun theTransportRequestHeadersStayAllowed() = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            val schema = client.get(port, HOST, "/openapi.yaml").send().coAwait()
            assertEquals(200, schema.statusCode())
            val transport = transportRequestHeaders(schema.bodyAsString()!!)
            assertEquals(
                setOf("authorization", "content-type"), transport,
                "the schema declares a bearer scheme and request bodies, so both are needed"
            )

            val allowed = allowedRequestHeaders(preflight(client, port, "if-match"))
            for (header in transport) {
                assertTrue(header in allowed, "Access-Control-Allow-Headers must name \"$header\", was: $allowed")
            }
        }
    }

    /** A same-origin request, which sends no Origin, gets no CORS response headers at all. */
    @Test
    fun aRequestWithoutAnOriginGetsNoExposeHeader() = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            val response = client.get(port, HOST, "/health").send().coAwait()
            assertEquals(200, response.statusCode())
            assertNull(response.getHeader("Access-Control-Expose-Headers"))
        }
    }

    private suspend fun preflight(client: WebClient, port: Int, header: String): HttpResponse<Buffer> =
        client.request(HttpMethod.OPTIONS, port, HOST, "/cors/doc")
            .putHeader("origin", ORIGIN)
            .putHeader("Access-Control-Request-Method", "PUT")
            .putHeader("Access-Control-Request-Headers", header)
            .send().coAwait()

    private fun allowedRequestHeaders(response: HttpResponse<Buffer>): Set<String> =
        names(response.getHeader("Access-Control-Allow-Headers"))

    private fun exposed(response: HttpResponse<Buffer>): Set<String> {
        val header = response.getHeader("Access-Control-Expose-Headers")
        assertNotNull(header, "a cross-origin response must carry Access-Control-Expose-Headers")
        return names(header)
    }

    private fun names(header: String?): Set<String> =
        header?.split(',')?.map { it.trim().lowercase(Locale.ROOT) }?.filter { it.isNotEmpty() }?.toSet() ?: emptySet()

    /**
     * Request headers the schema requires without declaring them as parameters: `Authorization` for
     * its bearer security scheme, `Content-Type` for the bodies its operations accept.
     */
    private fun transportRequestHeaders(yaml: String): Set<String> {
        val names = HashSet<String>()
        collectTransportHeaders(Yaml().load<Any>(yaml), names)
        return names
    }

    private fun collectTransportHeaders(node: Any?, names: MutableSet<String>) {
        when (node) {
            is Map<*, *> -> {
                if (node["type"] == "http" && node["scheme"] == "bearer") {
                    names.add("authorization")
                }
                if (node.containsKey("requestBody")) {
                    names.add("content-type")
                }
                node.values.forEach { collectTransportHeaders(it, names) }
            }
            is List<*> -> node.forEach { collectTransportHeaders(it, names) }
        }
    }

    /** Names of the request headers the schema declares as `in: header` parameters. */
    private fun documentedRequestHeaders(yaml: String): Set<String> {
        val names = HashSet<String>()
        collectHeaderParameters(Yaml().load<Any>(yaml), names)
        return names.map { it.lowercase(Locale.ROOT) }.toSet()
    }

    private fun collectHeaderParameters(node: Any?, names: MutableSet<String>) {
        when (node) {
            is Map<*, *> -> {
                if (node["in"] == "header") {
                    node["name"]?.let { names.add(it.toString()) }
                }
                node.values.forEach { collectHeaderParameters(it, names) }
            }
            is List<*> -> node.forEach { collectHeaderParameters(it, names) }
        }
    }

    /**
     * Names of the headers declared in a `headers` map of any response, operation or component,
     * minus the CORS-safelisted ones a browser always exposes. Header names are case-insensitive.
     */
    private fun documentedResponseHeaders(yaml: String): Set<String> {
        val names = HashSet<String>()
        collect(Yaml().load<Any>(yaml), insideResponses = false, names)
        return names.map { it.lowercase(Locale.ROOT) }.filterNot { it in SAFELISTED }.toSet()
    }

    private fun collect(node: Any?, insideResponses: Boolean, names: MutableSet<String>) {
        when (node) {
            is Map<*, *> -> node.forEach { (key, value) ->
                if (insideResponses && key == "headers" && value is Map<*, *>) {
                    value.keys.forEach { names.add(it.toString()) }
                }
                collect(value, insideResponses || key == "responses", names)
            }
            is List<*> -> node.forEach { collect(it, insideResponses, names) }
        }
    }

    private companion object {
        const val HOST = "127.0.0.1"
        const val ORIGIN = "http://gui.example"

        /** CORS-safelisted response header names (Fetch standard), readable without exposure. */
        val SAFELISTED = setOf(
            "cache-control", "content-language", "content-length", "content-type", "expires", "last-modified", "pragma"
        )
    }
}
