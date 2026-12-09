package io.sirix.rest

import io.sirix.rest.crud.OfflineRestServer
import io.vertx.core.buffer.Buffer
import io.vertx.ext.web.client.HttpResponse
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
 * REST-220 over the HTTP routes (spec/REST-api.md#rest-220--cross-origin-readable-response-headers):
 * a cross-origin browser lets a script read only the CORS-safelisted response headers and the ones
 * named in `Access-Control-Expose-Headers`. Every response header the served `openapi.yaml`
 * declares must therefore be exposed; the schema the server publishes is the oracle, so a header
 * documented later without being exposed fails here.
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
            val documented = documentedResponseHeaders(schema.bodyAsString())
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

    /** A same-origin request, which sends no Origin, gets no CORS response headers at all. */
    @Test
    fun aRequestWithoutAnOriginGetsNoExposeHeader() = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            val response = client.get(port, HOST, "/health").send().coAwait()
            assertEquals(200, response.statusCode())
            assertNull(response.getHeader("Access-Control-Expose-Headers"))
        }
    }

    private fun exposed(response: HttpResponse<Buffer>): Set<String> {
        val header = response.getHeader("Access-Control-Expose-Headers")
        assertNotNull(header, "a cross-origin response must carry Access-Control-Expose-Headers")
        return header.split(',').map { it.trim().lowercase(Locale.ROOT) }.filter { it.isNotEmpty() }.toSet()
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
