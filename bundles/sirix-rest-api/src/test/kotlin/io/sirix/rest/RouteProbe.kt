package io.sirix.rest

import io.vertx.core.buffer.Buffer
import io.vertx.ext.web.client.WebClient
import io.vertx.kotlin.coroutines.coAwait
import org.junit.jupiter.api.Assertions.assertTrue
import java.nio.file.Files
import java.nio.file.Path

/** Sends malformed requests to a running server and says what is wrong with an answer (REST-209, REST-101). */
internal class RouteProbe(
    private val client: WebClient, private val port: Int, private val directory: Path, private val token: String?
) {
    /** A request, and the words a failure names it by. */
    class Request(
        val operation: DocumentedOperation, val uri: String, val headers: Map<String, String> = emptyMap(), val body: String? = null
    ) {
        override fun toString() = "${operation.method} ${uri.take(120)} $headers ${body.orEmpty()}"
    }

    /** What is wrong with the answer to [request], or null. The client refuses a response the schema omits. */
    suspend fun failure(request: Request, limit: Long = LIMIT_MS): String? {
        val sent = client.request(request.operation.method, port, HOST, request.uri).followRedirects(false).timeout(limit)
        if (token != null) sent.putHeader("Authorization", "Bearer $token")
        request.headers.forEach { (name, value) -> sent.putHeader(name, value) }
        return try {
            if (request.body == null) sent.send().coAwait() else sent.sendBuffer(Buffer.buffer(request.body)).coAwait()
            null
        } catch (undescribed: AssertionError) {
            undescribed.message.takeIf { request.operation.aheadOfTheServer.isEmpty() }
        } catch (failure: Exception) {
            "${request.operation.id}: $NO_ANSWER (${failure.javaClass.simpleName})"
        }
    }

    /** A request may have deleted what the next one is to read. */
    suspend fun restoreResources() {
        for ((database, type) in STORED) {
            if (Files.exists(directory.resolve("sirix-data/$database/resources/$RESOURCE"))) continue
            val document = if (type == JSON) """{"a":[1,2]}""" else "<a><b/>text</a>"
            val request = client.put(port, HOST, "/$database/$RESOURCE").putHeader("Content-Type", type)
            if (token != null) request.putHeader("Authorization", "Bearer $token")
            val created = request.sendBuffer(Buffer.buffer(document)).coAwait()
            assertTrue(created.statusCode() in 200..201, created.bodyAsString())
        }
    }

    companion object {
        const val HOST = "127.0.0.1"
        const val RESOURCE = "res"
        const val JSON = "application/json"
        const val XML = "application/xml"
        const val NO_ANSWER = "no answer"
        val STORED = mapOf("json" to JSON, "xml" to XML)

        /** Bounds a response that never comes. It is a liveness limit, not a latency assertion. */
        const val LIMIT_MS = 10_000L

        val SEGMENTS = listOf("absent", "a%5Cb", "%00", "x".repeat(300))
        val VALUES = listOf("", "abc", "-1", "1.5", "99999999999999999999", "\u0000\"")
        val BODIES = listOf("", "{", "[]", "null", "42", "\"text\"", """{"unknown":1}""", """{"query":3}""", "<a", "\u0000")
    }
}
