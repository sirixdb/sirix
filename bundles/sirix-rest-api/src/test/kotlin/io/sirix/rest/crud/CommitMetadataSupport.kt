package io.sirix.rest.crud

import io.vertx.core.buffer.Buffer
import io.vertx.core.json.JsonObject
import io.vertx.ext.web.client.HttpResponse
import io.vertx.ext.web.client.WebClient
import io.vertx.kotlin.coroutines.coAwait
import org.junit.jupiter.api.Assertions.assertEquals
import java.net.URLEncoder
import java.time.Instant

/** The write requests and the revision history that the commit-metadata suites (REST-223) share. */
object CommitMetadataSupport {
    const val HOST = "127.0.0.1"

    /** In both documents node 2 has a child and a right sibling, and so takes every insertion mode. */
    enum class Format(val contentType: String, val document: String, val modes: List<String?>, val payloads: List<String>) {
        JSON(
            "application/json", "[[1],2]", listOf("asFirstChild", "asLeftSibling", "asRightSibling"),
            listOf("""{"n":0}""", "[7]", "\"s\"", "7", "true", "null")
        ),

        /** XML alone replaces: named, and by leaving the mode out. */
        XML(
            "application/xml", "<r><a><x/></a><b/></r>",
            listOf("asFirstChild", "asLeftSibling", "asRightSibling", "replace", null), listOf("<n/>", "<n k=\"v\">t<m/></n>")
        );

        /** A payload with [children] children below its root. */
        fun subtreeOf(children: Int): String =
            if (this == JSON) List(children) { "1" }.joinToString(",", "[", "]") else "<n>" + "<e/>".repeat(children) + "</n>"
    }

    const val TARGET = 2L

    data class Revision(val revision: Int, val timestamp: Instant, val message: String)

    fun metadata(message: String?, timestamp: String?): String =
        listOfNotNull(message?.let { "commitMessage=" + encode(it) }, timestamp?.let { "commitTimestamp=" + encode(it) })
            .joinToString("&")

    private fun encode(value: String): String = URLEncoder.encode(value, Charsets.UTF_8)

    suspend fun create(
        client: WebClient, port: Int, format: Format, path: String, metadata: String, document: String = format.document
    ): HttpResponse<Buffer> = client.put(port, HOST, "$path?$metadata").putHeader("Content-Type", format.contentType)
        .sendBuffer(Buffer.buffer(document)).coAwait()

    suspend fun update(
        client: WebClient, port: Int, format: Format, path: String, mode: String?, metadata: String, payload: String,
        nodeId: Long = TARGET
    ): HttpResponse<Buffer> {
        val parameters = listOf("nodeId=$nodeId", mode?.let { "insert=$it" }.orEmpty(), metadata).filter { it.isNotEmpty() }
        return client.post(port, HOST, "$path?" + parameters.joinToString("&"))
            .putHeader("Content-Type", format.contentType).putHeader("Accept", format.contentType)
            .sendBuffer(Buffer.buffer(payload)).coAwait()
    }

    /** What the server says the resource's revisions recorded, most recent first. */
    suspend fun history(client: WebClient, port: Int, path: String): List<Revision> {
        val response = client.get(port, HOST, "$path/history").send().coAwait()
        assertEquals(200, response.statusCode(), response.bodyAsString())
        return response.bodyAsJsonObject()!!.getJsonArray("history").map {
            val entry = it as JsonObject
            Revision(
                entry.getInteger("revision"), Instant.parse(entry.getString("revisionTimestamp")), entry.getString("commitMessage")
            )
        }
    }
}
