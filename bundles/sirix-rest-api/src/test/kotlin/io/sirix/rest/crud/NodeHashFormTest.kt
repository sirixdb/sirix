package io.sirix.rest.crud

import io.vertx.core.buffer.Buffer
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.vertx.ext.web.client.HttpResponse
import io.vertx.ext.web.client.WebClient
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.EnumSource
import java.lang.Long.parseUnsignedLong
import java.nio.file.Path

/**
 * REST-218 (spec/REST-api.md#rest-218--missing-node-hash-precondition), accepted form: a node hash
 * is a decimal integer in the `ETag` response header and 16 hexadecimal digits in `metadata.hash`,
 * and only the first is a precondition. A refusal states the accepted form.
 */
@Tag("offline")
@Timeout(120)
class NodeHashFormTest {
    @TempDir
    lateinit var directory: Path

    enum class Format(val document: String, val fragment: String) {
        JSON("""{"object":{"number":1},"array":[true,null,"text"]}""", """{"added":2}"""),
        XML("<root><first/><second>text</second></root>", "<added/>");

        val isXml get() = this == XML
        val contentType get() = DescendantCountRestSupport.contentType(isXml)
    }

    enum class Write { UPDATE, DELETE }

    @Test
    fun bothEncodingsNameTheSameHashAndMatchTheirSchema() = runBlocking {
        val schema = DescendantCountRestSupport.openApi(DescendantCountRestSupport.bundledOpenApi())
        val eTagPattern = pattern(schema, "headers", "ETag", "schema")
        val hashPattern = pattern(schema, "schemas", "NodeMetadata", "properties", "hash")
        withResource(Format.JSON) { client, port ->
            val hashes = metadataHashes(client, port)
            assertEquals(7, hashes.size, "every node of the document carries a hash: $hashes")
            for ((nodeKey, hash) in hashes) {
                val eTag = eTag(client, port, Format.JSON, nodeKey)
                assertTrue(eTagPattern.matches(eTag), eTag)
                assertTrue(hashPattern.matches(hash), hash)
                assertEquals(eTag.toLong(), parseUnsignedLong(hash, 16), "node $nodeKey")
            }
        }
    }

    @ParameterizedTest
    @EnumSource(Write::class)
    fun metadataHashIsRefusedAndTheETagOfTheSameNodeIsAccepted(write: Write) = runBlocking {
        withResource(Format.JSON) { client, port ->
            val nodeKey = firstChildKey(client, port, Format.JSON)
            val hash = metadataHashes(client, port).getValue(nodeKey)
            assertRefusedWithForm(Format.JSON, hash) { write(client, port, Format.JSON, write, nodeKey, hash) }

            val accepted = write(client, port, Format.JSON, write, nodeKey, eTag(client, port, Format.JSON, nodeKey))
            assertEquals(if (write == Write.DELETE) 204 else 200, accepted.statusCode(), accepted.bodyAsString())
            assertEquals(2, snapshot(Format.JSON).first)
        }
    }

    @ParameterizedTest
    @EnumSource(Format::class)
    fun aValueThatIsNotADecimalLongIsRefusedWithTheAcceptedForm(format: Format) = runBlocking {
        withResource(format) { client, port ->
            val nodeKey = firstChildKey(client, port, format)
            val eTag = eTag(client, port, format, nodeKey)
            val malformed = listOf("", "\"\"", "abc", "1.5", "0x1f", "$eTag,$eTag", "W/\"$eTag\"", "9223372036854775808")
            for (write in Write.entries) {
                for (value in malformed) {
                    assertRefusedWithForm(format, "$write '$value'") { write(client, port, format, write, nodeKey, value) }
                }
            }
        }
    }

    private suspend fun assertRefusedWithForm(
        format: Format, context: String, request: suspend () -> HttpResponse<Buffer>
    ) {
        val before = snapshot(format)
        val response = request()
        assertEquals(400, response.statusCode(), "$context: ${response.bodyAsString()}")
        val body = response.bodyAsJsonObject()!!
        assertEquals(400, body.getInteger("statusCode"), context)
        val message = body.getString("message")
        for (part in listOf("If-Match", "decimal", "ETag response header")) {
            assertTrue(message.contains(part), "$context: the message must contain '$part': $message")
        }
        assertEquals(before, snapshot(format), "$context: a refused write must not change the resource")
    }

    private fun snapshot(format: Format) = DescendantCountRestSupport.snapshot(directory, format.isXml, "db", "res")

    private suspend fun write(
        client: WebClient, port: Int, format: Format, write: Write, nodeKey: Long, ifMatch: String
    ): HttpResponse<Buffer> = when (write) {
        Write.DELETE -> client.delete(port, HOST, "$RESOURCE?nodeId=$nodeKey").putHeader("Accept", format.contentType)
            .putHeader("If-Match", ifMatch).send().coAwait()

        Write.UPDATE -> client.post(port, HOST, "$RESOURCE?nodeId=$nodeKey&insert=asFirstChild")
            .putHeader("Content-Type", format.contentType).putHeader("If-Match", ifMatch)
            .sendBuffer(Buffer.buffer(format.fragment)).coAwait()
    }

    private suspend fun eTag(client: WebClient, port: Int, format: Format, nodeKey: Long): String {
        val response = client.head(port, HOST, "$RESOURCE?nodeId=$nodeKey").putHeader("Accept", format.contentType)
            .send().coAwait()
        assertEquals(200, response.statusCode())
        return requireNotNull(response.getHeader("ETag"))
    }

    /** A container that is neither the document root nor its only child. */
    private suspend fun firstChildKey(client: WebClient, port: Int, format: Format): Long {
        if (format == Format.JSON) return metadataHashes(client, port).keys.sorted()[1]
        val body = client.get(port, HOST, RESOURCE).putHeader("Accept", format.contentType).send().coAwait().bodyAsString()!!
        return requireNotNull(Regex("""<first rest:id="(\d+)"""").find(body)) { body }.groupValues[1].toLong()
    }

    private suspend fun metadataHashes(client: WebClient, port: Int): Map<Long, String> {
        val response = client.get(port, HOST, "$RESOURCE?withMetaData=true").putHeader("Accept", "application/json")
            .send().coAwait()
        assertEquals(200, response.statusCode(), response.bodyAsString())
        val hashes = HashMap<Long, String>()
        fun collect(value: Any?) {
            when (value) {
                is JsonArray -> value.forEach(::collect)
                is JsonObject -> {
                    value.getJsonObject("metadata").let { hashes[it.getLong("nodeKey")] = it.getString("hash") }
                    collect(value.getValue("value"))
                }
            }
        }
        collect(response.bodyAsJsonObject())
        return hashes
    }

    private fun pattern(schema: Map<*, *>, vararg path: String): Regex =
        Regex(DescendantCountRestSupport.objectAt(schema, "components", *path)["pattern"] as String)

    private suspend fun withResource(format: Format, block: suspend (WebClient, Int) -> Unit) =
        OfflineRestServer.withHttp(directory) { client, port ->
            val created = client.put(port, HOST, "$RESOURCE?hashType=ROLLING").putHeader("Content-Type", format.contentType)
                .sendBuffer(Buffer.buffer(format.document)).coAwait()
            assertEquals(201, created.statusCode(), created.bodyAsString())
            block(client, port)
        }

    private companion object {
        const val HOST = "127.0.0.1"
        const val RESOURCE = "/db/res"
    }
}
