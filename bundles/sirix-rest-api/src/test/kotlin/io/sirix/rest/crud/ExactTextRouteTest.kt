package io.sirix.rest.crud

import com.google.gson.JsonParser
import io.sirix.spec.Verifies
import io.vertx.core.buffer.Buffer
import io.vertx.core.json.JsonObject
import io.vertx.ext.web.client.HttpResponse
import io.vertx.ext.web.client.WebClient
import io.vertx.ext.web.multipart.MultipartForm
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.api.parallel.Isolated
import java.nio.file.Files
import java.nio.file.Path

/**
 * TXN-921 over HTTP: a request stores exactly the text it holds, or answers 400 with the place of the text that cannot
 * be stored and changes nothing.
 */
@Tag("offline")
@Timeout(300)
@Isolated
class ExactTextRouteTest {
    @TempDir
    lateinit var directory: Path

    private companion object {
        const val DOCUMENT = "[{\"\":1,\"Aa\":2,\"BB\":3,\"a?\":\"?\",\"é日😀\":\"\\u0000\\u001f\\u2028\\\"\\\\\"}," +
            "1E+400,0.10,1.5E-7,12345678901234567890123456789012345678901234567890]"

        /** The same text as [DOCUMENT] with half a pair, once in a value and once in a name. */
        val HALVES = listOf("[1,{\"a\":\"ab\\ud800\"}]", "[1,{\"ab\\ud800\":2}]", "[1,{\"ab\\ud800\":{\"c\":[]}}]")

        /** No JSON, or more than one document: a bare word, a number and a literal in a wrong form, cut off, trailing, blank. */
        val NOT_JSON = listOf(
            "foobar", "NaN", "01", "'a'", "[1,{]", "[1", "{\"a\":", "\"a", "[2] x", "[2][3]", "{\"a\":1}{\"b\":2}", "44 x", "\"a\" \"b\"", " "
        )

        val NOT_UTF8: Buffer = Buffer.buffer().appendString("[\"ab").appendByte(0xE9.toByte()).appendString("\"]")
    }

    private class Server(private val client: WebClient, private val port: Int) {
        suspend fun put(resource: String, body: Buffer): HttpResponse<Buffer> =
            client.put(port, "localhost", "/db/$resource").putHeader("Content-Type", "application/json")
                .putHeader("Accept", "application/json").sendBuffer(body).coAwait()

        suspend fun insert(
            body: Buffer, target: String = "nodeId=1&insert=asFirstChild", resource: String = "data"
        ): HttpResponse<Buffer> =
            client.post(port, "localhost", "/db/$resource?$target").putHeader("Content-Type", "application/json")
                .putHeader("Accept", "application/json").sendBuffer(body).coAwait()

        suspend fun upload(resource: String, body: Buffer): HttpResponse<Buffer> =
            client.post(port, "localhost", "/db").sendMultipartForm(
                MultipartForm.create().binaryFileUpload("file", resource, body, "application/json")
            ).coAwait()

        suspend fun get(resource: String): HttpResponse<Buffer> =
            client.get(port, "localhost", "/db/$resource").putHeader("Accept", "application/json").send().coAwait()

        suspend fun query(text: String): HttpResponse<Buffer> =
            client.post(port, "localhost", "/").putHeader("Content-Type", "application/json")
                .putHeader("Accept", "application/json").sendJsonObject(JsonObject().put("query", text)).coAwait()
    }

    private fun withServer(block: suspend Server.() -> Unit) = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port -> Server(client, port).block() }
    }

    private fun assertSame(expected: String, response: HttpResponse<Buffer>) {
        assertEquals(200, response.statusCode(), response.bodyAsString())
        assertEquals(JsonParser.parseString(expected), JsonParser.parseString(response.bodyAsString()))
        // Equal numbers can be written differently; the signs of zero and trailing zeros show only in the text.
        assertEquals(JsonParser.parseString(expected).toString(), JsonParser.parseString(response.bodyAsString()).toString())
    }

    /** The parser refuses half a pair in a name itself, with the place in the body instead of the one in the text. */
    private fun assertHalfRefused(response: HttpResponse<Buffer>) {
        assertEquals(400, response.statusCode(), response.bodyAsString())
        val message = response.bodyAsJsonObject()!!.getString("message")
        assertTrue("U+D800 at index 2" in message || "surrogate" in message && "column:" in message, message)
    }

    private fun assertRefused(response: HttpResponse<Buffer>, place: String) {
        assertEquals(400, response.statusCode(), response.bodyAsString())
        assertTrue(response.bodyAsJsonObject()!!.getString("message").contains(place), response.bodyAsString())
    }

    /** A refused creation leaves no resource. */
    private fun assertAbsent(resource: String) =
        assertFalse(Files.exists(directory.resolve("sirix-data/db/resources/$resource")), resource)

    @Test
    @Verifies("TXN-921")
    fun aDocumentComesBackAsItWasSent() = withServer {
        assertEquals(201, put("data", Buffer.buffer(DOCUMENT)).statusCode())
        assertSame(DOCUMENT, get("data"))
        assertEquals(201, upload("uploaded", Buffer.buffer(DOCUMENT)).statusCode())
        assertSame(DOCUMENT, get("uploaded"))
        assertEquals(200, insert(Buffer.buffer(DOCUMENT)).statusCode())
        assertSame("[" + DOCUMENT + "," + DOCUMENT.substring(1), get("data"))
    }

    @Test
    @Verifies("TXN-921")
    fun halfASurrogatePairIsRefusedOnEveryRoute() = withServer {
        assertEquals(201, put("data", Buffer.buffer("[1]")).statusCode())
        for (half in HALVES) {
            assertHalfRefused(put("new", Buffer.buffer(half)))
            assertAbsent("new")
            assertRefused(upload("uploaded", Buffer.buffer(half)), "U+D800 at index 2")
            assertAbsent("uploaded")
            assertRefused(insert(Buffer.buffer(half)), "U+D800 at index 2")
            assertSame("[1]", get("data"))
        }
        assertRefused(insert(Buffer.buffer("\"ab\\udc00\"")), "U+DC00 at index 2")
        for (update in listOf("append json \"ab\ud800\" into \$d", "append json {\"ab\ud800\":1} into \$d")) {
            assertRefused(query("let \$d := jn:doc('db','data') return $update"), "U+D800 at index 2")
        }
        assertSame("[1]", get("data"))
        assertEquals(200, insert(Buffer.buffer("[2]")).statusCode())
        assertSame("[[2],1]", get("data"))
    }

    @Test
    @Verifies("TXN-921")
    fun aBodyThatIsNotUtf8OrNotJsonIsRefusedOnEveryRoute() = withServer {
        assertEquals(201, put("data", Buffer.buffer("[1]")).statusCode())
        assertTrue(put("new", NOT_UTF8).statusCode() >= 400)
        assertAbsent("new")
        assertTrue(upload("uploaded", NOT_UTF8).statusCode() >= 400)
        assertAbsent("uploaded")
        assertRefused(insert(NOT_UTF8), "not UTF-8")
        assertRefused(put("new", Buffer.buffer("[1,{]")), "is not JSON")
        assertAbsent("new")
        assertSame("[1]", get("data"))
    }

    @Test
    @Verifies("TXN-921")
    fun anUpdateWhoseBodyIsNotOneJsonDocumentIsRefusedAndChangesNothing() = withServer {
        assertEquals(201, put("data", Buffer.buffer("[1]")).statusCode())
        val modes = listOf("nodeId=1&insert=asFirstChild", "nodeId=2&insert=asLeftSibling", "nodeId=2&insert=asRightSibling")
        val accepted = NOT_JSON.flatMap { body ->
            modes.map { mode ->
                val response = insert(Buffer.buffer(body), mode)
                "$body with $mode: ${response.statusCode()} ${response.bodyAsString()}, then ${get("data").bodyAsString()}"
            }
        }.filterNot { it.contains(": 400 ") && it.contains("is not JSON") && it.endsWith("then [1]") }
        assertEquals("", accepted.joinToString("\n"))
        assertRefused(insert(Buffer.buffer()), "has no body")
        assertSame("[1]", get("data"))
        // The refused calls published no revision: the next one is the second.
        val inserted = insert(Buffer.buffer("\"foobar\""))
        assertEquals(200, inserted.statusCode())
        assertTrue(inserted.getHeader("ETag")!!.trim('"').endsWith(".2"), inserted.getHeader("ETag"))
        assertSame("[\"foobar\",1]", get("data"))
    }

    @Test
    @Verifies("TXN-921")
    fun aScalarOfEveryKindIsInsertedWhereItWasAskedFor() = withServer {
        for ((number, scalar) in listOf("\"a b\"", "\"\"", "0.10", "-7", "1E+400", "true", "false", "null").withIndex()) {
            val resource = "data$number"
            assertEquals(201, put(resource, Buffer.buffer("[1,2]")).statusCode())
            // Node 1 is the array, 2 and 3 are its values.
            assertEquals(200, insert(Buffer.buffer(scalar), "nodeId=1&insert=asFirstChild", resource).statusCode())
            assertSame("[$scalar,1,2]", get(resource))
            assertEquals(200, insert(Buffer.buffer(scalar), "nodeId=3&insert=asLeftSibling", resource).statusCode())
            assertSame("[$scalar,1,$scalar,2]", get(resource))
            assertEquals(200, insert(Buffer.buffer(" $scalar\n"), "nodeId=3&insert=asRightSibling", resource).statusCode())
            assertSame("[$scalar,1,$scalar,2,$scalar]", get(resource))
        }
    }
}
