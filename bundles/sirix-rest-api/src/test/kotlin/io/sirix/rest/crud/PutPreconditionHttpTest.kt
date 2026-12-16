package io.sirix.rest.crud

import io.sirix.access.Databases
import io.sirix.api.json.JsonResourceSession
import io.sirix.api.xml.XmlResourceSession
import io.sirix.service.json.serialize.JsonSerializer
import io.sirix.service.xml.serialize.XmlSerializer
import io.vertx.core.buffer.Buffer
import io.vertx.ext.web.client.HttpResponse
import io.vertx.ext.web.client.WebClient
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import io.vertx.kotlin.coroutines.coAwait
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import org.junit.jupiter.params.provider.ValueSource
import java.io.ByteArrayOutputStream
import java.nio.file.Path
import java.nio.file.Files
import java.net.Socket

/**
 * REST-217 over the HTTP route (spec/REST-api.md#rest-217--resource-create-or-replace-preconditions):
 * PUT creates with 201 and replaces with 200, `If-None-Match: *` makes it create-only and
 * `If-Match: *` replace-only — each answered 412 with the resource left exactly as it was — any
 * other precondition value is a client error, and the legacy request `ETag` header is not read.
 *
 * <p>
 * The `ETag` a successful response carries is still the node hash of REST-205's retired form; the
 * token form arrives with FMT-209. This suite asserts that a token-valued `If-Match` is refused
 * with 400 until then, which is the interim REST-217's Gap note documents.
 * </p>
 */
@Tag("offline")
@Timeout(120)
class PutPreconditionHttpTest {
    @TempDir
    lateinit var directory: Path

    private val jsonBody = "{\"v\":1}"

    private val xmlBody = "<v>1</v>"

    private val jsonReplacement = "{\"v\":2}"

    private val xmlReplacement = "<v>2</v>"

    /** No precondition: the first PUT creates (201), the second replaces (200). */
    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    fun plainPutCreatesThenReplaces(xml: Boolean) = runBlocking {
        withHttp { client, port ->
            assertEquals(201, put(client, port, xml, body(xml)).statusCode())
            assertEquals(200, put(client, port, xml, replacement(xml)).statusCode())
            assertPersisted(xml, replacement(xml), revisions = 1)
        }
    }

    /** `If-None-Match: *` creates a free name and is refused on an existing resource. */
    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    fun createOnlyCreatesOnceAndIsRefusedAfterwards(xml: Boolean) = runBlocking {
        withHttp { client, port ->
            assertEquals(201, put(client, port, xml, body(xml), "If-None-Match" to "*").statusCode())
            val refused = put(client, port, xml, replacement(xml), "If-None-Match" to "*")
            assertEquals(412, refused.statusCode(), refused.bodyAsString())
            assertTrue(refused.bodyAsString()!!.contains("If-None-Match"), refused.bodyAsString())
            assertPersisted(xml, body(xml), revisions = 1)
        }
    }

    /** `If-Match: *` replaces an existing resource and is refused on an absent one. */
    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    fun replaceOnlyNeedsTheResourceToExist(xml: Boolean) = runBlocking {
        withHttp { client, port ->
            val refused = put(client, port, xml, body(xml), "If-Match" to "*")
            assertEquals(412, refused.statusCode(), refused.bodyAsString())
            assertAbsent()

            assertEquals(201, put(client, port, xml, body(xml)).statusCode())
            assertEquals(200, put(client, port, xml, replacement(xml), "If-Match" to "*").statusCode())
            assertPersisted(xml, replacement(xml), revisions = 1)
        }
    }

    /** Both headers: `If-None-Match` decides first, so an existing resource is refused (RFC 9110). */
    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    fun createOnlyDecidesBeforeReplaceOnly(xml: Boolean) = runBlocking {
        withHttp { client, port ->
            assertEquals(201, put(client, port, xml, body(xml)).statusCode())
            val refused =
                put(client, port, xml, replacement(xml), "If-None-Match" to "*", "If-Match" to "*")
            assertEquals(412, refused.statusCode(), refused.bodyAsString())
            assertTrue(refused.bodyAsString()!!.contains("If-None-Match"), refused.bodyAsString())
            assertPersisted(xml, body(xml), revisions = 1)
        }
    }

    /**
     * Every precondition value this route cannot evaluate is a client error, including a
     * conditional-write token: the server issues none yet (REST-204 depends on FMT-209), so a
     * client must not be told its token was honoured.
     */
    @ParameterizedTest
    @CsvSource(
        "If-Match,\"0123456789abcdef.3\"",
        "If-Match,0123456789abcdef.3",
        "If-Match,W/\"*\"",
        "If-Match,\"*\"\\,\"other\"",
        "If-None-Match,\"an-entity-tag\"",
        "If-None-Match,W/\"*\""
    )
    fun aPreconditionThisRouteCannotEvaluateIsAClientError(header: String, value: String) = runBlocking {
        withHttp { client, port ->
            assertEquals(201, put(client, port, false, jsonBody).statusCode())
            val refused = put(client, port, false, jsonReplacement, header to value)
            assertEquals(400, refused.statusCode(), refused.bodyAsString())
            assertPersisted(false, jsonBody, revisions = 1)
        }
    }

    /** The legacy request `ETag` header is not a precondition here, so the PUT goes through. */
    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    fun theLegacyETagRequestHeaderIsNotAPrecondition(xml: Boolean) = runBlocking {
        withHttp { client, port ->
            assertEquals(201, put(client, port, xml, body(xml), "ETag" to "\"12345\"").statusCode())
            assertEquals(200, put(client, port, xml, replacement(xml), "ETag" to "\"12345\"").statusCode())
            assertPersisted(xml, replacement(xml), revisions = 1)
        }
    }

    /**
     * A successful create or replace carries an entity tag for the published resource when the
     * resource is hashed. The value is still REST-205's retired node-hash form; the token form
     * arrives with FMT-209, and REST-205 then also covers unhashed resources.
     */
    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    fun aSuccessfulPutOnAHashedResourceCarriesAnEntityTag(xml: Boolean) = runBlocking {
        withHttp { client, port ->
            val created = put(client, port, xml, body(xml), query = "?hashType=ROLLING")
            assertEquals(201, created.statusCode())
            assertNotNull(created.getHeader("ETag"), "a created resource must identify its head")
            val replaced = put(client, port, xml, replacement(xml), query = "?hashType=ROLLING")
            assertEquals(200, replaced.statusCode())
            assertNotNull(replaced.getHeader("ETag"), "a replaced resource must identify its new head")
        }
    }

    private suspend fun put(
        client: WebClient,
        port: Int,
        xml: Boolean,
        content: String,
        vararg headers: Pair<String, String>,
        query: String = ""
    ): HttpResponse<Buffer> {
        val request = client.put(port, "127.0.0.1", "/auth/doc$query")
            .putHeader("content-type", if (xml) "application/xml" else "application/json")
        headers.forEach { (name, value) -> request.putHeader(name, value) }
        return request.sendBuffer(Buffer.buffer(content)).coAwait()
    }

    private fun body(xml: Boolean) = if (xml) xmlBody else jsonBody

    private fun replacement(xml: Boolean) = if (xml) xmlReplacement else jsonReplacement

    /** Read the resource back from disk, so a refused request is checked against what was stored. */
    private fun assertPersisted(xml: Boolean, content: String, revisions: Int) {
        val path = directory.resolve("sirix-data/auth")
        val database = if (xml) Databases.openXmlDatabase(path) else Databases.openJsonDatabase(path)
        database.use {
            assertEquals(setOf("doc"), it.listResources().map { resource -> resource.fileName.toString() }.toSet())
            it.beginResourceSession("doc").use { session ->
                assertEquals(revisions, session.mostRecentRevisionNumber)
                val output = ByteArrayOutputStream()
                if (session is XmlResourceSession) XmlSerializer.newBuilder(session, output).build().call()
                else JsonSerializer.newBuilder(session as JsonResourceSession, output).build().call()
                assertEquals(content, output.toString(Charsets.UTF_8))
            }
        }
    }

    private fun assertAbsent() {
        val path = directory.resolve("sirix-data/auth")
        assertFalse(Databases.existsDatabase(path), "a refused PUT must not create a database")
        assertFalse(Files.exists(path), "a refused PUT must not leave a database directory")
    }

    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    fun aRefusedPreconditionAnswersBeforeTheBodyArrives(xml: Boolean) = runBlocking {
        withHttp { _, port ->
            val status = withContext(Dispatchers.IO) {
                Socket("127.0.0.1", port).use { socket ->
                    socket.soTimeout = 10000
                    val headers = "PUT /auth/doc HTTP/1.1\r\nHost: localhost\r\n" +
                        "Content-Type: " + (if (xml) "application/xml" else "application/json") +
                        "\r\nContent-Length: 10000\r\nIf-Match: *\r\nConnection: close\r\n\r\n"
                    socket.getOutputStream().write(headers.toByteArray(Charsets.US_ASCII))
                    socket.getOutputStream().flush()
                    socket.getInputStream().bufferedReader(Charsets.US_ASCII).readLine()
                }
            }
            assertEquals("412", status.split(" ")[1], status)
            assertAbsent()
        }
    }

    private suspend fun withHttp(block: suspend (WebClient, Int) -> Unit) =
        OfflineRestServer.withHttp(directory, block)
}
