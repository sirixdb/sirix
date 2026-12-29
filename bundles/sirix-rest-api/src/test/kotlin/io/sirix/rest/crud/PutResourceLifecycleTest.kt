package io.sirix.rest.crud

import io.sirix.api.xml.XmlResourceSession
import io.sirix.api.json.JsonResourceSession
import io.vertx.core.buffer.Buffer
import io.sirix.access.DatabasesInternals
import io.sirix.access.Databases
import io.sirix.access.ValidTimeConfig
import io.sirix.query.json.BasicJsonDBStore
import io.sirix.query.node.BasicXmlDBStore
import io.brackit.query.node.parser.DocumentParser
import io.sirix.rest.SirixVerticle
import io.vertx.core.Handler
import io.vertx.core.http.HttpServer
import io.vertx.core.http.HttpServerRequest
import org.mockito.AdditionalAnswers
import io.vertx.core.http.HttpServerOptions
import org.mockito.Mockito
import io.vertx.ext.web.multipart.MultipartForm
import java.nio.file.Files
import io.sirix.service.json.serialize.JsonSerializer
import io.sirix.service.xml.serialize.XmlSerializer
import io.vertx.core.Promise
import io.vertx.core.Vertx
import io.vertx.core.json.JsonObject
import io.vertx.ext.web.client.WebClient
import io.vertx.ext.web.client.WebClientOptions
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import java.io.ByteArrayOutputStream
import java.nio.file.Path

/** REST-210: the actual streaming PUT handlers commit content and finish the HTTP response. */
@Tag("offline")
@Timeout(60)
class PutResourceLifecycleTest {
    @TempDir
    lateinit var directory: Path

    @ParameterizedTest
    @CsvSource("true,false", "true,true", "false,false", "false,true")
    fun putCreatesAndReplacesWithContentAndCompletesItsResponse(xml: Boolean, large: Boolean) = runBlocking {
        val initial = if (xml) "<original/>" else "{\"original\":true}"
        if (xml) BasicXmlDBStore.newBuilder().location(directory.resolve("sirix-data")).build().use {
            it.create("auth", "keep", DocumentParser(initial))
        } else BasicJsonDBStore.newBuilder().location(directory.resolve("sirix-data")).build().use {
            it.create("auth", "keep", initial)
        }
        val content = if (xml) {
            if (large) "<loaded>" + "<v/>".repeat(5100) + "</loaded>" else "<loaded>value</loaded>"
        } else {
            if (large) "[" + List(5100) { "1" }.joinToString(",") + "]" else "{\"loaded\":true}"
        }
        withHttp { client, port ->
            for (attempt in 1..2) {
                val validTime = if (xml) "" else "&validFromPath=from&validToPath=to"
                val response = client.put(port, "127.0.0.1", "/auth/doc?commitTimestamp=2024-01-01T00:00:00Z&useDeweyIDs=${!large}$validTime")
                    .putHeader("content-type", if (xml) "application/xml" else "application/json")
                    .sendBuffer(Buffer.buffer(content)).coAwait()
                // RFC 9110: the first PUT creates the resource (201), the second replaces it (200).
                assertEquals(if (attempt == 1) 201 else 200, response.statusCode(), response.bodyAsString())
                if (large) assertEquals(0, response.body()?.length() ?: 0)
                else {
                    val body = requireNotNull(response.bodyAsString())
                    assertFalse(body.isEmpty())
                    if (xml) assertTrue(body.contains("<loaded"))
                    else assertEquals(content, body)
                }
                assertNoRequestHandles()
                assertPersisted(xml, content, !large)
            }
        }
    }

    /** OpenAPI createResource 200/201: a max node key of 5000 is still a small echoed resource. */
    @ParameterizedTest
    @CsvSource("true,4999", "true,5000", "true,5001", "false,4999", "false,5000", "false,5001")
    fun putEchoesThroughTheAdvertisedNodeLimit(xml: Boolean, maxNodeKey: Int) = runBlocking {
        val content = if (xml) "<loaded>" + "<v/>".repeat(maxNodeKey - 1) + "</loaded>"
            else "[" + List(maxNodeKey - 1) { "1" }.joinToString(",") + "]"
        withHttp { client, port ->
            for (attempt in 1..2) {
                val response = client.put(port, "127.0.0.1", "/auth/doc")
                    .putHeader("content-type", if (xml) "application/xml" else "application/json")
                    .sendBuffer(Buffer.buffer(content)).coAwait()
                assertEquals(if (attempt == 1) 201 else 200, response.statusCode(), response.bodyAsString())
                assertEquals(maxNodeKey <= 5000, (response.body()?.length() ?: 0) > 0,
                    "OpenAPI includes max node key 5000 in the echoed response")
                val path = directory.resolve("sirix-data/auth")
                val database = if (xml) Databases.openXmlDatabase(path) else Databases.openJsonDatabase(path)
                database.use {
                    it.beginResourceSession("doc").use { session ->
                        session.beginNodeReadOnlyTrx().use { reader -> assertEquals(maxNodeKey.toLong(), reader.maxNodeKey) }
                    }
                }
            }
        }
    }

    @ParameterizedTest
    @CsvSource("true", "false")
    fun malformedPutDoesNotRetainItsNewResource(xml: Boolean) = runBlocking {
        withHttp { client, port ->
            val response = client.put(port, "127.0.0.1", "/auth/doc")
                .putHeader("content-type", if (xml) "application/xml" else "application/json")
                .sendBuffer(Buffer.buffer(if (xml) "<broken" else "{broken")).coAwait()
            assertTrue(response.statusCode() >= 400)
            assertNoRequestHandles()
            val path = directory.resolve("sirix-data/auth")
            val database = if (xml) Databases.openXmlDatabase(path) else Databases.openJsonDatabase(path)
            database.use { assertTrue(it.listResources().isEmpty(), "failed PUT must remove its partial resource") }
        }
    }

    /**
     * VER-201 rejects timestamps outside signed epoch microseconds; REST preserves that client error
     * and creates neither the resource nor its database (REST-223).
     */
    @ParameterizedTest
    @CsvSource("true", "false")
    fun anUnrecordableCommitTimestampRemainsAClientErrorAndCreatesNoTarget(xml: Boolean) = runBlocking {
        withHttp { client, port ->
            val response = client.put(port, "127.0.0.1", "/auth/doc?commitTimestamp=%2B300000-01-01T00:00:00Z")
                .putHeader("content-type", if (xml) "application/xml" else "application/json")
                .sendBuffer(Buffer.buffer(if (xml) "<loaded/>" else "{\"loaded\":true}")).coAwait()
            assertEquals(400, response.statusCode(), response.bodyAsString())
            assertFalse(Files.exists(directory.resolve("sirix-data/auth")), "a refused PUT must not create the database")
        }
    }

    /** All nodes are already staged when the end of the document fails the request. */
    @ParameterizedTest
    @CsvSource("true", "false")
    fun aFailureAfterTheWholeDocumentWasStreamedReleasesTheTarget(xml: Boolean) = runBlocking {
        withHttp { client, port ->
            val response = client.put(port, "127.0.0.1", "/auth/doc")
                .putHeader("content-type", if (xml) "application/xml" else "application/json")
                .sendBuffer(Buffer.buffer(if (xml) "<loaded><v/></load>" else "{\"loaded\":true}]")).coAwait()
            assertTrue(response.statusCode() >= 400, response.bodyAsString())
            assertNoRequestHandles()
            val path = directory.resolve("sirix-data/auth")
            val database = if (xml) Databases.openXmlDatabase(path) else Databases.openJsonDatabase(path)
            database.use { assertTrue(it.listResources().isEmpty(), "failed PUT must remove the partial target") }
        }
    }

    /** REST-210: database-scoped routes must not recreate a database holding committed history. */
    @ParameterizedTest
    @CsvSource("true", "false")
    fun databaseCreationAndUploadDispatchPreserveExistingHistory(xml: Boolean) = runBlocking {
        val content = if (xml) "<original/>" else "{\"original\":true}"
        if (xml) BasicXmlDBStore.newBuilder().location(directory.resolve("sirix-data")).build().use {
            it.create("auth", "keep", DocumentParser(content))
        } else BasicJsonDBStore.newBuilder().location(directory.resolve("sirix-data")).build().use {
            it.create("auth", "keep", content)
        }
        val contentType = if (xml) "application/xml" else "application/json"
        withHttp { client, port ->
            assertEquals(201, client.put(port, "127.0.0.1", "/auth").putHeader("content-type", contentType)
                .send().coAwait().statusCode())
            val upload = Files.writeString(directory.resolve("upload"), content)
            val form = MultipartForm.create().binaryFileUpload("file", "fresh", upload.toString(), contentType)
            assertEquals(201, client.post(port, "127.0.0.1", "/auth").sendMultipartForm(form).coAwait().statusCode())
        }
        val database = if (xml) Databases.openXmlDatabase(directory.resolve("sirix-data/auth"))
            else Databases.openJsonDatabase(directory.resolve("sirix-data/auth"))
        database.use {
            it.beginResourceSession("keep").use { session ->
                assertEquals(1, session.mostRecentRevisionNumber)
                val output = ByteArrayOutputStream()
                if (session is XmlResourceSession) XmlSerializer.newBuilder(session, output).build().call()
                else JsonSerializer.newBuilder(session as JsonResourceSession, output).build().call()
                assertEquals(content, output.toString(Charsets.UTF_8))
            }
        }
    }

    @ParameterizedTest
    @CsvSource("true", "false")
    fun replacementIgnoresCountCheckpointsAndPublishesTheWholeFirstRevision(xml: Boolean) = runBlocking {
        val contentType = if (xml) "application/xml" else "application/json"
        val original = if (xml) "<original/>" else "0"
        val content = if (xml) "<root><v>1</v><v>2</v><v>3</v></root>" else "[1,2,3]"
        withHttp { client, port ->
            val created = client.put(port, "127.0.0.1", "/auth/doc")
                .putHeader("content-type", contentType).sendBuffer(Buffer.buffer(original)).coAwait()
            assertEquals(201, created.statusCode(), created.bodyAsString())
            val replaced = client.put(port, "127.0.0.1", "/auth/doc?maxNodes=2")
                .putHeader("content-type", contentType).sendBuffer(Buffer.buffer(content)).coAwait()
            assertEquals(200, replaced.statusCode(), replaced.bodyAsString())
        }
        assertNoRequestHandles()
        val path = directory.resolve("sirix-data/auth")
        val database = if (xml) Databases.openXmlDatabase(path) else Databases.openJsonDatabase(path)
        database.use {
            assertEquals(listOf("doc"), it.listResources().map { resource -> resource.fileName.toString() })
            it.beginResourceSession("doc").use { session ->
                assertEquals(1, session.mostRecentRevisionNumber)
                assertEquals(1, session.history.size)
                val output = ByteArrayOutputStream()
                if (session is XmlResourceSession) XmlSerializer.newBuilder(session, output, 1).build().call()
                else JsonSerializer.newBuilder(session as JsonResourceSession, output, 1).build().call()
                assertEquals(content, output.toString(Charsets.UTF_8))
            }
        }
    }

    private fun assertNoRequestHandles() {
        // The documented public snapshot lists live user handles, not temporary deletion backends.
        val databasePath = directory.resolve("sirix-data/auth").toRealPath()
        assertTrue(DatabasesInternals.getOpenDatabases()[databasePath].isNullOrEmpty(),
            "completed PUT must release its request-owned database handle")
    }

    private fun assertPersisted(xml: Boolean, content: String, deweyIDs: Boolean) {
        val path = directory.resolve("sirix-data/auth")
        val database = if (xml) Databases.openXmlDatabase(path) else Databases.openJsonDatabase(path)
        database.use {
            assertEquals(setOf("keep", "doc"), it.listResources().map { path -> path.fileName.toString() }.toSet())
            it.beginResourceSession("doc").use { session ->
                assertEquals(1, session.mostRecentRevisionNumber, "replacement must restart history")
                assertEquals(deweyIDs, session.resourceConfig.areDeweyIDsStored,
                    "explicit resource options must survive creation and replacement")
                if (!xml) assertEquals(ValidTimeConfig.withPaths("from", "to"), session.resourceConfig.validTimeConfig)
                val output = ByteArrayOutputStream()
                if (session is XmlResourceSession) XmlSerializer.newBuilder(session, output).build().call()
                else JsonSerializer.newBuilder(session as JsonResourceSession, output).build().call()
                assertEquals(content, output.toString(Charsets.UTF_8))
            }
        }
    }

    /** The shared offline server: the real verticle on an ephemeral port, authentication off. */
    private suspend fun withHttp(block: suspend (WebClient, Int) -> Unit) =
        OfflineRestServer.withHttp(directory, block)
}
