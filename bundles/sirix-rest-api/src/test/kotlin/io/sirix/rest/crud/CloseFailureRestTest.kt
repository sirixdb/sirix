package io.sirix.rest.crud

import io.sirix.access.DatabaseConfiguration
import io.sirix.access.Databases
import io.sirix.access.ResourceConfiguration
import io.sirix.io.StorageType
import io.sirix.io.fault.FaultInjectingStorage
import io.sirix.io.fault.FaultInjectingWriter.Point
import io.sirix.service.json.shredder.JsonShredder
import io.sirix.service.xml.shredder.XmlShredder
import io.sirix.spec.Verifies
import io.vertx.core.buffer.Buffer
import io.vertx.core.http.HttpMethod
import io.vertx.core.json.JsonObject
import io.vertx.ext.web.client.HttpResponse
import io.vertx.ext.web.client.WebClient
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.api.parallel.Isolated
import java.nio.file.Files
import java.nio.file.Path

/**
 * TXN-307 through the HTTP routes: the commit of a request succeeds and the close of its write
 * transaction fails. The request is answered as a success, with the token of the stored revision, so
 * that no client sends the same content a second time.
 */
@Tag("offline")
@Isolated
@Verifies("TXN-307")
class CloseFailureRestTest {
    @TempDir
    lateinit var directory: Path

    /**
     * One request: what is sent, the status of its success, and how many writers of the resource come
     * before the one its close meets: a revert and a commit each go on with a new one.
     */
    private class Write(
        val method: HttpMethod, val path: String, val body: String, val database: String = "json",
        val contentType: String = "application/json", val accept: String = contentType, val status: Int = 200,
        val answersToken: Boolean = true, val writersBefore: Int = 1
    )

    private val writes = listOf(
        Write(HttpMethod.POST, "/json/RESOURCE?nodeId=1&insert=asFirstChild", "[1]"),
        Write(
            HttpMethod.POST, "/xml/RESOURCE?nodeId=1&insert=asFirstChild", "<b/>", "xml", "application/xml"
        ),
        Write(HttpMethod.DELETE, "/json/RESOURCE?nodeId=2", "", status = 204),
        Write(HttpMethod.POST, "/json/RESOURCE/revert", "{\"targetRevision\":1}", status = 201, writersBefore = 2),
        Write(
            HttpMethod.POST, "/", query("jn:import('json','RESOURCE','[0,1]')"), answersToken = false
        ),
        Write(
            HttpMethod.POST, "/", query("xn:import('xml','RESOURCE','<a><b/></a>')"), "xml",
            accept = "application/xml", answersToken = false
        )
    )

    @BeforeEach
    fun installFaults() {
        FaultInjectingStorage.install(directory.toRealPath())
        val root = Files.createDirectories(directory.resolve("sirix-data"))
        Databases.createJsonDatabase(DatabaseConfiguration(root.resolve("json")))
        Databases.createXmlDatabase(DatabaseConfiguration(root.resolve("xml")))
    }

    @AfterEach
    fun removeFaults() {
        FaultInjectingStorage.uninstall()
    }

    @Test
    fun aRequestWhoseCloseFailsIsAnsweredWithTheStoredRevision() = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            writes.forEachIndexed { index, write ->
                for (point in arrayOf(Point.BEFORE_CLOSE, Point.AFTER_CLOSE)) {
                    val resource = "doc-$index-$point"
                    create(write.database, resource)
                    FaultInjectingStorage.failInCloseAfterCommitOf(resource, point, write.writersBefore)

                    val response = send(client, port, write, resource)

                    val request = "${write.method} ${write.path} at $point"
                    assertTrue(FaultInjectingStorage.hasFailedInWriter(), "$request never closed its writer")
                    assertEquals(write.status, response.statusCode(), "$request: ${response.bodyAsString()}")
                    assertEquals(2, newestRevision(write.database, resource), request)
                    if (write.answersToken) {
                        val head = client.head(port, "127.0.0.1", "/${write.database}/$resource")
                            .putHeader("accept", write.contentType).send().coAwait()
                        assertEquals(head.getHeader("ETag"), response.getHeader("ETag"), request)
                    }
                }
            }
        }
    }

    private fun query(query: String) = JsonObject().put("query", query).encode()

    private suspend fun send(client: WebClient, port: Int, write: Write, resource: String): HttpResponse<Buffer> =
        client.request(write.method, port, "127.0.0.1", write.path.replace("RESOURCE", resource))
            .putHeader("content-type", write.contentType)
            .putHeader("accept", write.accept)
            .sendBuffer(Buffer.buffer(write.body.replace("RESOURCE", resource))).coAwait()

    private fun create(database: String, resource: String) {
        val configuration = ResourceConfiguration.newBuilder(resource).storageType(StorageType.FILE_CHANNEL).build()
        val path = directory.resolve("sirix-data").resolve(database)
        if (database == "json") {
            Databases.openJsonDatabase(path).use {
                it.createResource(configuration)
                it.beginResourceSession(resource).use { session ->
                    session.beginNodeTrx().use { wtx ->
                        wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[0]"))
                    }
                }
            }
        } else {
            Databases.openXmlDatabase(path).use {
                it.createResource(configuration)
                it.beginResourceSession(resource).use { session ->
                    session.beginNodeTrx().use { wtx ->
                        wtx.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<a/>"))
                    }
                }
            }
        }
    }

    private fun newestRevision(database: String, resource: String): Int {
        val path = directory.resolve("sirix-data").resolve(database)
        return if (database == "json") {
            Databases.openJsonDatabase(path).use {
                it.beginResourceSession(resource).use { session -> session.mostRecentRevisionNumber }
            }
        } else {
            Databases.openXmlDatabase(path).use {
                it.beginResourceSession(resource).use { session -> session.mostRecentRevisionNumber }
            }
        }
    }
}
