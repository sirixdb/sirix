package io.sirix.rest.crud

import ch.qos.logback.classic.Logger
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.classic.spi.IThrowableProxy
import ch.qos.logback.core.read.ListAppender
import io.sirix.access.Databases
import io.sirix.rest.SirixVerticle
import io.vertx.core.buffer.Buffer
import io.vertx.core.http.HttpMethod
import io.vertx.ext.web.client.HttpResponse
import io.vertx.ext.web.client.WebClient
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertAll
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.function.Executable
import org.junit.jupiter.api.io.TempDir
import org.slf4j.LoggerFactory
import java.nio.file.Files
import java.nio.file.Path

/**
 * REST-203: a resource is read in the format it stores unless `Accept` names only the other one.
 * Every request goes through the real routes, as the web GUI's do.
 */
@Tag("offline")
@Timeout(300)
class GetHandlerFormatTest {
    @TempDir
    lateinit var directory: Path

    private companion object {
        const val XML = "application/xml"
        const val JSON = "application/json"

        /** `Accept` values that admit both formats: fetch, no header, axios, a browser, and neither format named. */
        val OPEN = listOf("*/*", null, "$JSON, text/plain, */*", "text/html,$XML;q=0.9,*/*;q=0.8", "application/*",
            "$XML, $JSON", "text/html")
    }

    @Test
    @DisplayName("The explorer's tree request on an XML resource returns the XML metadata response")
    fun explorerRequestOnAnXmlResource() = withResources { client, port ->
        val response = client.read(
            port, "/xml-db/res?withMetaData=nodeKeyAndChildCount&maxLevel=4&maxChildren=50", "*/*"
        )
        assertEquals(200, response.statusCode(), response.bodyAsString())
        assertEquals(XML, response.getHeader("Content-Type"))
        assertEquals(
            """
            <rest:sequence xmlns:rest="https://sirix.io/rest">
              <rest:item>
                <book rest:id="1" lang="fr">
                  <title rest:id="3">Time travel</title>
                </book>
              </rest:item>
            </rest:sequence>
            """.trimIndent(),
            response.bodyAsString()
        )
    }

    @Test
    @DisplayName("An Accept that admits the stored format reads the resource in that format")
    fun theStoredFormatAnswersAnOpenAccept() = withResources { client, port ->
        val checks = mutableListOf<Executable>()
        for (accept in OPEN + XML) {
            for (parameters in listOf("", "?withMetaData=all", "?maxLevel=4", "?maxChildren=50", "?query=1")) {
                val response = client.read(port, "/xml-db/res$parameters", accept)
                checks.add { assertFormat(XML, response, "XML resource, Accept $accept, $parameters") }
            }
        }
        for (accept in OPEN + JSON) {
            for (parameters in listOf("", "?withMetaData=all", "?maxLevel=4", "?maxChildren=50", "?query=1")) {
                val response = client.read(port, "/json-db/res$parameters", accept)
                checks.add { assertFormat(JSON, response, "JSON resource, Accept $accept, $parameters") }
            }
        }
        assertAll(checks)
    }

    @Test
    @DisplayName("An Accept that names only the other format is not answered in the stored one, and the cause is logged")
    fun onlyTheOtherFormatIsNotServed() = withResources { client, port ->
        for ((path, accept, cause) in listOf(
            Triple("/xml-db/res", JSON, "has type XML; requested JSON"),
            Triple("/json-db/res", XML, "has type JSON; requested XML")
        )) {
            val failure = loggedFailure { assertEquals(500, client.read(port, path, accept).statusCode()) }
            assertTrue(failure.message.contains(cause), failure.message)
        }
    }

    @Test
    @DisplayName("A failed lookup of the stored format is logged with its cause")
    fun aFailedFormatLookupIsLoggedWithItsCause() = withResources { client, port ->
        val settings = DescendantCountRestSupport.database(directory, "xml-db").resolve("dbsetting.obj")
        Files.writeString(settings, "{")
        val expected = assertThrows(RuntimeException::class.java) { Databases.getDatabaseType(settings.parent) }
        for (method in listOf(HttpMethod.GET, HttpMethod.HEAD)) {
            val failure = loggedFailure {
                val response = client.request(method, port, "localhost", "/xml-db/res").putHeader("Accept", "*/*").send().coAwait()
                assertEquals(500, response.statusCode(), "$method")
            }
            assertEquals(expected.javaClass.name, failure.className, "$method")
        }
    }

    @Test
    @DisplayName("A database name that is not allowed is refused before anything is read under it")
    fun anInvalidDatabaseNameIsRefusedBeforeTheFormatLookup() = withResources { client, port ->
        // Reading the type of these would fail with a 500.
        for ((name, encoded) in listOf("a..b" to "a..b", "a\\b" to "a%5Cb")) {
            val invalid = DescendantCountRestSupport.database(directory, "xml-db").resolveSibling(name)
            DescendantCountRestSupport.database(directory, "xml-db").toFile().copyRecursively(invalid.toFile())
            Files.writeString(invalid.resolve("dbsetting.obj"), "{")
            for (method in listOf(HttpMethod.GET, HttpMethod.HEAD)) {
                val response = client.request(method, port, "localhost", "/$encoded/res").putHeader("Accept", "*/*").send().coAwait()
                assertEquals(400, response.statusCode(), "$method $name")
            }
        }
    }

    /** The one throwable the failure handler logs while [request] runs. */
    private suspend fun loggedFailure(request: suspend () -> Unit): IThrowableProxy {
        val logger = LoggerFactory.getLogger(SirixVerticle::class.java) as Logger
        val appender = ListAppender<ILoggingEvent>().apply { start() }
        logger.addAppender(appender)
        try {
            request()
        } finally {
            logger.detachAppender(appender)
        }
        return appender.list.mapNotNull { it.throwableProxy }.single()
    }

    private fun assertFormat(format: String, response: HttpResponse<Buffer>, what: String) {
        assertEquals(200, response.statusCode(), "$what: ${response.bodyAsString()}")
        assertEquals(format, response.getHeader("Content-Type")?.substringBefore(';'), what)
    }

    private suspend fun WebClient.read(port: Int, path: String, accept: String?): HttpResponse<Buffer> {
        val request = get(port, "127.0.0.1", path)
        if (accept != null) request.putHeader("accept", accept)
        return request.send().coAwait()
    }

    private fun withResources(block: suspend (WebClient, Int) -> Unit): Unit = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            for ((path, format, document) in listOf(
                Triple("/xml-db/res", XML, """<book lang="fr"><title>Time travel</title></book>"""),
                Triple("/json-db/res", JSON, """{"title":"Time travel"}""")
            )) {
                val created = client.put(port, "127.0.0.1", path).putHeader("content-type", format)
                    .sendBuffer(Buffer.buffer(document)).coAwait()
                assertEquals(201, created.statusCode(), created.bodyAsString())
            }
            block(client, port)
        }
    }
}
