package io.sirix.rest.crud.xml

import io.sirix.access.DatabaseConfiguration
import io.sirix.access.Databases
import io.sirix.rest.crud.DescendantCountRestSupport
import io.sirix.rest.crud.DescendantCountRestSupport.Route
import io.sirix.rest.crud.OfflineRestServer
import io.sirix.service.xml.content.XmlContent
import io.sirix.spec.Verifies
import io.vertx.core.buffer.Buffer
import io.vertx.core.json.JsonObject
import io.vertx.ext.web.client.WebClient
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.api.parallel.Isolated
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.EnumSource
import org.junit.jupiter.params.provider.ValueSource
import java.nio.file.Files
import java.nio.file.Path
import java.util.stream.Collectors

/** REST-227, with JAPI-318 and JAPI-319 for the documents that go through the server. */
@Tag("offline")
@Isolated
@Timeout(300)
class XmlContentRestTest {
    @TempDir
    lateinit var directory: Path

    companion object {
        private const val DB = "laws"
        private const val INDENTED = "<!-- a -->\n<p>\n  <b> x </b>\n  <q xml:space='preserve'> </q>\n</p>\n<?c d?>"
        private const val WITHOUT_INDENTATION = "<!-- a --><p><b> x </b><q xml:space='preserve'> </q></p><?c d?>"
        private const val XML = "application/xml"
        private const val START = "<rest:sequence xmlns:rest=\"https://sirix.io/rest\"><rest:item>"
        private const val END = "</rest:item></rest:sequence>"
    }

    @ParameterizedTest
    @EnumSource(Route::class)
    @Verifies("REST-227")
    @Verifies("JAPI-318")
    @Verifies("JAPI-319")
    fun aDocumentComesBackAsItWasGiven(route: Route) = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            for ((index, document) in XmlContent.documents().collect(Collectors.toList()).withIndex()) {
                val name = "doc$index"
                val created = DescendantCountRestSupport.create(client, port, directory, route, true, DB, name, "", document)
                assertTrue(created.statusCode() in 200..201, "$document: ${created.bodyAsString()}")
                assertEquals(XmlContent.of(document), stored(name), "stored: $document")
                if (route == Route.PUT_RESOURCE) {
                    assertEquals(XmlContent.of(document), XmlContent.of(withoutEnvelope(created.bodyAsString()!!)),
                        "echoed: $document")
                }
                assertEquals(XmlContent.of(document), XmlContent.of(read(client, port, name)), "read: $document")
                assertEquals(XmlContent.of(document), XmlContent.of(query(client, port, "xn:doc('$DB','$name')")),
                    "queried: $document")
            }
        }
    }

    /** What a client cannot have stored is its mistake to correct, so the answer is 400 with the reason. */
    @ParameterizedTest
    @EnumSource(Route::class)
    @Verifies("JAPI-320")
    fun aDocumentTypeThatIsNotSupportedIsRefusedByName(route: Route) = runBlocking {
        val secret = Files.writeString(directory.resolve("secret-of-the-server"), "treasure").toUri().toString()
        OfflineRestServer.withHttp(directory) { client, port ->
            for ((index, refused) in XmlContent.refusedDocuments(secret).withIndex()) {
                val answer = DescendantCountRestSupport.create(client, port, directory, route, true, DB, "doc$index",
                    "", refused.document)
                DescendantCountRestSupport.assertBadRequestNaming(answer, refused.document.take(200), refused.named)
                assertTrue(!answer.bodyAsString()!!.contains("treasure"), answer.bodyAsString())
                assertTrue(!Files.exists(directory.resolve(DB).resolve(DatabaseConfiguration.DatabasePaths.DATA.file)
                    .resolve("doc$index")), refused.document.take(200))
                val chosen = DescendantCountRestSupport.create(client, port, directory, route, true, DB, "doc$index",
                    "${XmlContent.OPTION}=true", refused.document)
                val loadable = refused.withoutDefinitions
                if (loadable == null) {
                    DescendantCountRestSupport.assertBadRequestNaming(chosen, refused.document.take(200), refused.stillNamed)
                } else {
                    assertTrue(chosen.statusCode() in 200..201, chosen.bodyAsString())
                    assertEquals(XmlContent.of(loadable), stored("doc$index"))
                }
            }
        }
    }

    /** Whatever the parser has against a document is told to the client that sent it. */
    @ParameterizedTest
    @ValueSource(strings = ["<r>", "<r a='1' a='2'/>", "\u0000", "<?xml version='1.0' encoding='UTF-8'?><r>\u00e4</r>"])
    @Verifies("REST-209")
    fun aDocumentThatIsNotWellFormedIsABadRequest(document: String) = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            val answer = client.put(port, "localhost", "/$DB/doc").putHeader("Content-Type", XML)
                .putHeader("Accept", XML).sendBuffer(Buffer.buffer(document.toByteArray(Charsets.ISO_8859_1))).coAwait()
            assertEquals(400, answer.statusCode(), answer.bodyAsString())
            assertTrue(answer.bodyAsJsonObject()!!.getString("message").length > 20, answer.bodyAsString())
        }
    }

    @Test
    @Verifies("JAPI-320")
    fun anInsertedPartIsReadByTheSameRules() = runBlocking {
        val secret = Files.writeString(directory.resolve("secret-of-the-server"), "treasure").toUri().toString()
        OfflineRestServer.withHttp(directory) { client, port ->
            val created = DescendantCountRestSupport.create(client, port, directory, Route.PUT_RESOURCE, true, DB, "doc",
                "", "<r/>")
            assertEquals(201, created.statusCode(), created.bodyAsString())
            for (refused in XmlContent.refusedDocuments(secret)) {
                val answer = client.post(port, "localhost", "/$DB/doc?nodeId=1&insert=asFirstChild")
                    .putHeader("Content-Type", XML).putHeader("Accept", XML).putHeader("If-Match", "*")
                    .sendBuffer(Buffer.buffer(refused.document)).coAwait()
                DescendantCountRestSupport.assertBadRequestNaming(answer, refused.document.take(200), refused.named)
                assertEquals(XmlContent.of("<r/>"), stored("doc"))
                if (refused.withoutDefinitions == null) {
                    val chosen = insert(client, port, "&${XmlContent.OPTION}=true", refused.document)
                    assertEquals(400, chosen.first, chosen.second)
                    assertTrue(chosen.second.contains(refused.stillNamed), chosen.second)
                    assertEquals(XmlContent.of("<r/>"), stored("doc"))
                }
            }
            for (value in listOf("TRUE", "", "1")) {
                val answer = insert(client, port, "&${XmlContent.OPTION}=$value", "<p/>")
                assertEquals(400, answer.first, answer.second)
                assertTrue(answer.second.contains(XmlContent.OPTION), answer.second)
            }
            val undecodable = client.post(port, "localhost",
                "/$DB/doc?nodeId=1&insert=asFirstChild&${XmlContent.OPTION}=true")
                .putHeader("Content-Type", XML).putHeader("Accept", XML).putHeader("If-Match", "*")
                .sendBuffer(Buffer.buffer("<!DOCTYPE q SYSTEM 'q'><q>\u00e4</q>".toByteArray(Charsets.ISO_8859_1))).coAwait()
            assertEquals(400, undecodable.statusCode(), undecodable.bodyAsString())
            val named = "<!DOCTYPE q SYSTEM '$secret'><q> </q>"
            assertEquals(400, insert(client, port, "&${XmlContent.OPTION}=false", named).first)
            assertEquals(200, insert(client, port, "&${XmlContent.OPTION}=true", named).first)
            assertEquals(XmlContent.of("<r><q> </q></r>"), stored("doc"))
            val updated = client.post(port, "localhost", "/$DB/doc?nodeId=1&insert=asFirstChild")
                .putHeader("Content-Type", XML).putHeader("Accept", XML).putHeader("If-Match", "*")
                .sendBuffer(Buffer.buffer(XmlContent.DECLARED)).coAwait()
            assertEquals(200, updated.statusCode(), updated.bodyAsString())
            assertEquals(listOf("element r {} [] []") + XmlContent.DECLARED_ITEMS + XmlContent.of("<q> </q>") + "end", stored("doc"))
        }
    }

    @ParameterizedTest
    @EnumSource(Route::class)
    @Verifies("REST-227")
    fun theParameterLeavesOutTextOfWhiteSpaceOnly(route: Route) = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            for ((name, query, expected) in listOf(
                Triple("dropped", "dropWhitespaceOnlyText=true", WITHOUT_INDENTATION),
                Triple("kept", "dropWhitespaceOnlyText=false", INDENTED),
                Triple("default", "", INDENTED)
            )) {
                val created = DescendantCountRestSupport.create(client, port, directory, route, true, DB, name, query, INDENTED)
                assertTrue(created.statusCode() in 200..201, created.bodyAsString())
                assertEquals(XmlContent.of(expected), stored(name), name)
            }
            val declared = DescendantCountRestSupport.create(client, port, directory, route, true, DB, "declared",
                "dropWhitespaceOnlyText=true", XmlContent.DECLARED)
            assertTrue(declared.statusCode() in 200..201, declared.bodyAsString())
            assertEquals(XmlContent.DECLARED_ITEMS_WITHOUT_WHITE_SPACE, stored("declared"))
        }
    }

    @ParameterizedTest
    @EnumSource(Route::class)
    @Verifies("REST-227")
    fun anotherValueIsRefusedBeforeAnythingIsCreated(route: Route) = runBlocking {
        for (xml in listOf(true, false)) {
            for (value in listOf("TRUE", "1", "", "yes")) {
                val uploads = DescendantCountRestSupport.uploadEntries()
                DescendantCountRestSupport.withHttp(directory) { client, port ->
                    val refused = DescendantCountRestSupport.create(client, port, directory, route, xml, DB, "doc",
                        "dropWhitespaceOnlyText=$value", if (xml) INDENTED else "[1]")
                    DescendantCountRestSupport.assertBadRequestNaming(refused, "'$value' xml=$xml", "dropWhitespaceOnlyText")
                    val other = DescendantCountRestSupport.create(client, port, directory, route, xml, DB, "doc",
                        "${XmlContent.OPTION}=$value", if (xml) INDENTED else "[1]")
                    DescendantCountRestSupport.assertBadRequestNaming(other, "'$value' xml=$xml", XmlContent.OPTION)
                }
                DescendantCountRestSupport.assertNothingCreated(directory, DB, uploads, "'$value' xml=$xml")
            }
        }
    }

    @Test
    @Verifies("REST-227")
    fun anInsertedPartKeepsItsContentToo() = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            val before = "<r><x/></r>"
            val created = DescendantCountRestSupport.create(client, port, directory, Route.PUT_RESOURCE, true, DB, "doc", "", before)
            assertEquals(201, created.statusCode(), created.bodyAsString())

            for (value in listOf("TRUE", "")) {
                val refused = insert(client, port, "&dropWhitespaceOnlyText=$value")
                assertEquals(400, refused.first, refused.second)
                assertTrue(refused.second.contains("dropWhitespaceOnlyText"), refused.second)
                assertEquals(XmlContent.of(before), stored("doc"))
            }
            assertEquals(200, insert(client, port, "").first)
            assertEquals(XmlContent.of("<r>$INDENTED<x/></r>".replace("-->\n<p>", "--><p>").replace("</p>\n", "</p>")),
                stored("doc"))
            assertEquals(200, insert(client, port, "&dropWhitespaceOnlyText=true").first)
            assertEquals(XmlContent.of("<r>$WITHOUT_INDENTATION$INDENTED<x/></r>".replace("-->\n<p>", "--><p>")
                .replace("</p>\n", "</p>")), stored("doc"))
        }
    }

    /** The document says how it is decoded, on the update as on the creation. */
    @ParameterizedTest
    @ValueSource(strings = ["ISO-8859-1", "UTF-16", "UTF-8"])
    @Verifies("REST-227")
    fun aDocumentIsDecodedAsItDeclares(encoding: String) = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            val sentence = "<p>\u00A7 5 f\u00FCr <b>\u00E4</b> </p>"
            val body = Buffer.buffer("<?xml version='1.0' encoding='$encoding'?>$sentence".toByteArray(charset(encoding)))
            val created = client.put(port, "localhost", "/$DB/doc").putHeader("Content-Type", XML)
                .putHeader("Accept", XML).sendBuffer(body).coAwait()
            assertEquals(201, created.statusCode(), created.bodyAsString())
            assertEquals(XmlContent.of(sentence), stored("doc"))
            val updated = client.post(port, "localhost", "/$DB/doc?nodeId=1&insert=asFirstChild")
                .putHeader("Content-Type", XML).putHeader("Accept", XML).putHeader("If-Match", "*")
                .sendBuffer(body).coAwait()
            assertEquals(200, updated.statusCode(), updated.bodyAsString())
            assertEquals(XmlContent.of(sentence.replace("<p>\u00A7", "<p>$sentence\u00A7")), stored("doc"))
        }
    }

    @Test
    @Verifies("REST-227")
    fun anAnswerIsIndentedOnRequestOnly() = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            val document = "<r><p>see <b>x</b> of</p><q><c/></q></r>"
            val created = DescendantCountRestSupport.create(client, port, directory, Route.PUT_RESOURCE, true, DB, "doc", "", document)
            assertEquals(201, created.statusCode(), created.bodyAsString())
            val plain = """$START<r rest:id="1"><p rest:id="2">see <b rest:id="4">x</b> of</p><q rest:id="7"><c rest:id="8"/></q></r>$END"""
            val indented = """
                <rest:sequence xmlns:rest="https://sirix.io/rest">
                  <rest:item>
                    <r rest:id="1">
                      <p rest:id="2">see <b rest:id="4">x</b> of</p>
                      <q rest:id="7">
                        <c rest:id="8"/>
                      </q>
                    </r>
                  </rest:item>
                </rest:sequence>
            """.trimIndent()
            val routes = listOf("/$DB/doc?a=b", "/?query=xn:doc('$DB','doc')", "/$DB/doc?query=/r",
                "/?startResultSeqIndex=0&query=xn:doc('$DB','doc')")
            for (route in routes) {
                for ((parameter, expected) in listOf("" to plain, "&prettyPrint" to indented, "&prettyPrint=true" to indented)) {
                    val answer = client.get(port, "localhost", route + parameter).putHeader("Accept", XML).send().coAwait()
                    assertEquals(200, answer.statusCode(), answer.bodyAsString())
                    assertEquals(expected, withoutRevision(answer.bodyAsString()!!), route + parameter)
                }
            }
            for ((route, type, query) in listOf(
                Triple("/?a=b", "application/json", "xn:doc('$DB','doc')"), Triple("/$DB/doc?a=b", "text/plain", "/r")
            )) {
                for ((parameter, expected) in listOf("" to plain, "&prettyPrint" to indented, "&prettyPrint=true" to indented)) {
                    val answer = client.post(port, "localhost", route + parameter).putHeader("Content-Type", type)
                        .putHeader("Accept", XML).sendBuffer(JsonObject().put("query", query).toBuffer()).coAwait()
                    assertEquals(200, answer.statusCode(), answer.bodyAsString())
                    assertEquals(expected, withoutRevision(answer.bodyAsString()!!), "POST $route$parameter")
                }
            }
            assertEquals(plain, created.bodyAsString())
        }
    }

    /** The answer to a creation and to an update shows the document in the form the request asks for. */
    @ParameterizedTest
    @ValueSource(strings = ["", "prettyPrint", "prettyPrint=true"])
    @Verifies("REST-227")
    fun anEchoIsIndentedOnRequestOnly(parameter: String) = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            val created = client.put(port, "localhost", "/$DB/doc?$parameter").putHeader("Content-Type", XML)
                .putHeader("Accept", XML).sendBuffer(Buffer.buffer("<r><q><c/></q></r>")).coAwait()
            assertEquals(201, created.statusCode(), created.bodyAsString())
            val updated = client.post(port, "localhost", "/$DB/doc?nodeId=1&insert=asFirstChild&$parameter")
                .putHeader("Content-Type", XML).putHeader("Accept", XML).putHeader("If-Match", "*")
                .sendBuffer(Buffer.buffer("<p>see <b>x</b> of</p>")).coAwait()
            assertEquals(200, updated.statusCode(), updated.bodyAsString())
            if (parameter.isEmpty()) {
                assertEquals(START + "<r rest:id=\"1\"><q rest:id=\"2\"><c rest:id=\"3\"/></q></r>" + END, created.bodyAsString())
                assertEquals(START + "<r rest:id=\"1\"><p rest:id=\"4\">see <b rest:id=\"6\">x</b> of</p>" +
                    "<q rest:id=\"2\"><c rest:id=\"3\"/></q></r>" + END, updated.bodyAsString())
            } else {
                assertEquals("""
                    <rest:sequence xmlns:rest="https://sirix.io/rest">
                      <rest:item>
                        <r rest:id="1">
                          <q rest:id="2">
                            <c rest:id="3"/>
                          </q>
                        </r>
                      </rest:item>
                    </rest:sequence>
                """.trimIndent(), created.bodyAsString())
                assertEquals("""
                    <rest:sequence xmlns:rest="https://sirix.io/rest">
                      <rest:item>
                        <r rest:id="1">
                          <p rest:id="4">see <b rest:id="6">x</b> of</p>
                          <q rest:id="2">
                            <c rest:id="3"/>
                          </q>
                        </r>
                      </rest:item>
                    </rest:sequence>
                """.trimIndent(), updated.bodyAsString())
            }
        }
    }

    private suspend fun insert(client: WebClient, port: Int, parameter: String, document: String = INDENTED): Pair<Int, String> {
        val inserted = client.post(port, "localhost", "/$DB/doc?nodeId=1&insert=asFirstChild$parameter")
            .putHeader("Content-Type", XML).putHeader("Accept", XML).putHeader("If-Match", "*")
            .sendBuffer(Buffer.buffer(document)).coAwait()
        return inserted.statusCode() to (inserted.bodyAsString() ?: "")
    }

    private suspend fun read(client: WebClient, port: Int, name: String): String {
        val response = client.get(port, "localhost", "/$DB/$name").putHeader("Accept", XML).send().coAwait()
        assertEquals(200, response.statusCode(), response.bodyAsString())
        return withoutEnvelope(response.bodyAsString() ?: "")
    }

    private suspend fun query(client: WebClient, port: Int, query: String): String {
        val response = client.post(port, "localhost", "/").putHeader("Content-Type", "application/json")
            .putHeader("Accept", XML).sendBuffer(JsonObject().put("query", query).toBuffer()).coAwait()
        assertEquals(200, response.statusCode(), response.bodyAsString())
        return withoutEnvelope(response.bodyAsString() ?: "")
    }

    /** The document in an answer: the envelope and the node keys on its elements are not content. */
    private fun withoutEnvelope(body: String): String {
        val plain = withoutRevision(body)
        assertTrue(plain.startsWith(START) && plain.endsWith(END), body)
        return plain.substring(START.length, plain.length - END.length).replace(Regex(" rest:id=\"[0-9]+\""), "")
    }

    /** A query names the revision of each item, with the time of its commit. */
    private fun withoutRevision(body: String): String =
        body.replace(Regex("<rest:item rest:revision=\"1\" rest:revisionTimestamp=\"[^\"]+\">"), "<rest:item>")

    private fun stored(name: String): List<String> {
        val database = DescendantCountRestSupport.database(directory, DB)
        assertTrue(Files.exists(database))
        return Databases.openXmlDatabase(database).use { open ->
            open.beginResourceSession(name).use { session -> XmlContent.of(session) }
        }
    }
}
