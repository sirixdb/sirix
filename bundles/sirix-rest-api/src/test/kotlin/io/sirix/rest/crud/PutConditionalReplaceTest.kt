package io.sirix.rest.crud

import io.brackit.query.atomic.QNm
import io.sirix.access.Databases
import io.sirix.access.ResourceConfiguration
import io.sirix.access.trx.node.HashType
import io.sirix.access.trx.node.json.JsonIndexController
import io.sirix.api.Database
import io.sirix.api.json.JsonNodeTrx
import io.sirix.api.json.JsonResourceSession
import io.sirix.api.xml.XmlNodeTrx
import io.sirix.api.xml.XmlResourceSession
import io.sirix.index.IndexType
import io.sirix.service.json.serialize.JsonSerializer
import io.sirix.service.json.shredder.JsonShredder
import io.sirix.service.xml.serialize.XmlSerializer
import io.vertx.core.buffer.Buffer
import io.vertx.ext.web.client.HttpResponse
import io.vertx.ext.web.client.WebClient
import io.vertx.ext.web.multipart.MultipartForm
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.Arguments
import org.junit.jupiter.params.provider.EnumSource
import org.junit.jupiter.params.provider.MethodSource
import java.io.ByteArrayOutputStream
import java.nio.file.Files
import java.nio.file.Path
import java.util.stream.Stream

/**
 * REST-217 and CONF-109 over the server's own routes: `PUT /{database}/{resource}` evaluates
 * `If-Match` as the conditional-write token of REST-204 against the resource it would replace, and
 * a resource that persists `requirePreconditions` refuses a replacement that carries none.
 *
 * The oracle is the specification, not the handler: REST-217 requires the token to be evaluated
 * "in the same grammar and with the same list, quoting, weak-tag and `*` rules" as REST-204 and
 * "against the resource's current incarnation id and head revision", and CONF-109 requires every
 * interface carrying request-level preconditions to refuse a mutating request that supplies none.
 * Each case therefore names the status the text requires and asserts that a refusal left the
 * resource's revisions, content, incarnation id and indexes exactly as they were — the wrong
 * behaviour it rejects is the replacement going through and discarding that history.
 */
@Tag("offline")
@Timeout(300)
class PutConditionalReplaceTest {
    @TempDir
    lateinit var directory: Path

    enum class Format(val contentType: String, val document: String, val replacement: String, val payload: String) {
        JSON("application/json", """{"v":1}""", """{"v":2}""", """{"n":0}"""),
        XML("application/xml", "<v>1</v>", "<v>2</v>", "<n/>")
    }

    /** What a refused request must leave exactly as it found it. */
    private data class Snapshot(
        val revisions: Int,
        val content: String,
        val incarnationId: String,
        val nameIndexes: List<String>,
        val requiresPreconditions: Boolean
    )

    companion object {
        private const val HOST = "127.0.0.1"
        private const val DB = "conditional"
        private const val RESOURCE = "doc"

        /** A resource whose persisted settings require a precondition on every mutation (CONF-109). */
        private const val STRICT = "strict"

        @JvmStatic
        fun formatsAndHashes(): Stream<Arguments> = Stream.of(HashType.NONE, HashType.ROLLING)
            .flatMap { hash -> Stream.of(Arguments.of(Format.JSON, hash), Arguments.of(Format.XML, hash)) }

        /** Values outside the token grammar of REST-204, each a malformed request rather than a 412. */
        @JvmStatic
        fun malformedTokens(): Stream<Arguments> = Stream.of(
            "\"0123456789abcdef\"", "\"0123456789abcde.1\"", "\"0123456789abcdef.\"",
            "\"0123456789ABCDEF.1\"", "\"0123456789abcdef.x\"", "\"0123456789abcdef.1\" trailing"
        ).flatMap { value -> Stream.of(Arguments.of(Format.JSON, value), Arguments.of(Format.XML, value)) }
    }

    @ParameterizedTest(name = "{0}, hashes {1}")
    @MethodSource("formatsAndHashes")
    @DisplayName("REST-217: a stale token is refused with 412 and the current one replaces the resource")
    fun aReplacementNeedsTheCurrentToken(format: Format, hash: HashType) = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            val created = create(client, port, format, hash)
            assertEquals(tokenOf(1), created.getHeader("ETag"), "REST-205: a create returns the head it published")
            val issued = tokenOf(1)
            update(client, port, format)
            val before = snapshot(format)
            assertEquals(2, before.revisions, "the fixture's premise: the token is one revision behind")

            val stale = put(client, port, format, format.replacement, "If-Match" to issued)
            assertRefused(stale, 412)
            assertEquals(tokenOf(2), stale.getHeader("ETag"), "REST-211: the current token")
            assertEquals(before, snapshot(format), "a refused replacement changes nothing")

            val accepted = put(client, port, format, format.replacement, "If-Match" to tokenOf(2))
            assertEquals(200, accepted.statusCode(), accepted.bodyAsString())
            assertEquals(tokenOf(1), accepted.getHeader("ETag"), "REST-205: the head the replacement published")
            val after = snapshot(format)
            assertEquals(1, after.revisions, "the replaced history is discarded")
            assertEquals(format.replacement, after.content)
        }
    }

    @ParameterizedTest(name = "{0}, hashes {1}")
    @MethodSource("formatsAndHashes")
    @DisplayName("REST-217: a token of the incarnation an earlier replacement ended is refused")
    fun aTokenOfTheReplacedIncarnationIsRefused(format: Format, hash: HashType) = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            create(client, port, format, hash)
            val first = tokenOf(1)

            assertEquals(200, put(client, port, format, format.replacement, "If-Match" to first).statusCode())
            val second = tokenOf(1)
            // The replacement restarts the revision numbers: only the incarnation id tells them apart.
            assertNotEquals(first, second)
            assertEquals(first.substringAfter('.'), second.substringAfter('.'))
            val before = snapshot(format)

            val stale = put(client, port, format, format.document, "If-Match" to first)
            assertRefused(stale, 412)
            assertTrue(
                stale.bodyAsJsonObject()!!.getString("message").contains("incarnation"),
                "REST-211: a mismatched incarnation id is named: ${stale.bodyAsString()}"
            )
            assertEquals(second, stale.getHeader("ETag"))
            assertEquals(before, snapshot(format), "a refused replacement changes nothing")

            assertEquals(200, put(client, port, format, format.document, "If-Match" to second).statusCode())
        }
    }

    @ParameterizedTest(name = "{0} with If-Match: {1}")
    @MethodSource("malformedTokens")
    @DisplayName("REST-204: a value outside the token grammar is a malformed request, not a failed one")
    fun aMalformedTokenIsAClientErrorAndChangesNothing(format: Format, value: String) = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            create(client, port, format, HashType.NONE)
            val before = snapshot(format)

            val refused = put(client, port, format, format.replacement, "If-Match" to value)
            assertRefused(refused, 400)
            assertNull(refused.getHeader("ETag"), "a malformed request is answered before the resource is read")
            assertEquals(before, snapshot(format), "a refused replacement changes nothing")
        }
    }

    @ParameterizedTest(name = "{0}, hashes {1}")
    @MethodSource("formatsAndHashes")
    @DisplayName("REST-217: `*` replaces what exists, a weak tag never matches, and neither creates")
    fun theWildcardReplacesWhatExistsAndAWeakTagNeverMatches(format: Format, hash: HashType) = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            val absent = put(client, port, format, format.document, "If-Match" to "*")
            assertEquals(412, absent.statusCode(), absent.bodyAsString())
            assertFalse(Files.exists(directory.resolve("sirix-data").resolve(DB)), "nothing was created")

            create(client, port, format, hash)
            val before = snapshot(format)

            val weak = put(client, port, format, format.replacement, "If-Match" to "W/${tokenOf(1)}")
            assertRefused(weak, 412)
            assertEquals(before, snapshot(format), "a weak tag never matches, and changes nothing")

            val accepted = put(client, port, format, format.replacement, "If-Match" to "*")
            assertEquals(200, accepted.statusCode(), accepted.bodyAsString())
            assertEquals(format.replacement, snapshot(format).content)
        }
    }

    @ParameterizedTest(name = "{0}, hashes {1}")
    @MethodSource("formatsAndHashes")
    @DisplayName("CONF-109: a strict resource refuses a replacement carrying no token, and keeps the setting")
    fun aStrictResourceRefusesAReplacementThatCarriesNoToken(format: Format, hash: HashType) = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            create(client, port, format, hash)
            createStrictResource(format, hash)
            val before = snapshot(format, STRICT)
            assertTrue(before.requiresPreconditions, "the fixture's premise")

            val bare = put(client, port, format, format.replacement, resource = STRICT)
            assertRefused(bare, 428)
            assertEquals(tokenOf(1, STRICT), bare.getHeader("ETag"), "REST-211: the token to send")
            assertEquals(before, snapshot(format, STRICT), "a refused replacement changes nothing")

            // REST-217: the legacy request ETag header is no precondition here, so it satisfies none.
            assertRefused(put(client, port, format, format.replacement, "ETag" to tokenOf(1, STRICT), resource = STRICT), 428)
            // RFC 9110 §13.2.2: If-None-Match decides first, also on a strict resource.
            assertRefused(put(client, port, format, format.replacement, "If-None-Match" to "*", resource = STRICT), 412)
            assertEquals(before, snapshot(format, STRICT), "neither request changed anything")

            val accepted = put(client, port, format, format.replacement, "If-Match" to tokenOf(1, STRICT), resource = STRICT)
            assertEquals(200, accepted.statusCode(), accepted.bodyAsString())
            val replaced = snapshot(format, STRICT)
            assertEquals(format.replacement, replaced.content)
            assertNotEquals(before.incarnationId, replaced.incarnationId, "the replacement published a new history")
            assertTrue(replaced.requiresPreconditions, "CONF-109: the replacement keeps the policy it replaced")

            val again = put(client, port, format, format.document, resource = STRICT)
            assertRefused(again, 428)
            assertEquals(tokenOf(1, STRICT), again.getHeader("ETag"), "REST-211: the token to send")
            assertEquals(replaced, snapshot(format, STRICT), "a refused replacement changes nothing")

            // `*` is the deliberate overwrite, and stays satisfied on a strict resource.
            val overwritten = put(client, port, format, format.document, "If-Match" to "*", resource = STRICT)
            assertEquals(200, overwritten.statusCode(), overwritten.bodyAsString())
            assertTrue(snapshot(format, STRICT).requiresPreconditions, "CONF-109: the policy survives that one too")
        }
    }

    @ParameterizedTest
    @EnumSource(Format::class)
    @DisplayName("CONF-109: an upload naming a strict resource is refused before any file is imported")
    fun anUploadNamingAStrictResourceImportsNothing(format: Format) = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            create(client, port, format, HashType.NONE)
            createStrictResource(format, HashType.NONE)
            val before = snapshot(format, STRICT)

            val refused = client.post(port, HOST, "/$DB")
                .sendMultipartForm(uploadsNamed(format, "fresh", STRICT)).coAwait()
            assertRefused(refused, 428)
            assertNull(refused.getHeader("ETag"), "the request names no single resource")
            assertEquals(before, snapshot(format, STRICT), "the strict resource keeps its history")
            assertFalse(exists(format, "fresh"), "no file of the refused request was imported")

            // Control: the same upload without the strict name is the ordinary bulk creation.
            val accepted = client.post(port, HOST, "/$DB").sendMultipartForm(uploadsNamed(format, "fresh")).coAwait()
            assertEquals(201, accepted.statusCode(), accepted.bodyAsString())
            assertTrue(exists(format, "fresh"))
        }
    }

    // ------------------------------------------------------------------------------------------
    // Fixture and helpers.
    // ------------------------------------------------------------------------------------------

    private fun assertRefused(response: HttpResponse<Buffer>, status: Int) {
        assertEquals(status, response.statusCode(), response.bodyAsString())
        val body = response.bodyAsJsonObject()!!
        assertEquals(status, body.getInteger("statusCode"), "REST-209 error object")
        assertTrue(body.getString("message").isNotBlank())
    }

    /** Creates [RESOURCE]; a JSON resource also carries a name index, which a refusal must keep. */
    private suspend fun create(client: WebClient, port: Int, format: Format, hash: HashType): HttpResponse<Buffer> {
        val indexes = if (format == Format.JSON) "&nameIndex=v" else ""
        val created = client.put(port, HOST, "/$DB/$RESOURCE?hashType=$hash$indexes")
            .putHeader("content-type", format.contentType).sendBuffer(Buffer.buffer(format.document)).coAwait()
        assertEquals(201, created.statusCode(), created.bodyAsString())
        return created
    }

    private suspend fun put(
        client: WebClient, port: Int, format: Format, content: String,
        vararg headers: Pair<String, String>, resource: String = RESOURCE
    ): HttpResponse<Buffer> {
        val request = client.put(port, HOST, "/$DB/$resource").putHeader("content-type", format.contentType)
        headers.forEach { (name, value) -> request.putHeader(name, value) }
        return request.sendBuffer(Buffer.buffer(content)).coAwait()
    }

    /** Commits one more revision of [RESOURCE] through the update route, as another client would. */
    private suspend fun update(client: WebClient, port: Int, format: Format) {
        val updated = client.post(port, HOST, "/$DB/$RESOURCE?insert=asFirstChild")
            .putHeader("content-type", format.contentType).sendBuffer(Buffer.buffer(format.payload)).coAwait()
        assertEquals(200, updated.statusCode(), updated.bodyAsString())
    }

    /** One multipart part per name, each holding a document of [format] named after it. */
    private fun uploadsNamed(format: Format, vararg names: String): MultipartForm {
        val staging = directory.resolve("staging")
        Files.createDirectories(staging)
        val form = MultipartForm.create()
        names.forEachIndexed { index, name ->
            val staged = Files.writeString(staging.resolve("part$index"), format.document)
            form.binaryFileUpload("file$index", name, staged.toString(), format.contentType)
        }
        return form
    }

    private fun resourceDirectory(resource: String): Path =
        directory.resolve("sirix-data").resolve(DB).resolve("resources").resolve(resource)

    /** The token of [revision] of [resource], built from the stored incarnation id. */
    private fun tokenOf(revision: Int, resource: String = RESOURCE): String {
        val incarnationId = ResourceConfiguration.deserialize(resourceDirectory(resource)).incarnationId
        return "\"${ResourceConfiguration.formatIncarnationId(incarnationId)}.$revision\""
    }

    private fun exists(format: Format, resource: String): Boolean = open(format).use { it.existsResource(resource) }

    private fun snapshot(format: Format, resource: String = RESOURCE): Snapshot = open(format).use { db ->
        db.beginResourceSession(resource).use { session ->
            val output = ByteArrayOutputStream()
            if (session is XmlResourceSession) {
                XmlSerializer.newBuilder(session, output).build().call()
            } else {
                JsonSerializer.newBuilder(session as JsonResourceSession, output).build().call()
            }
            val indexes = if (session is JsonResourceSession) {
                session.getRtxIndexController<JsonIndexController>(session.mostRecentRevisionNumber)
                    .indexes.indexDefs.filter { it.type == IndexType.NAME }
                    .map { definition -> definition.included.single().localName }.sorted()
            } else {
                emptyList()
            }
            Snapshot(
                session.mostRecentRevisionNumber,
                output.toString(Charsets.UTF_8),
                ResourceConfiguration.formatIncarnationId(session.resourceConfig.incarnationId),
                indexes,
                session.resourceConfig.requiresPreconditions()
            )
        }
    }

    /** Commits one revision of [STRICT], whose settings require a precondition on every mutation. */
    private fun createStrictResource(format: Format, hash: HashType) = open(format).use { db ->
        db.createResource(
            ResourceConfiguration.newBuilder(STRICT).hashType(hash).requirePreconditions(true).build()
        )
        db.beginResourceSession(STRICT).use { session ->
            session.beginNodeTrx().use { trx ->
                if (trx is XmlNodeTrx) {
                    trx.insertElementAsFirstChild(QNm("r"))
                } else {
                    (trx as JsonNodeTrx).insertSubtreeAsFirstChild(
                        JsonShredder.createStringReader("""[{"a":1}]"""),
                        JsonNodeTrx.Commit.NO, JsonNodeTrx.CheckParentNode.YES, JsonNodeTrx.SkipRootToken.NO
                    )
                }
                trx.commit()
            }
        }
    }

    private fun open(format: Format): Database<*> {
        val path = directory.resolve("sirix-data").resolve(DB)
        return if (format == Format.XML) Databases.openXmlDatabase(path) else Databases.openJsonDatabase(path)
    }
}
