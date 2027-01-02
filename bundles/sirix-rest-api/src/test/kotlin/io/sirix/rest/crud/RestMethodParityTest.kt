package io.sirix.rest.crud

import io.sirix.rest.crud.CommitMetadataSupport.Revision
import io.sirix.rest.crud.RevisionHistoryFixture.Format
import io.sirix.spec.Verifies
import io.vertx.core.buffer.Buffer
import io.vertx.core.json.JsonObject
import io.vertx.ext.web.client.HttpResponse
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.EnumSource
import java.nio.file.Path
import java.time.Instant
import io.sirix.rest.crud.CommitMetadataSupport.Format as WriteFormat

/**
 * One table over the methods and modes of the resource route that must agree, for JSON and XML: what
 * GET and HEAD select, and which commit metadata PUT, every insertion mode of the update and DELETE
 * record. A row that one method, mode or format answers differently fails and shows the whole table,
 * so a parameter that is added to one side only is found here.
 */
@Tag("offline")
@Timeout(300)
class RestMethodParityTest {
    @TempDir
    lateinit var directory: Path

    /**
     * One read: [query] is the query string; the requirement gives [status] and the one revision
     * that is served, or null when the answer names none.
     */
    private data class Read(val query: String, val status: Int, val revision: Int?)

    @ParameterizedTest(name = "{0}")
    @EnumSource(Format::class)
    @Verifies("REST-203")
    @Verifies("REST-205")
    fun getAndHeadAnswerForTheRevisionsTheRequestSelects(format: Format) = runBlocking {
        val fixture = RevisionHistoryFixture(directory)
        val rows = selections(fixture, format)
        OfflineRestServer.withHttp(directory) { client, port ->
            val expected = StringBuilder()
            val actual = StringBuilder()
            var incarnation: String? = null
            for (row in rows) {
                val uri = format.path + row.query
                val get = client.get(port, HOST, uri).putHeader("Accept", format.contentType).send().coAwait()
                val head = client.head(port, HOST, uri).putHeader("Accept", format.contentType).send().coAwait()
                incarnation = incarnation ?: get.getHeader("ETag")?.removePrefix("\"")?.substringBefore('.')
                for (method in listOf("GET", "HEAD")) {
                    val token = row.revision?.let { "\"$incarnation.$it\"" }
                    val type = if (row.status == 200) format.contentType else "application/json"
                    expected.appendLine("${row.query} $method -> ${row.status} $token $type")
                }
                actual.appendLine("${row.query} GET -> ${answer(get)}")
                actual.appendLine("${row.query} HEAD -> ${answer(head)}")
                assertNull(head.body(), "REST-205: HEAD returns no body, ${row.query}")
                if (row.revision != null) {
                    assertEquals(row.revision, fixture.childrenIn(format, get.bodyAsString()!!), "revision served, ${row.query}")
                }
            }
            assertEquals(expected.toString(), actual.toString())
        }
    }

    /**
     * Which revision a request with several selection groups, or half of a pair, should answer is
     * not specified (REST-203, Gap/note). HEAD answers as GET does, whatever that is.
     */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Format::class)
    @Verifies("REST-203")
    fun headAnswersAsGetWhereTheSelectionIsNotSpecified(format: Format) = runBlocking {
        val fixture = RevisionHistoryFixture(directory)
        val first = fixture.committed(format, 1)
        val third = fixture.committed(format, 3)
        val queries = listOf(
            "?start-revision=2", "?end-revision=2", "?start-revision=2&revision=3",
            "?start-revision-timestamp=$first", "?end-revision-timestamp=$first",
            "?start-revision=2&end-revision-timestamp=$third",
            "?revision=1&start-revision=2&end-revision=2",
            "?revision=9&start-revision=2&end-revision=2",
            "?revision=1&start-revision-timestamp=$third&end-revision-timestamp=$third",
            "?revision=1&revision-timestamp=$third",
            "?start-revision=2&end-revision=2&start-revision-timestamp=$third&end-revision-timestamp=$third",
            "?query=1&start-revision=0&end-revision=9",
            "?revision=2&revision=3"
        )
        OfflineRestServer.withHttp(directory) { client, port ->
            val gets = queries.map { it to answer(client.get(port, HOST, format.path + it).putHeader("Accept", format.contentType).send().coAwait()) }
            val heads = queries.map { it to answer(client.head(port, HOST, format.path + it).putHeader("Accept", format.contentType).send().coAwait()) }
            assertEquals(gets.joinToString("\n"), heads.joinToString("\n"))
        }
    }

    @Test
    @Verifies("REST-203")
    fun theSchemaDeclaresForHeadEveryParameterThatDecidesTheAnswerOfGet() {
        val document = DescendantCountRestSupport.openApi(DescendantCountRestSupport.bundledOpenApi())
        fun parameters(method: String): Set<String> {
            val operation = DescendantCountRestSupport.objectAt(document, "paths", "/{database}/{resource}", method)
            return (operation["parameters"] as List<*>)
                .map { DescendantCountRestSupport.resolve(document, it!!)["name"] as String }.toSet()
        }
        val get = parameters("get")
        // A query's result is not HEAD's to shape; its switches are declared because GET refuses their other values.
        val result = setOf("planStage")
        assertTrue(get.containsAll(result))
        assertEquals(get - result, parameters("head"))
    }

    /**
     * REST-223 over every insertion mode and payload kind, with PUT and DELETE beside them. The
     * creation records the instant [CREATED]; the write then carries [MESSAGE] and [INSTANT].
     */
    @ParameterizedTest(name = "{0}")
    @EnumSource(WriteFormat::class)
    @Verifies("REST-223")
    fun everyWriteRecordsTheCommitMetadataOfTheRequest(format: WriteFormat) = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            val both = CommitMetadataSupport.metadata(MESSAGE, INSTANT.toString())
            val expected = StringBuilder()
            val actual = StringBuilder()
            var row = 0
            suspend fun check(name: String, answer: String, write: suspend (String) -> HttpResponse<Buffer>) {
                val path = "/db/r${row++}"
                val created = CommitMetadataSupport.create(client, port, format, path, "commitTimestamp=$CREATED")
                assertEquals(201, created.statusCode(), created.bodyAsString())
                expected.appendLine("$name -> $answer")
                val response = write(path)
                val token = response.getHeader("ETag")?.trim('"')?.substringAfter('.')
                val history = CommitMetadataSupport.history(client, port, path).joinToString { revision ->
                    val instant = when (revision.timestamp) {
                        CREATED -> "created"
                        INSTANT -> "given"
                        else -> "clock"
                    }
                    "${revision.revision} at $instant '${revision.message}'"
                }
                actual.appendLine("$name -> ${response.statusCode()}, token $token, revisions $history")
            }
            check("PUT", "200, token 1, revisions 1 at given '$MESSAGE'") { path ->
                CommitMetadataSupport.create(client, port, format, path, both)
            }
            for (mode in format.modes) {
                for (payload in format.payloads) {
                    check("insert=$mode $payload", "200, token 2, revisions 2 at given '$MESSAGE', 1 at created ''") { path ->
                        CommitMetadataSupport.update(client, port, format, path, mode, both, payload)
                    }
                    check("insert=$mode $payload, no metadata", "200, token 2, revisions 2 at clock '', 1 at created ''") { path ->
                        CommitMetadataSupport.update(client, port, format, path, mode, "", payload)
                    }
                }
            }
            check("DELETE", "204, token 2, revisions 2 at given '$MESSAGE', 1 at created ''") { path ->
                client.delete(port, HOST, "$path?nodeId=${CommitMetadataSupport.TARGET}&$both")
                    .putHeader("Accept", format.contentType).send().coAwait()
            }
            assertEquals(expected.toString(), actual.toString())
        }
    }

    /** Every kind of JSON value arrives where the mode puts it: below, before or behind the array `[1]`. */
    @Test
    @Verifies("REST-223")
    fun everyInsertedValueIsReadBackAtItsPlace() = runBlocking {
        val format = WriteFormat.JSON
        OfflineRestServer.withHttp(directory) { client, port ->
            var row = 0
            for (payload in format.payloads + listOf("1.5", "-12345678901234567890", "false", "\"\"", "[]", "{}")) {
                val expected = mapOf(
                    "asFirstChild" to "[[$payload,1],2]", "asLeftSibling" to "[$payload,[1],2]", "asRightSibling" to "[[1],$payload,2]"
                )
                assertEquals(expected.keys, format.modes.toSet())
                for ((mode, document) in expected) {
                    val path = "/db/v${row++}"
                    CommitMetadataSupport.create(client, port, format, path, "")
                    val written = CommitMetadataSupport.update(client, port, format, path, mode, "", payload)
                    assertEquals(200, written.statusCode(), "$mode $payload: ${written.bodyAsString()}")
                    val stored = client.get(port, HOST, path).putHeader("Accept", format.contentType).send().coAwait()
                    assertEquals(document, stored.bodyAsString(), "$mode $payload")
                }
            }
        }
    }

    /** The element arrives where the mode puts it: below, before, behind or in place of `<a>`. */
    @Test
    @Verifies("REST-223")
    fun everyInsertedElementIsReadBackAtItsPlace() = runBlocking {
        val format = WriteFormat.XML
        val a = "<a><x/></a>"
        OfflineRestServer.withHttp(directory) { client, port ->
            var row = 0
            for (payload in format.payloads) {
                val expected = mapOf(
                    "asFirstChild" to "<r><a>$payload<x/></a><b/></r>", "asLeftSibling" to "<r>$payload$a<b/></r>",
                    "asRightSibling" to "<r>$a$payload<b/></r>", "replace" to "<r>$payload<b/></r>", null to "<r>$payload<b/></r>"
                )
                assertEquals(expected.keys, format.modes.toSet())
                for ((mode, document) in expected) {
                    val path = "/db/v${row++}"
                    CommitMetadataSupport.create(client, port, format, path, "")
                    val written = CommitMetadataSupport.update(client, port, format, path, mode, "", payload)
                    assertEquals(200, written.statusCode(), "$mode $payload: ${written.bodyAsString()}")
                    val stored = client.get(port, HOST, path).putHeader("Accept", format.contentType).send().coAwait()
                    val answer = stored.bodyAsString()!!.replace(Regex("\\s+rest:id=\"\\d+\"|\\n\\s*"), "")
                    assertTrue(document in answer, "$mode $payload: expected $document in $answer")
                }
            }
        }
    }

    /** A writer that commits automatically would publish parts of a subtree of this size. */
    @ParameterizedTest(name = "{0}")
    @EnumSource(WriteFormat::class)
    @Verifies("REST-223")
    fun aLargeSubtreeIsOneRevisionInEveryInsertionMode(format: WriteFormat) = runBlocking {
        val payload = format.subtreeOf(LARGE)
        OfflineRestServer.withHttp(directory) { client, port ->
            for (mode in format.modes) {
                val path = "/db/$mode"
                CommitMetadataSupport.create(client, port, format, path, "commitTimestamp=$CREATED")
                val metadata = CommitMetadataSupport.metadata(MESSAGE, INSTANT.toString())
                val response = CommitMetadataSupport.update(client, port, format, path, mode, metadata, payload)
                assertEquals(200, response.statusCode(), response.bodyAsString())
                assertEquals(
                    listOf(Revision(2, INSTANT, MESSAGE), Revision(1, CREATED, "")),
                    CommitMetadataSupport.history(client, port, path), "insert=$mode"
                )
            }
        }
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(WriteFormat::class)
    @Verifies("REST-223")
    fun aCommitTimestampThatCannotBeRecordedIsRefusedInEveryInsertionMode(format: WriteFormat) = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            CommitMetadataSupport.create(client, port, format, "/db/custom", "commitTimestamp=$CREATED")
            CommitMetadataSupport.create(client, port, format, "/db/clock", "")
            val requests = UNRECORDABLE
                .map { "/db/custom" to it } + ("/db/clock" to INSTANT.toString())
            for ((path, value) in requests) {
                for (mode in format.modes) {
                    val request = "$path insert=$mode commitTimestamp=$value"
                    val metadata = CommitMetadataSupport.metadata(MESSAGE, value)
                    val response = CommitMetadataSupport.update(client, port, format, path, mode, metadata, format.payloads[0])
                    assertEquals(400, response.statusCode(), "$request: ${response.bodyAsString()}")
                    assertTrue(response.bodyAsString()!!.contains("commitTimestamp"), "$request: ${response.bodyAsString()}")
                    assertEquals(1, CommitMetadataSupport.history(client, port, path).size, "no revision: $request")
                }
            }
            // No refusal kept the writer.
            for (path in listOf("/db/custom", "/db/clock")) {
                val metadata = CommitMetadataSupport.metadata(MESSAGE, null)
                val response = CommitMetadataSupport.update(client, port, format, path, format.modes[0], metadata, format.payloads[0])
                assertEquals(200, response.statusCode(), response.bodyAsString())
                assertEquals(MESSAGE, CommitMetadataSupport.history(client, port, path)[0].message)
            }
        }
    }

    /** `PUT` creates the database and the resource before it reads the body, so it refuses before both. */
    @ParameterizedTest(name = "{0}")
    @EnumSource(WriteFormat::class)
    @Verifies("REST-223")
    fun aPutWithACommitTimestampThatCannotBeRecordedTouchesNothing(format: WriteFormat) = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            CommitMetadataSupport.create(client, port, format, "/db/kept", "commitTimestamp=$CREATED&commitMessage=kept")
            for (value in UNRECORDABLE) {
                val metadata = CommitMetadataSupport.metadata(MESSAGE, value)
                for (path in listOf("/new/r", "/db/new", "/db/kept")) {
                    val response = CommitMetadataSupport.create(client, port, format, path, metadata)
                    assertEquals(400, response.statusCode(), "$path $value: ${response.bodyAsString()}")
                    assertTrue(response.bodyAsString()!!.contains("commitTimestamp"), "$path $value: ${response.bodyAsString()}")
                }
                assertEquals(404, client.get(port, HOST, "/new").send().coAwait().statusCode(), "no database: $value")
                assertEquals(404, client.get(port, HOST, "/db/new").send().coAwait().statusCode(), "no resource: $value")
                assertEquals(listOf(Revision(1, CREATED, "kept")), CommitMetadataSupport.history(client, port, "/db/kept"))
            }
        }
    }

    /**
     * An updating query commits when it ends. It records what the request says, in the parameters or
     * the body, on either query route, or publishes nothing.
     */
    @ParameterizedTest(name = "{0}")
    @EnumSource(WriteFormat::class)
    @Verifies("REST-223")
    fun anUpdatingQueryRecordsTheCommitMetadataOrPublishesNothing(format: WriteFormat) = runBlocking {
        val updating =
            if (format == WriteFormat.JSON) "delete json jn:doc('db','%s')[1]" else "delete node xn:doc('db','%s')/r/b"
        OfflineRestServer.withHttp(directory) { client, port ->
            var row = 0
            suspend fun query(created: String, value: String, inBody: Boolean, resourceRoute: Boolean): Pair<HttpResponse<Buffer>, List<Revision>> {
                val name = "r${row++}"
                CommitMetadataSupport.create(client, port, format, "/db/$name", created)
                val body = JsonObject().put("query", updating.format(name))
                if (inBody) body.put("commitMessage", MESSAGE).put("commitTimestamp", value)
                val uri = (if (resourceRoute) "/db/$name" else "/") + if (inBody) "" else "?" + CommitMetadataSupport.metadata(MESSAGE, value)
                val response = client.post(port, HOST, uri).putHeader("Accept", format.contentType)
                    .putHeader("Content-Type", if (resourceRoute) "text/plain" else "application/json").sendBuffer(body.toBuffer()).coAwait()
                return response to CommitMetadataSupport.history(client, port, "/db/$name")
            }
            for (inBody in listOf(false, true)) {
                for (resourceRoute in listOf(false, true)) {
                    val case = "inBody=$inBody resourceRoute=$resourceRoute"
                    val (recorded, history) = query("commitTimestamp=$CREATED", INSTANT.toString(), inBody, resourceRoute)
                    assertEquals(200, recorded.statusCode(), "$case: ${recorded.bodyAsString()}")
                    assertEquals(listOf(Revision(2, INSTANT, MESSAGE), Revision(1, CREATED, "")), history, case)
                    for ((created, value) in UNRECORDABLE.map { "commitTimestamp=$CREATED" to it } + ("" to INSTANT.toString())) {
                        val (refused, unchanged) = query(created, value, inBody, resourceRoute)
                        assertEquals(400, refused.statusCode(), "$case '$created' $value: ${refused.bodyAsString()}")
                        assertEquals(1, unchanged.size, "$case '$created' $value")
                    }
                }
            }
        }
    }

    @Test
    @Verifies("REST-223")
    fun anXmlUpdateAtAnAttributeOrNamespaceIsRefusedInEveryInsertionMode() = runBlocking {
        val format = WriteFormat.XML
        OfflineRestServer.withHttp(directory) { client, port ->
            val path = "/db/attributes"
            // The element is node 1; nodes 2 and 3 are its namespace and its attribute.
            CommitMetadataSupport.create(client, port, format, path, "", "<r xmlns:p=\"urn:p\" k=\"v\"><a/></r>")
            for (nodeId in 2L..3L) {
                for (mode in format.modes) {
                    val response = CommitMetadataSupport.update(client, port, format, path, mode, "", "<n/>", nodeId)
                    assertEquals(400, response.statusCode(), "nodeId=$nodeId insert=$mode: ${response.bodyAsString()}")
                    assertEquals(1, CommitMetadataSupport.history(client, port, path).size, "nodeId=$nodeId insert=$mode")
                }
            }
            for (nodeId in listOf(4L, 1L)) {
                val response = CommitMetadataSupport.update(client, port, format, path, "asFirstChild", "", "<n/>", nodeId)
                assertEquals(200, response.statusCode(), response.bodyAsString())
            }
        }
    }

    @Test
    @Verifies("REST-223")
    fun anXmlUpdateWithoutANodeActsOnTheRootElementInEveryInsertionMode() = runBlocking {
        val format = WriteFormat.XML
        OfflineRestServer.withHttp(directory) { client, port ->
            format.modes.forEachIndexed { index, mode ->
                val answers = listOf("nodeId=1", "", "nodeId=0").mapIndexed { target, node ->
                    val path = "/db/root-$index-$target"
                    CommitMetadataSupport.create(client, port, format, path, "", "<r><a/></r>")
                    val query = listOf(node, mode?.let { "insert=$it" }.orEmpty()).filter { it.isNotEmpty() }.joinToString("&")
                    val response = client.post(port, HOST, "$path?$query").putHeader("Content-Type", format.contentType)
                        .putHeader("Accept", format.contentType).sendBuffer(Buffer.buffer("<n/>")).coAwait()
                    val stored = client.get(port, HOST, path).putHeader("Accept", format.contentType).send().coAwait()
                    listOf(response.statusCode(), response.bodyAsString(), stored.bodyAsString())
                }
                assertEquals(listOf(answers[0], answers[0]), answers.drop(1), "insert=$mode")
            }
        }
    }

    private fun selections(fixture: RevisionHistoryFixture, format: Format): List<Read> {
        val head = RevisionHistoryFixture.REVISIONS
        val rows = ArrayList<Read>()
        rows += Read("", 200, head)
        for (revision in 1..head) {
            val committed = fixture.committed(format, revision)
            rows += Read("?revision=$revision", 200, revision)
            rows += Read("?revision-timestamp=$committed", 200, revision)
            rows += Read("?start-revision=$revision&end-revision=$revision", 200, revision)
            rows += Read("?start-revision-timestamp=$committed&end-revision-timestamp=$committed", 200, revision)
        }
        val second = fixture.committed(format, 2)
        val beforeThird = fixture.before(format, 2)
        val third = fixture.committed(format, 3)
        // Both ends resolve to the revision that was current then, so this is one revision.
        rows += Read("?start-revision-timestamp=$second&end-revision-timestamp=$beforeThird", 200, 2)
        rows += Read("?revision-timestamp=$beforeThird", 200, 2)
        // A later instant is the most recent revision, an instant before the first one is revision 1.
        rows += Read("?start-revision-timestamp=2999-01-01T00:00:00Z&end-revision-timestamp=2999-01-01T00:00:00Z", 200, head)
        rows += Read("?start-revision-timestamp=1999-01-01T00:00:00Z&end-revision-timestamp=1999-01-02T00:00:00Z", 200, 1)
        // More than one revision: no single one to name.
        rows += Read("?start-revision=2&end-revision=3", 200, null)
        rows += Read("?start-revision=1&end-revision=$head", 200, null)
        rows += Read("?start-revision-timestamp=$second&end-revision-timestamp=$third", 200, null)
        rows += Read("?start-revision-timestamp=1999-01-01T00:00:00Z&end-revision-timestamp=2999-01-01T00:00:00Z", 200, null)
        // Refused selections.
        for (value in listOf("0", "-1", "${head + 1}", "x", "", "1.0", "4294967297")) rows += Read("?revision=$value", 400, null)
        for ((start, end) in listOf("0" to "1", "3" to "2", "2" to "${head + 1}", "${head + 1}" to "${head + 1}",
            "1" to "${Int.MAX_VALUE}", "x" to "2", "2" to "x", "" to "")) {
            rows += Read("?start-revision=$start&end-revision=$end", 400, null)
        }
        rows += Read("?revision-timestamp=yesterday", 400, null)
        rows += Read("?revision-timestamp=", 400, null)
        rows += Read("?start-revision-timestamp=yesterday&end-revision-timestamp=$third", 400, null)
        rows += Read("?start-revision-timestamp=$second&end-revision-timestamp=tomorrow", 400, null)
        rows += Read("?start-revision-timestamp=$third&end-revision-timestamp=$second", 400, null)
        // A node, with every way to select: the last child of revision 3 does not exist before it.
        val inThird = 4
        rows += Read("?nodeId=1&start-revision=2&end-revision=2", 200, 2)
        rows += Read("?nodeId=1&start-revision=1&end-revision=3", 200, null)
        rows += Read("?nodeId=$inThird&start-revision=3&end-revision=$head", 200, null)
        for (selection in listOf("revision=2", "revision-timestamp=$second", "start-revision=2&end-revision=2",
            "start-revision=2&end-revision=3", "start-revision-timestamp=$second&end-revision-timestamp=$third")) {
            rows += Read("?nodeId=$inThird&$selection", 404, null)
        }
        rows += Read("?nodeId=x&start-revision=2&end-revision=2", 400, null)
        // A query result carries no token (REST-205); an empty query counts as absent.
        rows += Read("?query=1", 200, null)
        rows += Read("?query=1&revision=2", 200, null)
        rows += Read("?query=1&revision=9", 400, null)
        rows += Read("?query=1&nodeId=1", 200, null)
        rows += Read("?query=1&nodeId=99", 404, null)
        rows += Read("?query=&start-revision=2&end-revision=2", 200, 2)
        return rows
    }

    private fun answer(response: HttpResponse<Buffer>): String =
        "${response.statusCode()} ${response.getHeader("ETag")} ${response.getHeader("Content-Type")}"

    private companion object {
        const val HOST = "127.0.0.1"
        const val MESSAGE = "the message"
        val CREATED: Instant = Instant.parse("2020-01-01T00:00:00Z")
        val INSTANT: Instant = Instant.parse("2020-02-03T04:05:06.123456Z")

        /** No resource can record one of these: not an instant, in the future, outside the range. */
        val UNRECORDABLE =
            listOf("yesterday", "", "2999-01-01T00:00:00Z", "+999999999-12-31T23:59:59Z", "+300000-01-01T00:00:00Z", "-999999999-01-01T00:00:00Z")

        /** Nodes of the large subtree; more than an update echoes back. */
        const val LARGE = 6000
    }
}
