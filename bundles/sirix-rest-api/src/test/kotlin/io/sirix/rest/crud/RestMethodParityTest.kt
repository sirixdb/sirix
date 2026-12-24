package io.sirix.rest.crud

import io.sirix.rest.crud.RevisionHistoryFixture.Format
import io.sirix.spec.Verifies
import io.vertx.core.buffer.Buffer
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

/**
 * One table over the methods of the resource route that must agree: what GET and HEAD select, for
 * JSON and XML. A row that one method, or one format, answers differently fails and shows the whole
 * table, so a selector that is added to one side only is found here.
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
                    expected.appendLine("${row.query} $method -> ${row.status} $token")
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
    fun theSchemaDeclaresForHeadEverySelectorItDeclaresForGet() {
        val document = DescendantCountRestSupport.openApi(DescendantCountRestSupport.bundledOpenApi())
        fun parameters(method: String): Set<String> {
            val operation = DescendantCountRestSupport.objectAt(document, "paths", "/{database}/{resource}", method)
            return (operation["parameters"] as List<*>)
                .map { DescendantCountRestSupport.resolve(document, it!!)["name"] as String }.toSet()
        }
        val get = parameters("get")
        val selectors = get.filter { it.contains("revision") }.toSet() + setOf("nodeId", "query")
        assertTrue(get.containsAll(selectors))
        assertEquals(selectors, parameters("head"))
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

    private fun answer(response: HttpResponse<Buffer>): String = "${response.statusCode()} ${response.getHeader("ETag")}"

    private companion object {
        const val HOST = "127.0.0.1"
    }
}
