package io.sirix.rest.crud

import io.sirix.access.DatabaseConfiguration
import io.sirix.access.Databases
import io.sirix.access.DatabasesInternals
import io.sirix.access.ResourceConfiguration
import io.sirix.access.trx.node.HashType
import io.sirix.io.IOStorage
import io.sirix.rest.crud.RevisionHistoryFixture.Format
import io.sirix.settings.VersioningType
import io.sirix.service.json.shredder.JsonShredder
import io.sirix.spec.Verifies
import io.sirix.utils.CommitTimestamps
import io.vertx.core.Vertx
import io.vertx.core.buffer.Buffer
import io.vertx.core.http.HttpMethod
import io.vertx.ext.web.client.HttpResponse
import io.vertx.ext.web.client.WebClient
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import org.junit.jupiter.params.provider.EnumSource
import java.net.URLEncoder
import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.nio.file.Path
import java.nio.file.StandardOpenOption

/**
 * REST-203: HEAD answers the status, `Content-Type` and `ETag` of the GET of the same request. Each
 * row states what the requirement gives for both methods, beyond the revision selectors that
 * [RestMethodParityTest] covers: the format, a target that does not exist or is gone, the parameters
 * that shape the body, and what a query request says besides the query.
 */
@Tag("offline")
@Timeout(300)
class ReadAnswerParityTest {
    @TempDir
    lateinit var directory: Path

    /** JAPI-103: completed reads release their ownership, including failures after opening. */
    @ParameterizedTest
    @EnumSource(Format::class)
    @Verifies("JAPI-103")
    @Verifies("REST-231")
    fun pathSummaryReleasesOwnershipBeforeAnswering(format: Format) = runBlocking {
        RevisionHistoryFixture(directory)
        val transport = Vertx.vertx()
        val client = WebClient.create(transport)
        try {
            // REST-501's typed success schema is designed ahead of the current route (REST gap note).
            // This test observes the current route's ownership through an ordinary HTTP client.
            OfflineRestServer.withHttp(directory) { _, port ->
                for ((suffix, status) in listOf("" to 200, "?revision=2" to 200, "?revision=bad" to 400)) {
                    val response = send(client, port, HttpMethod.GET, "${format.path}/pathSummary$suffix", emptyMap())
                    assertEquals(status, response.statusCode(), response.bodyAsString())
                    val held = DatabasesInternals.getOpenDatabases().filter { (path, open) ->
                        path.startsWith(directory.toRealPath()) && open.isNotEmpty()
                    }
                    assertEquals(emptyMap<Path, Any>(), held, "ownership after $suffix")
                }
            }
        } finally {
            client.close()
            transport.close().coAwait()
        }
    }

    /** [answer] is `status content-type revision-of-the-token`. */
    private data class Row(val uri: String, val headers: Map<String, String>, val answer: String)

    @ParameterizedTest(name = "{0}")
    @EnumSource(Format::class)
    @Verifies("REST-203")
    fun bothMethodsServeTheStoredFormatUnlessAcceptNamesOnlyTheOther(format: Format) {
        RevisionHistoryFixture(directory)
        val served = "200 ${format.contentType} 4"
        assertAnswers(
            listOf(
                null, "", "*/*", "application/*", "text/html", "text/xml", "application/JSON", format.contentType,
                "application/json, application/xml", "application/xml;q=0.9, application/json", "text/html, */*;q=0.1",
                otherThan(format) + ", */*"
            ).map { accept -> Row(format.path, if (accept == null) emptyMap() else mapOf("Accept" to accept), served) }
        )
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Format::class)
    @Verifies("REST-203")
    fun neitherMethodServesAFormatTheResourceDoesNotStore(format: Format) = runBlocking {
        RevisionHistoryFixture(directory)
        OfflineRestServer.withHttp(directory) { client, port ->
            val get = send(client, port, HttpMethod.GET, format.path, mapOf("Accept" to otherThan(format)))
            val head = send(client, port, HttpMethod.HEAD, format.path, mapOf("Accept" to otherThan(format)))
            assertEquals(answer(get), answer(head))
            assertNotEquals(200, head.statusCode())
        }
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Format::class)
    @Verifies("REST-203")
    fun aMissingDatabaseOrResourceIsNotFound(format: Format) = runBlocking {
        RevisionHistoryFixture(directory)
        val targets = listOf("/nowhere/doc", "/${format.database}/nothing")
        val accepts = listOf(emptyMap(), mapOf("Accept" to format.contentType))
        assertAnswers(
            targets.flatMap { target ->
                accepts.flatMap { accept ->
                    listOf("", "?revision=2", "?nodeId=1", "?query=1").map { Row(target + it, accept, "404 $ERROR null") }
                }
            } + targets.map { Row("$it?nodeId=x", emptyMap(), "400 $ERROR null") }
        )
        OfflineRestServer.withHttp(directory) { client, port ->
            for (target in targets) {
                val update = client.post(port, HOST, "$target?insert=asFirstChild").putHeader("Accept", format.contentType)
                    .putHeader("Content-Type", format.contentType).sendBuffer(Buffer.buffer(if (format.isXml) "<n/>" else "1")).coAwait()
                assertEquals(404, update.statusCode(), target)
            }
        }
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Format::class)
    @Verifies("REST-203")
    @Verifies("REST-213")
    fun aParameterThatShapesTheBodyIsRefusedAlike(format: Format) {
        RevisionHistoryFixture(directory)
        val served = "200 ${format.contentType} 4"
        val refused = "400 $ERROR null"
        val numeric = if (format.isXml) listOf("maxLevel") else
            listOf("maxLevel", "maxChildren", "numberOfNodes", "nextTopLevelNodes", "startNodeKey")
        val rows = ArrayList<Pair<String, String>>()
        for (name in numeric) {
            rows += "?$name=2" to served
            for (value in listOf("x", "", "1.5", "99999999999999999999")) rows += "?$name=$value" to refused
        }
        if (format.isXml) {
            // The JSON parameters do not exist for XML and stay without effect.
            for (name in listOf("maxChildren", "nextTopLevelNodes", "startNodeKey")) rows += "?$name=x" to served
        } else {
            // Node 1 is the container and 2 its first child: 2 is below 1, 1 is not below 2, 99 is no node.
            rows += "?nodeId=1&startNodeKey=2&nextTopLevelNodes=1" to served
            rows += "?nodeId=1&startNodeKey=99" to refused
            rows += "?nodeId=2&startNodeKey=1&nextTopLevelNodes=1" to refused
            // Node 4 exists from revision 3 on.
            rows += "?nodeId=1&startNodeKey=4&nextTopLevelNodes=1&start-revision=3&end-revision=4" to "200 ${format.contentType} null"
            rows += "?nodeId=1&startNodeKey=4&nextTopLevelNodes=1&start-revision=2&end-revision=3" to refused
            rows += "?lastTopLevelNodeKey=1" to refused
        }
        // A missing node is found before the shape of the body it would have.
        rows += "?nodeId=99&maxLevel=x" to "404 $ERROR null"
        rows += "?withMetaData=anything&prettyPrint" to served
        rows += "?withMetaData=anything&prettyPrint=anything" to refused
        assertAnswers(rows.map { (query, answer) -> Row(format.path + query, mapOf("Accept" to format.contentType), answer) })
        // The refusal names what to correct (REST-209).
        runBlocking {
            OfflineRestServer.withHttp(directory) { client, port ->
                for (name in numeric) {
                    val body = send(client, port, HttpMethod.GET, "${format.path}?$name=x", emptyMap()).bodyAsString()!!
                    assertTrue(body.contains(name), body)
                }
            }
        }
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Format::class)
    @Verifies("REST-203")
    @Verifies("REST-403")
    fun aQueryRequestIsRefusedAlikeBeforeTheQueryIsEvaluated(format: Format) {
        RevisionHistoryFixture(directory)
        val served = "200 ${format.contentType} null"
        val refused = "400 $ERROR null"
        val accept = mapOf("Accept" to format.contentType)
        val rows = listOf(
            "startResultSeqIndex=0&endResultSeqIndex=0" to served, "startResultSeqIndex=0" to served,
            "startResultSeqIndex=x" to refused, "startResultSeqIndex=0&endResultSeqIndex=x" to refused,
            "endResultSeqIndex=1" to refused, "startResultSeqIndex=-1" to refused,
            "startResultSeqIndex=1&endResultSeqIndex=0" to refused, "snapshot=x" to refused, "startResultSeqIndex=0&snapshot=x" to refused,
            "commitTimestamp=yesterday" to refused, "commitTimestamp=" to refused, "revision=9" to refused,
            "nodeId=x" to refused, "nodeId=99" to "404 $ERROR null",
            // The parameters of a serialized body do not apply to a query result.
            "maxLevel=x&startNodeKey=x" to served
        ).map { (query, answer) -> Row("${format.path}?query=1&$query", accept, answer) }
        val ifMatch = listOf("*" to served, "\"0000000000000001.1\"" to served, "" to refused, "x" to refused, "\"x\"" to refused)
            .map { (value, answer) -> Row("${format.path}?query=1", accept + ("If-Match" to value), answer) }
        // Without a query nothing is written, so a precondition is ignored whatever it says, as the
        // window and the snapshot are.
        val plain = listOf("If-Match", "If-None-Match").flatMap { name ->
            listOf("*", "x", "\"0000000000000001.1\"").map { Row(format.path, accept + (name to it), "200 ${format.contentType} 4") }
        } + Row("${format.path}?endResultSeqIndex=x&snapshot=x&commitTimestamp=x", accept, "200 ${format.contentType} 4")
        assertAnswers(rows + ifMatch + plain)
    }

    /** The context of a continued query is the revision its snapshot pins, not the most recent one. */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Format::class)
    @Verifies("REST-403")
    fun aSnapshotSelectsTheContextOfBothMethods(format: Format) = runBlocking {
        RevisionHistoryFixture(directory)
        OfflineRestServer.withHttp(directory) { client, port ->
            val window = "query=1&startResultSeqIndex=0&endResultSeqIndex=0"
            val accept = mapOf("Accept" to format.contentType)
            val first = send(client, port, HttpMethod.GET, "${format.path}?$window", accept)
            val token = first.getHeader(QuerySnapshot.SNAPSHOT_HEADER)!!
            val before = "${format.path}?$window&snapshot=$token"
            val inserted = client.post(port, HOST, "${format.path}?nodeId=1&insert=asFirstChild")
                .putHeader("Accept", format.contentType).putHeader("Content-Type", format.contentType)
                .sendBuffer(Buffer.buffer(if (format.isXml) "<n/>" else "7")).coAwait()
            assertEquals(200, inserted.statusCode(), inserted.bodyAsString())
            // The inserted node has the next key, 6; the snapshot does not see it.
            for ((uri, status) in listOf(
                "$before&nodeId=5" to 200, "$before&nodeId=6" to 404, "$before&nodeId=6&revision=5" to 200,
                "${format.path}?$window&nodeId=6" to 200
            )) {
                assertEquals(status, send(client, port, HttpMethod.GET, uri, accept).statusCode(), "GET $uri")
                assertEquals(status, send(client, port, HttpMethod.HEAD, uri, accept).statusCode(), "HEAD $uri")
            }
            for (gone in listOf(format.path, "/${format.database}")) {
                client.delete(port, HOST, gone).putHeader("Accept", format.contentType).send().coAwait()
                for (method in listOf(HttpMethod.GET, HttpMethod.HEAD)) {
                    assertEquals(410, send(client, port, method, before, accept).statusCode(), "$method, $gone is gone")
                }
            }
        }
    }

    /** A query is not evaluated for HEAD, so a fault only its evaluation finds is not HEAD's to report. */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Format::class)
    @Verifies("REST-205")
    fun headDoesNotEvaluateTheQuery(format: Format) = runBlocking {
        RevisionHistoryFixture(directory)
        OfflineRestServer.withHttp(directory) { client, port ->
            for (query in listOf("1 +", "\"a\" + 1", "delete json jn:doc('json-history','doc')[0]")) {
                val head = send(client, port, HttpMethod.HEAD, "${format.path}?query=${encode(query)}", emptyMap())
                assertEquals("200 ${format.contentType} null", answer(head), query)
            }
            assertEquals("200 application/json 4", answer(send(client, port, HttpMethod.HEAD, "/json-history/doc", emptyMap())))
        }
    }

    /** Revision 0 is the empty resource; the first revision a selector can name does not exist yet. */
    @ParameterizedTest(name = "XML {0}")
    @CsvSource("false", "true")
    @Verifies("REST-203")
    @Verifies("REST-205")
    fun aResourceWithoutACommitHasNoRevisionToSelect(xml: Boolean) {
        val path = DescendantCountRestSupport.database(directory, "empty")
        val resource = ResourceConfiguration.newBuilder("doc").build()
        if (xml) {
            Databases.createXmlDatabase(DatabaseConfiguration(path))
            Databases.openXmlDatabase(path).use { it.createResource(resource) }
        } else {
            Databases.createJsonDatabase(DatabaseConfiguration(path))
            Databases.openJsonDatabase(path).use { it.createResource(resource) }
        }
        val past = "2020-01-01T00:00:00Z"
        val future = "2999-01-01T00:00:00Z"
        assertAnswers(
            listOf(
                "revision=0", "revision=1", "revision-timestamp=$past", "revision-timestamp=$future",
                "start-revision=1&end-revision=1", "start-revision-timestamp=$past&end-revision-timestamp=$past",
                "start-revision-timestamp=$past&end-revision-timestamp=$future", "query=1&revision-timestamp=$past"
            ).map { Row("/empty/doc?$it", emptyMap(), "400 $ERROR null") }
        )
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Format::class)
    @Verifies("REST-203")
    @Verifies("REST-209")
    fun aRevisionThatRetentionPrunedIsGoneForEverySelector(format: Format) {
        val fixture = RevisionHistoryFixture(directory)
        prune(format, 2, fixture)
        val second = fixture.committed(format, 2)
        val gone = "410 $ERROR null"
        fun served(revision: Int?) = "200 ${format.contentType} $revision"
        assertAnswers(
            listOf(
                "" to served(4), "?revision=1" to served(1), "?revision=3" to served(3),
                "?revision=2" to gone, "?revision-timestamp=$second" to gone, "?start-revision=2&end-revision=2" to gone,
                "?start-revision=1&end-revision=4" to gone, "?start-revision=3&end-revision=4" to served(null),
                "?start-revision-timestamp=$second&end-revision-timestamp=$second" to gone,
                "?revision=2&nodeId=1" to gone, "?query=1&revision=2" to gone, "?query=1&revision=2&nodeId=1" to gone,
                "?query=1" to served(null), "?revision=9" to "400 $ERROR null"
            ).map { (query, answer) -> Row(format.path + query, emptyMap(), answer) }
        )
    }

    /** REST-209: the other routes that read a pruned revision say so as well, and name it. */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Format::class)
    @Verifies("REST-209")
    fun everyRouteThatReadsAPrunedRevisionAnswersThatItIsGone(format: Format) {
        val fixture = RevisionHistoryFixture(directory)
        prune(format, 2, fixture)
        val gone = mutableListOf(
            "/history", "/history?revisions=4", "/history?startRevision=1&endRevision=2", "/pathSummary?revision=2",
            "?query=${encode("${if (format.isXml) "xn" else "jn"}:doc('${format.database}','${RevisionHistoryFixture.RESOURCE}',2)")}"
        )
        val served = mutableListOf("/history?revisions=2", "/history?startRevision=3&endRevision=4")
        if (!format.isXml) {
            gone += "/diff?first-revision=1&second-revision=2"
            gone += "/diff?first-revision=2&second-revision=3"
            served += "/diff?first-revision=3&second-revision=4"
            gone += "/diff?format=tree&first-revision=2&second-revision=3"
        }
        runBlocking {
            OfflineRestServer.withHttp(directory) { client, port ->
                val expected = gone.map { "$it -> 410, names it: true" } + served.map { "$it -> 200, names it: false" }
                val actual = (gone + served).map {
                    val response = send(client, port, HttpMethod.GET, format.path + it, emptyMap())
                    "$it -> ${response.statusCode()}, names it: ${response.bodyAsString().orEmpty().contains("Revision 2 was pruned")}"
                }
                assertEquals(expected.joinToString("\n"), actual.joinToString("\n"))
            }
        }
    }

    /**
     * The storage layout of the resource decides nothing: after commits, a reopen, a revert and a
     * truncation both methods name the revision served, for every versioning type and window.
     */
    @ParameterizedTest(name = "{0}, window {1}")
    @CsvSource(
        "FULL,1", "FULL,3", "FULL,8", "DIFFERENTIAL,1", "DIFFERENTIAL,3", "DIFFERENTIAL,8", "INCREMENTAL,3", "INCREMENTAL,8",
        "SLIDING_SNAPSHOT,3", "SLIDING_SNAPSHOT,8"
    )
    @Verifies("REST-205")
    fun bothMethodsAgreeForEveryStorageLayout(versioning: VersioningType, window: Int) {
        val path = DescendantCountRestSupport.database(directory, "layout")
        Databases.createJsonDatabase(DatabaseConfiguration(path))
        Databases.openJsonDatabase(path).use { database ->
            database.createResource(
                ResourceConfiguration.newBuilder("doc").versioningApproach(versioning).maxNumberOfRevisionsToRestore(window)
                    .hashType(HashType.ROLLING).build()
            )
            database.beginResourceSession("doc").use { session ->
                session.beginNodeTrx().use { trx ->
                    trx.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[1]"))
                    repeat(9) {
                        trx.moveTo(1)
                        trx.insertNumberValueAsLastChild(1)
                        trx.commit()
                    }
                }
            }
            // Revision 11 has the content of revision 4.
            database.beginResourceSession("doc").use { session ->
                session.beginNodeTrx().use { it.revertTo(4); it.commit() }
            }
        }
        val rows = (1..11).map { Row("/layout/doc?revision=$it", emptyMap(), "200 application/json $it") } +
            // Node 5 is the fourth child: revision 4 has it, and so has the revision that reverted to it.
            listOf(3 to 404, 4 to 200, 11 to 200).map { (revision, status) ->
                Row("/layout/doc?revision=$revision&nodeId=5", emptyMap(), if (status == 200) "200 application/json $revision" else "404 $ERROR null")
            } + Row("/layout/doc?revision=11&nodeId=6", emptyMap(), "404 $ERROR null") +
            Row("/layout/doc", emptyMap(), "200 application/json 11") + Row("/layout/doc?revision=12", emptyMap(), "400 $ERROR null")
        assertAnswers(rows)
        Databases.openJsonDatabase(path).use { database ->
            database.beginResourceSession("doc").use { session -> session.beginNodeTrx().use { it.truncateTo(3) } }
        }
        assertAnswers(
            listOf(
                Row("/layout/doc", emptyMap(), "200 application/json 3"), Row("/layout/doc?revision=3", emptyMap(), "200 application/json 3"),
                Row("/layout/doc?revision=4", emptyMap(), "400 $ERROR null"), Row("/layout/doc?nodeId=5", emptyMap(), "404 $ERROR null")
            )
        )
    }

    /**
     * Sends every row with both methods, compares the whole table with what the rows state and checks
     * that no request left a database open.
     */
    private fun assertAnswers(rows: List<Row>) = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            val expected = StringBuilder()
            val actual = StringBuilder()
            for (row in rows) {
                for (method in listOf(HttpMethod.GET, HttpMethod.HEAD)) {
                    val response = send(client, port, method, row.uri, row.headers)
                    expected.appendLine("$method ${row.uri} ${row.headers} -> ${row.answer}")
                    actual.appendLine("$method ${row.uri} ${row.headers} -> ${answer(response)}")
                    if (method == HttpMethod.HEAD) assertNull(response.body(), "HEAD has no body, ${row.uri}")
                }
            }
            assertEquals(expected.toString(), actual.toString())
            // A served and a refused read alike have closed what they opened when they answer.
            val held = DatabasesInternals.getOpenDatabases().filter { (path, open) -> path.startsWith(directory.toRealPath()) && open.isNotEmpty() }
            assertEquals(emptyMap<Path, Any>(), held)
        }
    }

    private suspend fun send(
        client: WebClient, port: Int, method: HttpMethod, uri: String, headers: Map<String, String>
    ): HttpResponse<Buffer> {
        val request = client.request(method, port, HOST, uri)
        headers.forEach { (name, value) -> request.putHeader(name, value) }
        return request.send().coAwait()
    }

    private fun answer(response: HttpResponse<Buffer>): String =
        "${response.statusCode()} ${response.getHeader("Content-Type")} ${response.getHeader("ETag")?.trim('"')?.substringAfter('.')}"

    private fun prune(format: Format, revision: Int, fixture: RevisionHistoryFixture) {
        val record = ByteBuffer.allocate(IOStorage.REVISIONS_FILE_RECORD_SIZE)
        IOStorage.writePrunedRevisionRecord(record, CommitTimestamps.toEpochMicros(fixture.committed(format, revision)))
        record.flip()
        val resource = DescendantCountRestSupport.database(directory, format.database).resolve("resources").resolve(RevisionHistoryFixture.RESOURCE)
        FileChannel.open(resource.resolve("data").resolve(IOStorage.REVISIONS_FILENAME), StandardOpenOption.WRITE).use { channel ->
            var offset = IOStorage.revisionsFileOffset(revision)
            while (record.hasRemaining()) offset += channel.write(record, offset)
            channel.force(false)
        }
        Databases.clearGlobalCaches()
    }

    private fun otherThan(format: Format) = if (format.isXml) "application/json" else "application/xml"

    private fun encode(value: String): String = URLEncoder.encode(value, Charsets.UTF_8)

    private companion object {
        const val HOST = "127.0.0.1"

        /** The media type of an error object (REST-209). */
        const val ERROR = "application/json"
    }
}
