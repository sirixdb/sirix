package io.sirix.rest.crud

import io.sirix.rest.crud.RevisionHistoryFixture.Format
import io.sirix.spec.Verifies
import io.vertx.core.buffer.Buffer
import io.vertx.ext.web.client.HttpRequest
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import net.jqwik.api.Arbitraries
import net.jqwik.api.Arbitrary
import net.jqwik.api.Combinators
import net.jqwik.api.ForAll
import net.jqwik.api.Property
import net.jqwik.api.Provide
import net.jqwik.api.Tag
import net.jqwik.api.lifecycle.AfterContainer
import net.jqwik.api.lifecycle.BeforeContainer
import org.junit.jupiter.api.Assertions.assertEquals
import java.nio.file.Files
import java.nio.file.Path
import java.time.temporal.ChronoUnit

/**
 * REST-203 / REST-205: for any combination of revision selectors, `nodeId`, `query`, `Accept`, a
 * precondition and the parameters that shape the body or the result window, HEAD answers the status,
 * the `Content-Type` and the `ETag` that GET answers. GET is the oracle, so this holds without
 * deciding what a combination the specification leaves open should select.
 */
@Tag("offline")
class HeadGetSelectionProperty {

    @Property(tries = 1500)
    @Verifies("REST-203")
    @Verifies("REST-205")
    fun headAnswersTheStatusTypeAndTokenOfTheSameGet(
        @ForAll format: Format, @ForAll("selections") selection: Map<String, String>,
        @ForAll("shapes") shape: Map<String, String>, @ForAll("headers") headers: Map<String, String>
    ) {
        val query = (selection + shape).entries.joinToString("&", prefix = "?") { (name, value) -> "$name=${timestamp(format, value)}" }
        val (get, head) = runBlocking {
            val (client, port) = server.endpoint()
            answer(client.get(port, "127.0.0.1", format.path + query), headers) to
                answer(client.head(port, "127.0.0.1", format.path + query), headers)
        }
        assertEquals(get, head, "${format.path}$query $headers")
    }

    private suspend fun answer(request: HttpRequest<Buffer>, headers: Map<String, String>): String {
        headers.forEach { (name, value) -> request.putHeader(name, value) }
        val response = request.send().coAwait()
        return "${response.statusCode()} ${response.getHeader("ETag")} ${response.getHeader("Content-Type")}"
    }

    /** `@r` is the commit of revision `r`, `<r` the last microsecond before it. */
    private fun timestamp(format: Format, value: String): String = when {
        value.startsWith("@") -> fixture.committed(format, value.substring(1).toInt()).toString()
        value.startsWith("<") -> fixture.committed(format, value.substring(1).toInt()).minus(1, ChronoUnit.MICROS).toString()
        else -> value
    }

    @Provide
    fun selections(): Arbitrary<Map<String, String>> {
        val numbers = Arbitraries.of("1", "2", "3", "4", "0", "5", "x")
        val instants = Arbitraries.of("@1", "@2", "@3", "@4", "<1", "<2", "<4", "1999-01-01T00:00:00Z", "2999-01-01T00:00:00Z", "x")
        return Combinators.combine(
            numbers.injectNull(0.7), instants.injectNull(0.7),
            numbers.injectNull(0.3), numbers.injectNull(0.3),
            instants.injectNull(0.3), instants.injectNull(0.3),
            Arbitraries.of("0", "1", "3", "5", "99", "x").injectNull(0.6),
            Arbitraries.of("1", "").injectNull(0.8)
        ).`as` { revision, instant, start, end, startInstant, endInstant, nodeId, query ->
            val selection = LinkedHashMap<String, String>()
            fun put(name: String, value: String?) { if (value != null) selection[name] = value }
            put("revision", revision)
            put("revision-timestamp", instant)
            put("start-revision", start)
            put("end-revision", end)
            put("start-revision-timestamp", startInstant)
            put("end-revision-timestamp", endInstant)
            put("nodeId", nodeId)
            put("query", query)
            selection
        }
    }

    /** At most two parameters that shape the body or the window, so that most requests are served. */
    @Provide
    fun shapes(): Arbitrary<Map<String, String>> = Combinators.combine(
        Arbitraries.of(
            "maxLevel", "maxChildren", "numberOfNodes", "nextTopLevelNodes", "startNodeKey", "lastTopLevelNodeKey",
            "withMetaData", "prettyPrint", "startResultSeqIndex", "endResultSeqIndex", "snapshot", "commitTimestamp"
        ),
        Arbitraries.of("0", "1", "2", "3", "5", "-1", "99", "x", "", "2020-01-01T00:00:00Z")
    ).`as` { name, value -> name to value }.list().ofMaxSize(2).map { it.toMap() }

    @Provide
    fun headers(): Arbitrary<Map<String, String>> = Combinators.combine(
        Arbitraries.of(
            "application/json", "application/xml", "*/*", "application/*", "text/html", "application/json, application/xml"
        ).injectNull(0.2),
        Arbitraries.of("*", "x", "", "\"0000000000000001.1\"").injectNull(0.7),
        Arbitraries.of("*", "x").injectNull(0.8)
    ).`as` { accept, ifMatch, ifNoneMatch ->
        listOf("Accept" to accept, "If-Match" to ifMatch, "If-None-Match" to ifNoneMatch)
            .mapNotNull { (name, value) -> value?.let { name to it } }.toMap()
    }

    private companion object {
        lateinit var directory: Path
        lateinit var fixture: RevisionHistoryFixture
        lateinit var server: SharedOfflineServer

        @JvmStatic
        @BeforeContainer
        fun startServer() {
            directory = Files.createTempDirectory("head-get-selection")
            fixture = RevisionHistoryFixture(directory)
            server = SharedOfflineServer(directory)
        }

        @JvmStatic
        @AfterContainer
        fun stopServer() {
            server.stop()
            directory.toFile().deleteRecursively()
        }
    }
}
