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
 * REST-203 / REST-205: for any combination of revision selectors, `nodeId` and `query`, HEAD answers
 * the status and the `ETag` that GET answers. GET is the oracle, so this holds without deciding what
 * a combination the specification leaves open should select.
 */
@Tag("offline")
class HeadGetSelectionProperty {

    @Property(tries = 400)
    @Verifies("REST-203")
    @Verifies("REST-205")
    fun headAnswersTheStatusAndTokenOfTheSameGet(@ForAll format: Format, @ForAll("selections") selection: Map<String, String>) {
        val query = selection.entries.joinToString("&", prefix = "?") { (name, value) -> "$name=${timestamp(format, value)}" }
        val (get, head) = runBlocking {
            val (client, port) = server.endpoint()
            answer(client.get(port, "127.0.0.1", format.path + query), format) to
                answer(client.head(port, "127.0.0.1", format.path + query), format)
        }
        assertEquals(get, head, "${format.path}$query")
    }

    private suspend fun answer(request: HttpRequest<Buffer>, format: Format): String {
        val response = request.putHeader("Accept", format.contentType).send().coAwait()
        return "${response.statusCode()} ${response.getHeader("ETag")}"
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
