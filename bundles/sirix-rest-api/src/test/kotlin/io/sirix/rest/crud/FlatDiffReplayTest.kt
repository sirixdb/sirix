package io.sirix.rest.crud

import com.google.gson.JsonArray
import io.sirix.access.DatabaseConfiguration
import io.sirix.access.Databases
import io.sirix.access.ResourceConfiguration
import io.sirix.access.trx.node.HashType
import io.sirix.api.json.JsonNodeTrx
import io.sirix.diff.JsonDiffReplay
import io.sirix.diff.JsonDiffReplay.Tree
import io.sirix.diff.JsonRandomEdits
import io.sirix.diff.JsonRandomEdits.Edit
import io.sirix.rest.RouteProbe
import io.sirix.service.json.shredder.JsonShredder
import io.sirix.spec.Verifies
import io.vertx.ext.web.client.WebClient
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Deferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.runBlocking
import net.jqwik.api.Arbitrary
import net.jqwik.api.Example
import net.jqwik.api.ForAll
import net.jqwik.api.Property
import net.jqwik.api.Provide
import net.jqwik.api.Tag
import net.jqwik.api.lifecycle.AfterContainer
import net.jqwik.api.lifecycle.BeforeContainer
import org.junit.jupiter.api.Assertions.assertEquals
import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.atomic.AtomicInteger

/**
 * JAPI-306 and REST-208 for `/diff` on random edits: the answer for any two revisions, applied to the
 * older one, yields the newer one, with and without fragment data, on the first request and on the
 * one a cache may answer. The route takes the older revision first; the last commit reverts to a
 * random revision, so that older content is the newer revision as well.
 */
@Tag("offline")
@Verifies("JAPI-306")
@Verifies("REST-208")
class FlatDiffReplayTest {

    @Example
    fun aFreshContainerServesRequests() = runBlocking {
        val (client, port) = endpoint.await()
        val response = client.get(port, RouteProbe.HOST, "/health").timeout(RouteProbe.LIMIT_MS).send().coAwait()
        assertEquals(200, response.statusCode())
    }

    @Provide
    fun documents(): Arbitrary<String> = JsonRandomEdits.documents()

    @Provide
    fun edits(): Arbitrary<List<Edit>> = JsonRandomEdits.edits(8)

    @Property(tries = 60)
    fun theAnswerAppliedToTheOlderRevisionYieldsTheNewer(
        @ForAll("documents") document: String, @ForAll("edits") edits: List<@JvmSuppressWildcards Edit>,
        @ForAll hashes: Boolean, @ForAll deweyIds: Boolean
    ) = runBlocking {
        val (client, port) = endpoint.await()
        val resource = "r${resources.incrementAndGet()}"
        val revisions = commit(resource, document, edits, hashes, deweyIds)
        for (from in 1 until revisions.size) {
            for (to in from + 1..revisions.size) {
                for (includeData in listOf(true, false)) {
                    val first = diff(client, port, resource, from, to, includeData)
                    assertYields(revisions, from, to, first, includeData)
                    assertEquals(first, diff(client, port, resource, from, to, includeData), "asked again")
                }
            }
        }
    }

    private suspend fun diff(
        client: WebClient, port: Int, resource: String, from: Int, to: Int, includeData: Boolean
    ): JsonArray {
        val response = client.get(port, "127.0.0.1",
            "/$DATABASE/$resource/diff?first-revision=$from&second-revision=$to&include-data=$includeData")
            .send().coAwait()
        assertEquals(200, response.statusCode(), response.bodyAsString())
        return JsonDiffReplay.operations(response.bodyAsString())
    }

    private fun assertYields(revisions: List<Tree>, from: Int, to: Int, operations: JsonArray, includeData: Boolean) {
        val before = revisions[from - 1]
        val after = revisions[to - 1]
        try {
            JsonDiffReplay.assertYields(before, after, operations, includeData)
        } catch (failure: AssertionError) {
            throw AssertionError("/diff $from -> $to, include-data=$includeData: ${failure.message}\n" +
                "first:  $before\nsecond: $after\ndiff:   $operations", failure)
        }
    }

    private fun commit(
        resource: String, document: String, edits: List<Edit>, hashes: Boolean, deweyIds: Boolean
    ): List<Tree> = Databases.openJsonDatabase(databasePath).use { database ->
        database.createResource(ResourceConfiguration.newBuilder(resource)
            .hashType(if (hashes) HashType.ROLLING else HashType.NONE).descendantCounts(hashes)
            .useDeweyIDs(deweyIds).storeDiffs(true).build())
        database.beginResourceSession(resource).use { session ->
            session.beginNodeTrx().use { writer ->
                writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document), JsonNodeTrx.Commit.NO)
                writer.commit()
                for (edit in edits) {
                    if (JsonRandomEdits.apply(writer, edit) && edit.commit()) writer.commit()
                }
                writer.commit()
                writer.revertTo(1 + edits.first().value() % session.mostRecentRevisionNumber)
                writer.commit()
            }
            (1..session.mostRecentRevisionNumber).map { JsonDiffReplay.read(session, it) }
        }
    }

    private companion object {
        const val DATABASE = "db"
        val resources = AtomicInteger()
        lateinit var endpoint: CompletableDeferred<Pair<WebClient, Int>>
        lateinit var finished: CompletableDeferred<Unit>
        lateinit var directory: Path
        lateinit var server: Deferred<Unit>
        val databasePath: Path get() = directory.resolve("sirix-data/$DATABASE")

        /** One server for all tries: [OfflineRestServer] stops it when its block returns. */
        @JvmStatic
        @BeforeContainer
        fun startServer() {
            endpoint = CompletableDeferred()
            finished = CompletableDeferred()
            directory = Files.createTempDirectory("flat-diff-replay")
            Files.createDirectories(databasePath.parent)
            Databases.createJsonDatabase(DatabaseConfiguration(databasePath))
            server = CoroutineScope(Dispatchers.IO).async {
                OfflineRestServer.withHttp(directory) { client, port ->
                    endpoint.complete(client to port)
                    finished.await()
                }
            }
            server.invokeOnCompletion { failure -> failure?.let(endpoint::completeExceptionally) }
        }

        @JvmStatic
        @AfterContainer
        fun stopServer() {
            finished.complete(Unit)
            runBlocking { server.await() }
            directory.toFile().deleteRecursively()
        }
    }
}
