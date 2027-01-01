package io.sirix.rest.crud

import com.google.gson.JsonNull
import com.google.gson.JsonParser
import com.google.gson.JsonPrimitive
import io.sirix.access.DatabaseConfiguration
import io.sirix.access.Databases
import io.sirix.access.DatabasesInternals
import io.sirix.access.DatabaseType
import io.sirix.access.ResourceConfiguration
import io.sirix.access.trx.node.InternalNodeTrx
import io.sirix.access.trx.node.InternalResourceSession
import io.sirix.access.trx.node.json.objectvalue.ArrayValue
import io.sirix.api.json.JsonNodeTrx
import io.sirix.api.json.JsonResourceSession
import io.sirix.api.Database
import io.sirix.rest.NoneAuth
import io.sirix.service.json.BasicJsonDiff
import io.sirix.service.json.serialize.JsonSerializer
import io.sirix.service.json.serialize.DiffReadWork
import io.vertx.ext.auth.authorization.AuthorizationProvider
import io.vertx.ext.auth.User
import io.sirix.diff.JsonDiffSidecar
import io.sirix.diff.JsonDiffIntegrity
import io.sirix.exception.SirixRevisionPrunedException
import io.sirix.io.StorageType
import io.sirix.utils.ReplayWorkDiagnostics
import io.sirix.service.json.shredder.JsonShredder
import io.vertx.core.json.JsonObject
import io.vertx.core.Context
import io.vertx.core.Future
import io.vertx.core.Promise
import io.vertx.core.Vertx
import io.vertx.core.http.HttpServerResponse
import io.vertx.core.http.HttpServerRequest
import io.vertx.ext.web.Route
import io.vertx.ext.web.RoutingContext
import io.vertx.ext.web.client.WebClient
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.supervisorScope
import kotlinx.coroutines.withContext
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import org.junit.jupiter.params.provider.ValueSource
import org.mockito.Mockito.mock
import org.mockito.Mockito
import org.mockito.ArgumentCaptor
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.io.TempDir
import java.io.StringWriter
import java.io.IOException
import java.nio.file.Files
import java.nio.file.Path
import java.time.Instant
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.Callable
import java.util.concurrent.locks.ReentrantLock

@Tag("offline")
@Timeout(120)
class DiffCacheIdentityHttpTest {
    @TempDir
    lateinit var directory: Path

    /** FMT-218: filters apply to cached operations, while nonconsecutive pairs are computed. */
    @Test
    fun filteredRequestsUseEligibleSidecarsAndRecomputeInvalidFragments() = runBlocking {
        val databasePath = directory.resolve("sirix-data/database")
        createTwoRevisions(databasePath)
        val sidecar = databasePath.resolve("resources/resource/update-operations/diffFromRev1toRev2.json")
        val document = JsonParser.parseString(Files.readString(sidecar)).asJsonObject
        document.getAsJsonArray("diffs")[0].asJsonObject.getAsJsonObject("update")
            .addProperty("value", "CACHED-OPERATIONS")
        JsonDiffIntegrity.add(document)
        Files.writeString(sidecar, document.toString())
        OfflineRestServer.withHttp(directory) { client, port ->
            for (includeData in listOf(false, true)) {
                val selected = diff(client, port, includeData, "&startNodeKey=2")
                assertEquals("CACHED-OPERATIONS", selected.getJsonArray("diffs")
                    .getJsonObject(0).getJsonObject("update").getString("value"))
                assertPublic(selected)
                assertEquals(0, diff(client, port, includeData, "&startNodeKey=3").getJsonArray("diffs").size())
            }
            // A well-formed cache can still reference a fragment no longer resolvable in the tree.
            val payload = document.getAsJsonArray("diffs")[0].asJsonObject.remove("update").asJsonObject
            payload.addProperty("nodeKey", 99999)
            payload.addProperty("type", "jsonFragment")
            payload.remove("value")
            payload.addProperty("insertPositionNodeKey", 1)
            payload.addProperty("insertPosition", "asFirstChild")
            document.getAsJsonArray("diffs")[0].asJsonObject.add("insert", payload)
            JsonDiffIntegrity.add(document)
            Files.writeString(sidecar, document.toString())
            for (includeData in listOf(false, true)) {
                for (filter in listOf("&startNodeKey=2", "")) {
                    val fallback = diff(client, port, includeData, filter)
                    assertEquals("ORIGINAL-TIMELINE", fallback.getJsonArray("diffs")
                        .getJsonObject(0).getJsonObject("update").getString("value"))
                }
            }
            Databases.openJsonDatabase(databasePath).use { database ->
                database.beginResourceSession("resource").use { session ->
                    session.beginNodeTrx().use { writer ->
                        assertTrue(writer.moveTo(3))
                        writer.setStringValue("THIRD-REVISION")
                        writer.commit()
                    }
                }
            }
            document.addProperty("new-revision", 3)
            document.getAsJsonArray("diffs")[0].asJsonObject.remove("insert")
            payload.addProperty("nodeKey", 2)
            payload.addProperty("type", "string")
            payload.addProperty("value", "INELIGIBLE-CACHE")
            document.getAsJsonArray("diffs")[0].asJsonObject.add("update", payload)
            JsonDiffIntegrity.add(document)
            Files.writeString(sidecar.resolveSibling("diffFromRev1toRev3.json"), document.toString())
            for (filter in listOf("&startNodeKey=1", "")) {
                val response = client.get(port, "127.0.0.1",
                    "/database/resource/diff?first-revision=1&second-revision=3&include-data=true$filter")
                    .send().coAwait()
                assertEquals(200, response.statusCode(), response.bodyAsString())
                val changes = requireNotNull(response.bodyAsJsonObject()).getJsonArray("diffs")
                assertEquals(2, changes.size())
                assertEquals(setOf("ORIGINAL-TIMELINE", "THIRD-REVISION"), changes.map {
                    (it as JsonObject).getJsonObject("update").getString("value")
                }.toSet())
            }
        }
    }

    /**
     * REST-208 / FMT-218: a filtered flat diff serves the sidecar's own operations in the subtree down to
     * `maxDepth` levels below the start node, that level included. With `include-data=true` every
     * selected inserted or replacing fragment carries its subtree serialized in the new revision, and
     * without it none carries data. The unfiltered enriched diff hydrates every fragment of the sidecar.
     */
    @Test
    fun filteredSidecarDiffSelectsFragmentsByDepthAndHydratesTheirData(): Unit = runBlocking {
        val databasePath = directory.resolve("sirix-data/database")
        val changes = createFragmentRevisions(databasePath)
        val data = serializedInRevision2(databasePath, changes.inserted, changes.insertedBelowDepth, changes.replacing)
        val probe = DiffReadObservation.binding()
        OfflineRestServer.withHttp(directory) { client, port ->
            for (includeData in listOf(true, false)) {
                val selected = diff(client, port, includeData, "&startNodeKey=${changes.start}&maxDepth=2")
                assertEquals("CACHED-OPERATIONS", selected.change("update", changes.updated)?.getString("value"))
                assertNull(selected.change("insert", changes.insertedBelowDepth), "three levels below the start node")
                for ((kind, key) in listOf("insert" to changes.inserted, "replace" to changes.replacing)) {
                    val change = requireNotNull(selected.change(kind, key)) { "$kind $key is in the selection" }
                    if (includeData) assertEquals(data.getValue(key), change.getString("data"), "$kind $key")
                    else assertFalse(change.containsKey("data"), "$kind $key")
                }
                assertPublic(selected)
            }
            // Awaiting the whole request includes the enriched cache it publishes after responding.
            probe.observe("enriched").use { monitor ->
                val enriched = diff(client, port, true, observation = "enriched")
                withContext(Dispatchers.IO) { monitor.awaitFinished() }
                assertEquals("CACHED-OPERATIONS", enriched.change("update", changes.updated)?.getString("value"))
                for ((kind, key) in listOf("insert" to changes.inserted, "insert" to changes.insertedBelowDepth,
                    "replace" to changes.replacing)) {
                    assertEquals(data.getValue(key), enriched.change(kind, key)?.getString("data"), "$kind $key")
                }
            }
        }
    }

    /**
     * REST-208: the sidecar and the computed diff represent the same change. Each fragment entry a
     * request receives from the retained sidecar equals the one it receives once the sidecar is gone,
     * a cache miss under FMT-218: for the filtered request with and without data and the unfiltered
     * enriched diff.
     */
    @Test
    fun sidecarAndComputedFlatDiffsCarryTheSameFragmentEntries(): Unit = runBlocking {
        val databasePath = directory.resolve("sirix-data/database")
        val changes = createFragmentRevisions(databasePath)
        val updates = databasePath.resolve("resources/resource/update-operations")
        val requests = listOf(true to "&startNodeKey=${changes.start}&maxDepth=2",
            false to "&startNodeKey=${changes.start}&maxDepth=2", true to "")
        val fragments = listOf("insert" to changes.inserted, "insert" to changes.insertedBelowDepth,
            "replace" to changes.replacing)
        val probe = DiffReadObservation.binding()
        OfflineRestServer.withHttp(directory) { client, port ->
            // Awaiting each whole request includes the enriched cache the unfiltered one publishes.
            suspend fun responses() = requests.map { (includeData, filter) ->
                probe.observe("parity").use { monitor ->
                    val response = diff(client, port, includeData, filter, "parity")
                    withContext(Dispatchers.IO) { monitor.awaitFinished() }
                    response
                }
            }
            val fromSidecar = responses()
            Files.delete(updates.resolve("diffFromRev1toRev2.json"))
            Files.delete(updates.resolve("diffFromRev1toRev2-enriched.json"))
            val computed = responses()
            val mismatches = mutableListOf<String>()
            for ((index, request) in requests.withIndex()) {
                // The tampered value proves the sidecar served the first pass, the original one the computation.
                assertEquals("CACHED-OPERATIONS", fromSidecar[index].change("update", changes.updated)?.getString("value"))
                assertEquals("y", computed[index].change("update", changes.updated)?.getString("value"))
                for ((kind, key) in fragments) {
                    val recorded = fromSidecar[index].change(kind, key)
                    val compared = computed[index].change(kind, key)
                    if (recorded != compared) {
                        mismatches.add("include-data=${request.first}${request.second} $kind $key: sidecar $recorded, computed $compared")
                    }
                }
            }
            assertEquals(emptyList<String>(), mismatches)
        }
    }

    /**
     * REST-208: a filtered diff anchored at a node that the second revision deleted holds that node's
     * delete and nothing else, whether the sidecar serves it or, once the sidecar is gone, the
     * computed comparison does.
     */
    @Test
    fun aDiffAnchoredAtADeletedNodeHoldsOnlyItsDeleteFromEitherSource(): Unit = runBlocking {
        val databasePath = directory.resolve("sirix-data/database")
        val deleted = createRevisionDeletingTheLastItem(databasePath)
        OfflineRestServer.withHttp(directory) { client, port ->
            val fromSidecar = diff(client, port, false, "&startNodeKey=$deleted")
            Files.delete(databasePath.resolve("resources/resource/update-operations/diffFromRev1toRev2.json"))
            val computed = diff(client, port, false, "&startNodeKey=$deleted")
            for ((source, response) in listOf("sidecar" to fromSidecar, "computed" to computed)) {
                val changes = response.getJsonArray("diffs").map { operation ->
                    val entry = (operation as JsonObject).first()
                    "${entry.key} ${(entry.value as JsonObject).getLong("nodeKey")}"
                }
                assertEquals(listOf("delete $deleted"), changes, source)
            }
        }
    }

    /** FMT-218 / CONV-301: a resource without Dewey metadata cannot use subtree sidecars. */
    @Test
    fun filteredRequestsWithoutDeweyMetadataDoNotReadSidecars() = runBlocking {
        createTwoRevisions(directory.resolve("sirix-data/database"), false)
        assertTrue(ReplayWorkDiagnostics.ENABLED)
        OfflineRestServer.withHttp(directory) { client, port ->
            for (includeData in listOf(false, true)) {
                val before = ReplayWorkDiagnostics.sidecarReads()
                val selected = diff(client, port, includeData, "&startNodeKey=2")
                assertEquals("ORIGINAL-TIMELINE", selected.getJsonArray("diffs")
                    .getJsonObject(0).getJsonObject("update").getString("value"))
                assertEquals(0L, ReplayWorkDiagnostics.sidecarReads() - before,
                    "subtree selection without Dewey IDs must compute directly")
            }
        }
    }

    /** FMT-218: exhausting the one recomputation fails and never publishes either old result. */
    @Test
    fun repeatedlyChangingHistoryFailsAfterOneRecomputation() {
        val databasePath = directory.resolve("database")
        createTwoRevisions(databasePath)
        Databases.openJsonDatabase(databasePath).use { database ->
            database.beginResourceSession("resource").use { session ->
                val handler = DiffHandler(directory, mock(AuthorizationProvider::class.java))
                var computations = 0
                assertThrows(IllegalStateException::class.java) {
                    handler.diffForCurrentIncarnation(session, "database", "resource", 1, 2, true, true) {
                        computations++
                        session.beginNodeTrx().use { writer -> writer.truncateTo(1) }
                        session.beginNodeTrx().use { writer ->
                            val internal = writer as InternalNodeTrx<*>
                            internal.setBulkInsertion(true)
                            assertTrue(writer.moveTo(2))
                            writer.setStringValue("REISSUED-$computations")
                            writer.commit()
                            internal.setBulkInsertion(false)
                        }
                        "{\"diffs\":[]}"
                    }
                }
                assertEquals(2, computations)
                assertFalse(Files.exists(session.resourceConfig.resource
                    .resolve("update-operations/diffFromRev1toRev2-enriched.json")))
                assertWriterCanCommit(session)
            }
        }
    }

    /** FMT-218: distinct filtered requests do not share an unfiltered in-flight/cache key. */
    @Test
    fun concurrentFilteredComputationsRemainIndependent() {
        val databasePath = directory.resolve("database")
        createTwoRevisions(databasePath)
        Databases.openJsonDatabase(databasePath).use { database ->
            database.beginResourceSession("resource").use { session ->
                val handler = DiffHandler(directory, mock(AuthorizationProvider::class.java))
                val entered = CountDownLatch(1)
                val release = CountDownLatch(1)
                Executors.newFixedThreadPool(2).use { workers ->
                    val first = workers.submit<String> {
                        handler.diffForCurrentIncarnation(session, "database", "resource", 1, 2, false, false) {
                            entered.countDown()
                            assertTrue(release.await(10, TimeUnit.SECONDS))
                            "{\"diffs\":[\"FIRST-SUBTREE\"]}"
                        }
                    }
                    try {
                        assertTrue(entered.await(10, TimeUnit.SECONDS))
                        val second = workers.submit<String> {
                            handler.diffForCurrentIncarnation(session, "database", "resource", 1, 2, false, false) {
                                "{\"diffs\":[\"SECOND-SUBTREE\"]}"
                            }
                        }
                        assertEquals("{\"diffs\":[\"SECOND-SUBTREE\"]}", second.get(10, TimeUnit.SECONDS))
                    } finally {
                        release.countDown()
                    }
                    assertEquals("{\"diffs\":[\"FIRST-SUBTREE\"]}", first.get(10, TimeUnit.SECONDS))
                }
                assertWriterCanCommit(session)
            }
        }
    }

    /** FMT-218 / FMT-104: cache hits cannot bypass either revision's readable-history check. */
    @ParameterizedTest
    @CsvSource("1", "2")
    fun cachedDiffCannotServeAPrunedRevision(prunedRevision: Int) {
        val databasePath = directory.resolve("database")
        createTwoRevisions(databasePath)
        Databases.openJsonDatabase(databasePath).use { database ->
            database.beginResourceSession("resource").use { session ->
                // The engine owns retention decisions. Inject its documented refusal at that
                // boundary while keeping the real persisted cache and the handler executable.
                val admitted = Mockito.spy(session)
                val retention = SirixRevisionPrunedException(prunedRevision, Instant.EPOCH)
                Mockito.doThrow(retention).`when`(admitted as InternalResourceSession<*, *>).assertAccess(prunedRevision)
                val handler = DiffHandler(directory, mock(AuthorizationProvider::class.java))
                var computations = 0
                val refused = assertThrows(SirixRevisionPrunedException::class.java) {
                    handler.diffForCurrentIncarnation(admitted, "database", "resource", 1, 2, false, true) {
                        computations++
                        "{\"diffs\":[]}"
                    }
                }
                assertSame(retention, refused)
                assertEquals(0, computations)
            }
        }
    }

    private fun assertWriterCanCommit(session: JsonResourceSession) {
        Executors.newSingleThreadExecutor().use { worker ->
            worker.submit {
                val lock = (session as InternalResourceSession<*, *>).commitLock
                assertTrue(lock.tryLock(), "FMT-218 must release admission/publication locks for other writers")
                try {
                    session.beginNodeTrx().use { writer -> writer.commit() }
                } finally {
                    lock.unlock()
                }
            }.get(10, TimeUnit.SECONDS)
        }
    }

    /**
     * FMT-218 / TXN-615: filtered diff readers are released before retiring their owner, also when the
     * start node was deleted and the sidecar's subtree is anchored in the old revision (REST-208).
     */
    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    fun filteredDiffReleasesItsTransactionBeforeSessionRetirement(startNodeDeleted: Boolean): Unit = runBlocking {
        val databasePath = directory.resolve("database")
        val startNode = if (startNodeDeleted) {
            val deleted = createRevisionDeletingTheLastItem(databasePath)
            val sidecar = databasePath.resolve("resources/resource/update-operations/diffFromRev1toRev2.json")
            val document = JsonParser.parseString(Files.readString(sidecar)).asJsonObject
            document.getAsJsonArray("diffs")[0].asJsonObject.getAsJsonObject("delete")
                .addProperty("path", "/CACHED-OPERATIONS")
            JsonDiffIntegrity.add(document)
            Files.writeString(sidecar, document.toString())
            deleted
        } else {
            createTwoRevisions(databasePath)
            2L
        }
        Databases.openJsonDatabase(databasePath).use { database ->
            database.beginResourceSession("resource").use { session ->
                val ownedSession = Mockito.spy(session)
                Mockito.doAnswer { call ->
                    assertEquals(0, ownedSession.activeTrxCount(), "the request must release its owned readers")
                    call.callRealMethod()
                }.`when`(ownedSession).close()
                val openedDatabase = Mockito.spy(database)
                Mockito.doReturn(ownedSession).`when`(openedDatabase).beginResourceSession("resource")
                Mockito.doNothing().`when`(openedDatabase).close()
                val ctx = mock(RoutingContext::class.java)
                val vertx = mock(Vertx::class.java)
                val context = mock(Context::class.java)
                val response = mock(HttpServerResponse::class.java, Mockito.RETURNS_SELF)
                val route = mock(Route::class.java)
                Mockito.`when`(ctx.vertx()).thenReturn(vertx)
                Mockito.`when`(vertx.orCreateContext).thenReturn(context)
                Mockito.`when`(context.executeBlocking(Mockito.any<Callable<String?>>(), Mockito.eq(false))).thenAnswer { call ->
                    try {
                        Future.succeededFuture(call.getArgument<Callable<String?>>(0).call())
                    } catch (failure: Exception) {
                        Future.failedFuture<String?>(failure)
                    }
                }
                Mockito.`when`(ctx.pathParam("database")).thenReturn("database")
                Mockito.`when`(ctx.pathParam("resource")).thenReturn("resource")
                Mockito.`when`(ctx.get<User>("user")).thenReturn(NoneAuth.createUser())
                for ((name, values) in mapOf("first-revision" to listOf("1"), "second-revision" to listOf("2"),
                    "startNodeKey" to listOf(startNode.toString()), "maxDepth" to emptyList(),
                    "include-data" to listOf("false"))) {
                    Mockito.`when`(ctx.queryParam(name)).thenReturn(values)
                }
                Mockito.`when`(ctx.response()).thenReturn(response)
                Mockito.`when`(ctx.currentRoute()).thenReturn(route)
                Mockito.mockStatic(Databases::class.java).use { storage ->
                    storage.`when`<DatabaseType> { Databases.getDatabaseType(databasePath) }.thenReturn(DatabaseType.JSON)
                    storage.`when`<Database<JsonResourceSession>> { Databases.openJsonDatabase(databasePath) }
                        .thenReturn(openedDatabase)
                    assertEquals(route, DiffHandler(directory, mock(AuthorizationProvider::class.java)).handle(ctx))
                }
                val body = ArgumentCaptor.forClass(String::class.java)
                Mockito.verify(response).write(body.capture())
                val served = JsonObject(body.value).getJsonArray("diffs")
                if (startNodeDeleted) {
                    // The tampered path proves the sidecar served it; the deletion is the subtree's only change.
                    assertEquals(1, served.size(), served.encode())
                    val deleted = served.getJsonObject(0).getJsonObject("delete")
                    assertEquals(startNode, deleted.getLong("nodeKey"))
                    assertEquals("/CACHED-OPERATIONS", deleted.getString("path"))
                } else {
                    assertEquals("ORIGINAL-TIMELINE", served.getJsonObject(0).getJsonObject("update").getString("value"))
                }
            }
        }
    }

    /**
     * FMT-218: a completed request publishes its enriched cache only under the commit lock that the
     * truncate transition holds, enriches the retained sidecar with one read, releases the lock for
     * writers, and a later request is served with one cache read and no comparison.
     */
    @Test
    fun enrichedCacheIsPublishedUnderTheCommitLockAndServedWithOneRead(): Unit = runBlocking {
        val databasePath = directory.resolve("sirix-data/database")
        createTwoRevisions(databasePath)
        val enriched = databasePath.resolve("resources/resource/update-operations/diffFromRev1toRev2-enriched.json")
        val probe = DiffReadObservation.binding()
        OfflineRestServer.withHttp(directory) { client, port ->
            // This handle keeps the database instance, and with it the shared commit lock, open throughout.
            Databases.openJsonDatabase(databasePath).use { database ->
                database.beginResourceSession("resource").use { session ->
                    val lock = (session as InternalResourceSession<*, *>).commitLock as ReentrantLock
                    probe.observe("publish", DiffReadObservation.Hold.FINISHED).use { monitor ->
                        val published = coroutineScope {
                            val request = async { diff(client, port, true, observation = "publish") }
                            withContext(Dispatchers.IO) { monitor.awaitHeld() }
                            // Taken as the truncate transition takes it, after the result was validated.
                            lock.lock()
                            try {
                                monitor.release()
                                val response = request.await()
                                while (!lock.hasQueuedThreads() && !Files.exists(enriched)) Thread.onSpinWait()
                                assertFalse(Files.exists(enriched), "FMT-218 publishes only under the commit lock")
                                response
                            } finally {
                                lock.unlock()
                            }
                        }
                        withContext(Dispatchers.IO) { monitor.awaitFinished() }
                        val end = monitor.snapshot()
                        assertEquals(published.getJsonArray("diffs"), JsonObject(Files.readString(enriched)).getJsonArray("diffs"))
                        assertEquals(1L, end.filesWritten)
                        assertEquals(mapOf("diffFromRev1toRev2.json" to 1), end.fileReads)
                        assertWriterCanCommit(session)
                        probe.observe("cached").use { cached ->
                            assertEquals(published, diff(client, port, true, observation = "cached"))
                            withContext(Dispatchers.IO) { cached.awaitFinished() }
                            val served = cached.snapshot()
                            assertEquals(mapOf("diffFromRev1toRev2-enriched.json" to 1), served.fileReads)
                            assertFalse(served.comparisonStarted)
                            assertEquals(0L, served.filesWritten)
                        }
                    }
                }
            }
            assertRequestHandlesReleased(databasePath)
        }
    }

    /**
     * REST-310 / REST-209: an interrupted response must leave no update-operations file behind.
     * After completion, a fatal failure in the auxiliary cache still reaches the request failure
     * boundary so that the server's fatal-error policy sees it. Both paths release all handles.
     */
    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    fun responseAndCacheFailuresReleaseTheRequest(afterCompletion: Boolean): Unit = runBlocking {
        val databasePath = directory.resolve("database")
        createTwoRevisions(databasePath)
        val operations = databasePath.resolve("resources/resource/update-operations")
        val enriched = operations.resolve("diffFromRev1toRev2-enriched.json")
        val compact = operations.resolve("diffFromRev1toRev2.json")
        val before = Files.readString(compact)
        val ctx = mock(RoutingContext::class.java)
        val vertx = mock(Vertx::class.java)
        val context = mock(Context::class.java)
        val response = mock(HttpServerResponse::class.java, Mockito.RETURNS_SELF)
        val completion = Promise.promise<Void>()
        Mockito.`when`(ctx.vertx()).thenReturn(vertx)
        Mockito.`when`(vertx.orCreateContext).thenReturn(context)
        Mockito.`when`(context.executeBlocking(Mockito.any<Callable<String?>>(), Mockito.eq(false))).thenAnswer { call ->
            Future.succeededFuture(call.getArgument<Callable<String?>>(0).call())
        }
        Mockito.`when`(ctx.pathParam("database")).thenReturn("database")
        Mockito.`when`(ctx.pathParam("resource")).thenReturn("resource")
        Mockito.`when`(ctx.get<User>("user")).thenReturn(NoneAuth.createUser())
        Mockito.`when`(ctx.queryParam("first-revision")).thenReturn(listOf("1"))
        Mockito.`when`(ctx.queryParam("second-revision")).thenReturn(listOf("2"))
        Mockito.`when`(ctx.queryParam("include-data")).thenReturn(listOf("true"))
        Mockito.`when`(ctx.response()).thenReturn(response)
        Mockito.`when`(ctx.currentRoute()).thenReturn(mock(Route::class.java))
        Mockito.`when`(response.end()).thenReturn(completion.future())
        val httpRequest = mock(HttpServerRequest::class.java)
        Mockito.`when`(ctx.request()).thenReturn(httpRequest)
        val observation = "cache-failure-$afterCompletion"
        Mockito.`when`(httpRequest.getHeader("X-Test-Observation")).thenReturn(observation)
        val failure = if (afterCompletion) InternalError("cache publication failed")
            else IOException("response connection lost")
        val observer = object : DiffReadWork.Observer {
            override fun fileWritten() {
                assertTrue(afterCompletion)
                assertTrue(completion.future().succeeded())
                throw failure
            }
        }
        DiffReadObservers.register(observation, observer).use {
            supervisorScope {
                val request = async(start = CoroutineStart.UNDISPATCHED) {
                    DiffHandler(directory, mock(AuthorizationProvider::class.java)).handle(ctx)
                }
                Mockito.verify(response).end()
                assertFalse(request.isCompleted)
                assertFalse(Files.exists(enriched))
                if (afterCompletion) completion.complete() else completion.fail(failure)
                val received = runCatching { request.await() }.exceptionOrNull()
                assertEquals(failure.javaClass, received?.javaClass)
                assertEquals(failure.message, received?.message)
            }
        }
        assertEquals(afterCompletion, Files.exists(enriched))
        assertEquals(before, Files.readString(compact))
        assertTrue(DatabasesInternals.getOpenDatabases()[databasePath.toRealPath()].isNullOrEmpty())
    }

    @Test
    fun enrichedAndCompactDiffsFollowTheLiveTimelineAfterTruncate() = runBlocking {
        val databasePath = directory.resolve("sirix-data/database")
        createTwoRevisions(databasePath)

        OfflineRestServer.withHttp(directory) { client, port ->
            val original = diff(client, port, true)
            assertEquals("ORIGINAL-TIMELINE", original.getJsonArray("diffs")
                .getJsonObject(0).getJsonObject("update").getString("value"))
            assertPublic(original)
            assertPublic(diff(client, port, false))
            val cache = databasePath.resolve("resources/resource/update-operations/diffFromRev1toRev2-enriched.json")
            val destroyed = Files.readString(cache)
            val originalId = JsonParser.parseString(destroyed).asJsonObject.get("incarnation-id").asString
            assertEquals(original, diff(client, port, true))

            Databases.openJsonDatabase(databasePath).use { database ->
                database.beginResourceSession("resource").use { session ->
                    assertEquals(ResourceConfiguration.formatIncarnationId(session.resourceConfig.incarnationId), originalId)
                    session.beginNodeTrx().use { writer ->
                        assertTrue(writer.moveTo(2))
                        writer.setStringValue("THIRD-REVISION")
                        writer.commit()
                    }
                    session.beginNodeTrx().use { writer -> writer.truncateTo(2) }
                    assertEquals(ResourceConfiguration.formatIncarnationId(session.resourceConfig.incarnationId),
                        JsonParser.parseString(Files.readString(cache)).asJsonObject.get("incarnation-id").asString)
                }
            }
            assertEquals(original, diff(client, port, true))

            val sidecar = cache.resolveSibling("diffFromRev1toRev2.json")
            val removedSidecar = Files.readAllBytes(sidecar)
            Databases.openJsonDatabase(databasePath).use { database ->
                database.beginResourceSession("resource").use { session ->
                    session.beginNodeTrx().use { writer -> writer.truncateTo(1) }
                    assertFalse(Files.exists(cache), "FMT-218 removes enriched caches above the frontier")
                    session.beginNodeTrx().use { writer ->
                        val internal = writer as InternalNodeTrx<*>
                        internal.setBulkInsertion(true)
                        assertTrue(writer.moveTo(2))
                        writer.setStringValue("NEW-TIMELINE")
                        writer.commit()
                        internal.setBulkInsertion(false)
                    }
                    assertFalse(Files.exists(sidecar))
                }
            }

            val computed = diff(client, port, true)
            assertNewTimeline(computed)
            val computedCompact = diff(client, port, false)
            assertNewTimeline(computedCompact)
            // FMT-218: the removed sidecar restored byte for byte is refused once, counted, and the same
            // computed diff is served after one read of it.
            assertTrue(ReplayWorkDiagnostics.ENABLED)
            Files.write(sidecar, removedSidecar)
            val refusals = ReplayWorkDiagnostics.sidecarIdentityRefusals()
            DiffReadObservation.binding().observe("restored").use { monitor ->
                assertEquals(computedCompact, diff(client, port, false, observation = "restored"))
                withContext(Dispatchers.IO) { monitor.awaitFinished() }
                assertEquals(mapOf("diffFromRev1toRev2.json" to 1), monitor.snapshot().fileReads)
            }
            assertEquals(1L, ReplayWorkDiagnostics.sidecarIdentityRefusals() - refusals)
            Files.writeString(cache, destroyed)
            assertNewTimeline(diff(client, port, true))

            val invalidIds = listOf(null, JsonNull.INSTANCE, JsonPrimitive(1), JsonPrimitive("1"),
                JsonPrimitive("ABCDEF0123456789"), JsonPrimitive("g000000000000001"))
            for (identity in invalidIds) {
                val stale = JsonParser.parseString(destroyed).asJsonObject
                if (identity == null) stale.remove(JsonDiffSidecar.INCARNATION_ID_FIELD)
                else stale.add(JsonDiffSidecar.INCARNATION_ID_FIELD, identity)
                Files.writeString(cache, stale.toString())
                assertNewTimeline(diff(client, port, true))
            }

            for (field in listOf("sirix-diff-format", "operation-count", "operations-sha256")) {
                val invalid = JsonParser.parseString(Files.readString(cache)).asJsonObject
                invalid.add(field, JsonPrimitive(1))
                invalid.add("diffs", JsonParser.parseString(destroyed).asJsonObject.get("diffs"))
                Files.writeString(cache, invalid.toString())
                assertNewTimeline(diff(client, port, true))
            }
            assertEquals(computed, diff(client, port, true))
        }
    }

    @ParameterizedTest
    @CsvSource("true,true,true", "false,true,true", "true,false,true", "false,false,true",
        "true,true,false", "false,true,false", "true,false,false", "false,false,false")
    fun aResultCrossingTruncateIsNeverServedOrPublished(includeData: Boolean, cacheable: Boolean, reissue: Boolean) {
        val databasePath = directory.resolve("database")
        createTwoRevisions(databasePath)
        Databases.openJsonDatabase(databasePath).use { database ->
            database.beginResourceSession("resource").use { session ->
                val handler = DiffHandler(directory, mock(AuthorizationProvider::class.java))
                val cache = session.resourceConfig.resource.resolve("update-operations/diffFromRev1toRev2-enriched.json")
                Files.deleteIfExists(cache.resolveSibling("diffFromRev1toRev2.json"))
                var computations = 0
                val resolve = {
                    handler.diffForCurrentIncarnation(session, "database", "resource", 1, 2, includeData, cacheable) {
                        val body = BasicJsonDiff("database").generateDiff(session, 1, 2, 0, Long.MAX_VALUE, includeData)
                        computations++
                        if (computations == 1) {
                            assertTrue(body.contains("ORIGINAL-TIMELINE"))
                            session.beginNodeTrx().use { writer -> writer.truncateTo(1) }
                            if (reissue) {
                                session.beginNodeTrx().use { writer ->
                                    val internal = writer as InternalNodeTrx<*>
                                    internal.setBulkInsertion(true)
                                    assertTrue(writer.moveTo(2))
                                    writer.setStringValue("NEW-TIMELINE")
                                    writer.commit()
                                    internal.setBulkInsertion(false)
                                }
                            }
                        }
                        body
                    }
                }
                if (reissue) {
                    assertNewTimeline(JsonObject(resolve()))
                    assertEquals(2, computations, "FMT-218 discards the old result and recomputes once")
                    if (includeData && cacheable) {
                        val persisted = JsonObject(Files.readString(cache))
                        assertTrue(persisted.toString().contains("NEW-TIMELINE"))
                        assertFalse(persisted.toString().contains("ORIGINAL-TIMELINE"))
                        assertEquals(ResourceConfiguration.formatIncarnationId(session.resourceConfig.incarnationId),
                            persisted.getString("incarnation-id"))
                    } else {
                        assertFalse(Files.exists(cache))
                    }
                } else {
                    assertThrows(RuntimeException::class.java) { resolve() }
                    assertEquals(1, computations, "a removed revision pair must fail before recomputation")
                    assertFalse(Files.exists(cache))
                }
            }
        }
    }

    private fun createTwoRevisions(databasePath: Path, deweyIds: Boolean = true) {
        Files.createDirectories(databasePath.parent)
        Databases.createJsonDatabase(DatabaseConfiguration(databasePath))
        Databases.openJsonDatabase(databasePath).use { database ->
            database.createResource(
                ResourceConfiguration.newBuilder("resource")
                    .storageType(StorageType.FILE_CHANNEL).useDeweyIDs(deweyIds).build()
            )
            database.beginResourceSession("resource").use { session ->
                session.beginNodeTrx().use { writer ->
                    writer.insertSubtreeAsFirstChild(
                        JsonShredder.createStringReader("[\"bar\",\"baz\"]"), JsonNodeTrx.Commit.NO
                    )
                    writer.commit()
                }
                session.beginNodeTrx().use { writer ->
                    assertTrue(writer.moveTo(2))
                    writer.setStringValue("ORIGINAL-TIMELINE")
                    writer.commit()
                }
            }
        }
    }

    /** Revision 2 deletes the array's last item; its key names a start node absent from revision 2. */
    private fun createRevisionDeletingTheLastItem(databasePath: Path): Long {
        Files.createDirectories(databasePath.parent)
        Databases.createJsonDatabase(DatabaseConfiguration(databasePath))
        Databases.openJsonDatabase(databasePath).use { database ->
            database.createResource(
                ResourceConfiguration.newBuilder("resource").storageType(StorageType.FILE_CHANNEL).useDeweyIDs(true).build()
            )
            database.beginResourceSession("resource").use { session ->
                session.beginNodeTrx().use { writer ->
                    writer.insertSubtreeAsFirstChild(
                        JsonShredder.createStringReader("[\"bar\",\"baz\"]"), JsonNodeTrx.Commit.NO
                    )
                    writer.commit()
                }
                session.beginNodeTrx().use { writer ->
                    assertTrue(writer.moveTo(3))
                    writer.remove()
                    writer.commit()
                }
            }
        }
        return 3
    }

    /** Keys of the changes revision 2 makes below the start node `s`, which sits at Dewey level 2. */
    private class FragmentChanges(
        val start: Long, val updated: Long, val inserted: Long, val insertedBelowDepth: Long, val replacing: Long
    )

    /**
     * Below `s`, revision 2 updates a string one level down, inserts an array two levels down and another
     * three levels down, and replaces a number one level down by an array (a type-changing replacement).
     * The sidecar's string update is then rewritten to `CACHED-OPERATIONS` and re-signed, so a response
     * carrying it was served from the sidecar's own operations.
     */
    private fun createFragmentRevisions(databasePath: Path): FragmentChanges {
        Files.createDirectories(databasePath.parent)
        Databases.createJsonDatabase(DatabaseConfiguration(databasePath))
        val changes = Databases.openJsonDatabase(databasePath).use { database ->
            database.createResource(
                ResourceConfiguration.newBuilder("resource").storageType(StorageType.FILE_CHANNEL).useDeweyIDs(true).build()
            )
            database.beginResourceSession("resource").use { session ->
                session.beginNodeTrx().use { writer ->
                    writer.insertSubtreeAsFirstChild(
                        JsonShredder.createStringReader("""{"s":{"a":"x","b":[],"c":1,"d":[[]]}}"""), JsonNodeTrx.Commit.NO
                    )
                    writer.commit()
                    val start = writer.child(writer.child(0, 0), 0)
                    val updated = writer.child(start, 0)
                    val array = writer.child(start, 1)
                    val number = writer.child(start, 2)
                    val nested = writer.child(writer.child(start, 3), 0)
                    assertTrue(writer.moveTo(updated))
                    writer.setStringValue("y")
                    assertTrue(writer.moveTo(array))
                    writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[1]"), JsonNodeTrx.Commit.NO)
                    assertTrue(writer.moveTo(nested))
                    writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[2]"), JsonNodeTrx.Commit.NO)
                    assertTrue(writer.moveTo(number))
                    writer.replaceObjectRecordValue(ArrayValue())
                    writer.commit()
                    FragmentChanges(start, updated, writer.child(array, 0), writer.child(nested, 0), writer.child(start, 2))
                }
            }
        }
        val sidecar = databasePath.resolve("resources/resource/update-operations/diffFromRev1toRev2.json")
        val document = JsonParser.parseString(Files.readString(sidecar)).asJsonObject
        val update = document.getAsJsonArray("diffs").map { it.asJsonObject }.single { it.has("update") }
        update.getAsJsonObject("update").addProperty("value", "CACHED-OPERATIONS")
        JsonDiffIntegrity.add(document)
        Files.writeString(sidecar, document.toString())
        return changes
    }

    private fun JsonNodeTrx.child(parent: Long, index: Int): Long {
        assertTrue(moveTo(parent) && moveToFirstChild())
        repeat(index) { assertTrue(moveToRightSibling()) }
        return nodeKey
    }

    /** Each node's subtree serialized in revision 2 by the public serializer: a fragment's expected `data`. */
    private fun serializedInRevision2(databasePath: Path, vararg keys: Long): Map<Long, String> =
        Databases.openJsonDatabase(databasePath).use { database ->
            database.beginResourceSession("resource").use { session ->
                keys.associateWith { key ->
                    val writer = StringWriter()
                    JsonSerializer.newBuilder(session, writer, 2).startNodeKey(key).build().call()
                    writer.toString()
                }
            }
        }

    /** The change entry of [kind] naming node [key] (a replacement by its new node), if the response has one. */
    private fun JsonObject.change(kind: String, key: Long): JsonObject? =
        getJsonArray("diffs").map { it as JsonObject }
            .firstOrNull { it.getJsonObject(kind)?.getLong(if (kind == "replace") "newNodeKey" else "nodeKey") == key }
            ?.getJsonObject(kind)

    /**
     * Pending decision (REST-310, TXN-615): once every request has finished and the test closed its own
     * handle, no database handle of the path remains registered.
     */
    private fun assertRequestHandlesReleased(databasePath: Path) {
        assertTrue(DatabasesInternals.getOpenDatabases()[databasePath.toRealPath()].isNullOrEmpty(),
            "a finished request must release its request-owned database handle")
    }

    private suspend fun diff(
        client: WebClient, port: Int, includeData: Boolean, filter: String = "", observation: String? = null
    ): JsonObject {
        // A response can arrive before post-response cache publication and handle release finish.
        // Explicit observations remain owned (and awaited) by their caller.
        val completion = if (observation == null) DiffReadObservation.binding().observe("completed") else null
        return completion.use {
            val request = client.get(port, "127.0.0.1",
                "/database/resource/diff?first-revision=1&second-revision=2&include-data=$includeData$filter")
                .putHeader("X-Test-Observation", observation ?: "completed")
            val response = request.send().coAwait()
            assertEquals(200, response.statusCode(), response.bodyAsString())
            if (completion != null) withContext(Dispatchers.IO) { completion.awaitFinished() }
            requireNotNull(response.bodyAsJsonObject())
        }
    }

    private fun assertNewTimeline(document: JsonObject) {
        assertPublic(document)
        assertTrue(document.toString().contains("NEW-TIMELINE"), "FMT-218 serves the reissued revision: $document")
        assertFalse(document.toString().contains("ORIGINAL-TIMELINE"), "FMT-218 refuses destroyed history: $document")
    }

    private fun assertPublic(document: JsonObject) {
        for (field in listOf("incarnation-id", "sirix-diff-format", "operation-count", "operations-sha256")) {
            assertNull(document.getValue(field), "FMT-218 keeps internal cache metadata out of the public response")
        }
    }
}
