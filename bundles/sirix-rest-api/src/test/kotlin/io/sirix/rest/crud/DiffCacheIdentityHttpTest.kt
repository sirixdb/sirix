package io.sirix.rest.crud

import com.google.gson.JsonNull
import com.google.gson.JsonParser
import com.google.gson.JsonPrimitive
import io.sirix.access.DatabaseConfiguration
import io.sirix.access.Databases
import io.sirix.access.DatabaseType
import io.sirix.access.ResourceConfiguration
import io.sirix.access.trx.node.InternalNodeTrx
import io.sirix.access.trx.node.InternalResourceSession
import io.sirix.api.json.JsonNodeTrx
import io.sirix.api.json.JsonResourceSession
import io.sirix.api.Database
import io.sirix.rest.NoneAuth
import io.sirix.service.json.BasicJsonDiff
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
import io.vertx.core.Vertx
import io.vertx.core.http.HttpServerResponse
import io.vertx.ext.web.Route
import io.vertx.ext.web.RoutingContext
import io.vertx.ext.web.client.WebClient
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import org.mockito.Mockito.mock
import org.mockito.Mockito
import org.mockito.ArgumentCaptor
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Files
import java.nio.file.Path
import java.time.Instant
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.Callable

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
                val fallback = diff(client, port, includeData, "&startNodeKey=2")
                assertEquals("ORIGINAL-TIMELINE", fallback.getJsonArray("diffs")
                    .getJsonObject(0).getJsonObject("update").getString("value"))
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

    /** FMT-218 / TXN-615: filtered diff readers are released before retiring their owner. */
    @Test
    fun filteredDiffReleasesItsTransactionBeforeSessionRetirement() = runBlocking {
        val databasePath = directory.resolve("database")
        createTwoRevisions(databasePath)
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
                    "startNodeKey" to listOf("2"), "maxDepth" to emptyList(), "include-data" to listOf("false"))) {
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
                assertEquals("ORIGINAL-TIMELINE", JsonObject(body.value).getJsonArray("diffs")
                    .getJsonObject(0).getJsonObject("update").getString("value"))
            }
        }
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
                    assertFalse(Files.exists(cache.resolveSibling("diffFromRev1toRev2.json")))
                }
            }

            val computed = diff(client, port, true)
            assertNewTimeline(computed)
            assertNewTimeline(diff(client, port, false))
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

    private suspend fun diff(client: WebClient, port: Int, includeData: Boolean, filter: String = ""): JsonObject {
        val response = client.get(port, "127.0.0.1",
            "/database/resource/diff?first-revision=1&second-revision=2&include-data=$includeData$filter")
            .send().coAwait()
        assertEquals(200, response.statusCode(), response.bodyAsString())
        return requireNotNull(response.bodyAsJsonObject())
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
