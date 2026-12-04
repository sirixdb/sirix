package io.sirix.rest.crud

import com.google.gson.JsonNull
import com.google.gson.JsonParser
import com.google.gson.JsonPrimitive
import io.sirix.access.DatabaseConfiguration
import io.sirix.access.Databases
import io.sirix.access.ResourceConfiguration
import io.sirix.access.trx.node.InternalNodeTrx
import io.sirix.api.json.JsonNodeTrx
import io.sirix.service.json.BasicJsonDiff
import io.vertx.ext.auth.authorization.AuthorizationProvider
import io.sirix.diff.JsonDiffSidecar
import io.sirix.io.StorageType
import io.sirix.service.json.shredder.JsonShredder
import io.vertx.core.json.JsonObject
import io.vertx.ext.web.client.WebClient
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import org.mockito.Mockito.mock
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Files
import java.nio.file.Path

@Tag("offline")
@Timeout(120)
class DiffCacheIdentityHttpTest {
    @TempDir
    lateinit var directory: Path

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

    private fun createTwoRevisions(databasePath: Path) {
        Files.createDirectories(databasePath.parent)
        Databases.createJsonDatabase(DatabaseConfiguration(databasePath))
        Databases.openJsonDatabase(databasePath).use { database ->
            database.createResource(
                ResourceConfiguration.newBuilder("resource")
                    .storageType(StorageType.FILE_CHANNEL).useDeweyIDs(true).build()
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

    private suspend fun diff(client: WebClient, port: Int, includeData: Boolean): JsonObject {
        val response = client.get(port, "127.0.0.1",
            "/database/resource/diff?first-revision=1&second-revision=2&include-data=$includeData")
            .send().coAwait()
        assertEquals(200, response.statusCode(), response.bodyAsString())
        return response.bodyAsJsonObject()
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
