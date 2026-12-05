package io.sirix.rest.crud

import io.sirix.access.DatabaseConfiguration
import io.sirix.access.Databases
import io.sirix.access.ResourceConfiguration
import io.sirix.access.trx.node.HashType
import io.sirix.api.json.JsonNodeTrx
import io.sirix.counts.CountSeam
import io.sirix.io.StorageType
import io.sirix.service.json.shredder.JsonShredder
import io.vertx.core.buffer.Buffer
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.vertx.ext.web.client.HttpResponse
import io.vertx.ext.web.client.WebClient
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.condition.EnabledIf
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Files
import java.nio.file.Path

/** The diff read is available. Cases requiring CONF-110 or the revised range/observation suite remain separately gated. */
internal object DiffReadFeature {
    @JvmStatic
    fun implemented(): Boolean = true
}

@Target(AnnotationTarget.CLASS, AnnotationTarget.FUNCTION)
@Retention(AnnotationRetention.RUNTIME)
@EnabledIf("io.sirix.rest.crud.DiffReadFeature#implemented", disabledReason = "Planned diff-annotated read")
internal annotation class PlannedDiffRead

/** Remove the gate when the setNameKey/null owner-page defect on retained named nodes is fixed. */
internal object RetainedMemberRename {
    @JvmStatic
    fun ownerPageFixLanded(): Boolean = true
}

@Target(AnnotationTarget.FUNCTION)
@Retention(AnnotationRetention.RUNTIME)
@EnabledIf("io.sirix.rest.crud.RetainedMemberRename#ownerPageFixLanded",
    disabledReason = "Pending retained-member rename fix: setNameKey with null ownerPage")
internal annotation class RequiresRenameFix

@Tag("offline")
internal abstract class DiffReadFixture {
    @TempDir
    lateinit var directory: Path
    val databasePath: Path get() = DescendantCountRestSupport.database(directory, "db")
    val steps: Path get() = databasePath.resolve("resources/res/update-operations")

    fun history(
        initial: String,
        hash: HashType = HashType.ROLLING,
        stored: Boolean = true,
        resource: String = "res",
        storage: StorageType = StorageType.FILE_CHANNEL,
        withCounts: Boolean = hash != HashType.NONE,
        storeChildCount: Boolean = true,
        edits: JsonNodeTrx.() -> Unit
    ) {
        if (!Files.exists(databasePath)) Databases.createJsonDatabase(DatabaseConfiguration(databasePath))
        Databases.openJsonDatabase(databasePath).use { database ->
            val builder = ResourceConfiguration.newBuilder(resource).hashKind(hash).storeDiffs(stored).storageType(storage)
                .storeChildCount(storeChildCount)
            if (CountSeam.builderOptionExists()) CountSeam.descendantCounts(builder, withCounts)
            else check(withCounts == (hash != HashType.NONE)) { "Independent counts require CONF-110" }
            database.createResource(builder.build())
            database.beginResourceSession(resource).use { session ->
                session.beginNodeTrx().use { writer ->
                    writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(initial), JsonNodeTrx.Commit.NO)
                    writer.commit()
                    writer.edits()
                }
            }
        }
    }

    /** Follow physical child links in the fixture, independent of the REST encoding and key assignment. */
    fun JsonNodeTrx.at(vararg path: Int): Long {
        moveToDocumentRoot()
        check(moveToFirstChild())
        for (index in path) {
            check(moveToFirstChild())
            repeat(index) { check(moveToRightSibling()) }
        }
        return nodeKey
    }

    fun http(config: JsonObject = JsonObject(), block: suspend Requests.() -> Unit) = runBlocking {
        OfflineRestServer.withHttp(directory, config) { client, port -> Requests(client, port).block() }
    }

    class Requests(val client: WebClient, val port: Int) {
        suspend fun get(path: String): HttpResponse<Buffer> =
            client.get(port, "127.0.0.1", path).send().coAwait()

        suspend fun read(extra: String = "", old: Int = 1, new: Int = 2, resource: String = "res"): JsonObject {
            val response = get("/db/$resource?withMetaData=all&diffAgainst=$old&revision=$new$extra")
            assertEquals(200, response.statusCode(), response.bodyAsString())
            assertEquals("application/json", response.getHeader("Content-Type")?.substringBefore(';'))
            assertNull(response.getHeader("ETag"))
            return response.bodyAsJsonObject()
        }
    }

    val JsonObject.meta: JsonObject get() = getJsonObject("metadata")
    val JsonObject.diff: JsonObject get() = getJsonObject("diff")
    val JsonObject.key: Long get() = meta.getLong("nodeKey")
    val JsonObject.children: List<JsonObject>
        get() = (getValue("value") as? JsonArray)?.map { it as JsonObject }.orEmpty()

    fun counts(i: Int = 0, u: Int = 0, d: Int = 0, r: Int = 0): JsonObject =
        JsonObject().put("inserted", i).put("updated", u).put("deleted", d).put("replaced", r)

    /**
     * REST-307: both child-range bounds are side-qualified pairs. A ghost is on the `old` side and
     * every record read from the new revision on the `new` side, so a moved key names two records
     * and neither bound may be given by key alone.
     */
    fun drill(first: Long, firstSide: String, last: Long, lastSide: String): String =
        "&startNodeKey=$first&startNodeSide=$firstSide&lastChildKey=$last&lastChildSide=$lastSide"

    fun childRange(first: Long, firstSide: String, last: Long, lastSide: String): JsonObject =
        JsonObject().put("firstChildKey", first).put("firstChildSide", firstSide)
            .put("lastChildKey", last).put("lastChildSide", lastSide)

    fun JsonObject.assertFields(vararg fields: Pair<String, Any?>) {
        for ((key, expected) in fields) {
            assertTrue(containsKey(key), "missing $key in $this")
            val actual = getValue(key)
            if (expected is Number && actual is Number) {
                assertTrue(actual is Int || actual is Long, "$key must be an integer: $actual")
                assertEquals(expected.toLong(), actual.toLong(), key)
            }
            else assertEquals(expected, actual, key)
        }
    }
}
