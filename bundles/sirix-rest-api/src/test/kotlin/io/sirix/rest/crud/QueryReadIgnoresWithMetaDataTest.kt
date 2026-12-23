package io.sirix.rest.crud

import io.sirix.access.DatabaseConfiguration
import io.sirix.access.Databases
import io.sirix.access.ResourceConfiguration
import io.sirix.api.json.JsonNodeTrx
import io.sirix.service.json.shredder.JsonShredder
import io.vertx.core.json.Json
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Path

/**
 * REST-215's scope: the requirement covers resource reads. A read with `query` ignores
 * `withMetaData` and emits no per-node metadata, because a query result has no metadata mode.
 *
 * The resource stores descendant counts (the default) and holds containers. The same read without
 * the query is the control: with `withMetaData=true` it carries `metadata` and `descendantCount`,
 * so their absence from the query read is the query's doing, not a resource that never emits them.
 */
@Tag("offline")
@Timeout(300)
class QueryReadIgnoresWithMetaDataTest {
    @TempDir
    lateinit var directory: Path

    private companion object {
        const val DB = "query-metadata"
        const val RESOURCE = "resource"
        const val DOCUMENT = """{"a":{"b":1},"c":[1,2]}"""

        /** `$$`, the context item: the queried resource's document, whose top level is a container. */
        const val CONTEXT_ITEM = "%24%24"
    }

    @Test
    @DisplayName("REST-215: a read with query ignores withMetaData and emits no per-node metadata")
    fun aQueryReadCarriesNoPerNodeMetadata() = runBlocking {
        val path = DescendantCountRestSupport.database(directory, DB)
        Databases.createJsonDatabase(DatabaseConfiguration(path))
        Databases.openJsonDatabase(path).use { database ->
            database.createResource(ResourceConfiguration.newBuilder(RESOURCE).build())
            database.beginResourceSession(RESOURCE).use { session ->
                assertTrue(
                    session.resourceConfig.hasDescendantCounts(),
                    "a resource created with the defaults stores descendant counts"
                )
                session.beginNodeTrx().use { writer ->
                    writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(DOCUMENT), JsonNodeTrx.Commit.NO)
                    writer.commit()
                }
            }
        }

        DescendantCountRestSupport.withHttp(directory) { client, port ->
            val control = client.get(port, "127.0.0.1", "/$DB/$RESOURCE?withMetaData=true")
                .putHeader("accept", "application/json").send().coAwait()
            assertEquals(200, control.statusCode(), control.bodyAsString())
            val controlBody = requireNotNull(control.bodyAsString())
            assertTrue(controlBody.contains("\"metadata\""), "the resource read carries metadata: $controlBody")
            assertTrue(
                controlBody.contains("\"descendantCount\""),
                "the resource read carries descendant counts: $controlBody"
            )

            val response = client.get(port, "127.0.0.1", "/$DB/$RESOURCE?withMetaData=true&query=$CONTEXT_ITEM")
                .putHeader("accept", "application/json").send().coAwait()
            assertEquals(200, response.statusCode(), response.bodyAsString())
            val body = requireNotNull(response.bodyAsString())
            val items = requireNotNull(response.bodyAsJsonObject()?.getJsonArray("rest")) { "no rest array: $body" }
            assertEquals(1, items.size(), "the query answers with its one result: $body")
            assertEquals(
                Json.decodeValue(DOCUMENT), items.getJsonObject(0).getValue("revision"),
                "the query's result is the document: $body"
            )
            assertFalse(body.contains("\"metadata\""), "a query read emits no per-node metadata: $body")
            assertFalse(body.contains("\"descendantCount\""), "a query read emits no descendant count: $body")
        }
    }
}
