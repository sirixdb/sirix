package io.sirix.rest.crud

import io.sirix.access.Databases
import io.sirix.access.trx.node.HashType
import io.sirix.api.json.JsonNodeReadOnlyTrx
import io.sirix.counts.CountModel
import io.sirix.node.NodeKind
import io.sirix.rest.crud.DescendantCountRestSupport.Route
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.api.parallel.Isolated
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.nio.file.Path

/**
 * A JSON resource replaced through `PUT /{database}/{resource}` holds the same descendant counts
 * and node hashes as the resource the same request body created.
 *
 * The server streams the body into a write transaction in bulk-insertion mode. A creation uses a
 * transaction with an auto-commit threshold, a replacement one without. Bulk-insertion mode used to
 * maintain hashes and counts per insert only with a threshold, so a replacement committed a
 * document whose hashes and counts were all zero.
 *
 * The counts are checked against [io.sirix.counts.CountOracle], which walks child and sibling
 * links and reads no stored count. The hashes are compared record by record with those of the
 * created resource, which was imported with per-insert maintenance.
 */
@Tag("offline")
@Isolated
@Timeout(120)
class RestReplacementCountsAndHashesTest {
    @TempDir
    lateinit var directory: Path

    companion object {
        private const val CREATED = "created"
        private const val REPLACED = "replaced"
        private const val BODY = """{"a":[1,{"b":"x"},[]],"c":2,"d":{}}"""
        private const val RECORDS = 8L
    }

    @ParameterizedTest(name = "hashType={0}")
    @ValueSource(strings = ["NONE", "ROLLING"])
    @DisplayName("a replaced JSON resource stores exact counts and the hashes of a created one")
    fun replacementStoresCountsAndHashes(hashType: String) = runBlocking {
        val query = "hashType=$hashType"
        DescendantCountRestSupport.withHttp(directory) { client, port ->
            val created = DescendantCountRestSupport.create(client, port, directory, Route.PUT_RESOURCE, false,
                CREATED, CountModel.RESOURCE, query, BODY)
            assertEquals(201, created.statusCode(), created.bodyAsString())
            val first = DescendantCountRestSupport.create(client, port, directory, Route.PUT_RESOURCE, false,
                REPLACED, CountModel.RESOURCE, query, """{"old":true}""")
            assertEquals(201, first.statusCode(), first.bodyAsString())
            val replacement = DescendantCountRestSupport.create(client, port, directory, Route.PUT_RESOURCE, false,
                REPLACED, CountModel.RESOURCE, query, BODY)
            assertEquals(200, replacement.statusCode(), replacement.bodyAsString())
        }

        val createdDatabase = DescendantCountRestSupport.database(directory, CREATED)
        val replacedDatabase = DescendantCountRestSupport.database(directory, REPLACED)
        CountModel.JSON.assertEveryRevisionExactAfterColdReopen(replacedDatabase, "replaced, $hashType")
        Databases.clearGlobalCaches()
        CountModel.JSON.open(createdDatabase).use { createdDb ->
            CountModel.JSON.session(createdDb).use { createdSession ->
                CountModel.JSON.open(replacedDatabase).use { replacedDb ->
                    CountModel.JSON.session(replacedDb).use { replacedSession ->
                        assertEquals(HashType.valueOf(hashType), replacedSession.resourceConfig.hashType)
                        val expected = createdSession.beginNodeReadOnlyTrx() as JsonNodeReadOnlyTrx
                        val actual = replacedSession.beginNodeReadOnlyTrx() as JsonNodeReadOnlyTrx
                        expected.use {
                            actual.use {
                                actual.moveToDocumentRoot()
                                assertEquals(RECORDS, actual.descendantCount, "records below the document root")
                                expected.moveToDocumentRoot()
                                var visited = 0L
                                while (true) {
                                    assertEquals(expected.kind, actual.kind, "kind of record $visited in document order")
                                    assertEquals(expected.descendantCount, actual.descendantCount,
                                        "count of record $visited in document order")
                                    if (hashType == "ROLLING") {
                                        assertNotEquals(0L, actual.hash, "hash of record $visited in document order")
                                        assertEquals(expected.hash, actual.hash,
                                            "hash of record $visited in document order")
                                    }
                                    visited++
                                    if (!moveBothToNext(expected, actual)) {
                                        break
                                    }
                                }
                                assertEquals(RECORDS + 1, visited, "the walk visited the root and every record")
                            }
                        }
                    }
                }
            }
        }
    }

    /** Moves both cursors to the next record in document order; false once both are exhausted. */
    private fun moveBothToNext(expected: JsonNodeReadOnlyTrx, actual: JsonNodeReadOnlyTrx): Boolean {
        if (expected.hasFirstChild()) {
            assertEquals(true, actual.hasFirstChild(), "both have a first child")
            expected.moveToFirstChild()
            actual.moveToFirstChild()
            return true
        }
        while (true) {
            assertEquals(expected.hasRightSibling(), actual.hasRightSibling(), "both have a right sibling or neither")
            if (expected.hasRightSibling()) {
                expected.moveToRightSibling()
                actual.moveToRightSibling()
                return true
            }
            if (!expected.hasParent() || !expected.moveToParent()) {
                return false
            }
            actual.moveToParent()
            if (expected.kind == NodeKind.JSON_DOCUMENT) {
                return false
            }
        }
    }
}
