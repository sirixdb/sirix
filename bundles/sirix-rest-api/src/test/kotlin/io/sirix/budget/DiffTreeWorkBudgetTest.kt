package io.sirix.budget

import io.sirix.access.trx.node.HashType
import io.sirix.rest.crud.DiffReadFixture
import io.sirix.rest.crud.DiffReadObservation
import io.sirix.service.json.shredder.JsonShredder
import io.sirix.api.json.JsonNodeTrx
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.nio.file.Files

/**
 * REST-312, Work: the diff tree costs exactly what the diff-annotated read of the same pair costs,
 * and neither cost depends on the size of an unchanged subtree, from any source.
 */
internal class DiffTreeWorkBudgetTest : DiffReadFixture() {
    private data class Answer(val work: DiffReadObservation.Counters, val changes: Int)

    /**
     * Four edits, up to three levels deep, before an unchanged subtree of [unchanged] numbers. An
     * unrelated commit follows, so that revisions 1 and 3 are also compared over two steps.
     */
    private fun document(resource: String, hash: HashType, unchanged: Int) {
        val large = (1..unchanged).joinToString(prefix = "[", postfix = "]")
        history("[[1,[2,3]],4,$large,5]", hash, resource = resource, withCounts = true) {
            at(0, 1, 0); setNumberValue(20)
            at(0, 1, 1); remove()
            at(1); insertSubtreeAsRightSibling(JsonShredder.createStringReader("[6,7]"), JsonNodeTrx.Commit.NO)
            at(0, 0); setNumberValue(10)
            commit()
            at(1); setNumberValue(40)
            commit()
        }
    }

    private suspend fun Requests.measure(path: String, source: String): Answer =
        DiffReadObservation.binding().observe("tree-budget").use { monitor ->
            val response =
                client.get(port, "127.0.0.1", path).putHeader("X-Test-Observation", "tree-budget").send().coAwait()
            assertEquals(200, response.statusCode(), response.bodyAsString())
            assertEquals(source, response.getHeader("Sirix-Diff-Source"), path)
            monitor.awaitFinished()
            val body = response.bodyAsJsonObject()!!
            Answer(monitor.snapshot(), (body.getJsonObject("diff") ?: body).getInteger("totalChanges"))
        }

    @Test
    fun costsWhatTheAnnotatedReadCostsAtBothDocumentSizes() {
        val sizes = listOf(1_000, 100_000)
        for (hash in listOf(HashType.ROLLING, HashType.NONE))
            for (size in sizes) document("$hash$size", hash, size)
        http(JsonObject().put("diffAccumulationMaxOperations", 100)) {
            for (hash in listOf(HashType.ROLLING, HashType.NONE)) {
                for ((new, changes, source) in listOf(Triple(2, 4, "recorded"), Triple(3, 5, "accumulated"),
                    Triple(2, 4, "computed"), Triple(3, 5, "computed"))) {
                    if (source == "computed") for (size in sizes)
                        Files.list(databasePath.resolve("resources/$hash$size/update-operations"))
                            .use { files -> files.forEach(Files::delete) }
                    val reads = sizes.map { size ->
                        val context = "$hash $source 1..$new over $size unchanged records"
                        val tree = measure("/db/$hash$size/diff?first-revision=1&second-revision=$new&format=tree", source)
                        val read = measure("/db/$hash$size?withMetaData=all&diffAgainst=1&revision=$new", source)
                        assertEquals(changes, tree.changes, context)
                        assertTrue(tree.work.recordReads >= changes, "control: $context reads the changed records")
                        assertEquals(read.work.positionsByRevisionAndPurpose, tree.work.positionsByRevisionAndPurpose, context)
                        assertEquals(read.work.fileReads, tree.work.fileReads, context)
                        assertEquals(if (source == "computed") 0 else new - 1, tree.work.fileReads.size, context)
                        assertEquals(source == "computed", tree.work.comparisonStarted, context)
                        tree.work.recordReads
                    }
                    assertEquals(reads[0], reads[1], "$hash $source 1..$new: reads must not depend on the unchanged subtree")
                }
                // The counter sees size where a comparison needs it: a child range has no page evidence.
                val (small, large) = sizes.map { size -> measureRange("$hash$size") }
                assertTrue(large > 50 * small, "control: $hash a compared large list is read: $small and $large")
            }
        }
    }

    /** REST-313 and REST-309 clause 9: a scoped, grouped tree of a pair without recorded operations. */
    @Test
    fun aComputedScopeCostsTheSameAtBothDocumentSizes() {
        val sizes = listOf(1_000, 100_000)
        for (hash in listOf(HashType.ROLLING, HashType.NONE))
            for (size in sizes) document("$hash$size", hash, size)
        http {
            for (hash in listOf(HashType.ROLLING, HashType.NONE)) {
                for ((query, changes) in listOf("" to 5, "&changeBudget=4&runMin=0" to 5)) {
                    val reads = sizes.map { size ->
                        val resource = "$hash$size"
                        val root = get("/db/$resource?withMetaData=all&diffAgainst=1&revision=3").bodyAsJsonObject()!!.key
                        val tree = measure("/db/$resource/diff?first-revision=1&second-revision=3&format=tree" +
                            "&startNodeKey=$root$query", "computed")
                        assertEquals(changes, tree.changes)
                        tree.work.recordReads
                    }
                    assertEquals(reads[0], reads[1], "$hash $query: reads must not depend on the unchanged subtree")
                }
            }
        }
    }

    /** Reads of an annotated read restricted to the large list as the only child of a range. */
    private suspend fun Requests.measureRange(resource: String): Long {
        val root = get("/db/$resource?withMetaData=all&diffAgainst=1&revision=2").bodyAsJsonObject()!!
        val large = root.children.maxBy { it.meta.getInteger("childCount") ?: 0 }.key
        return measure("/db/$resource?withMetaData=all&diffAgainst=1&revision=2&nodeId=${root.key}" +
            drill(large, "new", large, "new"), "computed").work.recordReads
    }
}
