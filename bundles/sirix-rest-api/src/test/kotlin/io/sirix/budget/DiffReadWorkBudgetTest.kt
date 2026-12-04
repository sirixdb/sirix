package io.sirix.budget

import io.sirix.access.trx.node.HashType
import io.sirix.api.json.JsonNodeTrx
import io.sirix.io.StorageType
import io.sirix.service.json.shredder.JsonShredder
import io.sirix.rest.crud.DiffReadFixture
import io.sirix.rest.crud.DiffReadObservation
import io.sirix.rest.crud.DiffReadObservation.ReadPurpose
import io.sirix.rest.crud.PlannedDiffRead
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.EnumSource
import java.nio.file.Files
import kotlin.math.abs

/** REST-309 clauses 1..7 and allocation. Counters bracket a single real request after fixture construction. */
@PlannedDiffRead
internal class DiffReadWorkBudgetTest : DiffReadFixture() {
    private data class Sample(val work: DiffReadObservation.Counters, val records: Int, val bytes: Int, val root: JsonObject)

    private suspend fun Requests.measure(path: String, source: String?): Sample {
        DiffReadObservation.binding().observe("budget").use { monitor ->
            val response = client.get(port, "127.0.0.1", path).putHeader("X-Test-Observation", "budget").send().coAwait()
            assertEquals(200, response.statusCode(), path)
            assertEquals(source, response.getHeader("Sirix-Diff-Source"), path)
            monitor.awaitFinished()
            val root = response.bodyAsJsonObject()
            fun records(node: JsonObject): Int = 1 + node.children.sumOf(::records)
            val work = monitor.snapshot()
            assertTrue(work.recordReads > 0, "inactive record counter for $path")
            val positions = mutableMapOf<Long, Long>()
            for (purpose in ReadPurpose.entries) {
                for ((key, count) in work.positionsByPurpose.getValue(purpose)) {
                    assertTrue(count > 0, "invalid $purpose counter for $key")
                    positions[key] = positions.getOrDefault(key, 0) + count
                }
            }
            assertEquals(work.positions, positions, "every positioning must have one purpose")
            return Sample(work, records(root), response.body().length(), root)
        }
    }

    private fun Sample.assertNoRenderingReads(keys: Set<Long>) {
        for (purpose in listOf(ReadPurpose.SIZING, ReadPurpose.SERIALIZATION))
            assertTrue(work.positionsByPurpose.getValue(purpose).keys.none { it in keys }, "$purpose below collapse")
    }

    private val config = JsonObject().put("diffAccumulationMaxOperations", 99)

    @ParameterizedTest
    @EnumSource(value = StorageType::class, names = ["FILE_CHANNEL", "MEMORY_MAPPED"])
    fun zeroEntriesBelowInheritedRootHaveOnlyOperationAndOutputWork(storage: StorageType) {
        for (width in listOf(9, 1000)) {
            var scope = -1L
            val resource = "inherited$width"
            history("[]", resource = resource, storage = storage) {
                at()
                val nested = (1..width).joinToString(prefix = "[[", postfix = "]]")
                insertSubtreeAsFirstChild(JsonShredder.createStringReader(nested), JsonNodeTrx.Commit.NO)
                scope = at(0, 0)
                commit()
                at(0); remove(); commit()
            }
            http {
                for ((old, side) in listOf(1 to "new", 2 to "old")) {
                    val path = "/db/$resource?diffAgainst=$old&revision=${old + 1}&withMetaData=all&nodeId=$scope&rootSide=$side"
                    val sample = measure(path, "recorded")
                    assertEquals(width + 1, sample.records)
                    // One subtree operation at document depth 2, no entry in this scope and no retained path.
                    assertTrue(sample.work.recordReads <= 8L * (3 + sample.records) + 16)
                }
            }
        }
    }

    @ParameterizedTest
    @EnumSource(value = StorageType::class, names = ["FILE_CHANNEL", "MEMORY_MAPPED"])
    fun missingIntermediateOperationAndPlainOrRefusedReads(storage: StorageType) {
        var ephemeral = -1L
        history("[0]", storage = storage) {
            at(0); insertNumberValueAsRightSibling(9); ephemeral = nodeKey; commit()
            at(1); remove(); commit()
        }
        http(config) {
            val result = measure("/db/res?diffAgainst=1&revision=3&withMetaData=all", "accumulated")
            // One insert and one delete target the same absent endpoint key, at most one seek per operation.
            assertTrue(result.work.positions.getOrDefault(ephemeral, 0) <= 2)
            assertTrue(result.work.readsPerAbsentOperation.all { it in 0..1 })
            assertEquals(2, result.work.fileReads.size)
            assertTrue(result.work.fileReads.values.all { it == 1 })
            for ((query, status) in listOf("withMetaData=all" to 200, "withMetaData=all&diffAgainst=9" to 400)) {
                DiffReadObservation.binding().observe("no-diff").use { observation ->
                    val response = client.get(port, "127.0.0.1", "/db/res?$query")
                        .putHeader("X-Test-Observation", "no-diff").send().coAwait()
                    assertEquals(status, response.statusCode())
                    observation.awaitFinished()
                    val counters = observation.snapshot()
                    assertTrue(counters.fileReads.isEmpty())
                    assertTrue(!counters.comparisonStarted)
                    assertEquals(0L, counters.diffNodesVisited)
                }
            }
        }
    }

    @ParameterizedTest
    @EnumSource(value = StorageType::class, names = ["FILE_CHANNEL", "MEMORY_MAPPED"])
    fun collapsedSubtreeHasNoSizeTerm(storage: StorageType) {
        for (hash in listOf(HashType.NONE, HashType.ROLLING)) {
            val hidden = mutableMapOf<Int, Set<Long>>()
            val innerRoot = mutableMapOf<Int, Long>()
            val changed = mutableMapOf<Int, Long>()
            for (size in listOf(1000, 100000)) {
                val array = (1..size).joinToString(prefix = "[[", postfix = "],0]")
                history(array, hash, resource = "${hash.name}$size", storage = storage) {
                    innerRoot[size] = at(0)
                    check(moveToFirstChild())
                    hidden[size] = buildSet { do { add(nodeKey) } while (moveToRightSibling()) }
                    changed[size] = at(1)
                    setNumberValue(1); commit()
                    setNumberValue(2); commit()
                }
            }
            http(config) {
                for ((new, source) in listOf(2 to "recorded", 3 to "accumulated", 3 to "computed")) {
                    if (source == "computed") {
                        for (size in hidden.keys) {
                            val file = steps.parent.parent.resolve("${hash.name}$size/update-operations/diffFromRev1toRev2.json")
                            Files.delete(file)
                        }
                    }
                    val samples = mutableListOf<Sample>()
                    for ((size, hiddenKeys) in hidden) {
                        val base = "/db/${hash.name}$size?revision=$new&diffAgainst=1&withMetaData=all"
                        val bound = changed.getValue(size)
                        // Positive control: a scoped full read of the unchanged array actually visits its children.
                        val control = measure("$base&nodeId=${innerRoot.getValue(size)}&runMin=$size", source)
                        assertTrue(control.work.positions.any { it.key in hiddenKeys && it.value > 0 })
                        assertEquals(size + 1, control.records)
                        val plain = measure("/db/${hash.name}$size?revision=$new&withMetaData=all&nodeId=${innerRoot.getValue(size)}", null)
                        assertEquals(size + 1, plain.records)
                        assertTrue(plain.work.positionsByPurpose.getValue(ReadPurpose.CLASSIFICATION).isEmpty())
                        assertTrue(plain.work.positionsByPurpose.getValue(ReadPurpose.SERIALIZATION).keys.any { it in hiddenKeys })
                        val r = if (source == "accumulated") 2 else 1
                        val controlBound = 8L * (control.records + if (source == "computed") 0 else r * 3) + 16
                        assertTrue(control.work.recordReads <= controlBound, "zero-entry expanded scope")
                        repeat(4) { measure(base, source) }
                        val sample = measure(base, source)
                        assertEquals(3, sample.records)
                        sample.assertNoRenderingReads(hiddenKeys)
                        val work = sample.work
                        val prunable = DiffReadObservation.binding().hasOrderedSubtreeEvidence(
                            databasePath, "${hash.name}$size", 1, new, innerRoot.getValue(size))
                        if (source != "computed" || prunable) {
                            assertTrue(work.positions.none { it.key in hiddenKeys && it.value > 0 })
                            val operations = if (source == "accumulated") 2 else 1
                            // K=2+2 at the array root, d=2 below document, h=1 below scope root.
                            val budget = 8 * (operations * (if (source == "computed") 2 else 3) + 4 + sample.records) + 16
                            assertTrue(work.recordReads <= budget, "$source reads=${work.recordReads} budget=$budget")
                            samples.add(sample)
                        } else {
                            assertTrue(work.recordReads <= 4L * (2 * (size + 3) + sample.records) + 16)
                        }
                        if (source != "computed") {
                            val expected = (1 until new).associate { "diffFromRev${it}toRev${it + 1}.json" to 1 }
                            assertEquals(expected, work.fileReads)
                        }
                        assertTrue(work.fileReads.values.all { it <= 1 })
                        val range = measure("$base&startNodeKey=$bound&lastChildKey=$bound", source)
                        if (source == "computed")
                            assertTrue(range.work.positions.none { it.key in hiddenKeys && it.value > 0 })
                        assertEquals(2, range.records)
                    }
                    if (samples.size == 2) {
                        val (small, large) = samples
                        assertEquals(small.work.recordReads, large.work.recordReads)
                        assertEquals(small.work.fileReads, large.work.fileReads)
                        assertEquals(small.records, large.records)
                        assertTrue(small.work.allocatedBytes > 0 && large.work.allocatedBytes > 0)
                        // Output numeric widths differ; 256 bytes covers fixed request/buffer alignment.
                        assertTrue(abs(small.work.allocatedBytes - large.work.allocatedBytes) <= 256)
                    }
                }
            }
        }
    }

    @ParameterizedTest
    @EnumSource(value = StorageType::class, names = ["FILE_CHANNEL", "MEMORY_MAPPED"])
    fun cappedAndGroupedEditsKeepClassificationWithinWorkBounds(storage: StorageType) {
        for ((hash, withCounts) in listOf(HashType.ROLLING to true, HashType.NONE to true, HashType.NONE to false)) {
            val width = 1000
            val resource = "hidden${hash.name}$withCounts"
            val branchKeys = mutableSetOf<Long>()
            val branchDescendants = mutableSetOf<Long>()
            val unrelatedDescendants = mutableSetOf<Long>()
            val unchanged = mutableMapOf<Long, Set<Long>>()
            var unrelatedRoot = -1L
            val stable = (1..width).joinToString(prefix = "[", postfix = "]")
            val initial = (List(6) { "[0,$stable]" } + stable).joinToString(prefix = "[", postfix = "]")
            history(initial, hash, resource = resource, storage = storage, withCounts = withCounts) {
                for (branch in 0..6) {
                    if (branch < 6) {
                        branchKeys.add(at(branch))
                        branchDescendants.add(at(branch, 0))
                        branchDescendants.add(at(branch, 1))
                    } else unrelatedRoot = at(branch)
                    val root = nodeKey
                    check(moveToFirstChild())
                    val keys = buildSet { do { add(nodeKey) } while (moveToRightSibling()) }
                    unchanged[root] = keys
                    unrelatedDescendants.addAll(keys)
                    if (branch < 6) branchDescendants.addAll(keys)
                }
                for (value in 1..2) {
                    for (branch in 0..5) { at(branch, 0); setNumberValue(value) }
                    commit()
                }
            }
            http(config) {
                for ((new, source) in listOf(2 to "recorded", 3 to "accumulated", 3 to "computed")) {
                    if (source == "computed")
                        Files.delete(steps.parent.parent.resolve("$resource/update-operations/diffFromRev1toRev2.json"))
                    val evidence = unchanged.mapValues { (key, _) ->
                        DiffReadObservation.binding().hasOrderedSubtreeEvidence(databasePath, resource, 1, new, key)
                    }
                    val base = "/db/$resource?revision=$new&diffAgainst=1&withMetaData=all"
                    for ((query, emitted, lowerSize) in listOf(Triple("", 20, 20), Triple("&maxLevel=1", 1, 1),
                        Triple("&maxLevel=2", 8, 8), Triple("&changeBudget=4", 4, 2))) {
                        val sample = measure(base + query, source)
                        val root = sample.root
                        assertEquals(emitted, sample.records)
                        root.diff.assertFields("totalChanges" to 6, "totalChangeCounts" to counts(u = 6),
                            "grouped" to query.isNotEmpty())
                        root.meta.assertFields("changes" to 6, "changeCounts" to counts(u = 6), "exact" to withCounts,
                            "size" to if (withCounts) 20 + 7 * width else lowerSize,
                            "oldSize" to if (withCounts) 20 + 7 * width else lowerSize,
                            "descs" to if (withCounts) 19 + 7 * width else lowerSize - 1,
                            "mods" to if (withCounts || query.isEmpty()) 6 else 0)
                        val hidden = when (query) {
                            "&maxLevel=1" -> branchKeys + branchDescendants + unrelatedDescendants + unrelatedRoot
                            "&maxLevel=2" -> branchDescendants + unrelatedDescendants
                            "&changeBudget=4" -> branchKeys + branchDescendants + unrelatedDescendants
                            else -> unrelatedDescendants
                        }
                        sample.assertNoRenderingReads(hidden)
                        if (query == "&maxLevel=1") {
                            root.assertFields("value" to JsonArray())
                            root.meta.assertFields("collapsed" to true, "groupedChanges" to 6)
                        }
                        if (query == "&maxLevel=2") {
                            for (branch in root.children.take(6))
                                branch.meta.assertFields("collapsed" to true, "groupedChanges" to 1,
                                    "changeCounts" to counts(u = 1))
                        }
                        if (query == "&changeBudget=4") {
                            for ((index, group) in root.children.take(2).withIndex()) {
                                group.meta.assertFields("kind" to "group", "collapsed" to true, "groupedChanges" to 3,
                                    "changeCounts" to counts(u = 3), "groupFirst" to branchKeys.elementAt(index * 3),
                                    "groupLast" to branchKeys.elementAt(index * 3 + 2),
                                    "size" to if (withCounts) 3 * (width + 3) else 3,
                                    "mods" to if (withCounts) 3 else 0)
                            }
                            assertEquals(unrelatedRoot, root.children.last().key)
                        }
                        for ((key, descendants) in unchanged) {
                            if (source != "computed" || evidence.getValue(key))
                                assertTrue(sample.work.positions.keys.none { it in descendants })
                        }
                        val budget = if (source != "computed") {
                            val operations = if (source == "accumulated") 12 else 6
                            8L * (operations * 4 + 38 + emitted) + 16
                        } else if (evidence.values.all { it }) {
                            8L * (6 * 3 + 38 + emitted) + 16
                        } else 4L * (2 * (20 + 7 * width) + emitted) + 16
                        assertTrue(sample.work.recordReads <= budget, "$source $query reads=${sample.work.recordReads} budget=$budget")
                    }
                }
            }
        }
    }

    @ParameterizedTest
    @EnumSource(value = StorageType::class, names = ["FILE_CHANNEL", "MEMORY_MAPPED"])
    fun netZeroHistoryAllowsOnlyClassificationBelowUnchangedCollapse(storage: StorageType) {
        for ((hash, withCounts) in listOf(HashType.ROLLING to true, HashType.NONE to true, HashType.NONE to false)) {
            val width = 1000
            val resource = "netzero${hash.name}$withCounts"
            val hidden = mutableSetOf<Long>()
            val unrelated = mutableSetOf<Long>()
            val unchanged = mutableMapOf<Long, Set<Long>>()
            val stable = (1..width).joinToString(prefix = "[", postfix = "]")
            history("[[0,$stable],$stable]", hash, resource = resource, storage = storage, withCounts = withCounts) {
                val changed = at(0, 0)
                val nested = at(0, 1)
                check(moveToFirstChild())
                val nestedChildren = buildSet { do { add(nodeKey) } while (moveToRightSibling()) }
                val inner = at(0)
                unchanged[inner] = nestedChildren + nested + changed
                val outer = at(1)
                check(moveToFirstChild())
                unchanged[outer] = buildSet { do { add(nodeKey) } while (moveToRightSibling()) }
                hidden.addAll(unchanged.values.flatten())
                unrelated.addAll(nestedChildren)
                unrelated.addAll(unchanged.getValue(outer))
                at(0, 0); setNumberValue(1); setNumberValue(0); commit()
                at(0, 0); setNumberValue(1); commit()
                at(0, 0); setNumberValue(0); commit()
            }
            http(config) {
                for ((old, new, source) in listOf(Triple(1, 2, "recorded"), Triple(2, 4, "accumulated"),
                    Triple(2, 4, "computed"))) {
                    if (source == "computed")
                        Files.delete(steps.parent.parent.resolve("$resource/update-operations/diffFromRev2toRev3.json"))
                    val evidence = unchanged.mapValues { (key, _) ->
                        DiffReadObservation.binding().hasOrderedSubtreeEvidence(databasePath, resource, old, new, key)
                    }
                    val files = (old until new).map { "diffFromRev${it}toRev${it + 1}.json" }
                    val operations = if (source == "computed") 0 else files.sumOf { file ->
                        val path = steps.parent.parent.resolve("$resource/update-operations/$file")
                        JsonObject(Files.readString(path)).getJsonArray("diffs").size()
                    }
                    val sample = measure("/db/$resource?revision=$new&diffAgainst=$old&withMetaData=all", source)
                    assertEquals(3, sample.records)
                    sample.root.diff.assertFields("totalChanges" to 0, "totalChangeCounts" to counts(), "grouped" to false)
                    sample.root.meta.assertFields("changes" to 0, "changeCounts" to counts(), "exact" to withCounts,
                        "size" to if (withCounts) 2 * width + 5 else 3,
                        "oldSize" to if (withCounts) 2 * width + 5 else 3)
                    for (child in sample.root.children) {
                        child.assertFields("value" to JsonArray())
                        child.meta.assertFields("change" to "unchanged", "changes" to 0, "changeCounts" to counts(),
                            "collapsed" to true)
                        assertTrue(!child.meta.containsKey("groupedChanges"))
                    }
                    sample.assertNoRenderingReads(hidden)
                    if (source != "computed") {
                        assertTrue(sample.work.positions.keys.none { it in unrelated })
                        assertEquals(files.associateWith { 1 }, sample.work.fileReads)
                    } else {
                        for ((key, descendants) in unchanged) {
                            if (evidence.getValue(key)) assertTrue(sample.work.positions.keys.none { it in descendants })
                        }
                    }
                    val budget = if (source != "computed") 8L * (operations * 4 + sample.records) + 16
                        else if (evidence.values.all { it }) 8L * sample.records + 16
                        else 4L * (2 * (2 * width + 5) + sample.records) + 16
                    assertTrue(sample.work.recordReads <= budget, "$source reads=${sample.work.recordReads} budget=$budget")
                }
            }
        }
    }

    @ParameterizedTest
    @EnumSource(value = StorageType::class, names = ["FILE_CHANNEL", "MEMORY_MAPPED"])
    fun additionalCollapsedChildCostsOnlyItsOutput(storage: StorageType) {
        for (width in 1..2) {
            history(if (width == 1) "[0,[7]]" else "[0,[7],[7]]", resource = "w$width", storage = storage) {
                at(0); setNumberValue(1); commit()
            }
        }
        http {
            val samples = (1..2).map { width ->
                val path = "/db/w$width?diffAgainst=1&withMetaData=all"
                repeat(8) { measure(path, "recorded") }
                measure(path, "recorded")
            }
            val (small, large) = samples
            assertEquals(small.records + 1, large.records)
            assertTrue(large.bytes > small.bytes && small.work.allocatedBytes > 0)
            assertTrue(large.work.allocatedBytes - small.work.allocatedBytes <= large.bytes - small.bytes)
        }
    }
}
