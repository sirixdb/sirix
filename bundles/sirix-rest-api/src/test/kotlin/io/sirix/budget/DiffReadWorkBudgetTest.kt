package io.sirix.budget

import io.sirix.access.trx.node.HashType
import io.sirix.api.json.JsonNodeTrx
import io.sirix.io.StorageType
import io.sirix.service.json.shredder.JsonShredder
import io.sirix.rest.crud.DiffReadFixture
import io.sirix.rest.crud.DiffReadObservation
import io.sirix.rest.crud.PlannedDiffRead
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
    private data class Sample(val work: DiffReadObservation.Counters, val records: Int, val bytes: Int)

    private suspend fun Requests.measure(path: String, source: String): Sample {
        DiffReadObservation.binding().observe("budget").use { monitor ->
            val response = client.get(port, "127.0.0.1", path).putHeader("X-Test-Observation", "budget").send().coAwait()
            assertEquals(200, response.statusCode(), path)
            assertEquals(source, response.getHeader("Sirix-Diff-Source"), path)
            monitor.awaitFinished()
            val root = response.bodyAsJsonObject()
            fun records(node: JsonObject): Int = 1 + node.children.sumOf(::records)
            val work = monitor.snapshot()
            assertTrue(work.recordReads > 0, "inactive record counter for $path")
            return Sample(work, records(root), response.body().length())
        }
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
                        val r = if (source == "accumulated") 2 else 1
                        val controlBound = 8L * (control.records + if (source == "computed") 0 else r * 3) + 16
                        assertTrue(control.work.recordReads <= controlBound, "zero-entry expanded scope")
                        repeat(4) { measure(base, source) }
                        val sample = measure(base, source)
                        assertEquals(3, sample.records)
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
