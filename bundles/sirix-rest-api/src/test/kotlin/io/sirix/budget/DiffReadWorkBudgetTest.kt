package io.sirix.budget

import io.sirix.access.Databases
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
import org.junit.jupiter.api.Disabled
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

    private val availableConfigurations = listOf(HashType.ROLLING to true, HashType.NONE to false)

    private val independentlyCountedConfiguration = listOf(HashType.NONE to true)

    private suspend fun Requests.measure(path: String, source: String?): Sample {
        DiffReadObservation.binding().observe("budget").use { monitor ->
            val response = client.get(port, "127.0.0.1", path).putHeader("X-Test-Observation", "budget").send().coAwait()
            assertEquals(200, response.statusCode(), path)
            assertEquals(source, response.getHeader("Sirix-Diff-Source"), path)
            monitor.awaitFinished()
            val root = rooted(response)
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
            assertEquals(work.recordReads, positions.values.sum(), "every record read must be observed")
            return Sample(work, records(root), response.body()!!.length(), root)
        }
    }

    private fun Sample.assertNoRenderingReads(keys: Set<Long>) {
        for (purpose in listOf(ReadPurpose.SIZING, ReadPurpose.SERIALIZATION))
            assertTrue(work.positionsByPurpose.getValue(purpose).keys.none { it in keys }, "$purpose below collapse")
    }

    /**
     * REST-309 clause 3 on each required direct list separately: a side whose whole length other
     * work already obtained contributes nothing to C, and a side that still needs its own
     * count-only traversal pays at most that side's own length. Only the revision each positioning
     * names tells the two lists of an equal-width pair apart.
     */
    private fun Sample.assertPerSideRecovery(old: Endpoint, new: Endpoint, parent: Long,
                                             oldRevision: Int, newRevision: Int) {
        assertTrue(work.positionsByRevisionAndPurpose.keys.all { it == oldRevision || it == newRevision },
            "a record read positions a cursor on one of the two compared revisions, " +
                "was ${work.positionsByRevisionAndPurpose.keys}")
        for ((revision, list) in listOf(oldRevision to old.lists.getValue(parent),
            newRevision to new.lists.getValue(parent))) {
            val side = work.positionsByRevisionAndPurpose[revision].orEmpty()
            val recovered = list.sumOf { side[ReadPurpose.CHILD_COUNT_RECOVERY].orEmpty().getOrDefault(it, 0L) }
            val obtained = list.isNotEmpty() && list.all { key ->
                side.any { (purpose, positions) -> purpose != ReadPurpose.CHILD_COUNT_RECOVERY && key in positions }
            }
            if (obtained)
                assertEquals(0L, recovered, "REST-309 clause 3: revision $revision must reuse the length it obtained")
            else
                assertTrue(recovered <= list.size,
                    "REST-309 clause 3: revision $revision recovery positions=$recovered limit=${list.size}")
        }
    }

    private fun Sample.assertRecovery(oldDirect: List<Long>, newDirect: List<Long>) {
        val recovery = work.positionsByPurpose.getValue(ReadPurpose.CHILD_COUNT_RECOVERY)
        val recovered = (oldDirect + newDirect).toSet().sumOf { recovery.getOrDefault(it, 0L) }
        val limit = oldDirect.size.toLong() + newDirect.size
        assertTrue(recovered <= limit,
            "REST-309 clause 3: aggregate recovery positions=$recovered limit=$limit")
    }

    private val config = JsonObject().put("diffAccumulationMaxOperations", 99)

    /** Endpoint oracle: enumerate physical links outside the measured HTTP request, never stored counts. */
    private data class Endpoint(val document: Long, val root: Long, val lists: Map<Long, List<Long>>, val containers: Set<Long>) {
        fun below(key: Long): Set<Long> = lists.getValue(key).flatMap { listOf(it) + below(it) }.toSet()
    }

    private fun endpoint(resource: String, revision: Int): Endpoint =
        Databases.openJsonDatabase(databasePath).use { database ->
            database.beginResourceSession(resource).use { session ->
                session.beginNodeReadOnlyTrx(revision).use { reader ->
                    val lists = mutableMapOf<Long, List<Long>>()
                    val containers = mutableSetOf<Long>()
                    fun visit() {
                        val parent = reader.nodeKey
                        if (reader.isArray || reader.isObject) containers.add(parent)
                        val children = mutableListOf<Long>()
                        if (reader.moveToFirstChild()) {
                            do { children.add(reader.nodeKey) } while (reader.moveToRightSibling())
                        }
                        lists[parent] = children
                        for (child in children) { check(reader.moveTo(child)); visit() }
                        check(reader.moveTo(parent))
                    }
                    reader.moveToDocumentRoot()
                    visit()
                    Endpoint(reader.nodeKey, lists.getValue(reader.nodeKey).single(), lists, containers)
                }
            }
        }

    private fun listWork(parents: Set<Long>, old: Endpoint, new: Endpoint): Long =
        parents.sumOf { old.lists.getValue(it).size.toLong() + new.lists.getValue(it).size }

    private fun operations(resource: String, old: Int, new: Int): Int = (old until new).sumOf {
        val file = steps.parent.parent.resolve("$resource/update-operations/diffFromRev${it}toRev${it + 1}.json")
        JsonObject(Files.readString(file)).getJsonArray("diffs").size()
    }

    private fun Sample.assertFiles(old: Int, new: Int, source: String) {
        if (source != "computed")
            assertEquals((old until new).associate { "diffFromRev${it}toRev${it + 1}.json" to 1 }, work.fileReads)
        assertTrue(work.fileReads.values.all { it == 1 })
    }

    /** REST-309.2/4, using independently enumerated endpoint lists for K, P, C and n. */
    private fun Sample.assertBound(source: String, r: Int, d: Int, e: Int, h: Int, k: Long,
                                   p: Long, c: Long, nOld: Int, nNew: Int, prunable: Boolean) {
        val budget = if (source != "computed") 8L * (r * (d + 1) + k + p + c + records) + 16
            else if (prunable) 8L * (e * (h + 1) + k + p + c + records) + 16
            else 4L * (nOld.toLong() + nNew + p + c + records) + 16
        assertTrue(work.recordReads <= budget, "$source reads=${work.recordReads} budget=$budget P=$p C=$c")
    }

    private fun Sample.assertDirectWork(purpose: ReadPurpose, parents: Set<Long>, old: Endpoint, new: Endpoint) {
        val allowed = parents + parents.flatMap { old.lists.getValue(it) + new.lists.getValue(it) }
        assertTrue(work.positionsByPurpose.getValue(purpose).keys.all { it in allowed },
            "$purpose must stay on the required direct lists and parent restoration")
    }

    /** Assert exact old/new widths independently; return C with each emitted container counted once. */
    private fun Sample.assertChildCounts(old: Endpoint, new: Endpoint, stored: Boolean): Long {
        val parents = mutableSetOf<Long>()
        fun visit(record: JsonObject) {
            if (record.meta.getString("kind") == "node" && record.key in new.containers) {
                parents.add(record.key)
                record.meta.assertFields("childCount" to new.lists.getValue(record.key).size,
                    "oldChildCount" to old.lists.getValue(record.key).size)
            }
            record.children.forEach(::visit)
        }
        visit(root)
        assertDirectWork(ReadPurpose.CHILD_COUNT_RECOVERY, if (stored) emptySet() else parents, old, new)
        return if (stored) 0 else listWork(parents, old, new)
    }

    /** REST-303/304/309: child widths are exact even when descendant sizes are unknown. */
    @ParameterizedTest
    @EnumSource(value = StorageType::class, names = ["FILE_CHANNEL", "MEMORY_MAPPED"])
    fun omittedChildCountsRecoverOnlyDirectLists(storage: StorageType) {
        for ((hash, withCounts) in listOf(HashType.ROLLING to true, HashType.NONE to true, HashType.NONE to false)) {
            for (storedChildren in listOf(false, true)) {
                // First pair holds direct widths equal; third changes only the recovery width.
                // Last case has unequal endpoint widths, rejecting an oldCount copied from newCount.
                val shapes = listOf(Triple(3, 16, false), Triple(3, 128, false),
                    Triple(5, 16, false), Triple(3, 16, true))
                val resources = shapes.mapIndexed { index, (width, depthSize, insert) ->
                    val resource = "counts${hash.name}${withCounts}${storedChildren}$index"
                    val deep = (1..depthSize).joinToString(prefix = "[[", postfix = "]]")
                    val children = List(width) { deep }.joinToString(prefix = "[", postfix = "]")
                    history("[$children,0]", hash, resource = resource, storage = storage,
                        withCounts = withCounts, storeChildCount = storedChildren) {
                        if (insert) { at(0); insertSubtreeAsFirstChild(JsonShredder.createStringReader("[]"), JsonNodeTrx.Commit.NO) }
                        at(1); setNumberValue(1); commit()
                        at(1); setNumberValue(2); commit()
                    }
                    resource
                }
                val old = resources.associateWith { endpoint(it, 1) }
                val latest = resources.associateWith { name -> (2..3).associateWith { endpoint(name, it) } }
                val recorded = resources.associateWith { name -> (2..3).associateWith { operations(name, 1, it) } }
                http(config) {
                    for ((newRevision, source) in listOf(2 to "recorded", 3 to "accumulated", 3 to "computed")) {
                        if (source == "computed") for (name in resources)
                            Files.delete(steps.parent.parent.resolve("$name/update-operations/diffFromRev1toRev2.json"))
                        val samples = mutableListOf<Sample>()
                        val allowances = mutableListOf<Long>()
                        val pruning = mutableListOf<Boolean>()
                        for ((index, name) in resources.withIndex()) {
                            val before = old.getValue(name)
                            val after = latest.getValue(name).getValue(newRevision)
                            val branch = before.lists.getValue(before.root).first()
                            val inserted = shapes[index].third
                            val unchangedRoots = if (inserted) before.lists.getValue(branch) else listOf(branch)
                            val prunable = unchangedRoots.all { key ->
                                DiffReadObservation.binding().hasOrderedSubtreeEvidence(databasePath, name, 1, newRevision, key)
                            }
                            val sample = measure("/db/$name/diff?format=tree&first-revision=1&second-revision=$newRevision&maxLevel=2", source)
                            assertEquals(3, sample.records)
                            sample.root.diff.assertFields("totalChanges" to if (inserted) 2 else 1,
                                "totalChangeCounts" to counts(i = if (inserted) 1 else 0, u = 1))
                            val collapsed = sample.root.children.first()
                            collapsed.assertFields("value" to JsonArray())
                            collapsed.meta.assertFields("collapsed" to true, "exact" to withCounts,
                                "change" to "unchanged", "changes" to if (inserted) 1 else 0)
                            if (!withCounts) collapsed.meta.assertFields("size" to 1, "oldSize" to 1, "mods" to 0, "descs" to 0)
                            val c = sample.assertChildCounts(before, after, storedChildren)
                            val deepKeys = before.below(branch) + after.below(branch)
                            sample.assertNoRenderingReads(deepKeys)
                            val recovery = sample.work.positionsByPurpose.getValue(ReadPurpose.CHILD_COUNT_RECOVERY)
                            val direct = (before.lists.getValue(branch) + after.lists.getValue(branch)).toSet()
                            sample.assertPerSideRecovery(before, after, branch, 1, newRevision)
                            if (!storedChildren && (source != "computed" || prunable)) {
                                // Positive control. Without the insert nothing below the collapsed branch is
                                // classified, so both widths are unknown and need their own recovery reads.
                                if (!inserted)
                                    assertTrue(recovery.keys.any { it in before.lists.getValue(branch) },
                                        "a width no other purpose obtained needs dedicated recovery")
                                sample.assertRecovery(before.lists.getValue(branch), after.lists.getValue(branch))
                            }
                            val orderParents = if (inserted && !DiffReadObservation.binding().hasSiblingOrderEvidence(
                                databasePath, name, 1, newRevision, branch)) setOf(branch) else emptySet()
                            val p = listWork(orderParents, before, after)
                            sample.assertDirectWork(ReadPurpose.SIBLING_ORDER, orderParents, before, after)
                            val paths = if (inserted) setOf(before.root, branch) else setOf(before.root)
                            sample.assertBound(source, recorded.getValue(name).getValue(newRevision), if (inserted) 3 else 2,
                                if (inserted) 2 else 1, if (inserted) 2 else 1, listWork(paths, before, after), p, c,
                                before.below(before.root).size + 1, after.below(after.root).size + 1, prunable)
                            sample.assertFiles(1, newRevision, source)
                            if (source != "computed" || prunable) {
                                // The insert is classified on the branch's own child lists; neither that
                                // comparison nor a width recovery may descend below them.
                                val allowed = if (inserted || !storedChildren) direct else emptySet()
                                assertTrue(sample.work.positions.keys.none { it in deepKeys - allowed },
                                    "only the required direct lists of the collapsed branch may be read")
                            }
                            samples.add(sample); allowances.add(c); pruning.add(prunable)
                        }
                        if (source != "computed" || pruning.take(2).all { it }) {
                            assertEquals(samples[0].work.recordReads, samples[1].work.recordReads, "equal direct widths")
                            assertEquals(samples[0].records, samples[1].records)
                            assertEquals(samples[0].work.fileReads, samples[1].work.fileReads)
                        }
                        if (!storedChildren && (source != "computed" || (pruning[0] && pruning[2]))) {
                            val narrow = samples[0].work
                            val wide = samples[2].work
                            val recoveryDelta = wide.positionsByPurpose.getValue(ReadPurpose.CHILD_COUNT_RECOVERY).values.sum() -
                                narrow.positionsByPurpose.getValue(ReadPurpose.CHILD_COUNT_RECOVERY).values.sum()
                            assertTrue(recoveryDelta > 0 && recoveryDelta <= 8 * (allowances[2] - allowances[0]))
                            assertEquals(recoveryDelta, wide.recordReads - narrow.recordReads,
                                "only direct-child recovery may grow with the required width")
                        }
                    }
                }
            }
        }
    }

    /** REST-302/309: the [a,b] -> [b,a] tie is decided outside the primitive scope. */
    @ParameterizedTest
    @EnumSource(value = StorageType::class, names = ["FILE_CHANNEL", "MEMORY_MAPPED"])
    fun primitiveInWideReorderUsesOnlyNecessaryAncestorLists(storage: StorageType) {
        for (hash in listOf(HashType.ROLLING, HashType.NONE)) {
            val resource = "order${hash.name}"
            val nested = (1..32).joinToString(prefix = "[", postfix = "]")
            history((listOf("0", "1") + List(100) { nested }).joinToString(prefix = "[", postfix = "]"),
                hash, resource = resource, storage = storage) {
                val second = at(1)
                at(); moveSubtreeToFirstChild(second); commit()
                commit()
            }
            val old = endpoint(resource, 1)
            val oldChildren = old.lists.getValue(old.root)
            val a = oldChildren[0]
            val r = (2..3).associateWith { operations(resource, 1, it) }
            http(config) {
                for ((revision, source) in listOf(2 to "recorded", 3 to "accumulated", 3 to "computed")) {
                    if (source == "computed")
                        Files.delete(steps.parent.parent.resolve("$resource/update-operations/diffFromRev1toRev2.json"))
                    val new = endpoint(resource, revision)
                    val base = "/db/$resource/diff?format=tree&first-revision=1&second-revision=$revision"
                    // This full read is outside the scoped request's observation window.
                    val full = read("&runMin=1000", new = revision, resource = resource)
                    full.diff.assertFields("totalChanges" to 2, "totalChangeCounts" to counts(i = 1, d = 1))
                    for ((side, change) in listOf("new" to "inserted", "old" to "deleted")) {
                        val sample = measure("$base&nodeId=$a&rootSide=$side", source)
                        assertEquals(1, sample.records)
                        sample.root.meta.assertFields("change" to change)
                        sample.root.diff.assertFields("totalChanges" to 1,
                            "totalChangeCounts" to if (side == "new") counts(i = 1) else counts(d = 1))
                        assertEquals(full.children.single { it.key == a && it.meta.getString("change") == change }.meta.getString("change"),
                            sample.root.meta.getString("change"))
                        // Document and array ancestors, each counted once, even though a has two entries.
                        val ancestors = if (source == "computed") setOf(old.document, old.root) else setOf(old.root)
                        val parents = ancestors.filterNot { key ->
                            DiffReadObservation.binding().hasSiblingOrderEvidence(databasePath, resource, 1, revision, key)
                        }.toSet()
                        sample.assertDirectWork(ReadPurpose.SIBLING_ORDER, parents, old, new)
                        if (old.root in parents)
                            assertTrue(sample.work.positionsByPurpose.getValue(ReadPurpose.SIBLING_ORDER).keys.any { it in oldChildren })
                        val unrelated = oldChildren.drop(2).flatMap { old.below(it) }.toSet()
                        assertTrue(sample.work.positions.keys.none { it in unrelated }, "order never requires sibling descendants")
                        assertTrue(sample.work.positionsByPurpose.getValue(ReadPurpose.CHILD_COUNT_RECOVERY).isEmpty())
                        sample.assertBound(source, r.getValue(revision), 2, 1, 0, 0,
                            listWork(parents, old, new), 0, 1, 1, true)
                        sample.assertFiles(1, revision, source)
                    }
                }
            }
        }
    }

    /** REST-309: structural candidates undone at endpoints still require at most direct order work. */
    @ParameterizedTest
    @EnumSource(value = StorageType::class, names = ["FILE_CHANNEL", "MEMORY_MAPPED"])
    fun undoneStructuralCandidatesDoNotTraverseSiblingSubtrees(storage: StorageType) {
        for (hash in listOf(HashType.ROLLING, HashType.NONE)) {
            val resource = "undone${hash.name}"
            val deep = (1..32).joinToString(prefix = "[", postfix = "]")
            val branch = List(100) { deep }.joinToString(prefix = "[", postfix = "]")
            history("[$branch,$deep]", hash, resource = resource, storage = storage) {
                val first = at(0, 0)
                val second = at(0, 1)
                at(0); moveSubtreeToFirstChild(second); commit()
                at(0); moveSubtreeToFirstChild(first); commit()
            }
            val old = endpoint(resource, 1)
            val new = endpoint(resource, 3)
            val parent = old.lists.getValue(old.root).first()
            assertEquals(old.lists, new.lists, "all structural candidates are undone at the endpoints")
            val r = operations(resource, 1, 3)
            http(config) {
                for (source in listOf("accumulated", "computed")) {
                    if (source == "computed")
                        Files.delete(steps.parent.parent.resolve("$resource/update-operations/diffFromRev1toRev2.json"))
                    val sample = measure("/db/$resource/diff?format=tree&first-revision=1&second-revision=3", source)
                    assertEquals(3, sample.records)
                    sample.root.diff.assertFields("totalChanges" to 0, "totalChangeCounts" to counts())
                    for (child in sample.root.children)
                        child.meta.assertFields("change" to "unchanged", "collapsed" to true, "changes" to 0)
                    val parents = if (DiffReadObservation.binding().hasSiblingOrderEvidence(
                        databasePath, resource, 1, 3, parent)) emptySet() else setOf(parent)
                    sample.assertDirectWork(ReadPurpose.SIBLING_ORDER, parents, old, new)
                    sample.assertChildCounts(old, new, true)
                    val hidden = old.lists.getValue(old.root).flatMap { old.below(it) }.toSet()
                    sample.assertNoRenderingReads(hidden)
                    val prunable = old.lists.getValue(old.root).all { key ->
                        DiffReadObservation.binding().hasOrderedSubtreeEvidence(databasePath, resource, 1, 3, key)
                    }
                    if (source != "computed" || prunable) {
                        val direct = old.lists.getValue(parent).toSet()
                        assertTrue(sample.work.positions.keys.none { it in hidden - direct })
                    }
                    sample.assertBound(source, r, 3, 0, 0, 0, listWork(parents, old, new), 0,
                        old.below(old.root).size + 1, new.below(new.root).size + 1, prunable)
                    sample.assertFiles(1, 3, source)
                }
            }
        }
    }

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
                    val path = "/db/$resource/diff?format=tree&first-revision=$old&second-revision=${old + 1}&nodeId=$scope&rootSide=$side"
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
            val result = measure("/db/res/diff?format=tree&first-revision=1&second-revision=3", "accumulated")
            // One insert and one delete target the same absent endpoint key, at most one seek per operation.
            assertTrue(result.work.positions.getOrDefault(ephemeral, 0) <= 2)
            assertEquals(2, result.work.fileReads.size)
            assertTrue(result.work.fileReads.values.all { it == 1 })
            for ((query, status) in listOf("?withMetaData=all" to 200,
                "/diff?format=tree&first-revision=9&second-revision=10" to 400,
                "/diff?format=tree&first-revision=2&second-revision=2" to 400)) {
                DiffReadObservation.binding().observe("no-diff").use { observation ->
                    val response = client.get(port, "127.0.0.1", "/db/res$query")
                        .putHeader("X-Test-Observation", "no-diff").send().coAwait()
                    assertEquals(status, response.statusCode())
                    observation.awaitFinished()
                    val counters = observation.snapshot()
                    assertTrue(counters.fileReads.isEmpty())
                    assertTrue(!counters.comparisonStarted)
                    assertEquals(0L, counters.diffNodesVisited)
                    assertTrue(counters.positionsByPurpose.getValue(ReadPurpose.CLASSIFICATION).isEmpty(),
                        "$query must classify nothing")
                    val serialization = counters.positionsByPurpose.getValue(ReadPurpose.SERIALIZATION)
                    if (status == 200) assertTrue(serialization.isNotEmpty(), "the plain read must position records")
                    else assertTrue(serialization.isEmpty(), "a refused read must position no records")
                }
            }
        }
    }

    @ParameterizedTest
    @EnumSource(value = StorageType::class, names = ["FILE_CHANNEL", "MEMORY_MAPPED"])
    @Disabled("Requires the gated large-subtree HTTP request allocation prototype (REST-309)")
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
                        val base = "/db/${hash.name}$size/diff?format=tree&first-revision=1&second-revision=$new"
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
                        if (source != "computed")
                            assertTrue(work.positionsByPurpose.getValue(ReadPurpose.SIBLING_ORDER).isEmpty(),
                                "value-only files rule out structural candidates")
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
                        val range = measure(base + drill(bound, "new", bound, "new"), source)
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
    fun cappedAndGroupedEditsKeepClassificationWithinWorkBounds(storage: StorageType) =
        assertCappedAndGroupedEditsKeepClassification(storage, availableConfigurations)

    @ParameterizedTest
    @EnumSource(value = StorageType::class, names = ["FILE_CHANNEL", "MEMORY_MAPPED"])
    fun cappedAndGroupedIndependentlyCountedEditsKeepClassificationWithinWorkBounds(storage: StorageType) =
        assertCappedAndGroupedEditsKeepClassification(storage, independentlyCountedConfiguration)

    private fun assertCappedAndGroupedEditsKeepClassification(
        storage: StorageType,
        configurations: List<Pair<HashType, Boolean>>
    ) {
        for ((hash, withCounts) in configurations) {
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
                    val base = "/db/$resource/diff?format=tree&first-revision=1&second-revision=$new"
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
                        if (source != "computed")
                            assertTrue(sample.work.positionsByPurpose.getValue(ReadPurpose.SIBLING_ORDER).isEmpty(),
                                "value-only files rule out structural candidates even under a cap or group")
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
                                    "groupFirstSide" to "new", "groupLastSide" to "new",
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
    fun netZeroHistoryAllowsOnlyClassificationBelowUnchangedCollapse(storage: StorageType) =
        assertNetZeroHistoryAllowsOnlyClassification(storage, availableConfigurations)

    @ParameterizedTest
    @EnumSource(value = StorageType::class, names = ["FILE_CHANNEL", "MEMORY_MAPPED"])
    fun netZeroIndependentlyCountedHistoryAllowsOnlyClassificationBelowUnchangedCollapse(storage: StorageType) =
        assertNetZeroHistoryAllowsOnlyClassification(storage, independentlyCountedConfiguration)

    private fun assertNetZeroHistoryAllowsOnlyClassification(
        storage: StorageType,
        configurations: List<Pair<HashType, Boolean>>
    ) {
        for ((hash, withCounts) in configurations) {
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
                    val sample = measure("/db/$resource/diff?format=tree&first-revision=$old&second-revision=$new", source)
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
                    if (source != "computed")
                        assertTrue(sample.work.positionsByPurpose.getValue(ReadPurpose.SIBLING_ORDER).isEmpty(),
                            "value-only history needs no sibling-order scan, even with no net entries")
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

    /**
     * REST-309 allocation: one more unchanged collapsed child costs only its own output.
     *
     * A window counts everything its request's server worker allocates, and some of that belongs to
     * the worker thread or to the JVM rather than to the request: the first request a pooled IO
     * thread serves allocates the JDK's per-thread temporary I/O buffers and, once a Caffeine cache
     * schedules its maintenance from that thread, a fork-join submission queue; the JDK rewrites the
     * method handle behind the digest's provider lookup after a fixed number of calls; a compile
     * request can land anywhere. Each such cost is paid once, in one window, and only adds bytes,
     * while warm-up cannot choose the thread a later request runs on. So both widths are measured
     * alternately, in pairs, and each width's figure is its least window: a one-time cost cannot
     * raise it, and an allocation per emitted record is paid in every window of the wider resource,
     * so it raises that figure too.
     */
    @ParameterizedTest
    @EnumSource(value = StorageType::class, names = ["FILE_CHANNEL", "MEMORY_MAPPED"])
    fun additionalCollapsedChildCostsOnlyItsOutput(storage: StorageType) {
        for (width in 1..2) {
            history(if (width == 1) "[0,[7]]" else "[0,[7],[7]]", resource = "w$width", storage = storage) {
                at(0); setNumberValue(1); commit()
            }
        }
        http {
            val paths = (1..2).map { width -> "/db/w$width/diff?format=tree&first-revision=1&second-revision=2" }
            repeat(8) { for (path in paths) measure(path, "recorded") }
            val windows = paths.map { mutableListOf<Sample>() }
            repeat(8) { for ((index, path) in paths.withIndex()) windows[index].add(measure(path, "recorded")) }
            for ((index, width) in windows.withIndex()) {
                val outputs = width.map { it.records to it.bytes }
                assertEquals(1, outputs.toSet().size,
                    "w${index + 1} has one output per request, saw (records, bytes) $outputs")
            }
            val (small, large) = windows.map { it.first() }
            val (smallBytes, largeBytes) = windows.map { width -> width.minOf { it.work.allocatedBytes } }
            assertEquals(small.records + 1, large.records)
            assertTrue(large.bytes > small.bytes && smallBytes > 0,
                "output ${small.bytes} and ${large.bytes} bytes, least allocated $smallBytes and $largeBytes")
            assertTrue(largeBytes - smallBytes <= large.bytes - small.bytes,
                "allocated ${windows.map { width -> width.map { it.work.allocatedBytes } }}, " +
                    "output ${small.bytes} and ${large.bytes} bytes")
        }
    }
}
