package io.sirix.rest.crud

import io.sirix.access.trx.node.HashType
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import org.junit.jupiter.api.Disabled
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

/** REST-303/304/306/307/309.7. Small worked examples specify exactly which records remain visible. */
@PlannedDiffRead
internal class DiffReadGroupingTest : DiffReadFixture() {
    @Test
    fun capCountsHiddenGhostsAndTrulyEmptyHasNothingToHide() {
        history("[7]") {
            at(0); remove(); commit()
            commit()
        }
        http {
            val capped = read("&maxLevel=1")
            capped.assertFields("value" to JsonArray())
            capped.meta.assertFields("collapsed" to true, "changes" to 1, "groupedChanges" to 1,
                "changeCounts" to counts(d = 1), "descs" to 1, "mods" to 1)
            capped.diff.assertFields("grouped" to true)
            val empty = read("&maxLevel=1", 2, 3)
            empty.assertFields("value" to JsonArray())
            empty.meta.assertFields("collapsed" to false, "changes" to 0)
            assertFalse(empty.meta.containsKey("groupedChanges"))
            empty.diff.assertFields("grouped" to false)
        }
    }

    @Test
    fun expandingAnUnchangedScopeChangesOnlyShapeDependentCounts() {
        var scope = -1L
        history("[[7],0]", HashType.NONE) {
            scope = at(0); at(1); setNumberValue(1); commit()
        }
        http {
            val before = read().children.first()
            before.meta.assertFields("collapsed" to true, "exact" to false, "size" to 1, "oldSize" to 1, "descs" to 0)
            val scoped = read("&nodeId=$scope")
            scoped.meta.assertFields("collapsed" to false, "exact" to false, "size" to 2, "oldSize" to 2,
                "descs" to 1, "change" to "unchanged", "changes" to 0, "changeCounts" to counts())
            for (name in listOf("change", "changes", "changeCounts", "mods"))
                assertEquals(before.meta.getValue(name), scoped.meta.getValue(name), name)
            scoped.children.single().assertFields("value" to 7)
        }
    }

    @Test
    fun depthCapStartsAtScopeRootAndGroupsAtTheDeepestBudgetThatFits() {
        history("[[[[0,1,2]]],[[[3,4,5]]]]") {
            for (branch in 0..1) for (index in 0..2) {
                at(branch, 0, 0, index); setNumberValue(10 + index)
            }
            commit()
        }
        http {
            for (level in 1..4) {
                val tree = read("&maxLevel=$level")
                var frontier = listOf(tree)
                repeat(level - 1) { frontier = frontier.flatMap { it.children } }
                assertEquals(if (level == 1) 1 else 2, frontier.size)
                for (record in frontier) {
                    val updates = if (level == 1) 6 else 3
                    record.meta.assertFields("collapsed" to true, "changes" to updates, "groupedChanges" to updates,
                        "changeCounts" to counts(u = updates))
                    record.assertFields("value" to JsonArray())
                }
                tree.diff.assertFields("grouped" to true, "totalChanges" to 6)
            }
            // Six changed leaves exceed four slots. Depth three fits and is deeper than one or two.
            assertEquals(read("&maxLevel=4"), read("&changeBudget=4"))
            val full = read("&changeBudget=10")
            assertEquals(full, read("&changeBudget=50"))
            assertEquals(full, read("&changeBudget=5000"))
            full.diff.assertFields("grouped" to false)
            assertEquals(6, full.children.flatMap { it.children }.flatMap { it.children }
                .flatMap { it.children }.count { it.meta.getString("change") == "updated" })
        }
    }

    @Test
    @Disabled("Revised REST-307 side-qualified range coverage in the follow-up suite")
    fun balancedRangeGroupsIncludeInterveningUnchangedSiblingsAndDrillToLeaves() {
        val keys = mutableListOf<Long>()
        history((0..10).joinToString(prefix = "[", postfix = "]")) {
            for (index in 0..10) {
                keys.add(at(index))
                if (index % 2 == 0) setNumberValue(100 + index)
            }
            commit()
        }
        http {
            val root = read("&changeBudget=4")
            // Six units split three and three. Child at index five is between chunks.
            val left = root.children[0]
            val right = root.children[2]
            assertEquals(3, root.children.size)
            assertEquals(keys[5], root.children[1].key)
            for ((group, first) in listOf(left to 0, right to 6)) {
                assertEquals(setOf("metadata"), group.fieldNames())
                group.meta.assertFields("kind" to "group", "change" to "unchanged", "collapsed" to true,
                    "groupFirst" to keys[first], "groupLast" to keys[first + 4], "groupedChanges" to 3,
                    "changes" to 3, "changeCounts" to counts(u = 3), "size" to 5, "descs" to 5, "mods" to 3)
                val drill = read("&changeBudget=4&startNodeKey=${keys[first]}&lastChildKey=${keys[first + 4]}")
                assertEquals(keys.subList(first, first + 5), drill.children.map { it.key })
                drill.diff.assertFields("grouped" to false, "totalChanges" to 3)
                for (i in first..first + 4 step 2)
                    read("&nodeId=${keys[i]}").diff.assertFields("totalChanges" to 1, "totalChangeCounts" to counts(u = 1))
            }
            root.diff.assertFields("totalChanges" to 6, "grouped" to true)
        }
    }

    @Test
    @Disabled("Revised REST-307 side-qualified range coverage in the follow-up suite")
    fun nineUnchangedSiblingsBecomeOneRunAndEightRemainVisible() {
        val keys = mutableListOf<Long>()
        history((0..17).joinToString(prefix = "[", postfix = "]")) {
            repeat(18) { keys.add(at(it)) }
            at(8); setNumberValue(42); commit()
        }
        http {
            val root = read()
            assertEquals(10, root.children.size)
            assertEquals(keys.take(9), root.children.take(9).map { it.key })
            val run = root.children.last()
            assertEquals(setOf("metadata"), run.fieldNames())
            run.meta.assertFields("kind" to "unchanged-run", "runLength" to 9, "runFirstKey" to keys[9],
                "runLastKey" to keys[17], "size" to 9, "descs" to 9, "mods" to 0, "changes" to 0,
                "changeCounts" to counts(), "change" to "unchanged", "collapsed" to true)
            assertEquals(root, read("&runMin=8"))
            assertEquals(keys, read("&runMin=100").children.map { it.key })
            val zero = read("&runMin=0")
            assertEquals(listOf("unchanged-run", "node", "unchanged-run"), zero.children.map { it.meta.getString("kind") })
            assertTrue(zero.children.size <= 1 + (1 + 1) * 1)
            val drilled = read("&startNodeKey=${keys[9]}&lastChildKey=${keys[17]}")
            assertEquals(listOf(run), drilled.children)
            drilled.diff.assertFields("totalChanges" to 0, "grouped" to false)
        }
    }
    @Test
    fun countsOffGroupsContributeNothingToAncestorsButRunsContributeTheirLength() {
        history((0..19).joinToString(prefix = "[", postfix = "]"), HashType.NONE) {
            for (i in 0..10 step 2) { at(i); setNumberValue(-1) }
            commit()
        }
        http {
            // Two groups at [0,4], [6,10], child 5 outside both; nine trailing unchanged children form a run.
            val root = read("&changeBudget=4")
            assertEquals(listOf("group", "node", "group", "unchanged-run"), root.children.map { it.meta.getString("kind") })
            root.meta.assertFields("exact" to false, "size" to 11, "oldSize" to 11, "descs" to 10,
                "mods" to 0, "changeCounts" to counts(u = 6))
            for (index in listOf(0, 2)) {
                root.children[index].meta.assertFields("exact" to false, "size" to 5, "descs" to 5, "mods" to 3,
                    "groupedChanges" to 3, "changes" to 3, "changeCounts" to counts(u = 3))
            }
            root.children.last().meta.assertFields("exact" to false, "size" to 9, "descs" to 9, "mods" to 0,
                "runLength" to 9)
        }
    }

    @Test
    fun uniformObjectResponseStaysWithinLocalAndWholeTreeRecordBounds() {
        history((0 until 500).joinToString(prefix = "[", postfix = "]") { """{"v":$it}""" }) {
            for (i in listOf(40, 260, 440)) { at(i, 0); setNumberValue(-1) }
            commit()
        }
        http {
            for (runMin in listOf(0, 1, 8, 20)) {
                val root = read("&runMin=$runMin")
                fun count(record: JsonObject): Int {
                    val children = record.children
                    val c = children.count {
                        it.meta.getString("change") != "unchanged" || it.meta.getInteger("changes") > 0
                    }
                    assertTrue(children.size <= c + (c + 1) * maxOf(runMin, 1))
                    return 1 + children.sumOf(::count)
                }
                val emitted = count(root)
                if (runMin == 8) assertTrue(emitted <= 20 * (3 + 1) * (2 + 1))
                root.diff.assertFields("totalChanges" to 3)
            }
        }
    }

    @Test
    fun wideAlternatingChangesUseTheDefaultBudgetAndRepresentEachEntryOnce() {
        val inserts = 100_000
        val updates = 10_000
        val anchor = LongArray(inserts + updates)
        val changed = LongArray(anchor.size)
        history((0 until inserts + 2 * updates).joinToString(prefix = "[", postfix = "]")) {
            at(0)
            for (i in anchor.indices) {
                if (i >= inserts) {
                    changed[i] = nodeKey
                    check(moveToRightSibling())
                }
                anchor[i] = nodeKey
                if (i != anchor.lastIndex) check(moveToRightSibling())
            }
            for (i in changed.indices) {
                if (i < inserts) {
                    check(moveTo(anchor[i]))
                    insertNumberValueAsLeftSibling(-1)
                    changed[i] = nodeKey
                } else {
                    check(moveTo(changed[i]))
                    setNumberValue(-1)
                }
            }
            commit()
        }
        http {
            val root = read()
            root.diff.assertFields("totalChanges" to changed.size, "totalChangeCounts" to counts(i = inserts, u = updates))
            // 110,000 units and 2,500 chunks: 44 changed primitives per chunk, with 43 unchanged inside.
            assertEquals(5_000, root.children.size)
            for (chunk in 0 until 2500) {
                val first = 44 * chunk
                val last = first + 43
                val inserted = (inserts - first).coerceIn(0, 44)
                val group = root.children[2 * chunk]
                group.meta.assertFields("kind" to "group", "groupFirst" to changed[first], "groupLast" to changed[last],
                    "changes" to 44, "groupedChanges" to 44, "changeCounts" to counts(i = inserted, u = 44 - inserted),
                    "mods" to 44, "descs" to 87, "size" to 87)
                assertEquals(anchor[last], root.children[2 * chunk + 1].key)
            }
        }
    }

    @Test
    @Disabled("Revised REST-307 side-qualified range coverage in the follow-up suite")
    fun singletonChunkKeepsBothSidesOfAReplacement() {
        val old = LongArray(3)
        val fresh = LongArray(3)
        history("[0,1,2]") {
            for (index in old.indices) old[index] = at(index)
            repeat(3) { at(0); remove() }
            at(); insertNullValueAsFirstChild(); fresh[0] = nodeKey
            for (index in 1..2) { insertNullValueAsRightSibling(); fresh[index] = nodeKey }
            commit()
        }
        http {
            val root = read("&changeBudget=4")
            assertEquals(listOf("node", "node", "group"), root.children.map { it.meta.getString("kind") })
            assertEquals(listOf(old[0], fresh[0]), root.children.take(2).map { it.key })
            val group = root.children.last()
            group.meta.assertFields("groupFirst" to old[1], "groupLast" to fresh[2], "groupedChanges" to 2,
                "changeCounts" to counts(r = 2), "mods" to 4, "size" to 4)
            val drill = read("&changeBudget=4&startNodeKey=${old[1]}&lastChildKey=${fresh[2]}")
            assertEquals(listOf(old[1], fresh[1], old[2], fresh[2]), drill.children.map { it.key })
        }
    }

}
