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
                    "groupFirst" to keys[first], "groupFirstSide" to "new", "groupLast" to keys[first + 4],
                    "groupLastSide" to "new", "groupedChanges" to 3,
                    "changes" to 3, "changeCounts" to counts(u = 3), "size" to 5, "descs" to 5, "mods" to 3)
                val range = read("&changeBudget=4" + drill(keys[first], "new", keys[first + 4], "new"))
                assertEquals(keys.subList(first, first + 5), range.children.map { it.key })
                range.diff.assertFields("grouped" to false, "totalChanges" to 3,
                    "childRange" to childRange(keys[first], "new", keys[first + 4], "new"))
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
                "runFirstSide" to "new", "runLastKey" to keys[17], "runLastSide" to "new",
                "size" to 9, "descs" to 9, "mods" to 0, "changes" to 0,
                "changeCounts" to counts(), "change" to "unchanged", "collapsed" to true)
            assertEquals(root, read("&runMin=8"))
            assertEquals(keys, read("&runMin=100").children.map { it.key })
            val zero = read("&runMin=0")
            assertEquals(listOf("unchanged-run", "node", "unchanged-run"), zero.children.map { it.meta.getString("kind") })
            assertTrue(zero.children.size <= 1 + (1 + 1) * 1)
            val drilled = read(drill(keys[9], "new", keys[17], "new"))
            assertEquals(listOf(run), drilled.children)
            drilled.diff.assertFields("totalChanges" to 0, "grouped" to false,
                "childRange" to childRange(keys[9], "new", keys[17], "new"))
            // Every record of a run is read from the new revision, so no old-side bound names one.
            assertEquals(400, get("/db/res?withMetaData=all&diffAgainst=1" +
                drill(keys[9], "old", keys[17], "new")).statusCode())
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
                group.meta.assertFields("kind" to "group", "groupFirst" to changed[first],
                    "groupFirstSide" to "new", "groupLast" to changed[last], "groupLastSide" to "new",
                    "changes" to 44, "groupedChanges" to 44, "changeCounts" to counts(i = inserted, u = 44 - inserted),
                    "mods" to 44, "descs" to 87, "size" to 87)
                assertEquals(anchor[last], root.children[2 * chunk + 1].key)
            }
        }
    }

    /**
     * REST-306/307. `[u,a,b,c,d]` becomes `[u,b,c,d,a]` with `u`, `b` and `c` updated, so the
     * aggregated order is `u(new), a(old), b(new), c(new), d(new), a(new)` and a key-only last
     * bound could only name one of the two records of `a`.
     */
    @Test
    fun movedKeyGroupsAreDrilledByTheirOwnSides() {
        val keys = mutableListOf<Long>()
        history("""["u","a","b","c","d"]""") {
            repeat(5) { keys.add(at(it)) }
            at(0); setStringValue("U")
            at(2); setStringValue("B")
            at(3); setStringValue("C")
            at(4); moveSubtreeToRightSibling(keys[1])
            commit()
        }
        val (u, a, b, c, d) = keys
        http {
            val root = read()
            assertEquals(listOf(u, a, b, c, d, a), root.children.map { it.key })
            assertEquals(listOf("updated", "deleted", "updated", "updated", "unchanged", "inserted"),
                root.children.map { it.meta.getString("change") })
            val grouped = read("&changeBudget=4")
            grouped.diff.assertFields("grouped" to true, "totalChanges" to 5,
                "totalChangeCounts" to counts(i = 1, u = 3, d = 1))
            grouped.meta.assertFields("change" to "unchanged", "changes" to 5,
                "changeCounts" to counts(i = 1, u = 3, d = 1), "size" to 6, "oldSize" to 6,
                "descs" to 6, "mods" to 5, "childCount" to 5, "oldChildCount" to 5)
            // Five units and budget four give two chunks: units 0..1 and units 2..4, the last
            // chunk reaching over the unchanged d to the new position of a.
            assertEquals(listOf("group", "group"), grouped.children.map { it.meta.getString("kind") })
            val (first, second) = grouped.children
            assertEquals(setOf("metadata"), first.fieldNames())
            first.meta.assertFields("kind" to "group", "change" to "unchanged", "collapsed" to true,
                "groupFirst" to u, "groupFirstSide" to "new", "groupLast" to a, "groupLastSide" to "old",
                "groupedChanges" to 2, "changes" to 2, "changeCounts" to counts(u = 1, d = 1),
                "size" to 2, "descs" to 2, "mods" to 2)
            second.meta.assertFields("kind" to "group", "groupFirst" to b, "groupFirstSide" to "new",
                "groupLast" to a, "groupLastSide" to "new", "groupedChanges" to 3, "changes" to 3,
                "changeCounts" to counts(i = 1, u = 2), "size" to 4, "descs" to 4, "mods" to 3)
            // Each group is drilled by its own bounds and returns exactly its own range.
            val left = read("&changeBudget=4" + drill(u, "new", a, "old"))
            left.diff.assertFields("grouped" to false, "totalChanges" to 2,
                "totalChangeCounts" to counts(u = 1, d = 1),
                "childRange" to childRange(u, "new", a, "old"))
            assertEquals(root.children.subList(0, 2), left.children)
            left.meta.assertFields("change" to "unchanged", "changes" to 2,
                "changeCounts" to counts(u = 1, d = 1), "size" to 2, "oldSize" to 3, "descs" to 2,
                "mods" to 2, "childCount" to 5, "oldChildCount" to 5)
            val right = read("&changeBudget=4" + drill(b, "new", a, "new"))
            right.diff.assertFields("grouped" to false, "totalChanges" to 3,
                "totalChangeCounts" to counts(i = 1, u = 2),
                "childRange" to childRange(b, "new", a, "new"))
            assertEquals(root.children.subList(2, 6), right.children)
            right.meta.assertFields("changes" to 3, "changeCounts" to counts(i = 1, u = 2), "size" to 5,
                "oldSize" to 4, "descs" to 4, "mods" to 3)
            // The two drills partition the aggregated children, so drilling makes progress.
            assertEquals(root.children, left.children + right.children)
            // One key on both of its sides selects the whole span between its two records.
            val across = read("&changeBudget=4" + drill(a, "old", a, "new"))
            assertEquals(root.children.subList(1, 6), across.children)
            across.diff.assertFields("grouped" to false, "totalChanges" to 4,
                "totalChangeCounts" to counts(i = 1, u = 2, d = 1))
            across.meta.assertFields("changes" to 4, "size" to 5, "oldSize" to 5, "descs" to 5, "mods" to 4)
            // The last bound of the first group by key alone would name a(new) and reproduce both
            // groups unchanged, which is why REST-307 refuses a bound without its side.
            assertEquals(grouped.children, read("&changeBudget=4" + drill(u, "new", a, "new")).children)
            val refused = listOf("&startNodeKey=$u&lastChildKey=$a", "&lastChildKey=$a&lastChildSide=old",
                drill(a, "new", a, "old"), drill(a, "old", u, "new"), drill(u, "old", a, "old"),
                drill(d, "old", a, "new"), drill(a, "old", d, "old"))
            for (query in refused)
                assertEquals(400, get("/db/res?withMetaData=all&diffAgainst=1&changeBudget=4$query")
                    .statusCode(), query)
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
            // The group starts at a ghost and ends at its replacement's new side.
            group.meta.assertFields("groupFirst" to old[1], "groupFirstSide" to "old", "groupLast" to fresh[2],
                "groupLastSide" to "new", "groupedChanges" to 2,
                "changeCounts" to counts(r = 2), "mods" to 4, "size" to 4)
            val range = read("&changeBudget=4" + drill(old[1], "old", fresh[2], "new"))
            assertEquals(listOf(old[1], fresh[1], old[2], fresh[2]), range.children.map { it.key })
            range.diff.assertFields("childRange" to childRange(old[1], "old", fresh[2], "new"),
                "totalChanges" to 2, "totalChangeCounts" to counts(r = 2))
            // Its own bounds, by key alone or with the sides exchanged, divide a replacement or name nothing.
            for (query in listOf("&startNodeKey=${old[1]}&lastChildKey=${fresh[2]}",
                drill(old[1], "new", fresh[2], "new"), drill(old[1], "old", fresh[2], "old")))
                assertEquals(400, get("/db/res?withMetaData=all&diffAgainst=1&changeBudget=4$query").statusCode(), query)
        }
    }

}
