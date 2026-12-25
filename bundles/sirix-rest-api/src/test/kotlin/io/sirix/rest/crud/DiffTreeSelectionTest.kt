package io.sirix.rest.crud

import io.sirix.access.trx.node.HashType
import io.sirix.api.json.JsonNodeTrx
import io.sirix.service.json.shredder.JsonShredder
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.nio.file.Files

/** REST-313: scope, child range, budget and runs of `GET /{database}/{resource}/diff?format=tree`. */
internal class DiffTreeSelectionTest : DiffReadFixture() {
    private suspend fun Requests.tree(query: String, old: Int = 1, new: Int = 2, resource: String = "res"): JsonObject {
        val response = get("/db/$resource/diff?first-revision=$old&second-revision=$new&format=tree$query")
        assertEquals(200, response.statusCode(), response.bodyAsString())
        return response.bodyAsJsonObject()!!
    }

    private fun JsonNodeTrx.append(json: String) =
        insertSubtreeAsRightSibling(JsonShredder.createStringReader(json), JsonNodeTrx.Commit.NO)

    /** SRV-6 and SRV-4: `startSide=old` reaches a deleted subtree, which tells its old place and values. */
    @Test
    fun aDeletedSubtreeIsAScopeOnItsOldSide() {
        lateinit var keys: List<Long>
        history("[0,[1,\"x\"],2]") {
            keys = listOf(at(), at(0), at(1), at(1, 0), at(1, 1))
            at(1); remove(); commit()
        }
        val (parent, left, deleted, number, text) = keys
        http {
            val ghost = tree("").getJsonObject("root").children[1]
            ghost.meta.assertFields("nodeKey" to deleted, "change" to "deleted", "oldParentKey" to parent,
                "oldLeftSiblingKey" to left, "oldSize" to 3)
            val scoped = tree("&startNodeKey=$deleted&startSide=old")
            scoped.assertFields("totalChanges" to 1, "totalChangeCounts" to counts(d = 1))
            val root = scoped.getJsonObject("root")
            root.meta.assertFields("nodeKey" to deleted, "change" to "deleted", "oldSize" to 3)
            assertEquals(listOf(number, text), root.children.map { it.key })
            root.children[0].assertFields("value" to 1)
            root.children[1].assertFields("value" to "x")
            assertEquals(404, get("/db/res/diff?first-revision=1&second-revision=2&format=tree&startNodeKey=$deleted")
                .statusCode(), "the node is gone from the new side")
        }
    }

    /** SRV-4: an update carries the old name, type and value, a primitive ghost its old value. */
    @Test
    fun theOldSideComesFromTheOldRevisionOnly() {
        lateinit var keys: List<Long>
        history("{\"a\":1,\"b\":false,\"c\":\"old\"}") {
            keys = listOf(at(0), at(1), at(2))
            at(0); setNumberValue(5); commit()
            at(0); setNumberValue(7); setObjectKeyName("z"); at(1); remove(); commit()
            at(1); setStringValue(""); commit()
        }
        http {
            val children = tree("", 1, 4).getJsonObject("root").children.associateBy { it.key }
            children.getValue(keys[0]).meta.assertFields("change" to "updated", "oldName" to "a", "oldValue" to 1,
                "oldType" to "OBJECT_NAMED_NUMBER")
            children.getValue(keys[1]).meta.assertFields("change" to "deleted", "oldValue" to false,
                "oldLeftSiblingKey" to keys[0])
            children.getValue(keys[2]).meta.assertFields("change" to "updated", "oldValue" to "old", "oldName" to "c")
        }
    }

    /** SRV-6: the range is inclusive, may start at a ghost, and nothing outside it is a record or counted. */
    @Test
    fun aChildRangeIsAnExpandedContextRootWithItsMembersOnly() {
        lateinit var keys: List<Long>
        history("[0,1,2,3,4]") {
            keys = (0..4).map { at(it) } + at()
            at(0); setNumberValue(10)
            at(1); remove()
            at(2); setNumberValue(30)
            at(3); setNumberValue(40)
            commit()
        }
        http {
            val range = "&startNodeKey=${keys[5]}&firstChildKey=${keys[1]}&firstChildSide=old" +
                "&lastChildKey=${keys[3]}&lastChildSide=new"
            val body = tree(range)
            assertEquals(listOf("format", "version", "database", "resource", "old-revision", "new-revision", "root",
                "childRange", "totalChanges", "totalChangeCounts", "grouped"), body.fieldNames().toList())
            assertEquals(childRange(keys[1], "old", keys[3], "new"), body.getJsonObject("childRange"))
            body.assertFields("totalChanges" to 2, "totalChangeCounts" to counts(u = 1, d = 1))
            val root = body.getJsonObject("root")
            root.meta.assertFields("nodeKey" to keys[5], "change" to "unchanged", "collapsed" to false, "changes" to 2,
                "size" to 3, "oldSize" to 4)
            assertEquals(listOf(keys[1], keys[2], keys[3]), root.children.map { it.key })
            assertEquals(listOf("deleted", "unchanged", "updated"), root.children.map { it.meta.getString("change") })
        }
    }

    /** REST-307: a moved child is two records; a drill into each group reaches its own one. */
    @Test
    fun aRangeOverAMovedChildSelectsTheRecordOfItsSide() {
        lateinit var keys: List<Long>
        history("[0,1,2]") {
            keys = (0..2).map { at(it) } + at()
            moveTo(keys[2]); moveSubtreeToRightSibling(keys[0]); commit()
        }
        http {
            for ((side, change) in listOf("old" to "deleted", "new" to "inserted")) {
                val body = tree("&startNodeKey=${keys[3]}&firstChildKey=${keys[0]}&firstChildSide=$side" +
                    "&lastChildKey=${keys[0]}&lastChildSide=$side")
                assertEquals(listOf(change), body.getJsonObject("root").children.map { it.meta.getString("change") })
            }
        }
    }

    /**
     * SRV-5: more change records than the budget become groups that keep every count; drilling into a
     * group by its bounds reaches every change in the end.
     */
    @Test
    fun aBudgetGroupsChangesAndDrillingReachesEachOfThem() {
        val width = 60
        var root = -1L
        history((0 until width).joinToString(prefix = "[", postfix = "]")) {
            root = at()
            for (index in 0 until width step 2) { at(index); setNumberValue(-1 - index) }
            commit()
        }
        http {
            val reached = mutableSetOf<Long>()
            suspend fun drill(query: String, expected: Int) {
                val body = tree("&changeBudget=4$query")
                body.assertFields("totalChanges" to expected, "totalChangeCounts" to counts(u = expected))
                val children = body.getJsonObject("root").children
                val changes = children.filter { it.meta.getString("change") != "unchanged" || it.meta.containsKey("groupedChanges") }
                assertTrue(changes.size <= 4, "change records: ${changes.size}")
                assertEquals(expected, changes.sumOf {
                    it.meta.getInteger("groupedChanges") ?: 1
                }, "no change may be dropped")
                for (child in children) {
                    if (child.meta.getString("kind") != "group") {
                        if (child.meta.getString("change") == "updated") assertTrue(reached.add(child.key))
                        continue
                    }
                    val hidden = child.meta.getInteger("groupedChanges")
                    assertTrue(hidden < expected, "a drill must make progress")
                    drill("&startNodeKey=$root&firstChildKey=${child.meta.getLong("groupFirst")}" +
                        "&firstChildSide=${child.meta.getString("groupFirstSide")}" +
                        "&lastChildKey=${child.meta.getLong("groupLast")}" +
                        "&lastChildSide=${child.meta.getString("groupLastSide")}", hidden)
                }
            }
            drill("", width / 2)
            assertEquals(width / 2, reached.size)
            assertFalse(tree("").getBoolean("grouped"), "control: the default budget needs no group")
        }
    }

    /** SRV-5: exactly `runMin` unchanged siblings stay records, one more is a run. */
    @Test
    fun moreThanRunMinUnchangedSiblingsBecomeOneRun() {
        lateinit var keys: List<Long>
        history("[0,1,2,[3],4]") {
            keys = (0..4).map { at(it) }
            at(0); setNumberValue(9); commit()
        }
        http {
            for (query in listOf("", "&runMin=4")) assertEquals(5, tree(query).getJsonObject("root").children.size, query)
            for (runMin in listOf(3, 0)) {
                val children = tree("&runMin=$runMin").getJsonObject("root").children
                assertEquals(2, children.size)
                children[1].meta.assertFields("kind" to "unchanged-run", "runLength" to 4, "runFirstKey" to keys[1],
                    "runLastKey" to keys[4], "size" to 5, "changes" to 0)
            }
        }
    }

    /** REST-312, Equality, for every selection and each source. */
    @Test
    fun aSelectedTreeEqualsTheSelectedAnnotatedReadByteForByte() {
        lateinit var keys: List<Long>
        history("[0,[1,2,[3]],4,5]") {
            keys = listOf(at(), at(0), at(1), at(1, 0), at(1, 1), at(2), at(3))
            at(1, 2, 0); setNumberValue(30); at(2); remove(); commit()
            at(1, 1); append("[7]"); at(0); setNumberValue(1); commit()
        }
        val selections = listOf(
            "&startNodeKey=${keys[2]}" to "&nodeId=${keys[2]}",
            "&startNodeKey=${keys[5]}&startSide=old" to "&nodeId=${keys[5]}&rootSide=old",
            "&startNodeKey=0&startSide=old&changeBudget=4&runMin=0" to "&nodeId=0&rootSide=old&changeBudget=4&runMin=0",
            "&startNodeKey=${keys[0]}&firstChildKey=${keys[2]}&firstChildSide=new&lastChildKey=${keys[5]}&lastChildSide=old" to
                "&nodeId=${keys[0]}" + drill(keys[2], "new", keys[5], "old"),
        )
        http(JsonObject().put("diffAccumulationMaxOperations", 100)) {
            for (computed in listOf(false, true)) {
                if (computed) Files.list(steps).use { files -> files.forEach(Files::delete) }
                for ((new, source) in listOf(2 to "recorded", 3 to "accumulated")) for ((mine, theirs) in selections) {
                    val tree = get("/db/res/diff?first-revision=1&second-revision=$new&format=tree$mine")
                    val read = get("/db/res?withMetaData=all&diffAgainst=1&revision=$new$theirs")
                    assertEquals(200, tree.statusCode(), tree.bodyAsString())
                    for (response in listOf(tree, read))
                        assertEquals(if (computed) "computed" else source, response.getHeader("Sirix-Diff-Source"), mine)
                    val annotated = requireNotNull(read.bodyAsString())
                    val root = annotated.substring(0, annotated.lastIndexOf(",\"diff\":")) + "}"
                    assertTrue(requireNotNull(tree.bodyAsString()).contains(",\"root\":$root,"), "$mine 1..$new")
                    val envelope = tree.bodyAsJsonObject()!!
                    val diff = read.bodyAsJsonObject()!!.diff
                    for (member in envelope.fieldNames() - setOf("format", "root"))
                        assertEquals(diff.getValue(member), envelope.getValue(member), "$mine $member")
                }
            }
        }
    }

    @Test
    fun refusesMalformedAndIncompleteSelections() {
        lateinit var keys: List<Long>
        history("[0,1,2]", HashType.NONE) {
            keys = (0..2).map { at(it) } + at()
            at(1); insertSubtreeAsRightSibling(JsonShredder.createStringReader("[]"), JsonNodeTrx.Commit.NO)
            at(1); remove(); commit()
        }
        val scope = "startNodeKey=${keys[3]}"
        val first = "firstChildKey=${keys[0]}&firstChildSide=new"
        val last = "lastChildKey=${keys[2]}&lastChildSide=new"
        val cases = listOf(
            "startNodeKey=x" to "startNodeKey", "startNodeKey=-1" to "startNodeKey", "startSide=old" to "startNodeKey",
            "$scope&startSide=both" to "startSide",
            "$first&$last" to "startNodeKey",
            "$scope&firstChildSide=new&$last" to "firstChildKey", "$scope&firstChildKey=${keys[0]}&$last" to "firstChildSide",
            "$scope&$first&lastChildSide=new" to "lastChildKey", "$scope&$first&lastChildKey=${keys[2]}" to "lastChildSide",
            "$scope&firstChildKey=0&firstChildSide=new&$last" to "firstChildKey",
            "$scope&$first&lastChildKey=-3&lastChildSide=new" to "lastChildKey",
            "$scope&firstChildKey=x&firstChildSide=new&$last" to "firstChildKey",
            "$scope&firstChildKey=${keys[0]}&firstChildSide=&$last" to "firstChildSide",
            // A bound on the wrong side, bounds in the wrong order, a key that is no child, a split replacement.
            "$scope&firstChildKey=${keys[0]}&firstChildSide=old&$last" to "firstChildKey",
            "$scope&firstChildKey=${keys[2]}&firstChildSide=new&lastChildKey=${keys[0]}&lastChildSide=new" to "firstChildKey",
            "$scope&$first&lastChildKey=${keys[3]}&lastChildSide=new" to "lastChildKey",
            "$scope&$first&lastChildKey=${keys[1]}&lastChildSide=old" to "lastChildKey",
            "changeBudget=3" to "changeBudget", "changeBudget=x" to "changeBudget", "runMin=-1" to "runMin", "runMin=" to "runMin",
        )
        http {
            assertEquals(listOf("unchanged", "replaced-old", "replaced-new", "unchanged"),
                tree("").getJsonObject("root").children.map { it.meta.getString("change") }, "control: a replacement")
            assertEquals(4, tree("&$scope&$first&$last").getJsonObject("root").children.size, "control: a valid range")
            for ((query, name) in cases) {
                val response = get("/db/res/diff?first-revision=1&second-revision=2&format=tree&$query")
                assertEquals(400, response.statusCode(), "$query: ${response.bodyAsString()}")
                assertTrue(requireNotNull(response.bodyAsString()).contains(name), "$query: ${response.bodyAsString()}")
                assertNull(response.getHeader("Sirix-Diff-Source"), query)
            }
            for (missing in listOf("startNodeKey=999", "startNodeKey=999&startSide=old"))
                assertEquals(404, get("/db/res/diff?first-revision=1&second-revision=2&format=tree&$missing").statusCode(), missing)
        }
    }

    /** REST-303: an unchanged node is collapsed below a change and expanded as the scope root. */
    @Test
    fun anUnchangedScopeIsExpandedAndCountsNothing() {
        var key = -1L
        history("[[1,2],3]") {
            key = at(0); at(1); setNumberValue(4); commit()
        }
        http {
            val body = tree("&startNodeKey=$key")
            body.assertFields("totalChanges" to 0, "totalChangeCounts" to counts(), "grouped" to false)
            assertEquals(listOf(1, 2), body.getJsonObject("root").children.map { it.getValue("value") })
            assertEquals(JsonArray(), tree("").getJsonObject("root").children[0].getValue("value"), "control: collapsed")
        }
    }
}
