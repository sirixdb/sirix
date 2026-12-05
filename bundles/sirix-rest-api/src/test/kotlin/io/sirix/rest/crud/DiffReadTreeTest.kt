package io.sirix.rest.crud

import io.sirix.access.trx.node.HashType
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import org.junit.jupiter.api.Disabled
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.EnumSource
import java.nio.file.Files

/** REST-302..305 and REST-307. Keys come from cursor observations during the fixture edits. */
@PlannedDiffRead
internal class DiffReadTreeTest : DiffReadFixture() {
    @ParameterizedTest
    @EnumSource(value = HashType::class, names = ["ROLLING", "NONE"])
    @Disabled("Revised REST-307 side-qualified range coverage in the follow-up suite")
    fun gapsPairByPositionAndCountsUseBothReplacementSides(hash: HashType) {
        // [A,false,null,B,[10,20],C] -> [A,0,"",B,C,[30,40]]
        val old = mutableListOf<Long>()
        val added = mutableListOf<Long>()
        var rootKey = -1L
        history("""["A",false,null,"B",[10,20],"C"]""", hash) {
            rootKey = at()
            repeat(6) { old.add(at(it)) }
            at(4); remove()
            at(1); remove()
            at(1); remove()
            at(0); insertNumberValueAsRightSibling(0); added.add(nodeKey)
            insertStringValueAsRightSibling(""); added.add(nodeKey)
            at(); insertArrayAsLastChild(); added.add(nodeKey)
            insertNumberValueAsFirstChild(30); insertNumberValueAsRightSibling(40)
            commit()
        }
        http {
            val root = read()
            val records = root.children
            assertEquals(listOf(old[0], old[1], added[0], old[2], added[1], old[3], old[4], old[5], added[2]),
                records.map { it.key })
            assertEquals(listOf("unchanged", "replaced-old", "replaced-new", "replaced-old", "replaced-new",
                "unchanged", "deleted", "unchanged", "inserted"), records.map { it.meta.getString("change") })
            for (record in records) record.meta.assertFields("kind" to "node", "changes" to 0, "changeCounts" to counts())
            root.diff.assertFields("totalChanges" to 4, "totalChangeCounts" to counts(i = 1, d = 1, r = 2))
            val exact = hash == HashType.ROLLING
            root.meta.assertFields("oldChildCount" to 6, "changes" to 4,
                "changeCounts" to counts(i = 1, d = 1, r = 2), "exact" to exact,
                "size" to if (exact) 9 else 7, "oldSize" to if (exact) 9 else 7,
                "descs" to if (exact) 13 else 9, "mods" to if (exact) 10 else 6)
            for ((index, oldValue) in listOf(false, null).withIndex()) {
                val ghost = records[1 + 2 * index]
                val replacement = records[2 + 2 * index]
                ghost.assertFields("value" to oldValue)
                ghost.meta.assertFields("replacedBy" to replacement.key, "oldSize" to 1, "oldValue" to oldValue,
                    "oldParentKey" to rootKey, "oldLeftSiblingKey" to old[index], "exact" to true)
                replacement.meta.assertFields("replaces" to ghost.key, "oldType" to ghost.meta.getString("type"),
                    "oldValue" to oldValue, "size" to 1, "descs" to 0, "mods" to 0, "exact" to true)
                assertFalse(ghost.meta.containsKey("size"))
                assertFalse(replacement.meta.containsKey("oldSize"))
            }
            records[2].assertFields("value" to 0)
            records[4].assertFields("value" to "")
            for (idx in listOf(6, 8)) {
                records[idx].assertFields("value" to JsonArray())
                records[idx].meta.assertFields("collapsed" to true, "descs" to if (exact) 2 else 0,
                    "mods" to if (exact) 2 else 0, "exact" to exact)
            }
            val range = read(drill(old[1], "old", added[1], "new"))
            range.diff.assertFields("childRange" to childRange(old[1], "old", added[1], "new"),
                "totalChanges" to 2, "totalChangeCounts" to counts(r = 2))
            assertEquals(records.subList(1, 5), range.children)
            range.meta.assertFields("change" to "unchanged", "changes" to 2, "size" to 3, "oldSize" to 3,
                "mods" to 4, "descs" to 4, "childCount" to 6)
            val invalid = listOf(
                // A replacement divided at its new and at its old side.
                drill(added[0], "new", added[1], "new"), drill(old[1], "old", old[2], "old"),
                // Reversed bounds, and a key that is not a child of the scope root.
                drill(old[5], "new", old[0], "new"), drill(rootKey, "new", old[0], "new"),
                // A retained child has no old-side record, and a ghost none on the new side.
                drill(old[0], "old", old[5], "new"), drill(old[0], "new", old[5], "old"),
                drill(old[1], "new", added[1], "new"),
                // Each bound needs its own side: no key-only bound and no inferred or invalid side.
                "&startNodeKey=${old[0]}&lastChildKey=${old[5]}",
                "&startNodeKey=${old[0]}&startNodeSide=new&lastChildKey=${old[5]}",
                "&startNodeKey=${old[0]}&lastChildKey=${old[5]}&lastChildSide=new",
                "&startNodeSide=new&lastChildKey=${old[5]}&lastChildSide=new",
                "&startNodeKey=${old[0]}&startNodeSide=new&lastChildSide=new",
                "&startNodeKey=${old[0]}&startNodeSide=both&lastChildKey=${old[5]}&lastChildSide=new",
                "&startNodeKey=${old[0]}&startNodeSide=new&lastChildKey=${old[5]}&lastChildSide=")
            for (query in invalid)
                assertEquals(400, get("/db/res?withMetaData=all&diffAgainst=1$query").statusCode(), query)
            assertEquals(root, read("&nodeId=0"))
            for ((key, side) in listOf(old[1] to "old", added[0] to "new")) {
                val scoped = read("&nodeId=$key&rootSide=$side")
                assertEquals(records.single { it.key == key }.meta, scoped.meta)
                scoped.diff.assertFields("totalChangeCounts" to counts(r = 1), "totalChanges" to 1)
            }
            for ((key, side) in listOf(old[1] to "new", added[0] to "old"))
                assertEquals(404, get("/db/res?withMetaData=all&diffAgainst=1&nodeId=$key&rootSide=$side").statusCode())
        }
    }

    @Test
    fun tenEntriesAcrossAllFourTypesPreserveFalsyOldValues() {
        // Three retained anchors isolate the unpaired deletes, positional replacement and inserts.
        history("""[false,0,"",null,"anchor1","old","anchor2",0,"",false,"anchor3"]""") {
            repeat(4) { at(0); remove() }
            at(1); remove(); at(0); insertArrayAsRightSibling()
            at(3); setNumberValue(9)
            at(4); setStringValue("updated")
            at(5); setBooleanValue(true)
            at(6); insertNullValueAsRightSibling(); insertBooleanValueAsRightSibling(false)
            commit()
        }
        http {
            val root = read()
            root.diff.assertFields("totalChanges" to 10, "totalChangeCounts" to counts(2, 3, 4, 1))
            root.meta.assertFields("changes" to 10, "changeCounts" to counts(2, 3, 4, 1), "mods" to 11)
            val children = root.children
            for ((i, old) in listOf(false, 0, "", null).withIndex()) {
                children[i].assertFields("value" to old)
                children[i].meta.assertFields("change" to "deleted", "oldValue" to old, "oldParentKey" to root.key)
                if (i == 0) assertFalse(children[i].meta.containsKey("oldLeftSiblingKey"))
                else children[i].meta.assertFields("oldLeftSiblingKey" to children[i - 1].key)
            }
            val updates = children.filter { it.meta.getString("change") == "updated" }
            for ((i, old) in listOf(0, "", false).withIndex()) {
                updates[i].meta.assertFields("oldValue" to old, "oldType" to updates[i].meta.getString("type"))
                assertFalse(updates[i].meta.containsKey("oldName"))
            }
            for (record in children.takeLast(2)) {
                record.meta.assertFields("change" to "inserted")
                for (field in listOf("oldSize", "oldValue", "oldName", "oldType", "oldParentKey", "oldLeftSiblingKey"))
                    assertFalse(record.meta.containsKey(field))
            }
        }
    }

    /** REST-302/308. A rolling hash is insensitive to permutation. An absent file forces comparison. */
    @Test
    @Disabled("Revised REST-307 side-qualified range coverage in the follow-up suite")
    fun computedReorderRetainsTheEarliestNewPosition() {
        var a = -1L
        var b = -1L
        history("""["a","b"]""") {
            a = at(0); b = at(1)
            at(); moveSubtreeToFirstChild(b); commit()
        }
        Files.delete(steps.resolve("diffFromRev1toRev2.json"))
        http {
            assertEquals("computed", get("/db/res?withMetaData=all&diffAgainst=1").getHeader("Sirix-Diff-Source"))
            val root = read()
            assertEquals(listOf(a, b, a), root.children.map { it.key })
            assertEquals(listOf("deleted", "unchanged", "inserted"), root.children.map { it.meta.getString("change") })
            root.diff.assertFields("totalChangeCounts" to counts(i = 1, d = 1))
            assertFalse(root.children.first().meta.containsKey("oldLeftSiblingKey"))
            // One key, two records: the sides select the ghost, the insert, or the whole span.
            val span = read(drill(a, "old", a, "new"))
            assertEquals(root.children, span.children)
            span.diff.assertFields("childRange" to childRange(a, "old", a, "new"), "totalChanges" to 2,
                "totalChangeCounts" to counts(i = 1, d = 1))
            for ((side, change) in listOf("old" to "deleted", "new" to "inserted")) {
                val single = read(drill(a, side, a, side))
                assertEquals(listOf(a), single.children.map { it.key })
                single.children.single().meta.assertFields("change" to change)
                single.diff.assertFields("childRange" to childRange(a, side, a, side), "totalChanges" to 1,
                    "totalChangeCounts" to if (side == "old") counts(d = 1) else counts(i = 1))
            }
            // The inserted record follows the ghost, and a key alone names neither of them.
            for (query in listOf(drill(a, "new", a, "old"), "&startNodeKey=$a&lastChildKey=$a"))
                assertEquals(400, get("/db/res?withMetaData=all&diffAgainst=1$query").statusCode(), query)
        }
    }

    /** REST-303/307/309.7. Inherited children are individually addressable on their own revision. */
    @Test
    @Disabled("Revised REST-307 side-qualified range coverage in the follow-up suite")
    fun insertedAndDeletedScopesKeepAllNineInheritedChildren() {
        var array = -1L
        history("[]") {
            at(); insertArrayAsFirstChild(); array = nodeKey
            insertNumberValueAsFirstChild(0)
            for (value in 1..8) insertNumberValueAsRightSibling(value)
            commit()
            at(0); remove(); commit()
        }
        http {
            for ((old, side, change) in listOf(Triple(1, "new", "inserted"), Triple(2, "old", "deleted"))) {
                val root = read("&nodeId=$array&rootSide=$side", old, old + 1)
                root.meta.assertFields("change" to change, "changes" to 0, "collapsed" to false)
                assertEquals((0..8).toList(), root.children.map { it.getInteger("value") })
                for (child in root.children) child.meta.assertFields("change" to change, "changes" to 0, "kind" to "node")
                val first = root.children[3].key
                val last = root.children[5].key
                // Inherited children are read from the scope root's own revision, which is their side.
                val scope = "&nodeId=$array&rootSide=$side"
                val range = read(scope + drill(first, side, last, side), old, old + 1)
                assertEquals(root.children.subList(3, 6), range.children)
                range.diff.assertFields("totalChanges" to 0,
                    "childRange" to childRange(first, side, last, side))
                val other = if (side == "old") "new" else "old"
                for (query in listOf(drill(first, other, last, other), "&startNodeKey=$first&lastChildKey=$last"))
                    assertEquals(400, get("/db/res?withMetaData=all&diffAgainst=$old&revision=${old + 1}$scope$query")
                        .statusCode(), query)
            }
        }
    }

    @RequiresRenameFix
    @Test
    fun renameAndValueUpdateUseOldEndpointEvenAfterIntermediateEdits() {
        var member = -1L
        history("""{"before":"","steady":{"deep":[1,2]}}""") {
            member = at(0); setObjectKeyName("middle"); setStringValue("temporary"); commit()
            at(0); setObjectKeyName("after"); setStringValue("final"); commit()
            at(0); setObjectKeyName("before"); setStringValue(""); commit()
        }
        http {
            val root = read(new = 3)
            root.diff.assertFields("totalChanges" to 1, "totalChangeCounts" to counts(u = 1))
            val record = root.children.first()
            record.assertFields("key" to "after", "value" to "final")
            record.meta.assertFields("nodeKey" to member, "change" to "updated", "oldName" to "before",
                "oldValue" to "", "oldType" to record.meta.getString("type"), "changes" to 0)
            val steady = root.children.last()
            steady.assertFields("value" to JsonObject())
            steady.meta.assertFields("collapsed" to true)
            for (name in listOf("oldName", "oldValue", "oldType", "oldParentKey", "oldLeftSiblingKey"))
                assertFalse(steady.meta.containsKey(name))
            assertEquals(read("&nodeId=$member", new = 3), read("&nodeId=$member&rootSide=old", new = 3))
            val restored = read(new = 4)
            restored.diff.assertFields("totalChanges" to 0, "totalChangeCounts" to counts())
            assertTrue(restored.children.all { it.meta.getString("change") == "unchanged" })
        }
    }
}
