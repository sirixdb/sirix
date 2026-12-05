package io.sirix.rest.crud

import io.sirix.access.Databases
import io.sirix.access.trx.node.HashType
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import org.junit.jupiter.api.Disabled
import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.nio.file.Files

/** Endpoint edits and independent fixture counts for REST-302..308. */
@PlannedDiffRead
internal class DiffReadHistoryTest : DiffReadFixture() {
    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    fun ghostOnlyContainerAtCapKeepsItsOwnEmptyType(isObject: Boolean) {
        history(if (isObject) """{"k":7}""" else "[7]") {
            at(0); remove(); commit()
            commit()
        }
        http {
            for ((old, changes) in listOf(1 to 1, 2 to 0)) {
                val root = read("&maxLevel=1", old, old + 1)
                root.assertFields("value" to if (isObject) JsonObject() else JsonArray())
                root.meta.assertFields("collapsed" to (changes == 1), "changeCounts" to counts(d = changes))
                if (changes == 1) root.meta.assertFields("groupedChanges" to 1)
                else assertFalse(root.meta.containsKey("groupedChanges"))
            }
        }
    }

    @RequiresRenameFix
    @Test
    @Disabled("Revised REST-307 side-qualified range coverage in the follow-up suite")
    fun renamedContainerDoesNotConferItsChangeOnRetainedDescendants() {
        var renamed = -1L
        var middle = -1L
        history("""{"p":{"a":{"v":1}}}""") {
            renamed = at(0); setObjectKeyName("q")
            middle = at(0, 0)
            at(0, 0, 0); setNumberValue(2); commit()
        }
        http {
            val root = read()
            root.diff.assertFields("totalChanges" to 2, "totalChangeCounts" to counts(u = 2))
            val parent = root.children.single()
            parent.assertFields("key" to "q")
            parent.meta.assertFields("change" to "updated", "oldName" to "p", "changes" to 1)
            val a = parent.children.single()
            a.meta.assertFields("nodeKey" to middle, "change" to "unchanged", "changes" to 1,
                "changeCounts" to counts(u = 1))
            val v = a.children.single()
            v.meta.assertFields("change" to "updated", "oldValue" to 1, "oldName" to "v", "changes" to 0)
            v.assertFields("value" to 2)
            val range = read("&nodeId=$renamed" + drill(middle, "new", middle, "new"))
            range.diff.assertFields("childRange" to childRange(middle, "new", middle, "new"))
            range.meta.assertFields("change" to "unchanged", "changes" to 1, "mods" to 1)
            assertFalse(range.meta.containsKey("oldName"))
            assertFalse(range.meta.containsKey("oldType"))
            range.diff.assertFields("totalChanges" to 1, "totalChangeCounts" to counts(u = 1))
            assertEquals(listOf(a), range.children)
        }
    }

    @Test
    fun movingBetweenParentsCreatesTwoLocationsForOneKey() {
        var moved = -1L
        history("[[[7]],[]]") {
            moved = at(0, 0)
            at(1); moveSubtreeToFirstChild(moved); commit()
        }
        http {
            val root = read()
            root.diff.assertFields("totalChanges" to 2, "totalChangeCounts" to counts(i = 1, d = 1))
            for ((index, change) in listOf("deleted", "inserted").withIndex()) {
                val child = root.children[index].children.single()
                child.meta.assertFields("nodeKey" to moved, "change" to change, "collapsed" to true)
                val side = if (index == 0) "old" else "new"
                val scoped = read("&nodeId=$moved&rootSide=$side")
                scoped.meta.assertFields("change" to change, "collapsed" to false)
                scoped.children.single().meta.assertFields("change" to change, "changes" to 0)
            }
        }
    }

    @Test
    fun rootReplacementEmptyDocumentsAndChainsUseEndpointIdentities() {
        var original = -1L
        var latest = -1L
        history("[0]") {
            original = at(); remove()
            moveToDocumentRoot(); insertStringValueAsFirstChild(""); commit()
            at(); remove(); moveToDocumentRoot(); insertNullValueAsFirstChild(); latest = nodeKey; commit()
            at(); remove(); commit()
            commit()
            moveToDocumentRoot(); insertBooleanValueAsFirstChild(false); commit()
        }
        http {
            val root = read(new = 3)
            root.assertFields("value" to null)
            root.meta.assertFields("nodeKey" to latest, "replaces" to original, "change" to "replaced-new",
                "oldType" to "ARRAY", "changes" to 0)
            assertFalse(root.meta.containsKey("oldValue"))
            root.diff.assertFields("totalChanges" to 1, "totalChangeCounts" to counts(r = 1))
            val old = read("&rootSide=old&nodeId=$original", new = 3)
            old.meta.assertFields("change" to "replaced-old", "replacedBy" to latest, "oldParentKey" to 0)
            val removed = read(old = 3, new = 4)
            removed.meta.assertFields("nodeKey" to latest, "change" to "deleted", "oldParentKey" to 0, "oldValue" to null)
            val empty = read(old = 4, new = 5)
            empty.assertFields("value" to null)
            empty.meta.assertFields("nodeKey" to 0, "change" to "unchanged")
            empty.diff.assertFields("totalChanges" to 0)
            val added = read(old = 5, new = 6)
            added.assertFields("value" to false)
            added.diff.assertFields("totalChangeCounts" to counts(i = 1))
        }
    }

    @Test
    fun intermediateEditsInsideNewOrDeletedSubtreesContributeNoEntries() {
        var created = -1L
        var deleted = -1L
        history("[[0],42]") {
            deleted = at(0)
            insertNumberValueAsFirstChild(7)
            at(1); insertArrayAsRightSibling(); created = nodeKey
            insertNumberValueAsFirstChild(0); insertNumberValueAsRightSibling(1)
            commit()
            at(2, 0); remove()
            at(0); remove()
            commit()
            at(1); remove(); commit()
        }
        http {
            val root = read(new = 3)
            assertEquals(listOf("deleted", "unchanged", "inserted"), root.children.map { it.meta.getString("change") })
            root.diff.assertFields("totalChangeCounts" to counts(i = 1, d = 1), "totalChanges" to 2)
            root.meta.assertFields("descs" to 5, "mods" to 4, "changes" to 2)
            root.children.first().meta.assertFields("nodeKey" to deleted, "oldSize" to 2, "changes" to 0)
            root.children.last().meta.assertFields("nodeKey" to created, "size" to 2, "changes" to 0)
            read(new = 4).diff.assertFields("totalChanges" to 1, "totalChangeCounts" to counts(d = 1))
        }
    }

    @Test
    fun unequalGapPairsTheFirstDeletedChildrenThenLeavesTheExcessInOrder() {
        val oldKeys = mutableListOf<Long>()
        history("[0,1,2]") {
            repeat(3) { oldKeys.add(at(it)) }
            repeat(3) { at(0); remove() }
            at(); insertBooleanValueAsFirstChild(false); commit()
        }
        http {
            val root = read()
            root.diff.assertFields("totalChangeCounts" to counts(d = 2, r = 1))
            assertEquals(listOf("replaced-old", "replaced-new", "deleted", "deleted"),
                root.children.map { it.meta.getString("change") })
            assertEquals(oldKeys, root.children.filterIndexed { index, _ -> index != 1 }.map { it.key })
            root.children[1].meta.assertFields("replaces" to oldKeys[0], "oldValue" to 0)
        }
    }

    @Test
    fun insertedThousandRecordSubtreeHasOneEntryAndIndependentSize() {
        var key = -1L
        history("[]") {
            at(); insertArrayAsFirstChild(); key = nodeKey
            insertNumberValueAsFirstChild(0)
            for (i in 1 until 999) insertNumberValueAsRightSibling(i)
            commit()
        }
        val count = Databases.openJsonDatabase(databasePath).use { db ->
            db.beginResourceSession("res").use { session ->
                session.beginNodeReadOnlyTrx(2).use { reader ->
                    check(reader.moveTo(key))
                    fun walk(): Int {
                        var total = 1
                        if (reader.moveToFirstChild()) {
                            do { total += walk() } while (reader.moveToRightSibling())
                            check(reader.moveToParent())
                        }
                        return total
                    }
                    walk()
                }
            }
        }
        assertEquals(1000, count)
        http {
            val root = read()
            root.meta.assertFields("mods" to count, "descs" to count, "size" to count + 1)
            root.diff.assertFields("totalChanges" to 1, "totalChangeCounts" to counts(i = 1))
            root.children.single().meta.assertFields("size" to count, "changes" to 0, "collapsed" to true)
        }
    }

    @Test
    fun staleFileAfterTruncationCannotInfluenceReissuedRevision() {
        history("[0,1]", HashType.NONE) {
            at(0); setNumberValue(9); commit()
        }
        val file = steps.resolve("diffFromRev1toRev2.json")
        val stale = Files.readAllBytes(file)
        Databases.openJsonDatabase(databasePath).use { db ->
            db.beginResourceSession("res").use { session ->
                session.beginNodeTrx().use { it.truncateTo(1) }
                session.beginNodeTrx().use { writer ->
                    writer.at(1); writer.remove(); writer.commit()
                }
            }
        }
        Files.write(file, stale)
        http {
            val path = "/db/res?diffAgainst=1&withMetaData=all"
            val response = get(path)
            assertEquals(200, response.statusCode())
            assertEquals("computed", response.getHeader("Sirix-Diff-Source"))
            response.bodyAsJsonObject().diff.assertFields("totalChanges" to 1, "totalChangeCounts" to counts(d = 1))
            assertArrayEquals(stale, Files.readAllBytes(file))
        }
    }
}
