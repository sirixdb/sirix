package io.sirix.rest.crud

import io.sirix.access.Databases
import io.sirix.access.trx.node.HashType
import io.sirix.access.trx.node.json.objectvalue.NumberValue
import io.sirix.access.trx.node.json.objectvalue.StringValue
import io.sirix.api.json.JsonNodeTrx
import io.sirix.service.json.shredder.JsonShredder
import io.vertx.core.json.JsonObject
import org.junit.jupiter.api.Disabled
import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import java.nio.file.Files
import kotlin.random.Random

/** REST-302/308. Compare HTTP bytes for exactly the same URI after changing only source availability. */
@PlannedDiffRead
internal class DiffReadSourceTest : DiffReadFixture() {
    private val consecutive = "/db/res?withMetaData=all&revision=2&diffAgainst=1"
    private val span = "/db/res?withMetaData=all&revision=3&diffAgainst=1"
    private val file get() = steps.resolve("diffFromRev1toRev2.json")

    private suspend fun Requests.bytes(path: String, source: String): ByteArray {
        val response = get(path)
        assertEquals(200, response.statusCode(), "$path: ${response.bodyAsString()}")
        assertEquals(listOf(source), response.headers().getAll("Sirix-Diff-Source"), path)
        return response.body()!!.bytes
    }

    private fun threeRevisions(name: String = "res", stored: Boolean = true) {
        history("[0]", stored = stored, resource = name) {
            at(0); setNumberValue(1); commit()
            setNumberValue(2); commit()
        }
    }

    @Test
    fun thresholdIsExclusiveAndTheDefaultDisablesAccumulation() {
        threeRevisions()
        lateinit var oracle: ByteArray
        http { oracle = bytes(span, "computed") }
        for (limit in 0..3) {
            http(JsonObject().put("diffAccumulationMaxOperations", limit)) {
                assertArrayEquals(oracle, bytes(span, if (limit > 2) "accumulated" else "computed"))
                bytes(consecutive, "recorded")
            }
        }
    }

    /** REST-308: the setting is an integer even beyond the 32-bit range, where a JSON configuration yields a long. */
    @Test
    fun aLongValuedSettingEnablesAccumulation() {
        threeRevisions()
        lateinit var oracle: ByteArray
        http { oracle = bytes(span, "computed") }
        http(JsonObject().put("diffAccumulationMaxOperations", 5_000_000_000L)) {
            assertArrayEquals(oracle, bytes(span, "accumulated"))
        }
    }

    /** REST-308 (pending decision): a non-integer setting is refused at start-up, naming the setting. */
    @Test
    fun aNonIntegerSettingIsRefusedAtStartUp() {
        val refused = assertThrows(IllegalArgumentException::class.java) {
            http(JsonObject().put("diffAccumulationMaxOperations", 1.5)) {}
        }
        assertTrue(requireNotNull(refused.message).contains("diffAccumulationMaxOperations"), refused.message)
    }

    @Test
    fun missingTornCorruptAndForeignFilesFallBackWithoutRepair() {
        threeRevisions()
        threeRevisions("foreign")
        threeRevisions("unrecorded", stored = false)
        val valid = Files.readAllBytes(file)
        val foreign = Files.readAllBytes(steps.parent.parent.resolve("foreign/update-operations").resolve(file.fileName))
        // Change valid JSON payload without updating its integrity data.
        val changed = String(valid).replaceFirst("\"nodeKey\":2", "\"nodeKey\":9").toByteArray()
        assertFalse(valid.contentEquals(changed), "fixture needs a changed operation with stale integrity data")
        for (bad in listOf(null, valid.copyOf(valid.size / 2), changed, foreign)) {
            if (bad == null) Files.delete(file) else Files.write(file, bad)
            http(JsonObject().put("diffAccumulationMaxOperations", 99)) {
                val root = JsonObject(String(bytes(consecutive, "computed")))
                root.diff.assertFields("totalChanges" to 1, "totalChangeCounts" to counts(u = 1))
                assertEquals(2, JsonObject(String(bytes(span, "computed"))).children.single().getInteger("value"))
                bytes(consecutive.replace("/res?", "/unrecorded?"), "computed")
            }
            if (bad == null) assertFalse(Files.exists(file)) else assertArrayEquals(bad, Files.readAllBytes(file))
        }
    }

    @Test
    fun multiRevisionBulkFileCannotServeOneStepEvenWhenPlacedAtItsPath() {
        history("[]") {}
        val new = Databases.openJsonDatabase(databasePath).use { db ->
            db.beginResourceSession("res").use { session ->
                session.beginNodeTrx(5).use { writer ->
                    writer.at()
                    val data = (1..30).joinToString(prefix = "[", postfix = "]")
                    writer.insertSubtreeAsLastChild(JsonShredder.createStringReader(data), JsonNodeTrx.Commit.NO)
                    writer.commit()
                }
                session.mostRecentRevisionNumber
            }
        }
        check(new > 2)
        val bulk = Files.readAllBytes(steps.resolve("diffFromRev1toRev${new}.json"))
        val lastStep = steps.resolve("diffFromRev${new - 1}toRev${new}.json")
        Files.deleteIfExists(lastStep)
        val uri = "/db/res?diffAgainst=${new - 1}&revision=$new&withMetaData=all"
        lateinit var oracle: ByteArray
        http { oracle = bytes(uri, "computed") }
        Files.write(lastStep, bulk)
        http { assertArrayEquals(oracle, bytes(uri, "computed")) }
        assertArrayEquals(bulk, Files.readAllBytes(lastStep))
    }

    @ParameterizedTest
    @CsvSource("ROLLING,true", "NONE,false")
    fun generatedHistoriesMatchForcedComputedByteForByte(hash: HashType, withCounts: Boolean) =
        assertGeneratedHistoryMatchesForcedComputed(hash, withCounts)

    @ParameterizedTest
    @CsvSource("NONE,true")
    @Disabled("Requires CONF-110: counts on a hashless resource cannot be requested yet")
    fun generatedIndependentlyCountedHistoriesMatchForcedComputedByteForByte(hash: HashType, withCounts: Boolean) =
        assertGeneratedHistoryMatchesForcedComputed(hash, withCounts)

    private fun assertGeneratedHistoryMatchesForcedComputed(hash: HashType, withCounts: Boolean) {
        val seed = 0x5EED
        val random = Random(seed)
        val probes = mutableListOf<String>()
        history("""[0,1,2,3,4,5,{"field":0,"items":[],"alias":"origin"}]""", hash, withCounts = withCounts) {
            for (revision in 2..17) {
                at()
                val width = childCount.toInt() - 1
                val index = random.nextInt(width)
                val oldKey = at(index)
                when ((revision - 2) % 4) {
                    0 -> setNumberValue(random.nextInt(100, 1000))
                    1 -> insertNumberValueAsRightSibling(random.nextInt(1000, 2000))
                    2 -> remove()
                    3 -> {
                        val from = at(width - 1)
                        at(); moveSubtreeToFirstChild(from)
                    }
                }
                val objectIndex = childCountOfRoot() - 1
                at(objectIndex, 0)
                when ((revision - 2) % 4) {
                    0 -> {
                        replaceObjectRecordValue(StringValue("s" + revision))
                        at(objectIndex, 2)
                        setObjectKeyName("alias$revision")
                    }
                    1 -> { setStringValue("v" + random.nextInt()); at(objectIndex, 1)
                        insertArrayAsFirstChild(); insertNumberValueAsFirstChild(random.nextInt(50)) }
                    2 -> { replaceObjectRecordValue(NumberValue(random.nextInt(100))); at(objectIndex, 1, 0); remove() }
                    3 -> setNumberValue(random.nextInt(100))
                }
                commit()
                val first = at(0)
                val last = at(childCountOfRoot() - 1)
                val base = "/db/res?withMetaData=all&revision=$revision"
                probes.add("$base&diffAgainst=${revision - 1}")
                probes.add("$base&diffAgainst=${revision - 1}&nodeId=$oldKey&rootSide=old")
                probes.add("$base&diffAgainst=1&nodeId=$first")
                probes.add("$base&diffAgainst=1&changeBudget=4&runMin=0&maxLevel=2")
                // Both bounds are read from the new revision, so both carry the new side (REST-307).
                probes.add("$base&diffAgainst=${revision - 1}" + drill(first, "new", last, "new"))
            }
        }
        val fast = mutableListOf<ByteArray>()
        http(JsonObject().put("diffAccumulationMaxOperations", 10000)) {
            for (path in probes) {
                val revision = path.substringAfter("revision=").substringBefore('&').toInt()
                val old = path.substringAfter("diffAgainst=").substringBefore('&').toInt()
                fast.add(bytes(path, if (revision - old == 1) "recorded" else "accumulated"))
            }
        }
        Files.list(steps).use { files -> files.filter { it.fileName.toString().startsWith("diffFromRev") }
            .forEach { Files.delete(it) } }
        http {
            for ((index, path) in probes.withIndex())
                assertArrayEquals(bytes(path, "computed"), fast[index], "seed=$seed hash=$hash counts=$withCounts $path")
        }
    }

    private fun JsonNodeTrx.childCountOfRoot(): Int {
        at()
        return childCount.toInt()
    }
}
