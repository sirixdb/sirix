package io.sirix.rest.crud

import io.brackit.query.atomic.QNm
import io.brackit.query.util.path.Path
import io.sirix.access.DatabaseConfiguration
import io.sirix.access.Databases
import io.sirix.access.ResourceConfiguration
import io.sirix.api.Database
import io.sirix.api.NodeCursor
import io.sirix.api.NodeReadOnlyTrx
import io.sirix.api.NodeTrx
import io.sirix.api.json.JsonNodeTrx
import io.sirix.api.json.JsonResourceSession
import io.sirix.api.xml.XmlNodeTrx
import io.sirix.api.xml.XmlResourceSession
import io.sirix.axis.DescendantAxis
import io.sirix.io.StorageType
import io.sirix.node.NodeKind
import io.sirix.rest.crud.RestPathSummaryFixture.Companion.assertClasses
import io.sirix.rest.crud.RestPathSummaryFixture.Companion.read
import io.sirix.service.json.serialize.JsonSerializer
import io.sirix.service.json.shredder.JsonShredder
import io.sirix.service.xml.serialize.XmlSerializer
import io.sirix.service.xml.shredder.XmlShredder
import io.sirix.settings.VersioningType
import io.sirix.spec.Verifies
import io.vertx.core.json.Json
import io.vertx.core.json.JsonObject
import io.vertx.ext.web.client.WebClient
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Deferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.runBlocking
import net.jqwik.api.Arbitraries
import net.jqwik.api.Arbitrary
import net.jqwik.api.Combinators
import net.jqwik.api.ForAll
import net.jqwik.api.Property
import net.jqwik.api.Provide
import net.jqwik.api.Tag
import net.jqwik.api.lifecycle.AfterContainer
import net.jqwik.api.lifecycle.BeforeContainer
import org.junit.jupiter.api.Assertions.assertEquals
import org.xml.sax.InputSource
import java.io.ByteArrayOutputStream
import java.io.File
import java.io.StringReader
import java.io.StringWriter
import java.nio.file.Files
import javax.xml.parsers.DocumentBuilderFactory

/**
 * REST-501 and REST-502 over histories that change a document in place, for every versioning type and
 * for restore windows of 1 (where the type reads one back), 3 and 8 revisions: renames above, on and below shared path classes, moves,
 * inserts, removals, rollbacks, reverts, truncations and cold reads.
 *
 * After each step the head and one earlier revision are read through the served route, so the summary of
 * a revision is loaded and cached before the next step changes or discards it. The expected classes come
 * from the document text each revision was committed with, through Jackson and the JDK's XML parser.
 */
@Verifies("REST-501")
@Verifies("REST-502")
@Tag("offline")
class RestPathSummaryHistoryProperty {
    enum class Op { RENAME, INSERT, MOVE, REMOVE, ROLLBACK, REVERT, TRUNCATE, COLD }

    /** [target] and [anchor] pick a fitting node in document order, [value] a name or a subtree. */
    data class Step(val op: Op, val target: Int, val anchor: Int, val value: Int)

    data class Layout(val versioning: VersioningType, val window: Int)

    @Property(tries = 72)
    fun jsonHistoriesKeepTheClassesOfEachRevision(@ForAll("layouts") layout: Layout, @ForAll("steps") steps: List<Step>) {
        val resource = create(json, layout)
        json.beginResourceSession(resource).use { session ->
            run("json", resource, steps, { revision ->
                val text = StringWriter()
                JsonSerializer.newBuilder(session, text, revision).build().call()
                if (text.toString().isBlank()) emptyMap() else classesOfJson(Json.decodeValue(text.toString()))
            }) { step, history ->
                session.beginNodeTrx().use { writer ->
                    if (history.size == 1) {
                        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(JSON), JsonNodeTrx.Commit.NO)
                        writer.commit()
                    } else {
                        applyShared(writer, step, history) || editJson(writer, step)
                    }
                }
                session.mostRecentRevisionNumber
            }
        }
    }

    @Property(tries = 72)
    fun xmlHistoriesKeepTheClassesOfEachRevision(@ForAll("layouts") layout: Layout, @ForAll("steps") steps: List<Step>) {
        val resource = create(xml, layout)
        xml.beginResourceSession(resource).use { session ->
            run("xml", resource, steps, { revision ->
                val text = ByteArrayOutputStream()
                XmlSerializer.newBuilder(session, text, revision).build().call()
                val source = InputSource(StringReader(text.toString(Charsets.UTF_8)))
                classesOfXml(parser.newDocumentBuilder().parse(source).documentElement)
            }) { step, history ->
                session.beginNodeTrx().use { writer ->
                    if (history.size == 1) {
                        writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(XML), XmlNodeTrx.Commit.No)
                        writer.commit()
                    } else {
                        applyShared(writer, step, history) || editXml(writer, step)
                    }
                }
                session.mostRecentRevisionNumber
            }
        }
    }

    /** [apply] performs a step and returns the head; [document] reads the classes of a revision's document. */
    private fun run(
        db: String, resource: String, steps: List<Step>, document: (Int) -> Map<List<JsonObject>, Int>,
        apply: (Step, List<Map<List<JsonObject>, Int>>) -> Int
    ) {
        val history = mutableListOf<Map<List<JsonObject>, Int>>(emptyMap())
        for (step in listOf(Step(Op.INSERT, 0, 0, 0)) + steps) {
            val head = apply(step, history)
            while (history.size > head + 1) history.removeLast()
            if (history.size == head) history.add(document(head))
            assertEquals(head, history.lastIndex, "one revision per step")
            if (step.op == Op.COLD) Databases.clearGlobalCaches()
            assertRows(db, resource, head, "", history[head])
            val earlier = step.target % history.size
            assertRows(db, resource, earlier, "?revision=$earlier", history[earlier])
        }
        Databases.clearGlobalCaches()
        for (revision in history.indices) assertRows(db, resource, revision, "?revision=$revision", history[revision])
    }

    private fun assertRows(
        db: String, resource: String, revision: Int, query: String, expected: Map<List<JsonObject>, Int>
    ) = runBlocking {
        val (client, port) = endpoint.await()
        val rows = read(client.get(port, "127.0.0.1", "/$db/$resource/pathSummary$query").send().coAwait(), revision)
        assertClasses(rows, expected)
        for (row in rows) if (row.segments.none { !it.getString("namespaceUri").isNullOrEmpty() }) {
            assertEquals(label(row.segments), row.path, "display label of ${row.segments} in revision $revision")
        }
    }

    /** The Brackit label of a path whose names have no namespace. */
    private fun label(segments: List<JsonObject>): String {
        val path = Path<QNm>()
        for (segment in segments) when (segment.getString("kind")) {
            "array" -> path.childArray()
            "key" -> path.childObjectField(QNm(segment.getString("name")))
            "attribute" -> path.attribute(QNm(segment.getString("name")))
            else -> path.child(QNm(segment.getString("name")))
        }
        return path.toString()
    }

    /** The steps that need no node; answers whether [step] is one. */
    private fun <W> applyShared(writer: W, step: Step, history: List<*>): Boolean where W : NodeCursor, W : NodeReadOnlyTrx {
        val head = history.size - 1
        val revision = 1 + step.target % head
        val trx = writer as NodeTrx
        when (step.op) {
            Op.ROLLBACK -> {
                if (writer is JsonNodeTrx) editJson(writer, step.copy(op = Op.RENAME), commit = false)
                if (writer is XmlNodeTrx) editXml(writer, step.copy(op = Op.RENAME), commit = false)
                trx.rollback()
            }
            Op.REVERT -> {
                trx.revertTo(revision)
                trx.commit()
            }
            Op.TRUNCATE -> {
                trx.truncateTo(revision)
                trx.rollback()
            }
            Op.COLD -> Unit
            else -> return false
        }
        return true
    }

    private fun <W> keys(writer: W, fits: () -> Boolean): List<Long> where W : NodeCursor, W : NodeReadOnlyTrx {
        writer.moveToDocumentRoot()
        val axis = DescendantAxis(writer)
        return buildList {
            while (axis.hasNext()) {
                val key = axis.nextLong()
                if (fits()) add(key)
                writer.moveTo(key)
            }
        }
    }

    private fun <W> ancestors(writer: W, key: Long): Set<Long> where W : NodeCursor, W : NodeReadOnlyTrx = buildSet {
        writer.moveTo(key)
        do add(writer.nodeKey) while (writer.moveToParent())
    }

    private fun editJson(writer: JsonNodeTrx, step: Step, commit: Boolean = true): Boolean {
        fun names(objectKey: Long): Set<String> = buildSet {
            writer.moveTo(objectKey)
            if (writer.moveToFirstChild()) do add(writer.name.localName) while (writer.moveToRightSibling())
        }
        fun holdsMembers() = writer.kind == NodeKind.OBJECT || writer.kind == NodeKind.OBJECT_NAMED_OBJECT
        val name = NAMES[step.value % NAMES.size]
        val members = keys(writer) { writer.kind.isFusedAnyNamed }
        val objects = keys(writer) { holdsMembers() }.filter { name !in names(it) }
        when (step.op) {
            Op.RENAME -> {
                val free = members.filter { member ->
                    writer.moveTo(member)
                    name !in names(writer.parentKey)
                }
                if (free.isEmpty()) return false
                writer.moveTo(free[step.target % free.size])
                writer.setObjectKeyName(name)
            }
            Op.INSERT -> {
                if (objects.isEmpty()) return false
                writer.moveTo(objects[step.anchor % objects.size])
                val source = JsonShredder.createStringReader("{${Json.encode(name)}:${VALUES[step.target % VALUES.size]}}")
                writer.insertSubtreeAsFirstChild(source, JsonNodeTrx.Commit.NO, JsonNodeTrx.CheckParentNode.YES,
                    JsonNodeTrx.SkipRootToken.YES)
            }
            Op.MOVE -> {
                if (members.isEmpty()) return false
                val moved = members[step.target % members.size]
                writer.moveTo(moved)
                val movedName = writer.name.localName
                val targets = keys(writer) { holdsMembers() }
                    .filter { movedName !in names(it) && moved !in ancestors(writer, it) }
                if (targets.isEmpty()) return false
                writer.moveTo(targets[step.anchor % targets.size])
                writer.moveSubtreeToFirstChild(moved)
            }
            Op.REMOVE -> {
                if (members.isEmpty()) return false
                writer.moveTo(members[step.target % members.size])
                writer.remove()
            }
            else -> error("not an edit: ${step.op}")
        }
        if (commit) writer.commit()
        return true
    }

    private fun editXml(writer: XmlNodeTrx, step: Step, commit: Boolean = true): Boolean {
        val name = QNm("nmopq"[step.value % 5].toString())
        val elements = keys(writer) { writer.kind == NodeKind.ELEMENT }
        val inner = elements.drop(1)
        when (step.op) {
            Op.RENAME -> {
                writer.moveTo(elements[step.target % elements.size])
                val onAttribute = step.anchor % 3 == 0 && writer.attributeCount > 0
                if (onAttribute) writer.moveToAttribute(0)
                writer.setName(if (onAttribute) QNm("renamed" + step.value % 2) else name)
            }
            Op.INSERT -> {
                writer.moveTo(elements[step.anchor % elements.size])
                val children = listOf("<x/>", "<?target data?>", "<x/><n y='1'/>")[step.target % 3]
                writer.insertSubtreeAsFirstChild(
                    XmlShredder.createStringReader("<$name z='1'>$children</$name>"), XmlNodeTrx.Commit.No)
            }
            Op.MOVE -> {
                if (inner.isEmpty()) return false
                val moved = inner[step.target % inner.size]
                val targets = elements.filter { moved !in ancestors(writer, it) }
                writer.moveTo(targets[step.anchor % targets.size])
                if (writer.firstChildKey == moved) return false
                writer.moveSubtreeToFirstChild(moved)
            }
            Op.REMOVE -> {
                if (inner.isEmpty()) return false
                writer.moveTo(inner[step.target % inner.size])
                writer.remove()
            }
            else -> error("not an edit: ${step.op}")
        }
        if (commit) writer.commit()
        return true
    }

    private fun create(database: Database<*>, layout: Layout): String {
        val resource = "res${created++}"
        check(database.createResource(
            ResourceConfiguration.newBuilder(resource).storageType(StorageType.FILE_CHANNEL)
                .versioningApproach(layout.versioning).maxNumberOfRevisionsToRestore(layout.window).build()
        ))
        return resource
    }

    @Provide
    fun layouts(): Arbitrary<Layout> = Combinators.combine(
        Arbitraries.of(VersioningType::class.java), Arbitraries.of(1, 3, 8)
    ).`as`(::Layout).filter { it.window > 1 || it.versioning in SINGLE_FRAGMENT }

    @Provide
    fun steps(): Arbitrary<List<Step>> = Combinators.combine(
        Arbitraries.of(Op.RENAME, Op.RENAME, Op.RENAME, Op.INSERT, Op.INSERT, Op.MOVE, Op.MOVE, Op.REMOVE, Op.ROLLBACK,
            Op.REVERT, Op.TRUNCATE, Op.COLD),
        Arbitraries.integers().between(0, 40), Arbitraries.integers().between(0, 40), Arbitraries.integers().between(0, 9)
    ).`as`(::Step).list().ofMinSize(1).ofMaxSize(10)

    private companion object {
        const val JSON = """{"a":{"b":{"c":1,"d":[{"e":0},{"e":[1]}]},"f":2},"g":[{"a":{"b":1}},{"a":{"b":{"c":3}}}],"b":{"b":{"b":0}}}"""
        const val XML = "<a xmlns:p='urn:p' i='1'><b i='1'><c j='2'/><c><p:d/></c></b><b><c/><?pi x?></b><e><b><c k='3'/></b></e></a>"

        /** The last two have the same hash code. */
        val NAMES = listOf("n", "a/b", "[]", "__array__", "", "é\n", "BB", "Aa")
        val VALUES = listOf("1", """{"b":{"c":[]}}""", """[[{"x":1}],{"x":2}]""", """{"[]":[1]}""")

        /** A window of 1 does not read back with the other two types yet (pull request 1682). */
        val SINGLE_FRAGMENT = setOf(VersioningType.FULL, VersioningType.DIFFERENTIAL)
        val parser: DocumentBuilderFactory = DocumentBuilderFactory.newInstance().apply { isNamespaceAware = true }

        lateinit var endpoint: CompletableDeferred<Pair<WebClient, Int>>
        lateinit var finished: CompletableDeferred<Unit>
        lateinit var directory: File
        lateinit var server: Deferred<Unit>
        lateinit var json: Database<JsonResourceSession>
        lateinit var xml: Database<XmlResourceSession>
        var created = 0

        @JvmStatic
        @BeforeContainer
        fun start() {
            endpoint = CompletableDeferred()
            finished = CompletableDeferred()
            created = 0
            directory = Files.createTempDirectory("path-summary-history").toFile()
            val jsonPath = DescendantCountRestSupport.database(directory.toPath(), "json")
            val xmlPath = DescendantCountRestSupport.database(directory.toPath(), "xml")
            check(Databases.createJsonDatabase(DatabaseConfiguration(jsonPath)))
            check(Databases.createXmlDatabase(DatabaseConfiguration(xmlPath)))
            json = Databases.openJsonDatabase(jsonPath)
            xml = Databases.openXmlDatabase(xmlPath)
            server = CoroutineScope(Dispatchers.IO).async {
                OfflineRestServer.withHttp(directory.toPath()) { client, port ->
                    endpoint.complete(client to port)
                    finished.await()
                }
            }
            server.invokeOnCompletion { failure -> failure?.let(endpoint::completeExceptionally) }
        }

        @JvmStatic
        @AfterContainer
        fun stop() {
            finished.complete(Unit)
            runBlocking { server.await() }
            json.close()
            xml.close()
            directory.deleteRecursively()
        }
    }
}
