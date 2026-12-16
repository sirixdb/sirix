package io.sirix.rest.crud.json

import io.brackit.query.Query
import io.brackit.query.atomic.Numeric
import io.sirix.access.Databases
import io.sirix.access.trx.node.json.JsonIndexController
import io.sirix.api.json.JsonResourceSession
import io.sirix.index.IndexDef
import io.sirix.index.IndexType
import io.sirix.query.SirixCompileChain
import io.sirix.query.SirixQueryContext
import io.sirix.query.json.BasicJsonDBStore
import io.sirix.rest.crud.DescendantCountRestSupport
import io.sirix.rest.crud.DescendantCountRestSupport.Route
import io.vertx.ext.web.client.WebClient
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.api.parallel.Isolated
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.Arguments
import org.junit.jupiter.params.provider.MethodSource
import java.nio.file.Path
import java.util.stream.Stream

/**
 * REST-221: name indexes built by the creating commit.
 *
 * `PUT /{database}/{resource}` with a JSON body takes the repeatable `nameIndex` parameter; each
 * value names one field that gets a name index restricted to it, numbered as
 * `jn:create-name-index` numbers it and built in the transaction that shreds the body, so the one
 * revision a creation or replacement leaves holds the document and its indexes. An empty or
 * repeated value, and the parameter on an XML body, is a 400 naming `nameIndex` before anything is
 * created or changed (REST-210). `POST /{database}` builds no such index, so it refuses the
 * parameter with a 400 naming it and the route, before an upload file is staged, while the same
 * upload without it is imported. Every effect is observed through a fresh database handle after the
 * server is gone, and lookups go through `jn:find-name-index`/`jn:scan-name-index`.
 */
@Tag("offline")
@Isolated
@Timeout(300)
class RestNameIndexCreationParameterTest {
    @TempDir
    lateinit var directory: Path

    companion object {
        private const val DB = "names"
        private const val CONTROL_DB = "control"

        /** Two `year` fields and three `title` fields. */
        private const val DOC = """[{"year":1999,"title":"a"},{"year":2001,"title":"b"},{"title":"c"}]"""

        /** One `year` field and no `title`: different from [DOC], so a replacement that slipped through shows. */
        private const val OTHER_DOC = """[{"year":2024}]"""

        @JvmStatic
        fun refusedJson(): Stream<Arguments> = Stream.of(
            Arguments.of("nameIndex=", ""),
            Arguments.of("nameIndex=year&nameIndex=year", "year"),
            Arguments.of("nameIndex=title&nameIndex=year&nameIndex=title", "title"),
        )
    }

    @Test
    @DisplayName("REST-221: a creation leaves one revision holding the document and the requested name index")
    fun aCreationLeavesOneRevisionWithTheIndex() = runBlocking {
        put("nameIndex=year", DOC, 201)

        assertEquals(1, revision(DB), "REST-221: data and index in one revision")
        assertEquals(listOf("year"), indexedFields(DB))
        assertEquals(control(listOf("year")), nameIndexIds(DB), "REST-221: numbered as jn:create-name-index numbers it")
        assertEquals(2, scanCount(DB, "year"))
    }

    @Test
    @DisplayName("REST-221: each value gets its own index, in parameter order, all in the one revision")
    fun eachValueGetsItsOwnIndexInParameterOrder() = runBlocking {
        put("nameIndex=title&nameIndex=year", DOC, 201)

        assertEquals(1, revision(DB))
        assertEquals(listOf("title", "year"), indexedFields(DB))
        assertEquals(control(listOf("title", "year")), nameIndexIds(DB))
        assertEquals(3, scanCount(DB, "title"))
        assertEquals(2, scanCount(DB, "year"))
    }

    @Test
    @DisplayName("REST-221: a replacement leaves one revision with exactly its own requested indexes")
    fun aReplacementBuildsExactlyItsOwnIndexes() = runBlocking {
        put("nameIndex=title", OTHER_DOC, 201)
        put("nameIndex=year", DOC, 200)

        assertEquals(1, revision(DB), "REST-221: the replacement's history is one revision")
        assertEquals(listOf("year"), indexedFields(DB), "REST-221: the replaced resource's index is not inherited")
        assertEquals(2, scanCount(DB, "year"))
    }

    @Test
    @DisplayName("REST-221: without the parameter a creation builds no name index")
    fun withoutTheParameterNoNameIndex() = runBlocking {
        put("", DOC, 201)

        assertEquals(1, revision(DB))
        assertEquals(emptyList<String>(), indexedFields(DB))
    }

    @Test
    @DisplayName("REST-221: a name index together with a valid-time configuration lands in the same single revision")
    fun withValidTimeOneRevision() = runBlocking {
        put(
            "useConventionalValidTime=true&nameIndex=year",
            """[{"year":1999,"validFrom":"2020-01-01T00:00:00Z","validTo":"2021-01-01T00:00:00Z"}]""",
            201
        )

        assertEquals(1, revision(DB))
        assertEquals(listOf("year"), indexedFields(DB))
        session(DB) { session ->
            assertEquals(1, session.getRtxIndexController<JsonIndexController>(1).indexes.getNrOfIndexDefsWithType(IndexType.VALIDTIME))
        }
        assertEquals(1, scanCount(DB, "year"))
    }

    @ParameterizedTest(name = "?{0}")
    @MethodSource("refusedJson")
    @DisplayName("REST-221: an empty or repeated value against an absent target is a 400 that creates nothing")
    fun aRefusedValueAgainstAnAbsentTargetCreatesNothing(query: String, value: String) = runBlocking {
        assertNothingCreatedBy("?$query") { client, port ->
            val response = DescendantCountRestSupport.create(client, port, directory, Route.PUT_RESOURCE, false, DB,
                "doc", query, DOC)
            DescendantCountRestSupport.assertBadRequestNaming(response, "?$query", "nameIndex", value)
        }
    }

    @ParameterizedTest(name = "?{0}")
    @MethodSource("refusedJson")
    @DisplayName("REST-221: an empty or repeated value against an existing target changes nothing")
    fun aRefusedValueAgainstAnExistingTargetChangesNothing(query: String, value: String) = runBlocking {
        put("", OTHER_DOC, 201)
        assertUnchangedBy(false) { client, port ->
            val response = DescendantCountRestSupport.create(client, port, directory, Route.PUT_RESOURCE, false, DB,
                "doc", query, DOC)
            DescendantCountRestSupport.assertBadRequestNaming(response, "replacement ?$query", "nameIndex", value)
        }
        assertEquals(emptyList<String>(), indexedFields(DB))
    }

    @Test
    @DisplayName("REST-221: nameIndex on an XML body is a 400, against an absent and an existing target")
    fun anXmlBodyRefusesTheParameter() = runBlocking {
        assertNothingCreatedBy("xml ?nameIndex=year") { client, port ->
            val response = DescendantCountRestSupport.create(client, port, directory, Route.PUT_RESOURCE, true, DB,
                "doc", "nameIndex=year", "<r><year/></r>")
            DescendantCountRestSupport.assertBadRequestNaming(response, "xml ?nameIndex=year", "nameIndex")
        }

        DescendantCountRestSupport.withHttp(directory) { client, port ->
            val created = DescendantCountRestSupport.create(client, port, directory, Route.PUT_RESOURCE, true, DB,
                "doc", "", "<r><a/></r>")
            assertEquals(201, created.statusCode(), created.bodyAsString())
        }
        assertUnchangedBy(true) { client, port ->
            val response = DescendantCountRestSupport.create(client, port, directory, Route.PUT_RESOURCE, true, DB,
                "doc", "nameIndex=year", "<replaced/>")
            DescendantCountRestSupport.assertBadRequestNaming(response, "xml replacement ?nameIndex=year", "nameIndex")
        }
    }

    @Test
    @DisplayName("REST-221: nameIndex on POST /{database} is a 400 that creates nothing")
    fun aMultipartUploadRefusesTheParameter() = runBlocking {
        assertNothingCreatedBy("post ?nameIndex=year") { client, port ->
            val response = DescendantCountRestSupport.create(client, port, directory, Route.POST_MULTIPART, false, DB,
                "doc", "nameIndex=year", DOC)
            DescendantCountRestSupport.assertBadRequestNaming(response, "post ?nameIndex=year", "nameIndex",
                "POST /{database}")
        }

        // Positive control: the same upload without the parameter is imported.
        DescendantCountRestSupport.withHttp(directory) { client, port ->
            val created = DescendantCountRestSupport.create(client, port, directory, Route.POST_MULTIPART, false, DB,
                "doc", "", DOC)
            assertEquals(201, created.statusCode(), created.bodyAsString())
        }
        assertEquals(emptyList<String>(), indexedFields(DB))
    }

    @Test
    @DisplayName("REST-221: the bundled OpenAPI document declares the repeatable parameter on createResource")
    fun bundledSchemaDeclaresTheParameter() {
        assertDeclared(DescendantCountRestSupport.bundledOpenApi(), "bundled")
    }

    @Test
    @DisplayName("REST-221: the served OpenAPI document declares the repeatable parameter on createResource")
    fun servedSchemaDeclaresTheParameter() = runBlocking {
        DescendantCountRestSupport.withHttp(directory) { client, port ->
            val served = client.get(port, "127.0.0.1", "/openapi.yaml").send().coAwait()
            assertEquals(200, served.statusCode())
            assertDeclared(requireNotNull(served.bodyAsString()), "served")
        }
    }

    // ---------------------------------------------------------------------------------------------

    private fun assertDeclared(document: String, which: String) {
        val operation = DescendantCountRestSupport.objectAt(
            DescendantCountRestSupport.openApi(document), "paths", "/{database}/{resource}", "put"
        )
        assertEquals("createResource", operation["operationId"], "$which: the PUT operation")
        val parameter = (operation["parameters"] as List<*>).map { it as Map<*, *> }
            .singleOrNull { it["name"] == "nameIndex" }
        requireNotNull(parameter) { "$which: createResource must declare nameIndex" }
        assertEquals("query", parameter["in"], "$which: nameIndex is a query parameter")
        assertEquals(true, parameter["explode"], "$which: nameIndex repeats as nameIndex=a&nameIndex=b")
        val schema = parameter["schema"] as Map<*, *>
        assertEquals("array", schema["type"], "$which: nameIndex is repeatable")
        assertEquals("string", (schema["items"] as Map<*, *>)["type"], "$which: each value is a field name")
        assertEquals(setOf("createResource"), operationsDeclaringNameIndex(document),
            "$which: no other operation may declare nameIndex, the other creation routes refuse it")
    }

    /** The operation ids whose parsed OpenAPI parameters declare `nameIndex`. */
    private fun operationsDeclaringNameIndex(document: String): Set<String> {
        val methods = setOf("get", "put", "post", "delete", "head", "patch", "options", "trace")
        val found = LinkedHashSet<String>()
        for ((_, item) in DescendantCountRestSupport.objectAt(DescendantCountRestSupport.openApi(document), "paths")) {
            val pathItem = item as Map<*, *>
            for ((method, candidate) in pathItem) {
                if (method !in methods) continue
                val operation = candidate as Map<*, *>
                val inherited = pathItem["parameters"] as? List<*> ?: emptyList<Any>()
                val declared = operation["parameters"] as? List<*> ?: emptyList<Any>()
                if ((inherited + declared).any { (it as? Map<*, *>)?.get("name") == "nameIndex" }) {
                    found.add(operation["operationId"] as String)
                }
            }
        }
        return found
    }

    /**
     * Runs [refused] against the running server and asserts it created no database and staged no
     * upload. The staging directories are listed once the server runs, so files the test harness
     * itself writes there when it starts (Mockito's boot jar) are not counted as the request's.
     */
    private suspend fun assertNothingCreatedBy(context: String, refused: suspend (WebClient, Int) -> Unit) {
        var uploadsBefore = emptySet<String>()
        DescendantCountRestSupport.withHttp(directory) { client, port ->
            uploadsBefore = DescendantCountRestSupport.uploadEntries()
            refused(client, port)
        }
        DescendantCountRestSupport.assertNothingCreated(directory, DB, uploadsBefore, context)
    }

    /** PUT [content] as JSON resource `doc` of [DB] with [query], expecting [status]. */
    private suspend fun put(query: String, content: String, status: Int) {
        DescendantCountRestSupport.withHttp(directory) { client, port ->
            val response = DescendantCountRestSupport.create(client, port, directory, Route.PUT_RESOURCE, false, DB,
                "doc", query, content)
            assertEquals(status, response.statusCode(), "?$query: ${response.bodyAsString()}")
        }
    }

    /** Runs [refused] and asserts the existing resource's settings, content, history and the database's resources are unchanged after cold reopen. */
    private suspend fun assertUnchangedBy(xml: Boolean, refused: suspend (WebClient, Int) -> Unit) {
        val settingsBefore = DescendantCountRestSupport.settingsBytes(directory, DB, "doc")
        val contentBefore = DescendantCountRestSupport.snapshot(directory, xml, DB, "doc")
        val resourcesBefore = resources(xml)
        DescendantCountRestSupport.withHttp(directory, refused)
        Databases.clearGlobalCaches()
        assertArrayEquals(settingsBefore, DescendantCountRestSupport.settingsBytes(directory, DB, "doc"),
            "REST-221: a refused request must not rewrite the existing settings")
        assertEquals(contentBefore, DescendantCountRestSupport.snapshot(directory, xml, DB, "doc"),
            "REST-221: a refused request must not change the existing content or history")
        assertEquals(resourcesBefore, resources(xml), "REST-221: a refused request must not create a resource")
    }

    private fun resources(xml: Boolean): Set<String> {
        val path = DescendantCountRestSupport.database(directory, DB)
        val database = if (xml) Databases.openXmlDatabase(path) else Databases.openJsonDatabase(path)
        return database.use { it.listResources().map { resource -> resource.fileName.toString() }.toSet() }
    }

    private fun <R> session(db: String, block: (JsonResourceSession) -> R): R {
        Databases.clearGlobalCaches()
        return Databases.openJsonDatabase(DescendantCountRestSupport.database(directory, db)).use { database ->
            database.beginResourceSession("doc").use(block)
        }
    }

    private fun revision(db: String): Int = session(db) { it.mostRecentRevisionNumber }

    private fun nameIndexDefs(db: String): List<IndexDef> = session(db) { session ->
        session.getRtxIndexController<JsonIndexController>(session.mostRecentRevisionNumber).indexes.indexDefs
            .filter { it.type == IndexType.NAME }
            .sortedBy { it.id }
    }

    /** The one included field of each name index of the most recent revision, in index-number order. */
    private fun indexedFields(db: String): List<String> = nameIndexDefs(db).map { definition ->
        assertEquals(1, definition.included.size, "each requested index is restricted to one field")
        definition.included.single().localName
    }

    private fun nameIndexIds(db: String): List<Int> = nameIndexDefs(db).map { it.id }

    /**
     * The ids `jn:create-name-index` gives [fields] on a fresh resource holding [DOC], one call per
     * field in order: the numbering oracle.
     */
    private fun control(fields: List<String>): List<Int> {
        query("jn:store('$CONTROL_DB','doc','$DOC')")
        for (field in fields) {
            query("let \$doc := jn:doc('$CONTROL_DB','doc') let \$s := jn:create-name-index(\$doc, '$field') return sdb:commit(\$doc)")
        }
        return nameIndexIds(CONTROL_DB)
    }

    private fun scanCount(db: String, field: String): Int {
        Databases.clearGlobalCaches()
        BasicJsonDBStore.newBuilder().location(DescendantCountRestSupport.data(directory)).build().use { store ->
            SirixQueryContext.createWithJsonStore(store).use { ctx ->
                SirixCompileChain.createWithJsonStore(store).use { chain ->
                    val result = Query(
                        chain,
                        "let \$doc := jn:doc('$db','doc') return fn:count(jn:scan-name-index(\$doc, jn:find-name-index(\$doc, '$field'), '$field'))"
                    ).evaluate(ctx)
                    result.iterate().use { items -> return (items.next() as Numeric).intValue() }
                }
            }
        }
    }

    private fun query(text: String) {
        BasicJsonDBStore.newBuilder().location(DescendantCountRestSupport.data(directory)).build().use { store ->
            SirixQueryContext.createWithJsonStore(store).use { ctx ->
                SirixCompileChain.createWithJsonStore(store).use { chain -> Query(chain, text).evaluate(ctx) }
            }
        }
        Databases.clearGlobalCaches()
    }
}
