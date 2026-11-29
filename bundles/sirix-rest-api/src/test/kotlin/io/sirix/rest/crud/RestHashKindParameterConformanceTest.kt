package io.sirix.rest.crud

import io.sirix.access.Databases
import io.sirix.access.trx.node.HashType
import io.sirix.counts.CountPlanned
import io.sirix.counts.CountSteps
import io.sirix.rest.crud.DescendantCountRestSupport.Route
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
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
 * REST-216 (with CONF-111): the supported hash-kind creation parameter.
 *
 * Every resource-creation route accepting `hashType` accepts only NONE and ROLLING, defaulting to
 * NONE. `hashType=POSTORDER` and any other unsupported value is a 400 whose message names
 * `hashType`, the rejected value and the supported values NONE and ROLLING, with either
 * `descendantCounts` value and when it is omitted. Validation precedes any database, resource or
 * upload-file creation or change, including replacement (REST-210). The served and bundled OpenAPI
 * documents declare the enum `[NONE, ROLLING]` with default NONE.
 *
 * The supported-creation cases hold at this baseline and run from today
 * ([supportedKindIsPersisted]); everything POSTORDER removal changes is planned at descendant-count
 * step 1 ([CountSteps.HASH_KINDS]) and runs now with `-Dsirix.counts.planned=run`. Written from the
 * specification before the implementation exists (CONV-103); no assertion may be weakened when
 * the step lands.
 */
@Tag("offline")
@Isolated
@Timeout(300)
class RestHashKindParameterConformanceTest {
    @TempDir
    lateinit var directory: Path

    companion object {
        private const val DB = "hashes"

        private fun content(xml: Boolean) = if (xml) "<r><a/>text</r>" else """{"a":[1,{"b":2}]}"""

        /** The body of a refused request: different from [content], so a replacement that slipped through shows. */
        private fun replacement(xml: Boolean) = if (xml) "<replaced/>" else """{"replaced":true}"""

        /** `descendantCounts` left at the default, or given either way. */
        private val COUNTS = listOf("", "&descendantCounts=true", "&descendantCounts=false")

        @JvmStatic
        fun supported(): Stream<Arguments> {
            val cases = listOf("" to HashType.NONE, "hashType=NONE" to HashType.NONE, "hashType=ROLLING" to HashType.ROLLING)
            return Route.entries.flatMap { route ->
                listOf(false, true).flatMap { xml -> cases.map { (query, kind) -> Arguments.of(route, xml, query, kind) } }
            }.stream()
        }

        @JvmStatic
        fun unsupported(): Stream<Arguments> = Route.entries.flatMap { route ->
            listOf(false, true).flatMap { xml ->
                listOf("POSTORDER", "BOGUS").flatMap { value -> COUNTS.map { counts -> Arguments.of(route, xml, value, counts) } }
            }
        }.stream()

        @JvmStatic
        fun routes(): Stream<Arguments> = Route.entries.flatMap { route ->
            listOf(false, true).map { xml -> Arguments.of(route, xml) }
        }.stream()
    }

    // Planned rather than run today: at this baseline the multipart POST /{database} route creates the
    // database only and ignores the uploaded files, so no resource exists to read the kind back from.
    @ParameterizedTest(name = "{0} xml={1} ?{2}")
    @MethodSource("supported")
    @CountPlanned(step = CountSteps.HASH_KINDS, value = ["REST-216"])
    @DisplayName("REST-216: omitted, NONE and ROLLING create resources with the expected persisted hash kind")
    fun supportedKindIsPersisted(route: Route, xml: Boolean, query: String, kind: HashType) = runBlocking {
        DescendantCountRestSupport.withHttp(directory) { client, port ->
            val response = DescendantCountRestSupport.create(client, port, directory, route, xml, DB, "doc", query, content(xml))
            assertTrue(response.statusCode() in 200..201, "?$query: ${response.statusCode()} ${response.bodyAsString()}")
        }
        assertEquals(kind, DescendantCountRestSupport.configuration(directory, xml, DB, "doc").hashType,
            "REST-216: ?$query persists $kind (NONE is the default)")
        assertEquals(kind.name, DescendantCountRestSupport.settings(directory, DB, "doc").getString("hashKind"))
    }

    @ParameterizedTest(name = "{0} xml={1} hashType={2}{3}")
    @MethodSource("unsupported")
    @CountPlanned(step = CountSteps.HASH_KINDS, value = ["REST-216", "CONF-111", "REST-210"])
    @DisplayName("REST-216: an unsupported hash kind against an absent target is a 400 before any database, resource or upload exists")
    fun unsupportedKindAgainstAnAbsentTargetLeavesNothingBehind(route: Route, xml: Boolean, value: String, counts: String) =
        runBlocking {
            val uploadsBefore = DescendantCountRestSupport.uploadEntries()
            DescendantCountRestSupport.withHttp(directory) { client, port ->
                val query = "hashType=$value$counts"
                val response = DescendantCountRestSupport.create(client, port, directory, route, xml, DB, "doc", query, content(xml))
                DescendantCountRestSupport.assertBadRequestNaming(response, "?$query", "hashType", value, "NONE", "ROLLING")
            }
            DescendantCountRestSupport.assertNothingCreated(directory, DB, uploadsBefore, "hashType=$value$counts on $route")
        }

    @ParameterizedTest(name = "{0} xml={1} hashType={2}{3}")
    @MethodSource("unsupported")
    @CountPlanned(step = CountSteps.HASH_KINDS, value = ["REST-216", "CONF-111", "REST-210"])
    @DisplayName("REST-216: an unsupported hash kind against an existing target changes nothing, and a supported retry succeeds")
    fun unsupportedKindAgainstAnExistingTargetChangesNothing(route: Route, xml: Boolean, value: String, counts: String) =
        runBlocking {
            DescendantCountRestSupport.withHttp(directory) { client, port ->
                val created = DescendantCountRestSupport.create(client, port, directory, Route.PUT_RESOURCE, xml, DB, "doc",
                    "hashType=ROLLING", content(xml))
                assertEquals(200, created.statusCode(), created.bodyAsString())
            }
            val settingsBefore = DescendantCountRestSupport.settingsBytes(directory, DB, "doc")
            val contentBefore = DescendantCountRestSupport.snapshot(directory, xml, DB, "doc")
            val resourcesBefore = resources(xml)
            val uploadsBefore = DescendantCountRestSupport.uploadEntries()
            val query = "hashType=$value$counts"
            DescendantCountRestSupport.withHttp(directory) { client, port ->
                // Replacement of the existing resource, and (multipart) creation of a new one beside it.
                val replaced = DescendantCountRestSupport.create(client, port, directory, route, xml, DB, "doc", query,
                    replacement(xml))
                DescendantCountRestSupport.assertBadRequestNaming(replaced, "replacement ?$query", "hashType", value,
                    "NONE", "ROLLING")
                val beside = DescendantCountRestSupport.create(client, port, directory, route, xml, DB, "other", query,
                    replacement(xml))
                DescendantCountRestSupport.assertBadRequestNaming(beside, "new resource ?$query", "hashType", value,
                    "NONE", "ROLLING")
            }
            // Cold reopen: a fresh handle after the server and its caches are gone.
            Databases.clearGlobalCaches()
            assertArrayEquals(settingsBefore, DescendantCountRestSupport.settingsBytes(directory, DB, "doc"),
                "REST-216: a refused request must not rewrite the existing settings")
            assertEquals(contentBefore, DescendantCountRestSupport.snapshot(directory, xml, DB, "doc"),
                "REST-216: a refused request must not change the existing content or history")
            assertEquals(resourcesBefore, resources(xml), "REST-216: a refused request must not create a resource")
            assertEquals(emptySet<String>(), DescendantCountRestSupport.uploadEntries() - uploadsBefore,
                "REST-216: a refused request must release its upload")
            // A subsequent supported request succeeds.
            DescendantCountRestSupport.withHttp(directory) { client, port ->
                val retry = DescendantCountRestSupport.create(client, port, directory, route, xml, DB, "doc",
                    "hashType=NONE$counts", content(xml))
                assertTrue(retry.statusCode() in 200..201, "supported retry: ${retry.bodyAsString()}")
            }
            assertEquals(HashType.NONE, DescendantCountRestSupport.configuration(directory, xml, DB, "doc").hashType)
        }

    private fun resources(xml: Boolean): Set<String> {
        val path = DescendantCountRestSupport.database(directory, DB)
        val database = if (xml) Databases.openXmlDatabase(path) else Databases.openJsonDatabase(path)
        return database.use { it.listResources().map { resource -> resource.fileName.toString() }.toSet() }
    }

    @Test
    @CountPlanned(step = CountSteps.HASH_KINDS, value = ["REST-216", "REST-101"])
    @DisplayName("REST-216: the bundled OpenAPI hashType enum is exactly [NONE, ROLLING] with default NONE")
    fun bundledSchemaDomain() {
        assertDomain(DescendantCountRestSupport.bundledOpenApi(), "bundled")
    }

    @Test
    @CountPlanned(step = CountSteps.HASH_KINDS, value = ["REST-216", "REST-101"])
    @DisplayName("REST-216: the served OpenAPI hashType enum is exactly [NONE, ROLLING] with default NONE")
    fun servedSchemaDomain() = runBlocking {
        DescendantCountRestSupport.withHttp(directory) { client, port ->
            val served = client.get(port, "127.0.0.1", "/openapi.yaml").send().coAwait()
            assertEquals(200, served.statusCode())
            assertDomain(requireNotNull(served.bodyAsString()), "served")
        }
    }

    private fun assertDomain(document: String, which: String) {
        val parameter = DescendantCountRestSupport.componentParameter(document, "hashType")
        assertTrue(parameter.isNotEmpty(), "$which: components.parameters.hashType must be declared")
        val schema = DescendantCountRestSupport.objectAt(parameter, "schema")
        assertEquals(setOf("NONE", "ROLLING"), (schema["enum"] as List<*>).toSet(), "$which: hashType enum")
        assertEquals("NONE", schema["default"], "$which: hashType default")
    }
}
