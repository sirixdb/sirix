package io.sirix.rest.crud

import io.sirix.access.Databases
import io.sirix.access.trx.node.HashType
import io.sirix.counts.CountPlanned
import io.sirix.counts.CountSeam
import io.sirix.counts.CountSteps
import io.sirix.rest.crud.DescendantCountRestSupport.Route
import io.vertx.core.buffer.Buffer
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotNull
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
 * REST-214 (with CONF-110): the `descendantCounts` creation parameter.
 *
 * Every REST route that creates a resource and accepts `hashType` must accept `descendantCounts`
 * with the values `true` and `false`, defaulting to `true`, and persist it under CONF-110. Any other
 * value, and `false` combined with `hashType=ROLLING`, is a 400 naming the parameter, before any
 * database, resource or upload file is created or changed (REST-210's order). A PUT replacement
 * takes the supplied or default value and never inherits the replaced resource's. A route that
 * creates no resource ignores the parameter, and the OpenAPI document declares it wherever it
 * declares `hashType`.
 *
 * The creation routes are enumerated from the OpenAPI document itself
 * ([routesDeclaringHashTypeAreExactlyTheOnesExercised] guards that list). Persisted values are read
 * back through the Java API (`ResourceConfiguration.hasDescendantCounts()`, bound in
 * `io.sirix.counts.CountSeam`) and the `descendantCounts` member of `ressetting.obj`.
 *
 * Written from the specification before the implementation exists (CONV-103). The tests are
 * planned at descendant-count step 2 ([CountSteps.COUNTS]) and run now with
 * `-Dsirix.counts.planned=run`; no assertion may be weakened when the step lands.
 */
@Tag("offline")
@Isolated
@Timeout(120)
class RestDescendantCountsParameterConformanceTest {
    @TempDir
    lateinit var directory: Path

    companion object {
        private const val DB = "counts"

        private fun content(xml: Boolean) = if (xml) "<r><a/>text<b><c/></b></r>" else """{"a":[1,{"b":2}],"c":{}}"""

        @JvmStatic
        fun formats(): Stream<Arguments> = Stream.of(Arguments.of(false), Arguments.of(true))

        /** Route x format. */
        @JvmStatic
        fun routes(): Stream<Arguments> = Route.entries.flatMap { route ->
            listOf(false, true).map { xml -> Arguments.of(route, xml) }
        }.stream()

        /** Accepted parameter combinations and the persisted value each must produce. */
        @JvmStatic
        fun accepted(): Stream<Arguments> {
            val cases = listOf(
                "" to true,
                "descendantCounts=true" to true,
                "descendantCounts=false" to false,
                "descendantCounts=" to true,
                "descendantCounts" to true,
                "hashType=ROLLING&descendantCounts=" to true,
                "hashType=ROLLING" to true,
                "hashType=ROLLING&descendantCounts=true" to true,
                "hashType=NONE&descendantCounts=false" to false
            )
            return Route.entries.flatMap { route ->
                listOf(false, true).flatMap { xml -> cases.map { (query, expected) -> Arguments.of(route, xml, query, expected) } }
            }.stream()
        }

        /** Refused parameter combinations; the 400 must name every listed setting. */
        @JvmStatic
        fun refused(): Stream<Arguments> {
            val cases = listOf(
                "hashType=ROLLING&descendantCounts=false" to arrayOf("descendantCounts", "hashType"),
                "descendantCounts=yes" to arrayOf("descendantCounts"),
                "descendantCounts=False" to arrayOf("descendantCounts")
            )
            return Route.entries.flatMap { route ->
                listOf(false, true).flatMap { xml -> cases.map { (query, names) -> Arguments.of(route, xml, query, names) } }
            }.stream()
        }
    }

    @ParameterizedTest(name = "{0} xml={1} ?{2}")
    @MethodSource("accepted")
    @CountPlanned(step = CountSteps.COUNTS, value = ["REST-214", "CONF-110"])
    @DisplayName("REST-214: an accepted creation persists descendantCounts, true by default")
    fun acceptedCreationPersistsTheValue(route: Route, xml: Boolean, query: String, expected: Boolean) = runBlocking {
        DescendantCountRestSupport.withHttp(directory) { client, port ->
            val response = DescendantCountRestSupport.create(client, port, directory, route, xml, DB, "doc", query, content(xml))
            assertTrue(response.statusCode() in 200..201, "?$query: ${response.statusCode()} ${response.bodyAsString()}")
        }
        val configuration = DescendantCountRestSupport.configuration(directory, xml, DB, "doc")
        assertEquals(expected, CountSeam.hasDescendantCounts(configuration),
            "REST-214: ?$query must persist descendantCounts=$expected (CONF-110)")
        val settings = DescendantCountRestSupport.settings(directory, DB, "doc")
        assertTrue(settings.containsKey(CountSeam.SETTING), "CONF-110: the writer must always emit the member")
        assertEquals(expected, settings.getValue(CountSeam.SETTING), "CONF-110: persisted member for ?$query")
        if (query.contains("ROLLING")) {
            assertEquals(HashType.ROLLING, configuration.hashType, "the hash kind is persisted alongside")
        }
    }

    @ParameterizedTest(name = "{0} xml={1} ?{2}")
    @MethodSource("refused")
    @CountPlanned(step = CountSteps.COUNTS, value = ["REST-214", "CONF-110", "REST-210"])
    @DisplayName("REST-214: a refused value is a 400 naming the parameter, before any database, resource or upload exists")
    fun refusedValueLeavesNothingBehind(route: Route, xml: Boolean, query: String, names: Array<String>) = runBlocking {
        val uploadsBefore = DescendantCountRestSupport.uploadEntries()
        DescendantCountRestSupport.withHttp(directory) { client, port ->
            val response = DescendantCountRestSupport.create(client, port, directory, route, xml, DB, "doc", query, content(xml))
            DescendantCountRestSupport.assertBadRequestNaming(response, "?$query", *names)
        }
        DescendantCountRestSupport.assertNothingCreated(directory, DB, uploadsBefore, "?$query on $route")
    }

    @ParameterizedTest(name = "{0} xml={1}")
    @MethodSource("routes")
    @CountPlanned(step = CountSteps.COUNTS, value = ["REST-214", "REST-210"])
    @DisplayName("REST-214: a refusal against an existing database leaves its resources, history and settings unchanged")
    fun refusalAgainstAnExistingTargetChangesNothing(route: Route, xml: Boolean) = runBlocking {
        DescendantCountRestSupport.withHttp(directory) { client, port ->
            val created = DescendantCountRestSupport.create(client, port, directory, Route.PUT_RESOURCE, xml, DB, "doc", "", content(xml))
            assertEquals(201, created.statusCode(), created.bodyAsString())
        }
        val settingsBefore = DescendantCountRestSupport.settingsBytes(directory, DB, "doc")
        val contentBefore = DescendantCountRestSupport.snapshot(directory, xml, DB, "doc")
        val uploadsBefore = DescendantCountRestSupport.uploadEntries()
        DescendantCountRestSupport.withHttp(directory) { client, port ->
            for (query in listOf("descendantCounts=yes", "hashType=ROLLING&descendantCounts=false")) {
                val response = DescendantCountRestSupport.create(client, port, directory, route, xml, DB, "doc", query, content(xml))
                DescendantCountRestSupport.assertBadRequestNaming(response, "?$query", "descendantCounts")
            }
        }
        Databases.clearGlobalCaches()
        assertArrayEquals(settingsBefore, DescendantCountRestSupport.settingsBytes(directory, DB, "doc"),
            "a refused replacement must not rewrite the existing settings")
        assertEquals(contentBefore, DescendantCountRestSupport.snapshot(directory, xml, DB, "doc"),
            "a refused replacement must not change the existing resource's content or history")
        assertEquals(DescendantCountRestSupport.uploadEntries() - uploadsBefore, emptySet<String>(),
            "a refused replacement must release its upload")
    }

    @ParameterizedTest(name = "xml={0}")
    @MethodSource("formats")
    @CountPlanned(step = CountSteps.COUNTS, value = ["REST-214", "CONF-110"])
    @DisplayName("REST-214: a PUT replacement takes the supplied or default value and never inherits the replaced one")
    fun replacementDoesNotInheritTheReplacedValue(xml: Boolean) = runBlocking {
        DescendantCountRestSupport.withHttp(directory) { client, port ->
            // false -> default (true): the replacement must not inherit false.
            // The first PUT creates the resource (201, REST-217); every later one replaces it (200).
            var replacing = false
            for ((query, expected) in listOf("descendantCounts=false" to false, "" to true,
                "descendantCounts=false" to false, "descendantCounts=true" to true)) {
                val response = DescendantCountRestSupport.create(client, port, directory, Route.PUT_RESOURCE, xml, DB, "doc", query, content(xml))
                assertEquals(if (replacing) 200 else 201, response.statusCode(), "?$query: ${response.bodyAsString()}")
                replacing = true
                assertEquals(expected,
                    CountSeam.hasDescendantCounts(DescendantCountRestSupport.configuration(directory, xml, DB, "doc")),
                    "REST-214: the replacement created with ?$query must persist $expected")
            }
        }
    }

    @ParameterizedTest(name = "xml={0}")
    @MethodSource("formats")
    @CountPlanned(step = CountSteps.COUNTS, value = ["REST-214"])
    @DisplayName("REST-214: on a route that creates no resource the parameter has no effect")
    fun routesThatCreateNoResourceIgnoreTheParameter(xml: Boolean) = runBlocking {
        DescendantCountRestSupport.withHttp(directory) { client, port ->
            val database = client.put(port, "127.0.0.1", "/$DB?descendantCounts=yes")
                .putHeader("content-type", DescendantCountRestSupport.contentType(xml)).send().coAwait()
            assertEquals(201, database.statusCode(), "database creation creates no resource: ${database.bodyAsString()}")
            val created = DescendantCountRestSupport.create(client, port, directory, Route.PUT_RESOURCE, xml, DB, "doc",
                "descendantCounts=false", content(xml))
            assertEquals(201, created.statusCode(), created.bodyAsString())
            val settingsBefore = DescendantCountRestSupport.settingsBytes(directory, DB, "doc")
            // An update creates no resource: it neither refuses the parameter nor changes the setting.
            val update = client.post(port, "127.0.0.1", "/$DB/doc?insert=asFirstChild&descendantCounts=true")
                .putHeader("content-type", DescendantCountRestSupport.contentType(xml))
                .sendBuffer(Buffer.buffer(if (xml) "<added/>" else """{"added":true}""")).coAwait()
            assertEquals(200, update.statusCode(), update.bodyAsString())
            assertArrayEquals(settingsBefore, DescendantCountRestSupport.settingsBytes(directory, DB, "doc"),
                "an update must not change the persisted descendantCounts")
        }
        assertFalse(CountSeam.hasDescendantCounts(DescendantCountRestSupport.configuration(directory, xml, DB, "doc")))
    }

    @Test
    @CountPlanned(step = CountSteps.COUNTS, value = ["REST-214", "REST-101"])
    @DisplayName("REST-214: the bundled OpenAPI document declares descendantCounts wherever it declares hashType")
    fun bundledSchemaDeclaresTheParameter() {
        assertDeclared(DescendantCountRestSupport.bundledOpenApi(), "bundled")
    }

    @Test
    @CountPlanned(step = CountSteps.COUNTS, value = ["REST-214", "REST-101"])
    @DisplayName("REST-214: the served OpenAPI document declares descendantCounts wherever it declares hashType")
    fun servedSchemaDeclaresTheParameter() = runBlocking {
        DescendantCountRestSupport.withHttp(directory) { client, port ->
            val served = client.get(port, "127.0.0.1", "/openapi.yaml").send().coAwait()
            assertEquals(200, served.statusCode())
            assertDeclared(requireNotNull(served.bodyAsString()), "served")
        }
    }

    @Test
    @DisplayName("REST-214: the creation routes that declare hashType are exactly the routes these tests exercise")
    fun routesDeclaringHashTypeAreExactlyTheOnesExercised() {
        // Runs today: if a route gains hashType, this test names it so its descendantCounts cases are added.
        assertEquals(Route.entries.map { it.operation }.toSet(),
            DescendantCountRestSupport.operationsReferencing(DescendantCountRestSupport.bundledOpenApi(), "hashType"))
    }

    private fun assertDeclared(document: String, which: String) {
        val parameter = DescendantCountRestSupport.componentParameter(document, CountSeam.SETTING)
        assertTrue(parameter.isNotEmpty(), "$which: components.parameters.descendantCounts must be declared")
        assertEquals(CountSeam.SETTING, parameter["name"], "$which: parameter name")
        assertEquals("query", parameter["in"], "$which: a query parameter")
        val schema = DescendantCountRestSupport.objectAt(parameter, "schema")
        assertEquals("boolean", schema["type"], "$which: the parameter is a boolean")
        assertEquals(true, schema["default"], "$which: the parameter defaults to true")
        val withHash = DescendantCountRestSupport.operationsReferencing(document, "hashType")
        assertFalse(withHash.isEmpty())
        assertEquals(withHash, DescendantCountRestSupport.operationsReferencing(document, CountSeam.SETTING),
            "$which: descendantCounts must be declared on exactly the operations that declare hashType")
        assertNotNull(parameter["description"], "$which: the parameter is described")
    }
}
