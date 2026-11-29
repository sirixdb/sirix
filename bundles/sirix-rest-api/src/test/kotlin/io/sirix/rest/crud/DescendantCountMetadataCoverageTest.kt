package io.sirix.rest.crud

import io.vertx.core.json.Json
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test

@Tag("offline")
class DescendantCountMetadataCoverageTest {
    @Test
    fun ordinaryJsonCannotStandInForMetadata() {
        val body = Json.decodeValue("""{"a":[1,2]}""")
        assertThrows(AssertionError::class.java) {
            DescendantCountMetadataCoverage.verify(body, 2, mapOf(2 to setOf(1L, 2L)), "limited branch") { _, _ -> }
        }
    }

    @Test
    fun metadataOnOnlyTheParentDoesNotCoverItsChildren() {
        val body = Json.decodeValue("""{"metadata":{"nodeKey":1},"value":{"a":{}}}""")
        assertThrows(AssertionError::class.java) {
            DescendantCountMetadataCoverage.verify(body, 2,
                mapOf(2 to setOf(1L, 2L)), "limited branch") { _, _ -> }
        }
    }

    @Test
    fun omittedRevisionCannotPassACoverageCheck() {
        val body = Json.decodeValue("""{"revisionNumber":1,"revision":{"metadata":{"nodeKey":7}}}""")
        assertThrows(AssertionError::class.java) {
            DescendantCountMetadataCoverage.verify(body, 2,
                mapOf(1 to setOf(7L), 2 to setOf(8L)), "revision range") { _, _ -> }
        }
    }

    @Test
    fun allExpectedNodesAndRevisionsAreAccepted() {
        val body = Json.decodeValue("""[
            {"revisionNumber":1,"revision":{"metadata":{"nodeKey":7}}},
            {"revisionNumber":2,"revision":[{"metadata":{"nodeKey":8}},{"metadata":{"nodeKey":9}}]}
        ]""")
        DescendantCountMetadataCoverage.verify(body, 2,
            mapOf(1 to setOf(7L), 2 to setOf(8L, 9L)), "complete range") { _, _ -> }
    }
}
