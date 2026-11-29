package io.sirix.rest.crud

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test

@Tag("offline")
class DescendantCountOpenApiSupportTest {
    @Test
    fun yamlSpellingDoesNotChangeParameterMeaning() {
        val document = """
            openapi: 3.1.0
            paths:
              '/{database}':
                post:
                  parameters:
                    - "${'$'}ref": "#/components/parameters/hashType"
            components:
              parameters:
                hashType:
                  name: hashType
                  in: query
                  schema:
                    type: string
                    enum:
                      - NONE
                      - ROLLING
                    default: NONE
        """.trimIndent()
        val parameter = DescendantCountRestSupport.componentParameter(document, "hashType")
        val schema = DescendantCountRestSupport.objectAt(parameter, "schema")
        assertEquals(listOf("NONE", "ROLLING"), schema["enum"])
        assertEquals("NONE", schema["default"])
        assertEquals(setOf("post /{database}"), DescendantCountRestSupport.operationsReferencing(document, "hashType"))
    }

    @Test
    fun descriptionCannotSupplySchemaTypeOrDefault() {
        val document = """
            components:
              parameters:
                descendantCounts:
                  description: |
                    type: boolean
                    default: true
                  schema:
                    type: string
                    default: "true"
        """.trimIndent()
        val schema = DescendantCountRestSupport.objectAt(
            DescendantCountRestSupport.componentParameter(document, "descendantCounts"), "schema")
        assertEquals("string", schema["type"])
        assertEquals("true", schema["default"])
    }
}
