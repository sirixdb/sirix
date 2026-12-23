package io.sirix.rest.crud

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import java.nio.file.Path

/**
 * REST-210: a store or load adds to an existing database and never replaces it, also when another
 * request creates the database after this one found it missing. The roles of the caller do not
 * matter: a caller that may delete the database still only adds to it.
 */
@Tag("offline")
class ConcurrentStoreIntoMissingDatabaseTest {
    @TempDir
    lateinit var directory: Path

    @ParameterizedTest
    @CsvSource(
        "JSON,store,view|create", "JSON,store,view|create|modify|delete",
        "JSON,load,view|create", "JSON,load,view|create|modify|delete",
        "XML,store,view|create", "XML,store,view|create|modify|delete",
        "XML,load,view|create", "XML,load,view|create|modify|delete"
    )
    fun aDatabaseCreatedMeanwhileIsAddedTo(model: Model, function: String, roles: String) {
        val fixture = ConcurrentStoreFixture(directory, model)
        val caller = fixture.Caller(model.call(function, "added", "new"), *roles.split('|').toTypedArray())
        fixture.race(listOf(caller)) { fixture.createDatabase("first", "old") }
        assertNull(caller.failure)
        assertEquals(
            mapOf("first" to (model.document("old") to 1), "added" to (model.document("new") to 1)), fixture.resources()
        )
    }

    @ParameterizedTest
    @CsvSource(
        "JSON,store,view|create", "JSON,store,view|create|modify|delete",
        "JSON,load,view|create", "JSON,load,view|create|modify|delete",
        "XML,store,view|create", "XML,store,view|create|modify|delete",
        "XML,load,view|create", "XML,load,view|create|modify|delete"
    )
    fun aNameTakenMeanwhileIsRefused(model: Model, function: String, roles: String) {
        val fixture = ConcurrentStoreFixture(directory, model)
        val caller = fixture.Caller(model.call(function, "first", "new"), *roles.split('|').toTypedArray())
        fixture.race(listOf(caller)) { fixture.createDatabase("first", "old") }
        assertEquals("SIRIXDBF0006", caller.refusal)
        assertEquals(mapOf("first" to (model.document("old") to 1)), fixture.resources())
    }
}
