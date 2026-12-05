package io.sirix.cli.commands

import io.sirix.access.DatabaseConfiguration
import io.sirix.access.Databases
import io.sirix.access.ResourceConfiguration
import io.sirix.cli.CliOptions
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.api.parallel.ResourceLock
import org.junit.jupiter.api.parallel.Resources
import java.nio.file.Files
import java.nio.file.Path

/** CONF-111: command execution refuses unsupported process choices before creating anything. */
@ResourceLock(Resources.SYSTEM_PROPERTIES)
class HashKindCommandTest {
    @TempDir
    lateinit var directory: Path

    @Test
    fun unsupportedKindsLeaveBothDatabaseTypesAndAllResourceTargetsUnchanged() {
        // Initialize the process default first: execute must still validate the current property.
        ResourceConfiguration.newBuilder("initial").build()
        val previous = System.getProperty(ResourceConfiguration.HASH_TYPE_PROPERTY)
        try {
            for (xml in listOf(false, true)) {
                val existing = directory.resolve("existing-$xml")
                val config = DatabaseConfiguration(existing)
                if (xml) Databases.createXmlDatabase(config) else Databases.createJsonDatabase(config)
                for (kind in listOf("POSTORDER", "SHA256")) {
                    System.setProperty(ResourceConfiguration.HASH_TYPE_PROPERTY, kind)
                    val fresh = directory.resolve("fresh-$xml-$kind")
                    val options = CliOptions(fresh.toString(), false)
                    val create = if (xml) XmlCreate(options, null) else JsonCreate(options, null)
                    for (command in listOf(create, CreateResource(CliOptions(existing.toString(), false), listOf("first", "second"), null))) {
                        val refused = assertThrows(IllegalArgumentException::class.java) { command.execute() }
                        assertTrue(refused.message!!.contains(kind), refused.message)
                        assertTrue(refused.message!!.contains("NONE") && refused.message!!.contains("ROLLING"), refused.message)
                    }
                    assertFalse(Files.exists(fresh), "a refused create must leave no database")
                    val database = if (xml) Databases.openXmlDatabase(existing) else Databases.openJsonDatabase(existing)
                    database.use { assertEquals(emptyList<Path>(), it.listResources()) }
                }
            }
        } finally {
            if (previous == null) System.clearProperty(ResourceConfiguration.HASH_TYPE_PROPERTY)
            else System.setProperty(ResourceConfiguration.HASH_TYPE_PROPERTY, previous)
        }
    }
}
