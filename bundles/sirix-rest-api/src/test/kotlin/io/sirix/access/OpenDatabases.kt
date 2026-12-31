package io.sirix.access

import java.nio.file.Path

/** The databases below [location] that this process holds open. */
fun openDatabasesBelow(location: Path): Set<Path> =
    Databases.snapshotOpenDatabases().keys.filterTo(HashSet()) { it.toAbsolutePath().startsWith(location.toAbsolutePath()) }
