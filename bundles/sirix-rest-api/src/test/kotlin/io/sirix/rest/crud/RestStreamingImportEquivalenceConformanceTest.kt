package io.sirix.rest.crud

import io.sirix.access.Databases
import io.sirix.access.trx.node.HashType
import io.sirix.api.NodeCursor
import io.sirix.counts.CountCorpora
import io.sirix.counts.CountModel
import io.sirix.counts.CountPlanned
import io.sirix.counts.CountReference
import io.sirix.counts.CountSteps
import it.unimi.dsi.fastutil.longs.LongArrayList
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.api.parallel.Isolated
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.Arguments
import org.junit.jupiter.params.provider.MethodSource
import java.nio.file.Files
import java.nio.file.Path
import java.util.stream.Stream

@Tag("offline")
@Isolated
@Timeout(600)
class RestStreamingImportEquivalenceConformanceTest {
    @TempDir
    lateinit var directory: Path

    companion object {
        @JvmStatic
        fun cases(): Stream<Arguments> = CountCorpora.Streaming.values().flatMap { corpus ->
            CountModel.Settings.withCounts().flatMap { settings ->
                DescendantCountRestSupport.Route.entries.map { route -> Arguments.of(corpus, settings, route) }
            }
        }.stream()
    }

    @ParameterizedTest(name = "{0} {1} {2}")
    @MethodSource("cases")
    @CountPlanned(step = CountSteps.STREAMING, value = ["TXN-903", "TXN-901", "REST-214"])
    @DisplayName("TXN-903: REST-created resources equal one-at-a-time insertion, counts and hashes")
    fun creationEqualsTheReference(corpus: CountCorpora.Streaming, settings: CountModel.Settings,
                                  route: DescendantCountRestSupport.Route) = runBlocking {
        val model = corpus.model
        val document = corpus.text()
        val source = model.create(Files.createDirectories(directory.resolve("source")), CountModel.Settings.COUNTS_NONE)
        val reference = model.create(Files.createDirectories(directory.resolve("reference")), settings)
        model.open(source).use { database ->
            model.session(database).use { session ->
                session.beginNodeTrx().use { writer ->
                    model.importAsFirstChild(writer, document)
                    writer.commit()
                }
            }
        }
        model.open(source).use { database ->
            model.session(database).use { session ->
                session.beginNodeReadOnlyTrx().use { reader ->
                    val cursor = reader as NodeCursor
                    cursor.moveToDocumentRoot()
                    assertTrue(cursor.moveToFirstChild())
                    val roots = LongArrayList(longArrayOf(reader.nodeKey))
                    model.open(reference).use { expectedDatabase ->
                        model.session(expectedDatabase).use { expectedSession ->
                            expectedSession.beginNodeTrx().use { writer ->
                                CountReference.replay(model, writer, reader, roots, CountReference.Position.FIRST_CHILD)
                                writer.commit()
                            }
                        }
                    }
                }
            }
        }
        DescendantCountRestSupport.withHttp(directory) { client, port ->
            val response = DescendantCountRestSupport.create(client, port, directory, route, model == CountModel.XML,
                "actual", CountModel.RESOURCE, "descendantCounts=true&hashType=${settings.hashKind}", document)
            assertTrue(response.statusCode() in 200..201, "${response.statusCode()}: ${response.bodyAsString()}")
        }
        val actual = DescendantCountRestSupport.database(directory, "actual")
        Databases.clearGlobalCaches()
        model.open(actual).use { database ->
            model.session(database).use { session ->
                assertEquals(settings.hashKind, session.resourceConfig.hashType)
                session.beginNodeReadOnlyTrx().use { reader ->
                    model.assertExact(reader, "REST $route $corpus $settings")
                    model.open(reference).use { expectedDatabase ->
                        model.session(expectedDatabase).use { expectedSession ->
                            expectedSession.beginNodeReadOnlyTrx().use { expected ->
                                CountReference.assertSameCountsAndHashes(model, reader, expected,
                                    settings.hashKind == HashType.ROLLING, "REST $route $corpus $settings after cold reopen")
                            }
                        }
                    }
                }
            }
        }
        model.assertEveryRevisionExactAfterColdReopen(actual, "REST $route $corpus $settings")
    }
}
