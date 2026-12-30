@file:OptIn(ExperimentalCli::class)

package io.sirix.cli


import io.sirix.cli.commands.CliCommand
import io.sirix.cli.parser.AbstractArgSubCommand
import io.sirix.cli.parser.BackupSubCommand
import io.sirix.cli.parser.CreateResourceSubCommand
import io.sirix.cli.parser.CreateSubcommand
import io.sirix.cli.parser.DropResourceSubCommand
import io.sirix.cli.parser.DropSubCommand
import io.sirix.cli.parser.DumpResourceHistorySubCommand
import io.sirix.cli.parser.ExportSubCommand
import io.sirix.cli.parser.ImportSubCommand
import io.sirix.cli.parser.QuerySubCommand
import io.sirix.cli.parser.RestoreSubCommand
import io.sirix.cli.parser.UpdateSubCommand
import io.sirix.exception.CommitOutcomeUnknownException
import java.io.PrintStream
import kotlin.system.exitProcess
import kotlinx.cli.ArgParser
import kotlinx.cli.ArgType
import kotlinx.cli.ExperimentalCli
import kotlinx.cli.Subcommand
import kotlinx.cli.required


/**
 * Exit status of a command whose commit has an unknown outcome (TXN-705). It differs from the status
 * of a failed command (1), so that a script does not take it for a failure and run the command again.
 */
const val EXIT_COMMIT_OUTCOME_UNKNOWN = 3

fun main(args: Array<String>) = main(args, System.err, ::exitProcess)

/**
 * The program, with the stream it reports on and the way it ends the process passed in: [exit] is
 * called with the exit status of a command that did not succeed, and not at all after a success.
 */
internal fun main(args: Array<String>, err: PrintStream, exit: (Int) -> Unit) {
    silenceEmbeddedLoggingSetup()
    val cliCommand: CliCommand? = parseArgs(args)

    if (cliCommand != null) {
        val status = run(cliCommand, err)
        if (status != 0) {
            exit(status)
        }
    } else {
        println("No Command provided!")
    }
}

/**
 * Executes [command] and returns the exit status of the process.
 *
 * A commit whose outcome is unknown (TXN-705) is reported on [err] in its own words, with the
 * revision and the commit timestamp to look for, and ends the process with
 * [EXIT_COMMIT_OUTCOME_UNKNOWN]. Every other failure propagates unchanged.
 */
internal fun run(command: CliCommand, err: PrintStream): Int {
    try {
        command.execute()
        return 0
    } catch (failure: Exception) {
        val unknown = CommitOutcomeUnknownException.findIn(failure) ?: throw failure
        if (unknown.isRefusal) {
            err.println(unknown.message)
        } else {
            err.println(
                "The outcome of the commit of revision ${unknown.revision} (commit timestamp " +
                    "${unknown.commitTimestamp}) of resource '${unknown.resourceName}' in database " +
                    "'${unknown.databaseName}' is unknown. The revision may or may not exist."
            )
            err.println(
                "Do not run the command again before checking whether 'resource-history' lists revision " +
                    "${unknown.revision} with this commit timestamp."
            )
        }
        err.println("Cause: ${unknown.cause}")
        return EXIT_COMMIT_OUTCOME_UNKNOWN
    }
}


fun parseArgs(args: Array<String>): CliCommand? {
    val argParser = ArgParser("Sirix CLI")

    val location by argParser.option(ArgType.String, "location", "l", "The Sirix DB File location").required()
    // Can not use default values when using subcommands at the moment.
    // See https://github.com/Kotlin/kotlinx.cli/issues/26
    val verbose by argParser.option(ArgType.Boolean, "verbose", "v", "Run verbosely")

    val subCommandList: Array<Subcommand> = arrayOf(
        CreateSubcommand(),
        DropSubCommand(),
        CreateResourceSubCommand(),
        DropResourceSubCommand(),
        DumpResourceHistorySubCommand(),
        QuerySubCommand(),
        UpdateSubCommand(),
        BackupSubCommand(),
        RestoreSubCommand(),
        ExportSubCommand(),
        ImportSubCommand()
    )
    argParser.subcommands(*subCommandList)
    argParser.parse(args)

    val options = CliOptions(location, verbose ?: false)

    subCommandList.forEach {
        val asc: AbstractArgSubCommand = it as AbstractArgSubCommand
        if (asc.wasExecuted()) {
            return asc.createCliCommand(options)
        }
    }

    return null
}


