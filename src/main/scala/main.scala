package io.github.riverbench.ci_worker

import commands.Command

import org.apache.jena.rfc3986.{Issue, Severity, SeverityMap, Violations}
import org.apache.jena.sys.JenaSystem
import org.apache.pekko.actor.typed.ActorSystem
import org.apache.pekko.actor.typed.scaladsl.Behaviors

import scala.concurrent.ExecutionContext
import scala.util.{Failure, Success}

object Global:
  val actorSystem: ActorSystem[?] = ActorSystem(Behaviors.empty, "ci-worker")

@main
def main(args: String*): Unit =
  implicit val ec: ExecutionContext = Global.actorSystem.executionContext

  // Jena 6 warns about IRIs that are valid, but not recommended (e.g., lowercase percent-encoding
  // like %e7, or HTTP on port 81). We parse with strict error handlers that treat warnings as
  // errors, and some of the published datasets have such IRIs, so all warnings are turned off.
  // Actual IRI errors are still reported.
  // Jena must be initialized first, as it sets its own severity map on init.
  JenaSystem.init()
  val severities = java.util.EnumMap[Issue, Severity](Violations.severities().asMap())
  severities.replaceAll((_, s) => if s == Severity.WARNING then Severity.IGNORE else s)
  Violations.setSystemSeverityMap(SeverityMap.create("ci-worker", severities))

  val commandFuture = Command.runCommand(args.toArray)
  commandFuture.onComplete {
    case Success(_) =>
      System.exit(0)
    case Failure(e) =>
      e.printStackTrace()
      System.exit(1)
  }
