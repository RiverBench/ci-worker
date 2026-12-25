package io.github.riverbench.ci_worker
package util.releases

import util.PurlMaker
import util.rdf.RdfUtil

import org.apache.jena.rdf.model.Resource
import org.apache.pekko.actor.typed.ActorSystem

import scala.concurrent.duration.*
import scala.concurrent.{Await, ExecutionContext, Future}

object PreviousVersionHelper:
  private def add(resource: Resource, tag: String, previousId: Option[String] = None): Unit =
    val purl = PurlMaker.unMake(resource.getURI).get
    val prevVersionPurl = purl.copy(id = previousId.getOrElse(purl.id), version = tag.drop(1))
    val prevUrl = prevVersionPurl.getUrl
    resource.addProperty(RdfUtil.dcatPreviousVersion, resource.getModel.createResource(prevUrl))
    println(s"Added previous version info for ${prevVersionPurl.kind}/${prevVersionPurl.id}: $prevUrl")

  def addPreviousVersionInfo(resource: Resource, repo: String)(using as: ActorSystem[?]): Future[Unit] =
    given ExecutionContext = as.executionContext
    ReleaseInfoApi.getLatestReleaseInfo(repo) map {
      case Some(info) if info.tag_name.startsWith("v") => add(resource, info.tag_name)
      case _ => println(s"No release info found for $repo, skipping adding previous version info")
    }

  def addPreviousVersionInfoSynchronous(resource: Resource, repo: String)(using as: ActorSystem[?]): Unit =
    Await.result(addPreviousVersionInfo(resource, repo), 20.seconds)

  def addPreviousVersionInfoPreloaded(maybeInfo: Option[ReleaseInfo], resource: Resource,
                                      filename: Option[String]): Unit =
    maybeInfo match
      case Some(info) if info.tag_name.startsWith("v") => filename match
        case Some(f) if info.assets.exists(_.name == f) => add(resource, info.tag_name)
        // Profiles renamed in RiverBench 3.0.0
        case Some(s"profile-$name-rdf12.ttl") if info.assets.exists(_.name == s"profile-$name-rdfstar.ttl") =>
          add(resource, info.tag_name, Some(s"$name-rdfstar"))
        case None => add(resource, info.tag_name)
        case _ => println(s"No previous version asset found for $filename, this must be a new item in this release")
      case _ => ()
