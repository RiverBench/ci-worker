package io.github.riverbench.ci_worker
package util.io

import org.apache.pekko.actor.typed.ActorSystem
import org.apache.pekko.http.scaladsl.Http
import org.apache.pekko.http.scaladsl.model.*
import org.apache.pekko.http.scaladsl.model.headers.{Accept, Authorization, Location, OAuth2BearerToken}

import scala.concurrent.{ExecutionContext, Future}

object HttpHelper:
  // The token is not sent to URLs that we were redirected to
  def getWithFollowRedirects(
    url: String, accept: Option[MediaRange] = None, n: Int = 0, token: Option[String] = None
  )(using as: ActorSystem[?]): Future[HttpResponse] =
    given ExecutionContext = as.executionContext
    if n > 10 then
      Future.failed(new RuntimeException(s"Too many redirects for $url"))
    else
      Http().singleRequest(HttpRequest(
        uri = url,
        headers = accept.map(Accept(_)).toList ++ token.map(t => Authorization(OAuth2BearerToken(t)))
      ))
      .flatMap {
        // Follow redirects
        case HttpResponse(StatusCodes.Redirection(_), headers, _, _) =>
          val newUri = headers.collect { case Location(loc) => loc }.head
          getWithFollowRedirects(newUri.toString, accept, n + 1)
        case r => Future { r }
      }
