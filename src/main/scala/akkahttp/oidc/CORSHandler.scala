package akkahttp.oidc

import org.apache.pekko.http.scaladsl.model.HttpMethods.*
import org.apache.pekko.http.scaladsl.model.headers.*
import org.apache.pekko.http.scaladsl.model.{HttpResponse, StatusCodes}
import org.apache.pekko.http.scaladsl.server.Directives.{complete, options, respondWithHeaders, *}
import org.apache.pekko.http.scaladsl.server.{Directive0, RejectionHandler, Route}

/**
  * Adds CORS headers and answers preflight (OPTIONS) requests
  *
  * Only needed when the browser client is loaded from a different origin
  * (scheme, host or port) than this server
  *
  * Not needed for the default setup: KeycloakClient.html is served from
  * http://127.0.0.1:6002 itself, so its calls to /users are same-origin
  */
trait CORSHandler {

  private val corsResponseHeaders = List(
    `Access-Control-Allow-Origin`.*,
    `Access-Control-Allow-Credentials`(true),
    `Access-Control-Allow-Headers`("Authorization", "Content-Type", "X-Requested-With"))

  private def addAccessControlHeaders: Directive0 = {
    respondWithHeaders(corsResponseHeaders)
  }

  private def preflightRequestHandler: Route = options {
    complete(HttpResponse(StatusCodes.OK).
      withHeaders(`Access-Control-Allow-Methods`(OPTIONS, POST, PUT, GET, DELETE)))
  }

  def corsHandler(r: Route): Route = addAccessControlHeaders {
    handleRejections(RejectionHandler.default) {
      preflightRequestHandler ~ r
    }
  }
}
