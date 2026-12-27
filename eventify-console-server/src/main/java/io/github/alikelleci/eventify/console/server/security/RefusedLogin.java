package io.github.alikelleci.eventify.console.server.security;

import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.server.reactive.ServerHttpResponse;
import org.springframework.security.core.AuthenticationException;
import org.springframework.security.oauth2.core.OAuth2AuthenticationException;
import org.springframework.security.web.server.WebFilterExchange;
import org.springframework.security.web.server.authentication.ServerAuthenticationFailureHandler;
import org.springframework.security.web.server.savedrequest.WebSessionServerRequestCache;
import org.springframework.web.util.HtmlUtils;
import reactor.core.publisher.Mono;

import java.net.URI;
import java.nio.charset.StandardCharsets;

/**
 * A login that failed: a page that says so. Sending the browser to log in again by itself would loop for as long as
 * the login fails, e.g. with a wrong client secret.
 */
@Slf4j
class RefusedLogin implements ServerAuthenticationFailureHandler {

  private static final String PAGE = """
      <!DOCTYPE html>
      <html lang="en">
      <head>
        <meta charset="utf-8">
        <meta name="viewport" content="width=device-width, initial-scale=1">
        <title>Login failed - Eventify Console</title>
        <style>
          :root { color-scheme: light dark; }
          body { display: grid; place-content: center; min-height: 100vh; margin: 0; padding: 1rem; box-sizing: border-box; text-align: center; font: 15px/1.5 system-ui, sans-serif; }
          h1 { margin: 0; font-size: 1.25rem; }
          p { margin: .5rem 0 1.5rem; max-width: 26rem; opacity: .75; }
          a { justify-self: center; padding: .5rem 1rem; border: 1px solid; border-radius: .375rem; color: inherit; text-decoration: none; }
        </style>
      </head>
      <body>
        <h1>Login failed</h1>
        <p>The login could not be completed. If it keeps failing, ask the administrator: the console's log has the reason.</p>
        <a href="%s">Log in again</a>
      </body>
      </html>
      """;

  private final WebSessionServerRequestCache askedFor = new WebSessionServerRequestCache();

  @Override
  public Mono<Void> onAuthenticationFailure(WebFilterExchange webFilterExchange, AuthenticationException failure) {
    log.warn("Login failed: reason={}", reason(failure));
    return askedFor.getRedirectUri(webFilterExchange.getExchange())
        .defaultIfEmpty(URI.create("/console/"))
        .flatMap(page -> {
          ServerHttpResponse response = webFilterExchange.getExchange().getResponse();
          response.setStatusCode(HttpStatus.UNAUTHORIZED);
          response.getHeaders().setContentType(new MediaType(MediaType.TEXT_HTML, StandardCharsets.UTF_8));
          byte[] html = PAGE.replace("%s", HtmlUtils.htmlEscape(page.toString())).getBytes(StandardCharsets.UTF_8);
          return response.writeWith(Mono.just(response.bufferFactory().wrap(html)));
        });
  }

  /** On one line: it can come from the address, which anyone can write. */
  private static String reason(AuthenticationException failure) {
    String reason = failure instanceof OAuth2AuthenticationException oauth ? oauth.getError().toString() : failure.toString();
    return reason.replaceAll("\\p{Cntrl}", " ");
  }
}
