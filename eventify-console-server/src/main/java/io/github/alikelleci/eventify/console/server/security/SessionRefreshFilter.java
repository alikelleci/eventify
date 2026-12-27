package io.github.alikelleci.eventify.console.server.security;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatusCode;
import org.springframework.security.core.context.ReactiveSecurityContextHolder;
import org.springframework.security.core.context.SecurityContext;
import org.springframework.security.oauth2.client.OAuth2AuthorizationContext;
import org.springframework.security.oauth2.client.OAuth2AuthorizedClient;
import org.springframework.security.oauth2.client.RefreshTokenReactiveOAuth2AuthorizedClientProvider;
import org.springframework.security.oauth2.client.authentication.OAuth2AuthenticationToken;
import org.springframework.security.oauth2.client.endpoint.WebClientReactiveRefreshTokenTokenResponseClient;
import org.springframework.security.oauth2.client.web.server.ServerOAuth2AuthorizedClientRepository;
import org.springframework.security.oauth2.core.OAuth2AuthorizationException;
import org.springframework.security.oauth2.core.oidc.user.OidcUser;
import org.springframework.security.web.server.context.WebSessionServerSecurityContextRepository;
import org.springframework.web.reactive.function.client.ExchangeFilterFunction;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import org.springframework.web.server.WebSession;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Ends a login that the identity provider ended, e.g. of a person who was blocked there. When the token has run out it
 * asks for a new one: refused, the login ends here too. A provider that can't answer refuses nothing: the login goes on
 * for at most {@link #KEPT_UNANSWERED}. After the maximum age everyone logs in again, also without refresh tokens.
 */
@Slf4j
@RequiredArgsConstructor
class SessionRefreshFilter implements WebFilter {

  static final Duration KEPT_UNANSWERED = Duration.ofHours(1);
  private static final Duration ASK_AGAIN = Duration.ofSeconds(30);
  private static final Duration TIMEOUT = Duration.ofSeconds(10);

  private static final String ASK_AGAIN_AT = SessionRefreshFilter.class.getName() + ".askAgainAt";
  /** Error codes that say the provider can't answer now, not that it refuses. */
  private static final Set<String> NO_ANSWER = Set.of("server_error", "temporarily_unavailable", "slow_down", "invalid_token_response");
  private static final Set<Integer> TRY_LATER = Set.of(408, 425, 429);

  private final ServerOAuth2AuthorizedClientRepository clients;
  private final Duration maxSessionAge;
  private final RefreshTokenReactiveOAuth2AuthorizedClientProvider tokens = tokens();
  /** By session: the requests of a page share one refresh, as a refresh token may count only once. */
  private final Map<String, Mono<Boolean>> refreshing = new ConcurrentHashMap<>();

  @Override
  public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
    return ReactiveSecurityContextHolder.getContext()
        .mapNotNull(SecurityContext::getAuthentication)
        .ofType(OAuth2AuthenticationToken.class)
        .flatMap(login -> exchange.getSession().flatMap(session -> goesOn(login, session, exchange)))
        .defaultIfEmpty(true)
        // An ended login goes on as a request without one: the API answers 401, a page goes to log in.
        .flatMap(goesOn -> goesOn ? chain.filter(exchange)
            : chain.filter(exchange).contextWrite(ReactiveSecurityContextHolder.clearContext()));
  }

  private Mono<Boolean> goesOn(OAuth2AuthenticationToken login, WebSession session, ServerWebExchange exchange) {
    Instant since = login.getPrincipal() instanceof OidcUser user ? user.getIssuedAt() : null;
    if (since != null && since.plus(maxSessionAge).isBefore(Instant.now())) {
      return end(login, session, "older than " + maxSessionAge);
    }
    return Mono.defer(() -> refreshing.computeIfAbsent(session.getId(), id ->
        refresh(login, session, exchange).doFinally(signal -> refreshing.remove(id)).cache()));
  }

  private Mono<Boolean> refresh(OAuth2AuthenticationToken login, WebSession session, ServerWebExchange exchange) {
    return clients.loadAuthorizedClient(login.getAuthorizedClientRegistrationId(), login, exchange)
        .flatMap(client -> {
          if (session.getAttribute(ASK_AGAIN_AT) instanceof Instant next && Instant.now().isBefore(next)) {
            return unanswered(client, login, session);
          }
          // Empty when the token still counts, or can't be refreshed.
          return tokens.authorize(OAuth2AuthorizationContext.withAuthorizedClient(client).principal(login).build())
              .timeout(TIMEOUT)
              .flatMap(refreshed -> {
                // Logged out meanwhile, and maybe in again: this token is of the old login.
                if (!isLoggedIn(login, session)) return Mono.just(false);
                session.getAttributes().remove(ASK_AGAIN_AT);
                return clients.saveAuthorizedClient(refreshed, login, exchange).thenReturn(true);
              })
              .onErrorResume(e -> {
                if (e instanceof OAuth2AuthorizationException refused && !NO_ANSWER.contains(refused.getError().getErrorCode())) {
                  return end(login, session, "refused by the identity provider: " + refused.getError().getErrorCode());
                }
                if (session.getAttributes().put(ASK_AGAIN_AT, Instant.now().plus(ASK_AGAIN)) == null) {
                  log.warn("Login not refreshed, the identity provider gave no usable answer: user={}, reason={}", login.getName(), e.toString());
                }
                return unanswered(client, login, session);
              });
        })
        .defaultIfEmpty(true);
  }

  private static Mono<Boolean> unanswered(OAuth2AuthorizedClient client, OAuth2AuthenticationToken login, WebSession session) {
    Instant ranOut = client.getAccessToken().getExpiresAt();
    return ranOut != null && ranOut.plus(KEPT_UNANSWERED).isBefore(Instant.now())
        ? end(login, session, "not refreshed for " + KEPT_UNANSWERED) : Mono.just(true);
  }

  /** Empties the session instead of ending it: it then keeps the page asked for, to go back to after the login. */
  private static Mono<Boolean> end(OAuth2AuthenticationToken login, WebSession session, String reason) {
    if (isLoggedIn(login, session)) {
      log.info("Login ended: user={}, reason={}", login.getName(), reason);
      session.getAttributes().clear();
    }
    return Mono.just(false);
  }

  /** Whether the session still has this login: a newer one is another object. */
  private static boolean isLoggedIn(OAuth2AuthenticationToken login, WebSession session) {
    return session.getAttribute(WebSessionServerSecurityContextRepository.DEFAULT_SPRING_SECURITY_CONTEXT_ATTR_NAME) instanceof SecurityContext context
        && context.getAuthentication() == login;
  }

  private static RefreshTokenReactiveOAuth2AuthorizedClientProvider tokens() {
    // By its status, not the error code in it: Keycloak answers 500 with one too.
    ExchangeFilterFunction noAnswer = ExchangeFilterFunction.ofResponseProcessor(response -> {
      HttpStatusCode status = response.statusCode();
      return status.is5xxServerError() || TRY_LATER.contains(status.value()) ? response.createError() : Mono.just(response);
    });
    WebClientReactiveRefreshTokenTokenResponseClient client = new WebClientReactiveRefreshTokenTokenResponseClient();
    client.setWebClient(WebClient.builder().filter(noAnswer).build());
    RefreshTokenReactiveOAuth2AuthorizedClientProvider provider = new RefreshTokenReactiveOAuth2AuthorizedClientProvider();
    provider.setAccessTokenResponseClient(client);
    // Spring's own puts the person in the session again under a new session id: the page's other requests would lose
    // their login, and its maximum age would start again.
    provider.setAuthorizationSuccessHandler((refreshed, login, attributes) -> Mono.empty());
    return provider;
  }
}
