package io.github.alikelleci.eventify.console.server.security;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import org.springframework.security.core.context.ReactiveSecurityContextHolder;
import org.springframework.security.core.context.SecurityContextImpl;
import org.springframework.security.oauth2.client.OAuth2AuthorizedClient;
import org.springframework.security.oauth2.client.authentication.OAuth2AuthenticationToken;
import org.springframework.security.oauth2.client.registration.ClientRegistration;
import org.springframework.security.oauth2.client.web.server.WebSessionServerOAuth2AuthorizedClientRepository;
import org.springframework.security.oauth2.core.AuthorizationGrantType;
import org.springframework.security.oauth2.core.OAuth2AccessToken;
import org.springframework.security.oauth2.core.OAuth2RefreshToken;
import org.springframework.security.oauth2.core.user.DefaultOAuth2User;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("Session refresh")
class SessionRefreshFilterTest {

  @ParameterizedTest
  @CsvSource({"50, true", "70, false"})
  @DisplayName("Should keep a login for at most an hour while the identity provider is away")
  void aLoginIsNotKeptForeverWhileTheProviderIsAway(long minutesAgo, boolean kept) {
    // Nothing listens there.
    ClientRegistration registration = ClientRegistration.withRegistrationId("sso").clientId("console").clientSecret("secret")
        .authorizationGrantType(AuthorizationGrantType.AUTHORIZATION_CODE).redirectUri("{baseUrl}")
        .authorizationUri("http://localhost:1/authorize").tokenUri("http://localhost:1/token").build();
    Instant ranOut = Instant.now().minus(Duration.ofMinutes(minutesAgo));
    OAuth2AuthorizedClient client = new OAuth2AuthorizedClient(registration, "ada",
        new OAuth2AccessToken(OAuth2AccessToken.TokenType.BEARER, "access", ranOut.minusSeconds(60), ranOut), new OAuth2RefreshToken("refresh", null));
    OAuth2AuthenticationToken login = new OAuth2AuthenticationToken(new DefaultOAuth2User(List.of(), Map.of("sub", "ada"), "sub"), List.of(), "sso");

    WebSessionServerOAuth2AuthorizedClientRepository clients = new WebSessionServerOAuth2AuthorizedClientRepository();
    MockServerWebExchange exchange = MockServerWebExchange.from(MockServerHttpRequest.get("/api/apps"));
    clients.saveAuthorizedClient(client, login, exchange).block();

    AtomicBoolean loggedIn = new AtomicBoolean();
    new SessionRefreshFilter(clients, Duration.ofHours(12))
        .filter(exchange, next -> ReactiveSecurityContextHolder.getContext().doOnNext(context -> loggedIn.set(true)).then())
        .contextWrite(ReactiveSecurityContextHolder.withSecurityContext(Mono.just(new SecurityContextImpl(login))))
        .block();

    assertThat(loggedIn.get()).isEqualTo(kept);
  }
}
