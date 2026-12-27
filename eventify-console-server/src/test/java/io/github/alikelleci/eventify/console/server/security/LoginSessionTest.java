package io.github.alikelleci.eventify.console.server.security;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.net.CookieManager;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;

/** A browser that logs in with an identity provider, and what becomes of that login. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@DisplayName("Login session")
class LoginSessionTest {

  static final FakeIdentityProvider provider = new FakeIdentityProvider();

  @DynamicPropertySource
  static void oidc(DynamicPropertyRegistry registry) {
    registry.add("eventify.console.oidc.issuer-uri", provider::issuer);
    registry.add("eventify.console.oidc.client-id", () -> "eventify-console");
    registry.add("eventify.console.oidc.client-secret", () -> "client-secret");
  }

  @AfterAll
  static void stop() {
    provider.close();
  }

  @Value("${local.server.port}")
  int port;

  HttpClient browser;

  @BeforeEach
  void newBrowser() {
    provider.loginAge = Duration.ZERO;
    provider.loginRefusal = null;
    provider.refreshStatus = null;
    provider.refreshTime = Duration.ZERO;
    provider.refreshes.set(0);
    browser = HttpClient.newBuilder().cookieHandler(new CookieManager()).followRedirects(HttpClient.Redirect.NORMAL).build();
  }

  HttpRequest request(String path) {
    return HttpRequest.newBuilder(URI.create("http://localhost:" + port + path)).header("Accept", "text/html,*/*").timeout(Duration.ofSeconds(20)).build();
  }

  HttpResponse<String> open(String path) throws Exception {
    return browser.send(request(path), HttpResponse.BodyHandlers.ofString());
  }

  @Test
  @DisplayName("Should go on with a new token when the old one has run out")
  void aLoginIsRefreshed() throws Exception {
    assertThat(open("/api/session").statusCode()).isEqualTo(401);
    assertThat(open("/console/").statusCode()).isEqualTo(200);

    for (int i = 0; i < 3; i++) assertThat(open("/api/session").body()).contains("Ada Lovelace");
    assertThat(provider.refreshes.get()).isPositive();
  }

  @Test
  @DisplayName("Should use a refresh token once when a page sends requests at the same time")
  void requestsAtTheSameTimeShareARefresh() throws Exception {
    open("/console/");
    for (int round = 0; round < 5; round++) {
      List<CompletableFuture<HttpResponse<String>>> requests = IntStream.range(0, 12)
          .mapToObj(i -> browser.sendAsync(request("/api/session"), HttpResponse.BodyHandlers.ofString())).toList();
      assertThat(requests).allSatisfy(answer -> assertThat(answer.join().statusCode()).isEqualTo(200));
    }
  }

  @Test
  @DisplayName("Should end the login when the identity provider refuses to refresh it")
  void aBlockedPersonIsLoggedOut() throws Exception {
    open("/console/");
    provider.refreshStatus = 400;
    provider.refreshBody = "{\"error\":\"invalid_grant\"}";

    assertThat(open("/api/session").statusCode()).isEqualTo(401);
  }

  @Test
  @DisplayName("Should not end a new login when the refresh of the one before it is refused")
  void aRefusalOfAnOldLoginKeepsTheNewOne() throws Exception {
    open("/console/");
    provider.refreshes.set(0);
    provider.refreshStatus = 400;
    provider.refreshBody = "{\"error\":\"invalid_grant\"}";
    provider.refreshTime = Duration.ofSeconds(1);
    CompletableFuture<HttpResponse<String>> old = browser.sendAsync(request("/api/session"), HttpResponse.BodyHandlers.ofString());
    while (provider.refreshes.get() == 0) Thread.sleep(10);

    provider.refreshStatus = null;
    provider.refreshTime = Duration.ZERO;
    open("/oauth2/authorization/sso");
    assertThat(old).isNotDone();
    old.join();
    assertThat(open("/api/session").statusCode()).isEqualTo(200);
  }

  @ParameterizedTest
  @CsvSource(delimiter = '|', value = {"500|{\"error\":\"unknown_error\"}", "503|", "429|{\"error\":\"slow_down\"}", "200|no json"})
  @DisplayName("Should keep the login while the identity provider can't answer, and not ask on every request")
  void aProviderThatCanNotAnswerKeepsTheLogin(int status, String body) throws Exception {
    open("/console/");
    provider.refreshStatus = status;
    provider.refreshBody = body == null ? "" : body;
    provider.refreshes.set(0);

    for (int i = 0; i < 3; i++) assertThat(open("/api/session").statusCode()).isEqualTo(200);
    assertThat(provider.refreshes.get()).isEqualTo(1);
  }

  @Test
  @DisplayName("Should end a login older than the maximum age, and go back to the page after a new one")
  void aLoginEndsAtItsMaximumAge() throws Exception {
    provider.loginAge = Duration.ofHours(13);
    open("/console/");
    assertThat(open("/api/session").statusCode()).isEqualTo(401);

    provider.loginAge = Duration.ZERO;
    HttpResponse<String> page = open("/console/aggregates/orders/order/order-1");
    assertThat(page.statusCode()).isEqualTo(200);
    assertThat(page.uri().getPath()).isEqualTo("/console/aggregates/orders/order/order-1");
    assertThat(open("/api/session").statusCode()).isEqualTo(200);
  }

  @Test
  @DisplayName("Should count the maximum age from the login, not from the last refresh")
  void aRefreshDoesNotMakeALoginLastLonger() throws Exception {
    // The refreshed ID token says it is new.
    provider.loginAge = Duration.ofHours(12).minusSeconds(2);
    open("/console/");
    provider.loginAge = Duration.ZERO;
    assertThat(open("/api/session").statusCode()).isEqualTo(200);
    Thread.sleep(2500);
    assertThat(open("/api/session").statusCode()).isEqualTo(401);
  }

  @Test
  @DisplayName("Should show a page when a login is refused, with a link to the page asked for")
  void aRefusedLoginShowsAPage() throws Exception {
    provider.loginRefusal = "invalid_client";
    HttpResponse<String> page = open("/console/aggregates/orders/order/order-1?a=1&b=2");

    assertThat(page.statusCode()).isEqualTo(401);
    assertThat(page.uri().getPath()).isEqualTo("/login/oauth2/code/sso");
    assertThat(page.body()).contains("Login failed", "href=\"/console/aggregates/orders/order/order-1?a=1&amp;b=2\"").doesNotContain("invalid_client");

    // The provider works again: the link logs in.
    provider.loginRefusal = null;
    assertThat(open("/console/aggregates/orders/order/order-1?a=1&b=2").uri().getPath()).isEqualTo("/console/aggregates/orders/order/order-1");
    assertThat(open("/api/session").statusCode()).isEqualTo(200);
  }

  @ParameterizedTest
  @ValueSource(strings = {"//evil.example/x", "/\\evil.example/x"})
  @DisplayName("Should not go to another site after a login")
  void anAddressOfAnotherSite(String path) throws Exception {
    // Written by hand: a Java client doesn't send every address.
    try (Socket socket = new Socket("localhost", port)) {
      socket.getOutputStream().write(("GET " + path + " HTTP/1.1\r\nHost: console\r\nAccept: text/html\r\nConnection: close\r\n\r\n").getBytes(StandardCharsets.US_ASCII));
      assertThat(new String(socket.getInputStream().readAllBytes(), StandardCharsets.UTF_8)).startsWith("HTTP/1.1 400");
    }
  }

  @Test
  @DisplayName("Should show the same page for an answer nobody asked for")
  void anAnswerNobodyAskedFor() throws Exception {
    HttpResponse<String> page = open("/login/oauth2/code/sso?error=%22%3E%3Cscript%3E&state=x");

    assertThat(page.statusCode()).isEqualTo(401);
    assertThat(page.body()).contains("Login failed", "href=\"/console/\"").doesNotContain("<script>");
  }
}
