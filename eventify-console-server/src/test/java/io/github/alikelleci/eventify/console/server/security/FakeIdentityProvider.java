package io.github.alikelleci.eventify.console.server.security;

import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSHeader;
import com.nimbusds.jose.JOSEException;
import com.nimbusds.jose.crypto.RSASSASigner;
import com.nimbusds.jose.jwk.JWKSet;
import com.nimbusds.jose.jwk.RSAKey;
import com.nimbusds.jose.jwk.gen.RSAKeyGenerator;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.springframework.web.util.UriComponentsBuilder;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Date;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

/** An identity provider that logs everyone in at once, as one where the person already has a session. */
class FakeIdentityProvider implements AutoCloseable {

  /** How long ago the login was, as the ID token says it. */
  volatile Duration loginAge = Duration.ZERO;
  /** What asking for the login's code gives instead of tokens, e.g. a wrong client secret. */
  volatile String loginRefusal;
  /** What refreshing a token gives: a status and a body; null for new tokens. */
  volatile Integer refreshStatus;
  volatile String refreshBody = "";
  /** How long refreshing a token takes. */
  volatile Duration refreshTime = Duration.ZERO;
  final AtomicInteger refreshes = new AtomicInteger();

  private final HttpServer server;
  private final RSAKey key;
  private volatile String nonce;
  private volatile String refreshToken;

  FakeIdentityProvider() {
    try {
      key = new RSAKeyGenerator(2048).keyID("test").generate();
      server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
    } catch (IOException | JOSEException e) {
      throw new IllegalStateException(e);
    }
    server.setExecutor(Executors.newCachedThreadPool(runnable -> {
      Thread thread = new Thread(runnable, "fake-identity-provider");
      thread.setDaemon(true);
      return thread;
    }));
    server.createContext("/.well-known/openid-configuration", exchange -> answer(exchange, 200, """
        {"issuer":"%1$s","authorization_endpoint":"%1$s/authorize","token_endpoint":"%1$s/token",
         "jwks_uri":"%1$s/jwks","userinfo_endpoint":"%1$s/userinfo","end_session_endpoint":"%1$s/logout",
         "response_types_supported":["code"],"subject_types_supported":["public"],
         "id_token_signing_alg_values_supported":["RS256"]}""".formatted(issuer())));
    server.createContext("/jwks", exchange -> answer(exchange, 200, new JWKSet(key.toPublicJWK()).toString()));
    server.createContext("/userinfo", exchange -> answer(exchange, 200, "{\"sub\":\"ada\",\"name\":\"Ada Lovelace\"}"));
    server.createContext("/authorize", exchange -> {
      Map<String, String> asked = UriComponentsBuilder.fromUri(exchange.getRequestURI()).build().getQueryParams().toSingleValueMap();
      nonce = asked.get("nonce");
      exchange.getResponseHeaders().set("Location", URLDecoder.decode(asked.get("redirect_uri"), StandardCharsets.UTF_8) + "?code=code&state=" + asked.get("state"));
      answer(exchange, 302, "");
    });
    server.createContext("/token", this::token);
    server.start();
  }

  String issuer() {
    return "http://localhost:" + server.getAddress().getPort();
  }

  private void token(HttpExchange exchange) throws IOException {
    String form = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
    if (form.contains("grant_type=refresh_token")) {
      Integer status = refreshStatus;
      long time = refreshTime.toMillis();
      refreshes.incrementAndGet();
      try {
        Thread.sleep(time);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
      if (status != null) {
        answer(exchange, status, refreshBody);
      } else if (!form.contains("refresh_token=" + refreshToken)) {
        // Each refresh token counts once, as with Keycloak's Revoke Refresh Token.
        answer(exchange, 400, "{\"error\":\"invalid_grant\"}");
      } else {
        answer(exchange, 200, tokens());
      }
    } else if (loginRefusal != null) {
      answer(exchange, 401, "{\"error\":\"" + loginRefusal + "\"}");
    } else {
      answer(exchange, 200, tokens());
    }
  }

  /** The access token has run out at once, so every request asks for a new one. A refresh gives an ID token too, as Keycloak does. */
  private String tokens() {
    refreshToken = UUID.randomUUID().toString();
    return "{\"access_token\":\"access\",\"token_type\":\"Bearer\",\"expires_in\":1,\"scope\":\"openid profile email\",\"refresh_token\":\"" + refreshToken + "\",\"id_token\":\"" + idToken() + "\"}";
  }

  private String idToken() {
    Instant login = Instant.now().minus(loginAge);
    SignedJWT jwt = new SignedJWT(new JWSHeader.Builder(JWSAlgorithm.RS256).keyID("test").build(), new JWTClaimsSet.Builder()
        .issuer(issuer()).audience("eventify-console").subject("ada").claim("name", "Ada Lovelace").claim("nonce", nonce)
        .issueTime(Date.from(login)).expirationTime(Date.from(Instant.now().plusSeconds(60))).build());
    try {
      jwt.sign(new RSASSASigner(key));
    } catch (JOSEException e) {
      throw new IllegalStateException(e);
    }
    return jwt.serialize();
  }

  private static void answer(HttpExchange exchange, int status, String body) throws IOException {
    byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
    exchange.getResponseHeaders().set("Content-Type", "application/json");
    exchange.sendResponseHeaders(status, bytes.length == 0 ? -1 : bytes.length);
    if (bytes.length > 0) exchange.getResponseBody().write(bytes);
    exchange.close();
  }

  @Override
  public void close() {
    server.stop(0);
  }
}
