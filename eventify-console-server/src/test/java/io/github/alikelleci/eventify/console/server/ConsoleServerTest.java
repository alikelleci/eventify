package io.github.alikelleci.eventify.console.server;

import io.github.alikelleci.eventify.console.client.transport.ConsoleConnector;
import io.github.alikelleci.eventify.console.protocol.Reply;
import io.github.alikelleci.eventify.console.protocol.ConsoleProtocol;
import io.github.alikelleci.eventify.console.protocol.NodeInfo;
import io.github.alikelleci.eventify.console.protocol.ReplyHeader;
import io.github.alikelleci.eventify.console.protocol.Route;
import org.assertj.core.api.InstanceOfAssertFactories;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.web.reactive.server.WebTestClient;

import java.net.URI;
import java.util.Set;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** The console against the real connector the applications use, with fake answers instead of Kafka Streams. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@DisplayName("Console server")
class ConsoleServerTest {

  @Value("${local.server.port}")
  int port;

  private static final String RUNNING = "{\"state\":\"RUNNING\",\"stateForMs\":5000,\"restoring\":false}";

  WebTestClient client;
  final List<ConsoleConnector> connectors = new ArrayList<>();
  /** Requests per instance, by node id. Not the status requests: listing the applications asks for those. */
  final Map<String, AtomicInteger> calls = new ConcurrentHashMap<>();

  @BeforeEach
  void setUp() {
    client = WebTestClient.bindToServer()
        .baseUrl("http://localhost:" + port)
        .responseTimeout(Duration.ofSeconds(30))
        .codecs(codecs -> codecs.defaultCodecs().maxInMemorySize(10 * 1024 * 1024))
        .build();
  }

  @AfterEach
  void tearDown() {
    connectors.forEach(ConsoleConnector::stop);
  }

  @Test
  @DisplayName("Should list connected instances per application")
  void connectedInstancesAreListedPerApplication() {
    connect("listing", "listing.a:0", ok("{}"));
    connect("listing", "listing.b:0", ok("{}"));

    awaitInstances("listing", 2);
    client.get().uri("/api/apps").exchange()
        .expectStatus().isOk()
        .expectBody()
        .jsonPath("$[?(@.name == 'listing')].nodes[*].nodeId").isEqualTo(List.of("listing.a:0", "listing.b:0"));
  }

  /** One application can hold several aggregates, and during a deploy its instances can run different versions. */
  @Test
  @DisplayName("Should list the aggregates an application holds, from all its instances together")
  void theAggregatesOfAnApplicationAreListedFromAllItsInstances() {
    connect("aggregates", "aggregates.a:0", ok("{}"), Set.of("order", "invoice"));
    connect("aggregates", "aggregates.b:0", ok("{}"), Set.of("order"));

    awaitInstances("aggregates", 2);
    client.get().uri("/api/apps").exchange()
        .expectStatus().isOk()
        .expectBody()
        .jsonPath("$[?(@.name == 'aggregates')].aggregateTypes[*]").isEqualTo(List.of("invoice", "order"));
  }

  @Test
  @DisplayName("Should send a query to the owning instance after a redirect")
  void aQueryGoesToTheOwnerAfterARedirect() {
    connect("redirect", "redirect.a:0", notOwner("redirect.b:0"));
    connect("redirect", "redirect.b:0", ok("{\"events\":[],\"nextCursor\":null}"));
    awaitInstances("redirect", 2);

    for (int i = 0; i < 3; i++) {
      client.get().uri("/api/apps/redirect/aggregates/order/order-1/events").exchange()
          .expectStatus().isOk()
          .expectBody().json("{\"events\":[],\"nextCursor\":null}");
    }
    // The owner is remembered, so at most the first request went to the wrong instance.
    assertThat(calls("redirect.a:0")).isLessThanOrEqualTo(1);
    assertThat(calls("redirect.b:0")).isEqualTo(3);
  }

  @Test
  @DisplayName("Should answer 'try again' when the owning instance is not connected")
  void anOwnerThatIsNotConnectedMeansTryAgain() {
    connect("rebalance", "rebalance.a:0", notOwner("rebalance.gone:0"));
    awaitInstances("rebalance", 1);

    client.get().uri("/api/apps/rebalance/aggregates/order/order-1/events").exchange()
        .expectStatus().isEqualTo(503);
  }

  @Test
  @DisplayName("Should send a query for any instance to exactly one instance")
  void aQueryForAnyInstanceGoesToExactlyOne() {
    connect("any", "any.a:0", ok("{\"commands\":[]}"));
    connect("any", "any.b:0", ok("{\"commands\":[]}"));
    awaitInstances("any", 2);

    client.get().uri("/api/apps/any/aggregates/order/order-1/commands").exchange()
        .expectStatus().isOk();
    assertThat(calls("any.a:0") + calls("any.b:0")).isEqualTo(1);
  }

  @Test
  @DisplayName("Should ask for one command by where it is stored")
  void oneCommandIsAskedForByItsPosition() {
    Map<String, String> received = new ConcurrentHashMap<>();
    connect("command", "command.a:0", (route, data, cancel) -> {
      received.put(route, new String(data, StandardCharsets.UTF_8));
      return new Reply(ReplyHeader.ok(), "{\"id\":\"c1\"}".getBytes(StandardCharsets.UTF_8));
    });
    awaitInstances("command", 1);

    client.get().uri("/api/apps/command/aggregates/order/order-1/command?topic=commands.order.results&partition=1&offset=42").exchange()
        .expectStatus().isOk()
        .expectBody().json("{\"id\":\"c1\"}");
    assertThat(received.get(Route.COMMAND.name()))
        .contains("\"aggregateType\":\"order\"", "\"aggregateId\":\"order-1\"", "\"topic\":\"commands.order.results\"", "\"partition\":1", "\"offset\":42");
  }

  @Test
  @DisplayName("Should pass a retried command on without reading it")
  void aRetryPassesTheCommandOnUnread() {
    Map<String, String> received = new ConcurrentHashMap<>();
    connect("retry", "retry.a:0", (route, data, cancel) -> {
      received.put(route, new String(data, StandardCharsets.UTF_8));
      return new Reply(ReplyHeader.ok(), new byte[0]);
    });
    awaitInstances("retry", 1);

    String command = "{\"id\":\"order-1@1\",\"payload\":{\"@class\":\"com.example.PlaceOrder\"}}";
    client.post().uri("/api/apps/retry/commands/retry")
        .header("Content-Type", "application/json")
        .bodyValue(command)
        .exchange()
        .expectStatus().isOk();
    assertThat(received).containsEntry(Route.RETRY_COMMAND.name(), command);
  }

  @Test
  @DisplayName("Should only accept a retried command as JSON")
  void aRetryOnlyAcceptsJson() {
    connect("retry-json", "retry-json.a:0", ok("{}"));
    awaitInstances("retry-json", 1);

    // What a form on another web page can send without the browser asking the console first.
    client.post().uri("/api/apps/retry-json/commands/retry")
        .header("Content-Type", "text/plain")
        .bodyValue("{\"payload\":{}}")
        .exchange()
        .expectStatus().isEqualTo(415);
    assertThat(calls("retry-json.a:0")).isZero();
  }

  @Test
  @DisplayName("Should deliver large replies completely")
  void largeRepliesArriveComplete() {
    String large = "{\"text\":\"" + "x".repeat(2_000_000) + "\"}";
    connect("large", "large.a:0", ok(large));
    awaitInstances("large", 1);

    byte[] body = client.get().uri("/api/apps/large/aggregates/order/order-1/events").exchange()
        .expectStatus().isOk()
        .expectBody().returnResult().getResponseBody();
    assertThat(new String(body, StandardCharsets.UTF_8)).isEqualTo(large);
  }

  @Test
  @DisplayName("Should remove an instance that stops")
  void anInstanceThatStopsIsRemoved() {
    ConsoleConnector connector = connect("stopping", "stopping.a:0", ok("{}"));
    awaitInstances("stopping", 1);

    connector.stop();
    awaitInstances("stopping", 0);
    client.get().uri("/api/apps/stopping/aggregates/order/order-1/events").exchange()
        .expectStatus().isEqualTo(503);
  }

  @Test
  @DisplayName("Should list the applications with the status of each instance")
  void theApplicationsAreListedWithTheStatusOfEachInstance() {
    connect("status", "status.a:0", status("{\"state\":\"REBALANCING\",\"stateForMs\":240000,\"restoring\":true}"));
    connect("status", "status.b:0", status("{\"state\":\"RUNNING\",\"stateForMs\":5000,\"restoring\":false}"));
    connect("status", "status.c:0", (route, data, cancel) -> new Reply(ReplyHeader.unavailable("busy"), new byte[0]));
    awaitInstances("status", 3);

    // A status is kept for a moment, so it can still be from before the instance answered.
    await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> client.get().uri("/api/apps").exchange()
        .expectStatus().isOk()
        .expectBody()
        .jsonPath("$[?(@.name == 'status')].nodes[0].status.state").isEqualTo("REBALANCING")
        .jsonPath("$[?(@.name == 'status')].nodes[0].status.stateForMs").isEqualTo(240000)
        .jsonPath("$[?(@.name == 'status')].nodes[0].status.restoring").isEqualTo(true)
        .jsonPath("$[?(@.name == 'status')].nodes[1].status.state").isEqualTo("RUNNING")
        .jsonPath("$[?(@.name == 'status')].nodes[2].nodeId").isEqualTo("status.c:0")
        .jsonPath("$[?(@.name == 'status')].nodes[2].status")                // didn't answer
        .value(status -> assertThat(status).asInstanceOf(InstanceOfAssertFactories.LIST).containsExactly((Object) null)));
  }

  @Test
  @DisplayName("Should serve the UI for its pages")
  void theUiIsServedForItsPages() {
    // No UI folder in this test: the redirect still works, and an unknown asset is a 404.
    client.get().uri("/").exchange()
        .expectStatus().isFound()
        .expectHeader().location("/console/");
    client.get().uri("/console/main-ABCDEFGH.js").exchange()
        .expectStatus().isNotFound();
  }

  /** The UI encodes the id in the address; an invoice number like 2024/INV-001 is an ordinary id. */
  @Test
  @DisplayName("Should ask the application about an aggregate whose id has a slash, semicolon, percent sign or backslash")
  void anAggregateIdWithSpecialCharactersReachesTheApplication() {
    List<String> asked = new java.util.concurrent.CopyOnWriteArrayList<>();
    connect("ids", "ids.a:0", (route, data, cancel) -> {
      if (route.equals(Route.STATUS.name())) {
        return new Reply(ReplyHeader.ok(), RUNNING.getBytes(StandardCharsets.UTF_8));
      }
      asked.add(new String(data, StandardCharsets.UTF_8));
      return new Reply(ReplyHeader.ok(), "{\"events\":[],\"nextCursor\":null}".getBytes(StandardCharsets.UTF_8));
    });
    awaitInstances("ids", 1);

    for (String id : List.of("2024/INV-001", "a;b", "50%", "a\\b", "a//b", "a b", "a#b", "a?b", "a+b", "ä")) {
      asked.clear();
      // As the UI's encodeURIComponent writes it.
      String encoded = java.net.URLEncoder.encode(id, StandardCharsets.UTF_8).replace("+", "%20");

      client.get().uri(URI.create("http://localhost:" + port + "/api/apps/ids/aggregates/order/" + encoded + "/events")).exchange()
          .expectStatus().isOk();
      assertThat(asked).as("asked for id %s", id).hasSize(1);
      assertThat(asked.get(0)).contains("\"aggregateId\":" + tools.jackson.databind.json.JsonMapper.builder().build().writeValueAsString(id));

      // The page of the aggregate, opened by its address: the UI itself.
      client.get().uri(URI.create("http://localhost:" + port + "/console/aggregates/order/" + encoded)).exchange()
          .expectStatus().isOk();
    }
  }

  /** The firewall lets encoded slashes and backslashes through for aggregate ids; the UI's files must stay the only ones served. */
  @Test
  @DisplayName("Should not serve a file outside the UI for an address that climbs out of it")
  void anAddressThatClimbsOutOfTheUiServesNoOtherFile() {
    for (String path : List.of("/console/..%2Fapplication.yml", "/console/%2e%2e%2fapplication.yml", "/console/..%5Capplication.yml",
        "/console/%2e%2e%5capplication.yml", "/console/media/..%2F..%2Fapplication.yml", "/console/%252e%252e%252fapplication.yml")) {
      String body = client.get().uri(URI.create("http://localhost:" + port + path)).exchange()
          .returnResult(String.class).getResponseBody().collectList().block().stream().reduce("", String::concat);
      assertThat(body).as("answer to %s", path).doesNotContain("eventify-console").doesNotContain("forward-headers-strategy");
    }
  }

  private ConsoleConnector connect(String applicationId, String nodeId, ConsoleConnector.Handler handler) {
    return connect(applicationId, nodeId, handler, Set.of("order"));
  }

  private ConsoleConnector connect(String applicationId, String nodeId, ConsoleConnector.Handler handler, Set<String> aggregateTypes) {
    NodeInfo info = new NodeInfo(applicationId, nodeId, "localhost", "test", ConsoleProtocol.VERSION, aggregateTypes);
    ConsoleConnector connector = new ConsoleConnector(URI.create("http://localhost:" + port), null, info, (route, data, cancel) -> {
      if (!route.equals(Route.STATUS.name())) {
        calls.computeIfAbsent(nodeId, id -> new AtomicInteger()).incrementAndGet();
      }
      return handler.handle(route, data, cancel);
    });
    connector.start();
    connectors.add(connector);
    return connector;
  }

  private int calls(String nodeId) {
    return calls.getOrDefault(nodeId, new AtomicInteger()).get();
  }

  private void awaitInstances(String applicationId, int count) {
    await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
        client.get().uri("/api/apps").exchange()
            .expectStatus().isOk()
            .expectBody()
            .jsonPath("$[?(@.name == '" + applicationId + "')].nodes.length()")
            .value(value -> assertThat(count == 0 ? String.valueOf(value) : value.toString()).isEqualTo(count == 0 ? "[]" : "[" + count + "]")));
  }

  /** Answers every request with this JSON; asked for its status, it is simply running. */
  private static ConsoleConnector.Handler ok(String json) {
    return (route, data, cancel) -> new Reply(ReplyHeader.ok(),
        (route.equals(Route.STATUS.name()) ? RUNNING : json).getBytes(StandardCharsets.UTF_8));
  }

  /** Answers every request, the status included, with this status. */
  private static ConsoleConnector.Handler status(String json) {
    return (route, data, cancel) -> new Reply(ReplyHeader.ok(), json.getBytes(StandardCharsets.UTF_8));
  }

  private static ConsoleConnector.Handler notOwner(String owner) {
    return (route, data, cancel) -> new Reply(ReplyHeader.notOwner(owner), new byte[0]);
  }
}
