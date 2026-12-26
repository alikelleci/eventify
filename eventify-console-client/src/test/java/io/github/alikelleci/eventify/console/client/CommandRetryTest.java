package io.github.alikelleci.eventify.console.client;

import io.github.alikelleci.eventify.console.client.ConsoleViews.Result;
import io.github.alikelleci.eventify.console.client.item.Item;
import io.github.alikelleci.eventify.console.client.item.ItemEvent;
import io.github.alikelleci.eventify.console.protocol.ReplyHeader;
import io.github.alikelleci.eventify.core.Eventify;
import io.github.alikelleci.eventify.core.command.Command;
import io.github.alikelleci.eventify.core.command.CommandSerde;
import io.github.alikelleci.eventify.core.command.annotation.CommandHandler;
import io.github.alikelleci.eventify.core.message.annotation.AggregateId;
import io.github.alikelleci.eventify.core.message.annotation.Topic;
import lombok.Value;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.StreamsConfig;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Properties;

import static org.assertj.core.api.Assertions.assertThat;

/** The retry producer connects the way the application does, e.g. to a cluster that needs a login, and sends the command as it was. */
@DisplayName("Command retry")
class CommandRetryTest {

  @Test
  @DisplayName("Should give the retry producer the application's security and producer settings")
  void theRetryProducerUsesTheApplicationsSecurityAndProducerSettings() {
    Map<String, Object> config = CommandRetry.producerConfig(Eventify.builder().streamsConfig(streamsConfig()).build());

    assertThat(config)
        .containsEntry("security.protocol", "SASL_SSL")
        .containsEntry("sasl.mechanism", "PLAIN")
        .containsEntry("sasl.jaas.config", "jaas")
        .containsEntry(ProducerConfig.MAX_REQUEST_SIZE_CONFIG, "2000000")
        .containsEntry(ProducerConfig.CLIENT_ID_CONFIG, "config-test-console-producer")
        // Only for Kafka Streams' exactly-once processing, not for a single send.
        .doesNotContainKeys(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, ProducerConfig.TRANSACTION_TIMEOUT_CONFIG, ProducerConfig.TRANSACTIONAL_ID_CONFIG);
  }

  @Test
  @DisplayName("Should send the numbers of a command again exactly as they were")
  void theNumbersStayExact() {
    Eventify eventify = Eventify.builder().streamsConfig(streamsConfig()).registerHandler(new PriceHandler()).build();
    MockProducer<String, Command> producer = new MockProducer<>(true, null, new StringSerializer(), new CommandSerde(eventify.getObjectMapper()).serializer());
    String json = """
        {"id": "1", "timestamp": "2026-01-01T00:00:00Z", "metadata": {},
         "payload": {"@class": "%s", "id": "item-1", "price": 10.00, "rate": 0.12345678901234567890123, "number": 9007199254740993}}
        """.formatted(ChangePrice.class.getName());

    Result<Void> result = new CommandRetry(eventify, producer).retry(json.getBytes(StandardCharsets.UTF_8));

    assertThat(result.header().status()).isEqualTo(ReplyHeader.Status.OK);
    assertThat(producer.history().get(0).value().getPayload())
        .isEqualTo(new ChangePrice("item-1", new BigDecimal("10.00"), new BigDecimal("0.12345678901234567890123"), 9007199254740993L));
  }

  @Value
  @Topic("commands.price")
  static class ChangePrice {
    @AggregateId
    String id;
    BigDecimal price;
    BigDecimal rate;
    long number;
  }

  static class PriceHandler {
    @CommandHandler
    public ItemEvent handle(ChangePrice command, Item state) {
      return null;
    }
  }

  private static Properties streamsConfig() {
    Properties properties = new Properties();
    properties.put(StreamsConfig.APPLICATION_ID_CONFIG, "config-test");
    properties.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
    properties.put("security.protocol", "SASL_SSL");
    properties.put("sasl.mechanism", "PLAIN");
    properties.put("sasl.jaas.config", "jaas");
    properties.put(StreamsConfig.producerPrefix(ProducerConfig.MAX_REQUEST_SIZE_CONFIG), "2000000");
    return properties;
  }
}
