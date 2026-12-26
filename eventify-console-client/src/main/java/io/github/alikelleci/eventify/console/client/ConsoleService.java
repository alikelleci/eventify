package io.github.alikelleci.eventify.console.client;

import com.fasterxml.jackson.databind.util.RawValue;
import io.github.alikelleci.eventify.console.client.ConsoleViews.CommandEventsPage;
import io.github.alikelleci.eventify.console.client.ConsoleViews.CommandView;
import io.github.alikelleci.eventify.console.client.ConsoleViews.CommandsPage;
import io.github.alikelleci.eventify.console.client.ConsoleViews.EventDetail;
import io.github.alikelleci.eventify.console.client.ConsoleViews.EventsPage;
import io.github.alikelleci.eventify.console.client.ConsoleViews.Result;
import io.github.alikelleci.eventify.console.protocol.NodeStatus;
import io.github.alikelleci.eventify.console.protocol.Requests;
import io.github.alikelleci.eventify.console.client.transport.CancelSignal;
import io.github.alikelleci.eventify.core.aggregate.AggregateRepository;
import io.github.alikelleci.eventify.core.aggregate.AggregateState;
import io.github.alikelleci.eventify.core.aggregate.exception.EventReplayException;
import io.github.alikelleci.eventify.core.event.Event;
import io.github.alikelleci.eventify.core.plugin.PluginContext;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.errors.InvalidStateStoreException;

/**
 * Answers the console's queries about this node and the aggregates it owns. Reading and retrying commands is done by
 * {@link CommandHistory} and {@link CommandRetry}.
 */
@Slf4j
class ConsoleService {

  private final PluginContext eventify;
  private final StatusTracker statusTracker;
  private final Ownership ownership;
  private final AggregateHistory history;
  private final CommandHistory commandHistory;
  private final CommandRetry commandRetry;

  ConsoleService(PluginContext eventify, StatusTracker statusTracker) {
    this.eventify = eventify;
    this.statusTracker = statusTracker;
    this.ownership = new Ownership(eventify);
    this.history = new AggregateHistory(eventify.getObjectMapper());
    this.commandHistory = new CommandHistory(eventify);
    this.commandRetry = new CommandRetry(eventify);
  }

  /**
   * How this instance is doing: its Kafka Streams state, how long it has been in it, and whether it is restoring.
   * Everything is read from what Kafka Streams already keeps in memory: no calls to Kafka, and not on the stream threads.
   */
  Result<NodeStatus> getStatus() {
    KafkaStreams streams = eventify.getKafkaStreams();
    if (streams == null) {
      return Result.unavailable("Eventify is not started.");
    }

    return Result.ok(new NodeStatus(streams.state().name(), statusTracker.stateForMs(), statusTracker.restoring()));
  }

  void close() {
    commandRetry.close();
  }

  /** @see CommandRetry#retry */
  Result<Void> retryCommand(byte[] json) {
    return commandRetry.retry(json);
  }

  /** @see CommandHistory#read */
  Result<CommandsPage> getCommands(Requests.Commands request, CancelSignal cancel) {
    return commandHistory.read(request, cancel);
  }

  /** @see CommandHistory#readAt */
  Result<CommandView> getCommand(Requests.CommandAt request, CancelSignal cancel) {
    return commandHistory.readAt(request, cancel);
  }

  Result<CommandEventsPage> getEventsOfCommand(Requests.EventsOfCommand request) {
    String aggregateType = request.aggregateType();
    String aggregateId = request.aggregateId();
    Result<CommandEventsPage> routing = ownership.check(aggregateId);
    if (routing != null) return routing;

    try {
      return Result.ok(new CommandEventsPage(history.eventsOfCommand(repository(aggregateType), aggregateId, request.commandId())));
    } catch (InvalidStateStoreException e) {
      log.debug("Cannot load events for command, event store not ready: commandId={}, aggregateType={}, aggregateId={}", request.commandId(), aggregateType, aggregateId);
      return Result.unavailable("Event store not ready.");
    } catch (SerializationException e) {
      // A stored event can't be read anymore: the application refuses the aggregate's commands for the same reason.
      log.warn("Cannot answer, a stored event can't be read: aggregateType={}, aggregateId={}, reason={}", aggregateType, aggregateId, rootCauseMessage(e));
      return Result.unreadable("A stored event can't be read: " + rootCauseMessage(e));
    } catch (Exception e) {
      log.error("Failed to load events for command: commandId={}, aggregateType={}, aggregateId={}", request.commandId(), aggregateType, aggregateId, e);
      return Result.unavailable("Unexpected error.");
    }
  }

  Result<EventsPage> getEvents(Requests.Events request) {
    String aggregateType = request.aggregateType();
    String aggregateId = request.aggregateId();
    Result<EventsPage> routing = ownership.check(aggregateId);
    if (routing != null) {
      return routing;
    }

    try {
      return Result.ok(history.events(repository(aggregateType), aggregateId, request.cursor(), request.limit()));
    } catch (InvalidStateStoreException e) {
      log.debug("Cannot load events, event store not ready: aggregateType={}, aggregateId={}", aggregateType, aggregateId);
      return Result.unavailable("Event store not ready.");
    } catch (SerializationException e) {
      // A stored event can't be read anymore: the application refuses the aggregate's commands for the same reason.
      log.warn("Cannot answer, a stored event can't be read: aggregateType={}, aggregateId={}, reason={}", aggregateType, aggregateId, rootCauseMessage(e));
      return Result.unreadable("A stored event can't be read: " + rootCauseMessage(e));
    } catch (Exception e) {
      log.error("Failed to load events: aggregateType={}, aggregateId={}", aggregateType, aggregateId, e);
      return Result.unavailable("Unexpected error.");
    }
  }

  Result<EventDetail> getEventDetail(Requests.EventDetail request) {
    String aggregateType = request.aggregateType();
    String aggregateId = request.aggregateId();
    Result<EventDetail> routing = ownership.check(aggregateId);
    if (routing != null) {
      return routing;
    }

    try {
      EventDetail detail = history.eventDetail(repository(aggregateType), aggregateId, request.sequence());
      if (detail == null) {
        return ownership.notFound(aggregateId);
      }
      return Result.ok(detail);
    } catch (InvalidStateStoreException e) {
      log.debug("Cannot load event details, event store not ready: aggregateType={}, aggregateId={}, sequence={}", aggregateType, aggregateId, request.sequence());
      return Result.unavailable("Event store not ready.");
    } catch (SerializationException e) {
      // A stored event can't be read anymore: the application refuses the aggregate's commands for the same reason.
      log.warn("Cannot answer, a stored event can't be read: aggregateType={}, aggregateId={}, reason={}", aggregateType, aggregateId, rootCauseMessage(e));
      return Result.unreadable("A stored event can't be read: " + rootCauseMessage(e));
    } catch (EventReplayException e) {
      // The stored events can't be replayed: the application refuses the aggregate's commands for the same reason.
      log.warn("Cannot load event details, aggregate replay failed: aggregateType={}, aggregateId={}, sequence={}, reason={}", aggregateType, aggregateId, request.sequence(), e.getMessage());
      return Result.unreadable(e.getMessage());
    } catch (Exception e) {
      log.error("Failed to load event details: aggregateType={}, aggregateId={}, sequence={}", aggregateType, aggregateId, request.sequence(), e);
      return Result.unavailable("Unexpected error.");
    }
  }

  /** The {@link AggregateState} as JSON, see {@link AggregateHistory}. */
  Result<RawValue> getState(Requests.State request) {
    String aggregateType = request.aggregateType();
    String aggregateId = request.aggregateId();
    Result<RawValue> routing = ownership.check(aggregateId);
    if (routing != null) {
      return routing;
    }

    try {
      RawValue state = history.stateAt(repository(aggregateType), aggregateId, request.sequence());
      if (state == null) {
        return ownership.notFound(aggregateId);
      }
      return Result.ok(state);
    } catch (InvalidStateStoreException e) {
      log.debug("Cannot load aggregate state, event store not ready: aggregateType={}, aggregateId={}, sequence={}", aggregateType, aggregateId, request.sequence() == null ? "latest" : request.sequence());
      return Result.unavailable("Event store not ready.");
    } catch (SerializationException e) {
      // A stored event can't be read anymore: the application refuses the aggregate's commands for the same reason.
      log.warn("Cannot answer, a stored event can't be read: aggregateType={}, aggregateId={}, reason={}", aggregateType, aggregateId, rootCauseMessage(e));
      return Result.unreadable("A stored event can't be read: " + rootCauseMessage(e));
    } catch (EventReplayException e) {
      // The stored events can't be replayed: the application refuses the aggregate's commands for the same reason.
      log.warn("Cannot load aggregate state, aggregate replay failed: aggregateType={}, aggregateId={}, sequence={}, reason={}", aggregateType, aggregateId, request.sequence() == null ? "latest" : request.sequence(), e.getMessage());
      return Result.unreadable(e.getMessage());
    } catch (Exception e) {
      log.error("Failed to load aggregate state: aggregateType={}, aggregateId={}, sequence={}", aggregateType, aggregateId, request.sequence() == null ? "latest" : request.sequence(), e);
      return Result.unavailable("Unexpected error.");
    }
  }

  private static String rootCauseMessage(Throwable e) {
    Throwable cause = e;
    while (cause.getCause() != null && cause.getCause() != cause) {
      cause = cause.getCause();
    }
    return cause.getMessage();
  }

  /** The name is one this instance handles: {@link ConsoleRequestHandler} refuses the request otherwise. */
  private AggregateRepository repository(String aggregateType) {
    return eventify.getAggregateRepository(aggregateType);
  }

}
