/** The events one command produced, oldest first. */
export interface CommandEventsPage {
  events: EventMessage[];
}

export interface CommandMessage {
  id: string;
  timestamp: string;
  type: string;
  /** As JSON text. Missing in the list when it is large: payloadAt then says where to read the whole command. */
  payload?: string;
  payloadAt?: { topic: string; partition: number; offset: number };
  metadata: Record<string, string>;
  aggregateId: string;
  /** How its handling ended. */
  result?: 'success' | 'failure';
  /** Why it failed; only on a failure. */
  cause?: string;
}

export interface CommandsPage {
  commands: CommandMessage[];
  /** How many days back the commands were read; older ones are not in the page. Missing from older console clients. */
  lookbackDays?: number;
  /** Whether more commands were found than the page holds: the oldest ones are left out. */
  truncated?: boolean;
}

/** An event without its payload, as in the lists: EventDetail has it. */
export interface EventMessage {
  /** The aggregate this event belongs to, e.g. "order". */
  aggregateType: string;
  id: string;
  timestamp: string;
  type: string;
  metadata: Record<string, string>;
  aggregateId: string;
  revision: number;
  /** Its position in its aggregate: 1 for the first event, then one more for each next one. */
  sequence: number;
}

export interface EventsPage {
  events: EventMessage[];
  /** The sequence the next page starts at; null on the last page. */
  nextCursor: number | null;
}

export interface AggregateState {
  timestamp: string;
  type: string;
  /** As JSON text. */
  payload: string;
  metadata: Record<string, string>;
  aggregateId: string;
  /** The sequence of the last event applied to it. */
  version: number;
}

export interface EventDetail {
  /** The payload is JSON text. */
  event: EventMessage & { payload: string };
  state: AggregateState | null;
  previousState: AggregateState | null;
  /** False when the state after the event can't be rebuilt: the events before it were deleted at a snapshot. */
  stateKnown: boolean;
  /** False when the state before the event can't be rebuilt, for the same reason. A known null state is no state. */
  previousStateKnown: boolean;
}
