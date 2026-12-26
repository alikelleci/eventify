import { HttpInterceptorFn, HttpResponse } from '@angular/common/http';
import { of, delay } from 'rxjs';
import { AggregateState, CommandMessage, EventMessage } from '@eventify/ui/models';
import { AppEntry, AppNode } from '@eventify/ui/services/backend.service';
import { InstanceStatus } from '@eventify/ui/status';

/**
 * Example data for development: the history of an order, as commands with their outcome and the events they produced.
 * The state after each event is derived from the events, so every diff is consistent.
 *
 * Search any ID for a delivered order, or one of these for the other cases:
 * - "cancelled": an order that could not be shipped and was cancelled
 * - "rejected":  no events, only a rejected command
 * - "not-found": nothing at all (like the backend, an unknown aggregate is an empty list, not a 404)
 */
const CANCELLED_ID = 'cancelled';
const REJECTED_ID = 'rejected';
const NOT_FOUND_ID = 'not-found';

interface Step {
  command: string;
  minutesAgo: number;
  payload?: Record<string, unknown>;
  /** The cause. A failed command produces no events. */
  failure?: string;
  /** Resubmitted from the console after an earlier failure. */
  retried?: boolean;
  events?: { type: string; payload?: Record<string, unknown>; revision?: number }[];
}

const ITEMS = [
  { sku: 'CHAIR-OAK', name: 'Oak dining chair', quantity: 2, unitPrice: 64.95 },
  { sku: 'LAMP-BRASS', name: 'Brass table lamp', quantity: 1, unitPrice: 39.50 },
];
const TOTAL = 169.40;
const ADDRESS = { street: 'Keizersgracht 123', postalCode: '1015 CJ', city: 'Amsterdam', country: 'NL' };
const PLACE_ORDER: Step = {
  command: 'PlaceOrder',
  minutesAgo: 190,
  payload: { customerId: 'customer-42', items: ITEMS, shippingAddress: ADDRESS, currency: 'EUR' },
  // Payment is authorized while placing the order, so a valid order is confirmed right away: one command, two events.
  events: [
    { type: 'OrderPlaced', payload: { customerId: 'customer-42', items: ITEMS, total: TOTAL, currency: 'EUR', shippingAddress: ADDRESS } },
    { type: 'OrderConfirmed', payload: { paymentReference: 'PSP-7F3A-92K1' } },
  ],
};

const DELIVERED_ORDER: Step[] = [
  PLACE_ORDER,
  { command: 'ShipOrder', minutesAgo: 95, payload: { carrier: 'DHL' }, failure: 'Carrier DHL is temporarily unavailable (HTTP 503). Try again later.' },
  {
    command: 'ShipOrder', minutesAgo: 80, payload: { carrier: 'DHL' }, retried: true,
    // Revision 2: the event gained the tracking number in a later version of its schema.
    events: [{ type: 'OrderShipped', payload: { carrier: 'DHL', trackingNumber: 'JD014600003SE' }, revision: 2 }],
  },
  { command: 'DeliverOrder', minutesAgo: 12, payload: { signedBy: 'J. de Vries' }, events: [{ type: 'OrderDelivered', payload: { signedBy: 'J. de Vries' } }] },
  { command: 'CancelOrder', minutesAgo: 3, payload: { reason: 'CUSTOMER_REQUEST' }, failure: 'Order has already been delivered and can no longer be cancelled.' },
];

const CANCELLED_ORDER: Step[] = [
  PLACE_ORDER,
  { command: 'ShipOrder', minutesAgo: 140, payload: { carrier: 'DHL' }, failure: 'Item LAMP-BRASS is out of stock.' },
  { command: 'CancelOrder', minutesAgo: 125, payload: { reason: 'OUT_OF_STOCK' }, events: [{ type: 'OrderCancelled', payload: { reason: 'OUT_OF_STOCK' } }] },
];

const REJECTED_ORDER: Step[] = [
  { command: 'PlaceOrder', minutesAgo: 1, payload: { customerId: 'customer-17', items: ITEMS, shippingAddress: ADDRESS, currency: 'EUR' }, failure: 'Customer customer-17 is blocked and cannot place orders.' },
];

// Fixed at startup, so times and IDs stay the same between requests.
const NOW = Date.now();

interface History {
  commands: Wire<CommandMessage>[];               // newest first, like the backend
  events: Wire<EventMessage>[];                   // newest first
  states: Record<number, Wire<AggregateState>>;   // the order after each event, by its sequence
}

/** As the backend sends it: the payload as an object. The service makes it text. */
type Wire<T> = Omit<T, 'payload'> & { payload: Record<string, unknown> };

function buildHistory(aggregateType: string, orderId: string, steps: Step[]): History {
  let ids = 0;
  const fakeUuid = (n: number) => `${(0x5f0c2b1e + n * 0x1a2b3c).toString(16).slice(-8)}-7d4a-4c8e-9b3f-${String(n).padStart(12, '0')}`;
  // Fake UUIDs, like the backend's message IDs; distinct from the correlation IDs.
  const nextId = () => fakeUuid(1000 + ++ids);

  const commands: Wire<CommandMessage>[] = [];
  const events: Wire<EventMessage>[] = [];

  steps.forEach((step, index) => {
    const commandId = nextId();
    const time = NOW - step.minutesAgo * 60_000;
    // A retry names the command it retries: the last one of the same type before it.
    const retried = [...commands].reverse().find(command => command.type === step.command);
    // Each command has its own correlation ID; a retry keeps the one of the command it retries, as the console does.
    // A command's events name it as their cause, so a failed command never shows events.
    const correlationId = step.retried && retried ? retried.metadata['$correlationId'] : fakeUuid(index + 1);
    const metadata: Record<string, string> = step.retried && retried
      // Resubmitted from the console: marked like ConsoleService.retryCommand does.
      ? { '$correlationId': correlationId, '$retryOf': retried.id }
      : { '$correlationId': correlationId };

    commands.push({
      id: commandId,
      timestamp: new Date(time).toISOString(),
      type: step.command,
      aggregateId: orderId,
      payload: { '@class': `com.example.order.OrderCommand$${step.command}`, id: orderId, ...step.payload },
      metadata,
      ...(step.failure ? { result: 'failure' as const, cause: step.failure } : { result: 'success' as const }),
    });

    if (step.failure) return;
    (step.events ?? []).forEach((e, i) => events.push({
      id: nextId(),
      sequence: events.length + 1,
      // A few milliseconds after the command, and apart from each other, like events handled in one go.
      timestamp: new Date(time + (i + 1) * 4).toISOString(),
      type: e.type,
      aggregateId: orderId,
      revision: e.revision ?? 1,
      aggregateType,
      payload: { '@class': `com.example.order.OrderEvent$${e.type}`, id: orderId, ...e.payload },
      metadata: { '$correlationId': correlationId, '$causationId': commandId },
    }));
  });

  // The order after each event, applied oldest first.
  const states: Record<number, Wire<AggregateState>> = {};
  let order: Record<string, unknown> = {};
  events.forEach(e => {
    order = applyEvent(order, e);
    states[e.sequence] = {
      aggregateId: orderId, type: 'Order', version: e.sequence,
      timestamp: e.timestamp, metadata: { '$correlationId': e.metadata['$correlationId'] }, payload: order,
    };
  });

  const newestFirst = <T extends { timestamp: string }>(list: T[]) => [...list].sort((a, b) => b.timestamp.localeCompare(a.timestamp));
  return { commands: newestFirst(commands), events: newestFirst(events), states };
}

function applyEvent(order: Record<string, unknown>, event: Wire<EventMessage>): Record<string, unknown> {
  const p = event.payload;
  switch (event.type) {
    case 'OrderPlaced':
      return {
        '@class': 'com.example.order.Order', id: event.aggregateId, status: 'PLACED', customerId: p['customerId'],
        items: p['items'], total: p['total'], currency: p['currency'], shippingAddress: p['shippingAddress'], placedAt: event.timestamp,
      };
    case 'OrderConfirmed':
      return { ...order, status: 'CONFIRMED', paymentReference: p['paymentReference'], confirmedAt: event.timestamp };
    case 'OrderShipped':
      return { ...order, status: 'SHIPPED', carrier: p['carrier'], trackingNumber: p['trackingNumber'], shippedAt: event.timestamp };
    case 'OrderDelivered':
      return { ...order, status: 'DELIVERED', signedBy: p['signedBy'], deliveredAt: event.timestamp };
    case 'OrderCancelled':
      return { ...order, status: 'CANCELLED', cancellationReason: p['reason'], cancelledAt: event.timestamp };
    default:
      return order;
  }
}

const histories = new Map<string, History>();

function historyOf(aggregateType: string, aggregateId: string): History {
  const key = `${aggregateType}\u0000${aggregateId}`;
  if (!histories.has(key)) {
    const steps = aggregateId === NOT_FOUND_ID ? []
      : aggregateId === REJECTED_ID ? REJECTED_ORDER
      : aggregateId === CANCELLED_ID ? CANCELLED_ORDER
      : DELIVERED_ORDER;
    histories.set(key, buildHistory(aggregateType, aggregateId, steps));
  }
  return histories.get(key)!;
}

const respond = (body: unknown, ms: number) => of(new HttpResponse({ status: 200, body })).pipe(delay(ms));

/** Lists have events without their payload. */
const withoutPayload = ({ payload, ...event }: Wire<EventMessage>) => event;

/** As text, as the aggregate requests ask for it. */
const respondJson = (body: unknown, ms: number) => respond(JSON.stringify(body), ms);

/** An example application, without how its instances are doing: apps() adds that. */
type MockApp = { name: string; aggregateTypes: string[]; nodes: Omit<AppNode, 'status'>[] };

/** Two example applications, as connected to the console. The same example data answers for both. */
const APPS: MockApp[] = [
  { name: 'orders', aggregateTypes: ['order'], nodes: [
    { nodeId: 'orders.3f2a9c1e-7b4d-4c1a-9f0e-5d8a2b6c1e44:0', hostname: 'orders-5d8f7-x2k4q', version: '1.0.0', connectedAt: new Date(NOW - 3_600_000).toISOString() },
    { nodeId: 'orders.b81e44d2-1c3f-4e8a-a2b7-9d6c5e4f3a21:0', hostname: 'orders-5d8f7-p9m2z', version: '1.0.0', connectedAt: new Date(NOW - 3_500_000).toISOString() },
  ] },
  { name: 'payments', aggregateTypes: ['payment', 'refund'], nodes: [
    { nodeId: 'payments.7c1d2e3f-4a5b-4c6d-8e9f-0a1b2c3d4e5f:0', hostname: 'payments-7b9c6-k4j8w', version: '1.0.0', connectedAt: new Date(NOW - 7_200_000).toISOString() },
  ] },
];

/** The example applications with how each instance is doing, as /api/apps reports them. */
function apps(): AppEntry[] {
  const running: InstanceStatus = { state: 'RUNNING', stateForMs: 3_600_000, restoring: false };
  // Payments is rebalancing; the rest is running.
  const situations: Record<string, (InstanceStatus | null)[]> = {
    payments: [{ state: 'REBALANCING', stateForMs: 224_000, restoring: false }],
  };
  // By name, as the console sorts them.
  return [...APPS].sort((a, b) => a.name.localeCompare(b.name)).map(app => ({
    ...app,
    nodes: app.nodes.map((node, i) => {
      const situation = situations[app.name];
      return { ...node, status: situation && i < situation.length ? situation[i] : running };
    }),
  }));
}

export const mockInterceptor: HttpInterceptorFn = (req, next) => {
  if (req.url.endsWith('/api/apps')) return respond(apps(), 100);
  if (req.url.endsWith('/api/session')) return respond({ loginEnabled: false, user: null, appTokenRequired: false }, 50);
  // Retrying only sends the command to Kafka, so it's fast. The retried command itself isn't added to the example data.
  if (req.method === 'POST' && req.url.endsWith('/commands/retry')) return respond(null, 150);
  if (!req.url.includes('/api/apps/') || !req.url.includes('/aggregates/')) return next(req);

  const aggregate = req.url.match(/\/aggregates\/([^/?]+)\/([^/?]+)/);
  const aggregateType = decodeURIComponent(aggregate?.[1] ?? '');
  const aggregateId = decodeURIComponent(aggregate?.[2] ?? '');
  const { commands, events, states } = historyOf(aggregateType, aggregateId);

  const commandEventsMatch = req.url.match(/\/commands\/([^/?]+)\/events/);
  if (commandEventsMatch) {
    const commandId = decodeURIComponent(commandEventsMatch[1]);
    // Oldest first, like the real backend, which reads the event store in key order.
    return respondJson({ events: events.filter(e => e.metadata['$causationId'] === commandId).reverse().map(withoutPayload) }, 300);
  }

  if (req.url.includes('/commands')) {
    // Commands are polled from Kafka, which is always slower than reading the event store.
    return respondJson({ commands, lookbackDays: 7, truncated: false }, 2000);
  }

  if (req.url.includes('/events')) {
    const eventDetailMatch = req.url.match(/\/events\/([^?]+)/);
    if (eventDetailMatch) {
      const sequence = Number(eventDetailMatch[1]);
      const index = events.findIndex(e => e.sequence === sequence);
      if (index === -1) return of(new HttpResponse({ status: 404, body: 'Not Found' }));
      const detail = { event: events[index], state: states[sequence] ?? null, previousState: states[sequence - 1] ?? null, stateKnown: true, previousStateKnown: true };
      return respondJson(detail, 300);
    }

    return respondJson({ events: events.map(withoutPayload), nextCursor: null }, 400);
  }

  return next(req);
};
