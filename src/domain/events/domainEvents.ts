// domain/events/DomainEvent.ts
export interface DomainEvent<T = any> {
  eventId: string; // set by the backend publisher; used for idempotency
  type: string; // e.g. "user.created"
  payload: T; // event-specific data
  routingKey: string; // RabbitMQ routing key
  timestamp: Date; // optional, for auditing
  expiresAt?: string; // ISO; delivery workers drop the message after this
}
