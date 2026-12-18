# VyshMarket - Homework 4 submission

VyshMarket is a small C#/.NET 10 marketplace backend. It has an API Gateway,
Orders Service, Payments Service, separate PostgreSQL databases, and Kafka.
Creating an order returns immediately with status `NEW`; payment is completed
asynchronously and the order later becomes `FINISHED` or `CANCELLED`.

## Run the project

Open a terminal in this folder and start Docker Desktop. Then run:

```bash
docker compose up --build
```

Wait for Kafka, both databases, and the services to start. The API Gateway is
available at `http://localhost:8080`. The service APIs are also exposed locally
on ports `8081` (Orders) and `8082` (Payments) for debugging. Docker volumes keep
the databases after a container restart.

Import `postman/VyshMarket.postman_collection.json` into Postman. Set `userId` to
a new GUID, then run **Create account**, **Top up account**, **Get balance**, and
**Create order**. The collection saves the new order ID. Repeat **Get order
status** until the status is `FINISHED` or `CANCELLED`.

## API through the Gateway

Every user operation includes `user_id` as a route or request field.

| Method | Route | Request / result |
| --- | --- | --- |
| `POST` | `/api/accounts` | JSON `{ "user_id": "..." }`; creates one account with zero balance |
| `POST` | `/api/accounts/{userId}/top-ups` | JSON `{ "user_id": "...", "amount": 100.00 }`; adds funds |
| `GET` | `/api/accounts/{userId}/balance` | Returns the current balance |
| `POST` | `/api/orders` | JSON `{ "user_id": "...", "amount": 50.00, "description": "..." }`; returns `202 Accepted` and a `NEW` order |
| `GET` | `/api/users/{userId}/orders` | Lists this user's orders |
| `GET` | `/api/users/{userId}/orders/{orderId}` | Reads one order and its payment status |

`GET /health` checks the Gateway. The backend services also have their own
`/health` routes.

## Service responsibilities and order flow

- **API Gateway** routes client requests to the right service. It does not own
  orders, account balances, or message processing.
- **Orders Service** owns orders and its database. It creates a `NEW` order and
  an Outbox message in the same PostgreSQL transaction.
- **Payments Service** owns accounts, balances, payments, its Inbox, and its
  result Outbox. It does not read or write the Orders database.
- **Kafka** carries payment requests and payment results. Each topic has three
  partitions; the order ID is the message key so messages for one order stay in
  order.

The asynchronous flow is:

1. The client asks the Gateway to create an order.
2. The Gateway routes the request to Orders Service.
3. Orders Service saves the `NEW` order and payment-request Outbox row together,
   then returns `202 Accepted`.
4. The Orders Outbox worker publishes the request to Kafka and marks it as sent.
5. Payments Service consumes the request, saves its Inbox record, changes the
   account balance at most once, saves the payment and a result Outbox row in one
   database transaction, then commits the Kafka offset.
6. The Payments Outbox worker publishes the result.
7. Orders Service saves the result in its Inbox and changes the order to
   `FINISHED` or `CANCELLED` in one transaction, then commits the Kafka offset.
8. The client polls the Gateway for the latest order status.

## Fault tolerance and delivery guarantees

Kafka consumers use manual offset commits. Each consumer commits an offset only
after its database transaction succeeds. Kafka delivery is at least once, so a
message can be delivered again after a crash or rebalance.

| Failure scenario | What this implementation does |
| --- | --- |
| Orders Service stops after saving an order and its Outbox row, before publishing | Both rows are already committed together. After the service restarts, the publisher finds the unsent row on its next polling tick and tries to publish it. |
| Kafka is unavailable while an Outbox message is being published | The publisher logs the error and stops the current batch. The row stays unsent and is tried again on the next one-second polling tick. This is a fixed retry interval, without exponential backoff or a dead-letter topic. |
| Payments Service fails before its database transaction commits | PostgreSQL rolls back the Inbox row, debit, payment, and result Outbox together. The consumer does not commit the Kafka offset, so the request can be delivered again. |
| Payments commits its database transaction, then crashes before committing the Kafka offset | Kafka can deliver the request again. The Inbox message ID prevents the same message from debiting twice. If a republished request has a new message ID but the same order ID, the unique payment order ID and existing-payment lookup reuse the saved outcome without another debit. |
| Orders commits a payment result, then crashes before committing its Kafka offset | Kafka can deliver the result again. The Orders Inbox recognizes the same message ID. A result with a different message ID also cannot change an order that is already `FINISHED` or `CANCELLED`. |
| A consumer loses its partition during a rebalance | Work already committed to the database may be delivered again if its offset was not committed. The Inbox and unique payment order ID make those repeated business effects safe. |
| A malformed message or Kafka consume error reaches a consumer | The consumer logs a critical error and stops without committing that offset. Docker restarts the service, so the same bad message can be read again. This homework version has no poison-message quarantine or dead-letter handling. |

The Outbox row and business change are saved in one local database transaction.
If Kafka accepts a message but the publisher crashes before marking the row as
published, the publisher may send it again. That duplicate is expected and is
handled by the consumer rules above.

Payments uses two separate protections: the Inbox primary key deduplicates the
same message ID, while the unique order ID in the Payments table prevents an
order from being charged twice even if a repeated request has a new message ID.
The Inbox row, debit, payment result, and result Outbox are saved in one local
transaction. Orders also stores its Inbox row and final status update in one
transaction. Together these provide effectively-once business effects over
at-least-once Kafka delivery.

The Outbox publisher checks for unsent rows every second. A publish failure is
logged and retried on a later polling tick; there is no exponential backoff.
Consumers commit offsets after successful database work. An unhandled consume
or deserialization error stops the consumer service and leaves the offset
uncommitted. There is no dead-letter topic in this course-project version.

Messages use the order ID as the Kafka key. Kafka sends messages with the same
key to the same partition, preserving their partition order. A rebalance can
still cause redelivery, so ordering does not replace Inbox deduplication.

Balance top-ups and order debits use a single conditional SQL `UPDATE` against the
account row. PostgreSQL serializes updates to that row, so parallel operations
cannot overwrite one another. A debit succeeds only when the balance is at least
the order amount. A missing account or low balance produces a failed payment and
a `CANCELLED` order; no money is subtracted.

## Database setup limitation

The services use `EnsureCreatedAsync` to create the initial schema. It does not
apply schema changes to an existing database. Docker volumes preserve data across
container restarts, so after changing the schema during development, use a fresh
disposable database volume or add a migration strategy. This setup is for the
fixed homework schema, not production schema evolution.

## AI assistance

AI assistance was used to map the requirements to the service design and review transaction/message flows. 
