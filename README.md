# Execution POC

Paul Scruby 2026-12-14 **Strictly Confidential**

This is a proof-of-concept repository to define the potential interfaces for trade execution within
a trading firm. The purpose of this project is to define the initial messages between trading
services before the services themselves are built. Services written in Python, C++, TypeScript and
Java can exchange these messages over NATS JetStream, encoded as BSON.

### Why the interface is separated from the implementation

The messages are the contract between services. They are defined on their own, independent of
any service's implementation or programming language. This has several benefits:

- **Services can be built in parallel.** Once the messages are agreed, each team builds its
  service against the contract rather than against another team's code. A simple stand-in, such
  as the test EMS service in this project, can take the place of a service that doesn't exist yet.
- **Implementations can be replaced.** A simulated gateway can be swapped for a real exchange
  connection, or one tactic algorithm for another, without changing any of the services that talk
  to it.
- **Each service can use the best language for the job.** A Python GUI, a TypeScript web app and
  a Java service all exchange the same messages.
- **Changes are explicit.** Changing a message means changing the contract, with a new version
  number (see [Versioning](#versioning)), rather than a side effect of changing one service's code.

### Decoupling the services from the transport

By design the transport layer is decoupled from the services. An EMS or tactic service only
processes message records, such as `Send` and `OrderStatus`, as they arrive asynchronously. How
they arrived is not its concern.

This POC is designed to demonstrate a solution for **distributed** services, which connect on
different machines over NATS with sub-millisecond performance, using a proven technology that can
be deployed in the cloud.

However, a benefit of the transport decoupling is that the same components can be glued together in
other configurations if the needs of the business change, with minimal boilerplate and without
changing their interfaces. For example:

- **In-process.** To lower latency, market data, tactic and EMS can run in one process. An adapter
  passes each record directly to the next component's callback, and a background thread publishes it
  to NATS so other applications can observe it.
- **Simulation.** The same tactic can run against a simulated exchange, by passing a time-series of
  records to the components, with no change to its code.

### Open, language-agnostic standards

The interface is language-agnostic and built only on standard, proven technologies. Nothing in it
is proprietary:

- **Transport:** [NATS JetStream](https://nats.io), an open-source (Apache 2.0) messaging system,
  part of the Cloud Native Computing Foundation. Official clients exist for Python, TypeScript,
  Java, Go, C#, Rust, C and more.
- **Encoding:** [BSON](https://bsonspec.org), an open, documented binary format with mature
  libraries in every major language.
- **Message layout:** plain dot-separated keys, and payloads made of standard BSON types: exact
  decimals for prices and sizes, 64-bit nanosecond timestamps, integers, strings and booleans.

Any component can therefore integrate with these services using industry-standard tools and
frameworks. Examples are `nats-py` and PyMongo's `bson` for Python, `nats.js` and `bson` for
TypeScript, and the `nats` command-line tool for operations. No vendor SDK or custom code
generator is needed.

In this proof of concept, the Java records are the specification for the interface. Each service
has two files, one for the messages it receives and one for the messages it sends:

| Service | Requests (in) | Responses (out) |
|---|---|---|
| EMS | [ems/messages/Requests.java](src/main/java/com/example/ems/messages/Requests.java) | [ems/messages/Responses.java](src/main/java/com/example/ems/messages/Responses.java) |
| Tactic | [tactic/messages/Requests.java](src/main/java/com/example/tactic/messages/Requests.java) | [tactic/messages/Responses.java](src/main/java/com/example/tactic/messages/Responses.java) |

Every message has a `key()` and a `serialize()`, and each file has one `deserialize(key, payload)`.
A service in another language implements the same keys and the same BSON fields.

### Versioning

Every message carries a `version` number as the first field of its payload. All messages are
version 1 today. When a message needs to change, its new layout gets the next version number, and
readers keep decoding the older versions alongside the new one.

Because of this, services don't all have to be upgraded at the same time:

1. Upgrade the services that **read** a message, so they understand both the old and new version.
2. Then upgrade the services that **write** it, one at a time, to send the new version.

Every service keeps running throughout. A real-time system can therefore be upgraded without a
long maintenance window, even though other services depend on it. Older messages still stored in
the buckets also stay readable.

## 1. The EMS interface

An EMS (execution management service) is an order flow manager, and a container of
different gateways that communicate with exchanges via their native APIs, or with an internal
matching engine to net incoming orders. The EMS is asynchronous, so clients never block waiting
for an answer to their order requests.

A deployment can be scaled horizontally or across regions to run several EMS services side by
side, as microservices connected by NATS: for example, one per exchange, or one per group of
accounts. Each one handles its own part of the key space (see
[Scaling across several servers](#scaling-across-several-servers)). Clients don't need to know
which EMS service handles their orders: they only write to and read from the buckets.

By design, an EMS service knows nothing about positions in a portfolio. It only knows about
individual orders, and whether they have been filled.

An EMS service is also stateless: the state of every order lives in NATS, not in the service (see
[Stateless services](#stateless-services-the-state-lives-in-nats)).

### Requests (client to EMS service)

Key: `{gateway}.{account}.{symbol}.{event}.{parentOrderId}.{orderId}`

| Event | Record | Purpose |
|---|---|---|
| `send` | `Send` | Place a new order: price (none for MARKET), size, time in force, flags |
| `replace` | `Replace` | Replace an open order (`oldId`) with a new one (`newId`) at a new price and size |
| `cancel` | `Cancel` | Cancel an open order |

The client generates the order id, for example a UUID. The client therefore knows the id before
it sends the order, and can find every event for that order by id. A retry reuses the same id, so
the EMS service can recognise it as a duplicate.

A request from a tactic service carries the `parentOrderId` of the parent order it belongs to.
The EMS service doesn't use it: it copies it into the keys of the order's `OrderStatus` and
`Match`es, so a tactic service can find all of a parent order's child orders and fills, for
example after a restart. Orders sent directly by a client, not by a tactic service, use `none`.

Prices and sizes are exact decimals (BSON `Decimal128`, Java `BigDecimal`), not floating-point
numbers. A price such as 0.1 is sent exactly as written, so there is no ambiguous rounding to the
instrument's tick size, and every service agrees on whether two prices are equal. A valid price
can also be zero or negative on some instruments, for example synthetic calendar spreads. For
this reason, a `MARKET` order leaves its price out of the message, rather than sending zero.

Sizes are signed, and there is no separate side field. This keeps the arithmetic simple: a
position is the sum of the signed sizes of its fills, with no need to check a side first.

- In an order (`Send`, `Replace` and `OrderStatus`), a positive size is a bid (buy) and a
  negative size is an ask (sell).
- In a `Match`, a positive size is bought and a negative size is sold.

The time in force is one of:
- `MARKET`, `IOC` and `FOK`, which never rest in the book. `FOK` fills all of the order or none
  of it: if it can't fill completely, it is `CANCELLED` with the error `NOT_FILLED`.
- `GTC`, which may fill straight away and rest the remainder.
- `GTX` (post-only), which only ever rests in the book: if it would aggress, it is `CANCELLED`
  with the error `WOULD_AGGRESS`.

### Responses (EMS service to client)

| Key | Record | Meaning |
|---|---|---|
| `{gateway}.{account}.{symbol}.orderStatus.{parentOrderId}.{orderId}` | `OrderStatus` | The order's current state, with its price, size, tif and flags |
| `{gateway}.{account}.{symbol}.match.{parentOrderId}.{orderId}.{tradeId}` | `Match` | A fill: price, signed size (positive bought, negative sold), and `TAKER` or maker |
| `{gateway}.{account}.{symbol}.gatewayStatus` | `GatewayStatus` | Whether the gateway for this account and symbol is online |
| `{gateway}.{account}.{symbol}.quota` | `Quota` | The current request limit for this account and symbol |

Each order has one `OrderStatus` key, which the EMS service overwrites as the order moves from
state to state, so its latest value is always the order's current state. Each fill has its own
`Match` key, ending in its trade id, so fills are never overwritten. The earlier states of an
order can also be kept (see [Key history](#key-history)).

An `OrderStatus` carries the exchange's timestamp (`exchTime`) and order id (`exchId`) when the
exchange provides them, and an `ErrorCode` when something failed.

### Order lifecycle

```
PENDING ──► ACK ──► FILLED
   │         ├────► CANCEL_PENDING ───► CANCELLED, or CANCEL_FAILED (still live)
   │         └────► REPLACE_PENDING ──► REPLACED, or REPLACE_FAILED (still live)
   └──► REJECTED
```

| State | Meaning |
|---|---|
| `PENDING` | Received by the EMS service, not yet acknowledged by the exchange |
| `ACK` | Accepted and live on the exchange, possibly partially filled |
| `CANCEL_PENDING` | A cancel has been sent to the exchange |
| `REPLACE_PENDING` | A replace has been sent to the exchange |
| `CANCEL_FAILED` | A cancel failed; the order is still live |
| `REPLACE_FAILED` | A replace failed; the order is still live |
| `REJECTED` | **Final.** The order could not be created on the exchange |
| `CANCELLED` | **Final.** Cancelled by the client, or by the exchange: an IOC miss, an FOK miss (`NOT_FILLED`) or a GTX that would aggress (`WOULD_AGGRESS`) |
| `REPLACED` | **Final.** Replaced by the client with a new order |
| `FILLED` | **Final.** Completely filled |

- **An order is open until it reaches a final state:** `REJECTED`, `CANCELLED`, `REPLACED` or
  `FILLED`. A final state is never overwritten.
- **A cancel that races with a fill** produces no new status. The order's `FILLED` state already
  tells the client that its cancel was too late.
- **A cancel for an unknown order id** gets `CANCEL_FAILED` with `ORDER_NOT_FOUND`, and no price,
  size or tif.
- **A `Replace`** either succeeds, with the old order `REPLACED` and the new one `ACK`, or fails,
  with the old order `REPLACE_FAILED` and the new one `REJECTED`, leaving the old order live.
- **A pending replace carries less risk than a pending cancel**, which is why they are separate
  states. While a replace is pending, only one of the old and new orders can be live, so they
  can't both fill. If a client instead sends a cancel and a separate new order, the cancel can
  fail or arrive too late, and both orders can fill.

Every new order request has its own unique, client-generated order id: each `Send`, and the new
order of each `Replace` (`newId`). Every response refers to the order id of the request it
answers.

A `Replace` is an atomic cancel-and-replace. The old order is replaced by the new one in a single
step, so there is never a moment with both orders live, or with neither. Gateways usually
implement it as an order *amend*, which keeps the same exchange order id. As a result, two or more
EMS order ids (the original `Send` and each `Replace` after it) can map to one exchange order id
(`exchId`).

This is a deliberate design decision. Because each request has its own id, every request has its
own `OrderStatus` and `Match`es. The latency and slippage of each individual request can then be
measured accurately.

## 2. The tactic interface

A **tactic** is a trading algorithm, and a **tactic service** runs tactics to fill **parent
orders**. Each parent order, identified by its `parentOrderId`, has a **trade plan** from the
client, saying where its position should go: for example, from 0 to 100 by 17:00, with at most 5
open at once. The tactic service then sends as many child orders to an EMS service as it needs to
get there. It tracks the parent order's resulting position from the fills.

Like EMS services, several tactic services can run side by side, each handling its own part of
the key space. Tactic services are stateless too: every parent order and its position live in NATS
(see [Stateless services](#stateless-services-the-state-lives-in-nats)).

Each parent order has its own position, managed by the tactic service working it. Because
positions are tracked per parent order, several parent orders can trade in the same account at the
same time.

```
Client ──Update──► Tactic service ──Send/Replace/Cancel──► EMS service ──► exchange
Client ◄──Status── Tactic service ◄──OrderStatus/Match──── EMS service
```

### Requests (client to tactic service)

Key: `{gateway}.{account}.{symbol}.update.{parentOrderId}`

`Update` creates or changes a parent order. It names:
- the starting and target position (`beginPos` and `endPos`),
- an optional target end time,
- the maximum open order size,
- the trading windows for new orders and cancels,
- the EMS order flags to pass on to the child orders.

A new `Update` for the same key replaces the previous one. A `maxOpenSize` of zero cancels the
parent order, and then `beginPos` and `endPos` don't need to be sent.

### Where the position starts

- **A new parent order.** If no parent order exists yet for the `parentOrderId` when the first
  `Update` is sent, its `beginPos` sets the parent order's `currentPos`.
- **An existing parent order.** An `Update` to an existing parent order does not update the
  `currentPos`: only fills do. If a `parentOrderId` already exists, a client can get the parent
  order's last position, from its latest `Status` in `tactic-responses`, even after a restart.
- Subsequent updates to `beginPos` check that the update is consistent with current position
  preventing a race condition or a typo from over trading. If the update's trade plan, from
  `beginPos` to `endPos`, no longer contains the `currentPos`, the tactic service stops trading
  the parent order:

  ```
  stop_trading = (currentPos - beginPos) * (endPos - currentPos) < 0
  ```

### How the tactic trades: the two windows

The tactic parameters can be extended in future versions of `Update`. The initial execution
works by maintaining two price windows around a **fair price**:

- **The fair price** is updated continuously, from the instrument's own trades, or from trades in
  other highly correlated instruments, adjusted by their beta.
- **The window widths** (`newWin` and `cancelWin`) are given in units of the average bid/ask
  spread, an exponentially weighted moving average (EWMA). The windows therefore widen and narrow
  as the market's spread changes.
- **`newWin` controls where new orders go.** The tactic may place asks only at or above the
  window's top edge, and bids only at or below its bottom edge.
- **`cancelWin` controls when orders are pulled.** If the fair price moves so that an open order
  falls inside the cancel window, the tactic cancels it, so that it isn't picked off by
  better-informed traders.

The window widths let the user trade off speed against cost when filling the parent order.
`maxOpenSize` caps how much of the parent order is resting in the market at any one time.

### Market data dependencies

A tactic service needs market data from each gateway where it trades:

- **Level 1 quotes** (tick-by-tick best bid and ask), for the average spread that sets the window
  widths.
- **Trades**, for the fair price that anchors the windows' locations, including trades in any
  correlated instruments that the fair price is based on.

Ideally, this market data is published to NATS JetStream streams that each tactic service can
subscribe to. If another market data service already exists, and adding NATS support to it is
not straightforward, the best solution is a temporary wrapper feed service that subscribes to the
current market data API, and republishes the data to a NATS stream.

The format of the market data on these NATS streams can be specified in the same way as the
interfaces above, but this is currently outside the scope of this proof of concept.

The tactic service also needs static data for each instrument it is asked to trade, for example
in a NATS KV bucket, including fields like:

- `tickSize`: the smallest price increment;
- `minSize`: the smallest order size;
- `minNotional`: optional smallest order value (price * size * `contractSize`), in the quote
  currency;
- `sizeStep`: the increment between valid order sizes;
- `contractSize`: the quantity of the underlying in one contract.

A couple of other market data tasks can eventually be added to enhance the performance of the
tactic execution:

- **A histogram of common order sizes**, observed in the market, to choose the sizes of the
  orders the tactic places, to help reduce pick-off.
- **A correlation matrix of the betas of related instruments**, to infer the fair price from their
  trades, so the trading windows in the tactic are more reactive.

### Responses (tactic service to client)

Key: `{gateway}.{account}.{symbol}.status.{parentOrderId}`

`Status` is the current state of a parent order: its settings, `currentPos` and the time of its last
fill. Each new `Status` overwrites the previous one, so a client reads it as a snapshot rather than
as a stream of events.

### Positions

Child orders are linked to their parent order by the `parentOrderId` in the EMS keys. Tactic
services, not EMS services, manage the positions of parent orders. However, a client can set the
initial position when they create a new parent order in order to sync with their portfolio if
they wish.

In addition to submitting parent orders by GUIs, the typical use case of a tactic service is for a
portfolio optimizer to periodically generate a trade plan that is sent to the tactic service. The
parent order is designed to be adjusted as the tactic service executes it, safely "moving the goal
posts" as it trades according to the changing needs of the client's model, because trading stops if
the current position is no longer between `beginPos` and `endPos`.

## 3. NATS

### How the messages are stored

Each direction of each interface is a NATS JetStream **key-value (KV) bucket**, written by only one
side of the interface. The message's `key()` is the KV key and its `serialize()` output is the
value.

| Bucket (example name) | Written by | Read by |
|---|---|---|
| `ems-requests` | clients and tactic services | EMS services |
| `ems-responses` | EMS services | clients, tactic services, GUIs |
| `tactic-requests` | clients and GUIs | tactic services |
| `tactic-responses` | tactic services | clients and GUIs |

Requests and responses are in separate buckets, so that only one side writes to each. An EMS
service can't create an order by mistake, because it never writes to `ems-requests`. A client can't
fake a fill, because it never writes to `ems-responses`. NATS permissions can enforce this (see
[Configuring NATS for different use cases](#configuring-nats-for-different-use-cases)).

A KV bucket keeps the latest value of every key. Each order has one status key and each trade has
its own key, so the bucket holds the current state of every order and every recent fill. Entries
expire after the bucket's configured TTL, which is 1 day in the test apps. In production, each
bucket can be configured with its own TTL, size limits and history, and stored in memory or on
disk.

#### Key history

A bucket can also keep up to the last 64 values of each key, not just the latest one. This is
the bucket's history setting. The test apps use the default, which keeps only the latest value.

With history enabled on `ems-responses`, each `OrderStatus` update is kept, so the last 64 states
of an individual order can be queried chronologically: a watch or listing that includes history
returns them in the order they were written. Each `Match` already has its own key, so every fill
is kept whatever the history setting is.

### Stateless services: the state lives in NATS

**EMS services and tactic services are stateless.** They keep no database, files or other durable
state of their own. The state of the system lives in the NATS buckets:

- the requests that have been made (`ems-requests` and `tactic-requests`);
- the current state of every order, every fill and every parent order (`ems-responses` and
  `tactic-responses`).

A service only holds a working copy of this in memory, which it can rebuild from the buckets at
any time. This design choice is what makes the system easy to recover, resilient and scalable:

- **Recovery.** A service that crashes or is restarted loses nothing. It rebuilds its working copy
  by reading the buckets (see the restart sections below), then carries on. There is no local
  database to back up, restore or repair.
- **Resilience.** NATS replicates each bucket across several servers, so the state survives the
  loss of a machine. Because no service owns state on its own disk, a failed service can be
  restarted on any other machine, and pick up where the old one left off.
- **Scalability.** Adding capacity means starting more service instances, each handling its own
  part of the key space (see [Scaling across several servers](#scaling-across-several-servers)).
  There is no shared database to become a bottleneck, and any number of clients and GUIs can read
  the same state at the same time.
- **Simple operations.** Services can be deployed as plain containers, with no persistent storage,
  and upgraded one at a time with rolling restarts (see [Versioning](#versioning)).
- **One version of the truth.** Services, clients, GUIs and operators all read the same buckets,
  so everyone sees exactly the same orders, fills and positions.

### Querying

The `.` in keys separates tokens. A filter can use `*` for exactly one token and `>` for one or
more trailing tokens. JetStream indexes keys, so a filtered read only touches the matching
entries. Some examples on `ems-responses`:

| Query | Filter |
|---|---|
| Everything for an account | `test_gateway.test_account.>` |
| Everything for one symbol | `test_gateway.test_account.EXAMPLEG7.>` |
| Recent trades for an account | `test_gateway.test_account.*.match.>` |
| Status of every order for an account | `test_gateway.test_account.*.orderStatus.>` |
| Status of one order | `test_gateway.test_account.EXAMPLEG7.orderStatus.*.{orderId}` |
| Fills of one order | `test_gateway.test_account.EXAMPLEG7.match.*.{orderId}.*` |
| Status of every child order of a parent order | `test_gateway.test_account.*.orderStatus.{parentOrderId}.>` |
| Fills of a parent order | `test_gateway.test_account.*.match.{parentOrderId}.>` |
| Gateway status for all accounts and symbols | `test_gateway.*.*.gatewayStatus` |

And on the tactic buckets:

| Query | Bucket | Filter |
|---|---|---|
| All current parent orders for an account | `tactic-requests` | `test_gateway.test_account.>` |
| Status of all parent orders for an account | `tactic-responses` | `test_gateway.test_account.>` |
| One parent order across all symbols | `tactic-responses` | `test_gateway.test_account.*.*.{parentOrderId}` |

A **watch** on a filter first delivers the current value of every matching key, then signals that
it has caught up, then delivers live changes. One watch therefore gives both a snapshot and a live
feed, with no gap or race between the two.

**Open orders** are the orders whose `OrderStatus` is not in a final state. A client builds the set
by watching `*.orderStatus.>` for its account: it adds an order on `ACK`, and removes it on
`REJECTED`, `CANCELLED`, `REPLACED` or `FILLED`. `TestEMSClient` does exactly this.

**Trade history** is a watch or a key listing on `*.match.>` for the account. For history older
than the bucket TTL, a separate service can copy matches into a database or an S3 bucket for
long-term storage.

### Integrating a GUI such as Streamlit

A Python GUI is just another client of the same buckets. It uses `nats-py` for NATS and the
`bson` package (from PyMongo) for the payloads.

- **Sending orders.** A form builds the same key and BSON payload as `Send`, and puts it into
  `ems-requests`. A parent order is an `Update` put into `tactic-requests`.
- **Open orders.** A watch on the account's `ems-responses` keeps the open-order set, as described
  above.
- **Trade history.** A watch on `*.match.>` lists the recent trades, newest last.
- **Tactic dashboard.** A watch on `tactic-responses` shows each parent order's `currentPos` against
  its target.

Streamlit reruns the script on every interaction. Hold the NATS connection and the watch-built
state in a long-lived object (`st.cache_resource`), and refresh the page on a timer, rather than
reconnecting on each rerun.

A view-only dashboard can use NATS credentials that only allow reading the response buckets.

### Scaling across several servers

- **NATS itself.** NATS runs as a cluster, usually 3 or 5 servers. A bucket created with 3 replicas
  keeps working if a server is lost. Clients connect to any server in the cluster.
- **Splitting the work.** Services scale by splitting the key space. For example, one EMS service
  per gateway watches `{gateway}.>`, or one per gateway and account watches `{gateway}.{account}.>`.
  Each part of the key space must be assigned to exactly one EMS service, to avoid duplicating
  order requests.
- **Readers.** Any number of clients, GUIs and tactic services can watch the response buckets at
  the same time.

### Configuring NATS for different use cases

NATS is highly configurable. Storage and replication are set for each bucket, so one deployment can
mix several of these:

| Use case | Configuration |
|---|---|
| Speed over durability | Memory storage. With 3 replicas, a bucket survives the loss of one server, but not of the whole cluster. |
| Durability over speed | File storage, with 3 or 5 replicas in different availability zones. |
| Market data | Core NATS, without JetStream. Messages are not stored, so a subscriber that is offline misses them. This suits quotes, where only the latest one matters. |
| Small or low-cost machines | The server is a single small binary that runs on x86 and ARM, down to small edge devices. |
| Several regions | Leaf nodes: a local NATS server near each exchange or office, connected to a central cluster. |
| Access control | TLS, and permissions for each user on the keys they can read and write. |
| Web GUIs | WebSocket connections, so a browser can connect to NATS directly. |

**Durability.** The services are stateless, so the state of the system is only as safe as the
buckets. If every copy of a bucket is in memory and the whole cluster stops, that state is lost,
and open orders have to be recovered from the exchange. With file storage, NATS acknowledges a
write once most of the replicas have it, but by default it only forces the data to disk every 2
minutes. Setting `sync_interval: always` forces every write to disk before it is acknowledged,
which is slower.

**Low-cost cloud servers.** It doesn't take many resources to get started. For example, a NATS
cluster of three ARM-based AWS `c6g.large` instances (2 vCPUs and 4 GiB physical RAM extended using
lz4 zram) costs about €160 per month on demand in `eu-central-1` (excluding disks and network
traffic). These servers host only NATS, not the applications that use it. If lower latency or more
throughput is needed, the servers can be swapped one at a time for instance types with faster
networking, such as `C8gn`, or more memory, such as `R8g`, while the cluster keeps running.

**Access control.** Permissions can enforce which side writes to each bucket. A KV key is written
to the NATS subject `$KV.{bucket}.{key}`, so a client that is only allowed to publish to
`$KV.ems-requests.{gateway}.{account}.>` can send orders for its own account, but can't write to
another account or to `ems-responses`.

### Restarting an EMS service safely

Everything an EMS service needs to recover is in the two buckets:

1. **Rebuild open orders.** Replay `ems-responses` for the service's part of the key space. Orders
   whose `OrderStatus` is not in a final state are open.
2. **Reconcile with the exchange.** Ask the exchange for its open orders. Write a final
   `OrderStatus` for any order the exchange no longer has, and a `Match` for any fill that was
   missed while the service was down. Passing the client's order id through to the exchange (as
   its client order id) makes this matching straightforward. It also covers the case where the
   service sent an order but stopped before it wrote the `ACK`.
3. **Handle pending requests.** Replay `ems-requests`. Any request with no response yet arrived
   while the service was down. Send it, or reject it with `TIMED_OUT` if it is too old to act on.
4. **Report state.** Write `GatewayStatus(online=true)`, then watch for new requests.

On a planned shutdown, an EMS service stops taking requests and writes
`GatewayStatus(online=false)`, so clients know which gateways are offline. Clients can still send
orders while the service is offline: they wait in `ems-requests` and are picked up when it
restarts (step 3).

### Restarting a tactic service safely

1. Replay `tactic-requests`. The latest `Update` of each parent order is its current trade plan.
2. Replay `tactic-responses`. The latest `Status` of each parent order gives its last known
   position.
3. For each parent order, query `ems-responses` for `*.orderStatus.{parentOrderId}.>` and
   `*.match.{parentOrderId}.>`. This gives its open child orders and any fills since the last
   `Status`, so the position is brought up to date.
4. Write a fresh `Status` for each parent order and carry on trading.

### Restarting a client

A client keeps no state of its own that it can't rebuild.

- On start, it watches its account's keys in `ems-responses`, or in `tactic-responses` for a
  tactic client.
- The initial values give it the current open orders, the fills, the gateway status, and the status
  of each parent order.
- The same watch then carries on with live updates.
- A request the client sent just before it stopped is still in the requests bucket. Its responses
  arrive whether or not the client is running.

One limit applies: an order must reach a final state before the bucket TTL removes its
`OrderStatus`. Otherwise it drops out of the open-order set rebuilt on restart.

## Building and running

### Prerequisites

- JDK 21 or newer
- Maven 3.9 or newer
- `nats-server` (the NATS server) and `natscli` (the `nats` command), to run the sample applications

Any package manager will do. For example, with conda (conda-forge):

```
conda create -n trade-poc -c conda-forge openjdk=21 maven nats-server natscli
conda activate trade-poc
```

or with Homebrew on macOS:

```
brew install openjdk@21 maven nats-server
brew tap nats-io/nats-tools
brew install nats-io/nats-tools/nats
```

### Running the sample applications

`TestEMSServer` and `TestEMSClient` demonstrate how the EMS messages can use NATS as a transport
layer.

- `test_ems_server` is a test EMS service that simulates an exchange gateway. It watches the
  `ems-requests` KV bucket and writes order statuses and matches to `ems-responses`.
- `test_ems_client` sends a random send, replace or cancel request every second. It logs each
  request it sends (`->`) and each response it receives (`<-`).

For the purpose of these sample applications, their NATS URL, bucket names, gateway, account and
symbol are constants at the top of each file, rather than values read from config.

Run each of the following in its own terminal, from the project folder.

1. Start a local NATS server with JetStream enabled, storing its data under `target/`:

   ```
   nats-server -js -sd ./target/nats-data
   ```

2. Start the test EMS server. Start it before the client, because it creates the buckets:

   ```
   mvn -q compile exec:java@test_ems_server
   ```

3. Start the test client:

   ```
   mvn -q compile exec:java@test_ems_client
   ```

4. Watch the messages in a bucket. `watch_bson` is a generic tool that prints the keys that match
   a filter, with their BSON values as JSON: first the current values, then live changes. For
   example, to watch every order status:

   ```
   mvn -q compile exec:java@watch_bson -Dexec.args="ems-responses *.*.*.orderStatus.>"
   ```

   It's generic, so it doesn't know about the message classes. Enums and flags are printed as the
   numbers sent on the wire. It connects to `nats://localhost:4222`, unless another NATS URL is
   given with `--url`. Use `--help` to list the arguments.
