# A webhook delivery system for payment merchant endpoints

A Go service that delivers payment webhooks to 1,142 merchant endpoints and keeps events for the same resource in order. Events come from PostgreSQL, and every delivery and attempt is stored there, so a crash loses nothing.

It was tested on one laptop against a simulated receiver with six merchant types, using replayed traffic. In 10-minute runs at 1,500 events/s, 99.6% of first attempts started within 2 s (p99 577 ms). At 3,000 events/s, all 1.8 million events were stored and delivered, nothing twice and nothing out of order, but the laptop ran out of CPU and the p99 rose to 7 s. A process killed mid-run finished every interrupted delivery after a restart, with nothing lost and nothing already delivered sent again.

There are two versions:

- **v1, in memory** (Oct 2026, tag [`v1.0`](../../tree/v1.0)): events arrive on a Go channel, and everything lives in memory. Runs 48–61.
- **v2, database-backed** (Dec 2026, this branch): events are rows in Postgres, and so is every delivery's state. Runs 62–104.

v2 keeps v1's delivery core (lanes, pacing, retries and resizing) and replaces how events get in and how results are kept.

## What I focused on

**Ordering per resource.** Events for the same resource reach each endpoint in the order they happened, through retries, lane resizes and restarts. Every run since run 48 has had 0 ordering violations, the 10-minute runs included (1.5 million checked pairs per run at 3,000/s).

**Limits are discovered, not registered.** I started with customers registering a rate and concurrency limit for each endpoint, but that relies on the customer to keep their endpoint at that pace. Now all endpoints start out the same and find a stable rate and concurrency on their own. When a receiver is the bottleneck, the system runs it at capacity without being told the limit: 0.393 of a possible 0.40 deliveries/s for the ERP connectors (98%), and 3,316 of a possible 3,333 deliveries/s for the fraud vendor (99.5%). What each endpoint learns is saved, so a restart doesn't start from scratch.

**One slow endpoint doesn't hold back the rest.** The ERP connectors take 5 s per request and allow 2 at a time, so their backlog takes many minutes to drain. Nobody else waits for them.

**Nothing is lost in a crash.** An event exists once its transaction commits. From then on, every delivery has a stored state and every attempt is stored. After a restart the dispatcher picks up where it stopped.

**Measure before changing anything.** Each run writes CSV logs, poll timings and, when needed, a CPU profile, goroutine dumps and Postgres statement timings. Every change was judged on a run, and the reports are in [docs/runs](docs/runs/README.md).

## Requirements

- events for the same resource are delivered in order
- handles 200 events/s on a normal day and 3,000 events/s on the busiest day, sustained for 10 minutes
- first attempt within 2 s at p99 (all merchant types except the ERP connectors)
- about 1,000+ endpoints
- every event is delivered at least once; duplicates are counted, not denied
- poor performance of one endpoint doesn't affect the rest
- survives the process being killed at any moment
- a fixed budget of database connections (20), however many lanes exist

It serves six types of merchant:

1. Merchant order backends
2. On-prem ERP connectors
3. Fraud scoring vendor
4. Internal analytics pipeline
5. Small merchants on shared hosting
6. Ops notifiers

## Assumptions

- the payments core writes each event into the database (v1: an internal channel); the database is the only way in
- rate and concurrency limits for endpoints are unknown at registration
- everything runs on one machine: Postgres 18, the dispatcher, the test receiver and the traffic generator (a 4-core, 8-thread, 15 W laptop)

## Results

### 10 minutes at the busiest-day mix (v2)

The same traffic replayed at three rates. 1,142 endpoints, about 2.2 deliveries per event.

| | 1,500 events/s (run 103) | 2,250 events/s (run 104) | 3,000 events/s (run 100) |
|---|---|---|---|
| Events · deliveries | 900,000 · ~2.0 M | 1,350,000 · ~3.0 M | 1,800,000 · ~4.0 M |
| Ingest | on schedule | on schedule | 7 s behind at minute 9 |
| First attempt p50 (excl. ERPs) | 28 ms | 43 ms | 3.10 s |
| First attempt p99 (excl. ERPs) | **577 ms** | 3.11 s (1.54 s from minute 2) | 6.97 s |
| Within 2 s | 99.6% | 97.5% (99.8% from minute 2) | 19.1% |
| Ordering violations · double successes | 0 · 0 | 0 · 0 | 0 · 0 |
| Dispatcher CPU | 1.12 cores | 1.49 cores | ~2.3 cores |
| Database time per event | 0.74 ms | 0.75 ms | 0.93 ms |

At 3,000/s the machine is full: Postgres used 2.84 cores, the dispatcher 1.70 and the receiver 0.86, and only 1.28 of 8 threads were idle (run 98). Up to about 2,250/s the latency target is met once start-up is over. At 3,000/s, throughput and correctness hold, but meeting the latency target needs roughly twice the headroom: Postgres and the receiver on other machines, or less CPU per event. See [run 104](docs/runs/run104/report.html).

### Killed mid-run (v2, run 66)

The normal-day trace (200 events/s). The process was killed with no warning at t+17.4 s and restarted 9.6 s later.

| | |
|---|---|
| Interrupted deliveries | 196 (138 never tried, 58 mid-retry) → 195 delivered, 1 parked after its sixth 500 |
| Events stored twice | 0 (the replayed ones are rejected by the primary key) |
| Recorded successes sent again | 0 |
| Ordering violations | 0 of 12,610 pairs, 2,643 of them across the restart |
| Retry history | carried over: attempt counts continue across both processes |

What it can't measure yet: a request in flight at the kill may have reached the receiver before its result was stored. It is sent again, and the receiver doesn't log what it accepts. At most 196 here.

<details>
<summary><b>v1 results (in memory, 100-second runs)</b></summary>

| | Normal day (run 60) | Busiest day (run 61) |
|---|---|---|
| Incoming rate | 200 events/s for 75 s | 3,000 events/s for 100 s |
| Events → deliveries | 15,000 → 33,522 | 300,000 → 666,302 |
| Delivered | 33,522 | 665,734 |
| Dead-lettered (all 6 attempts failed) | 0 | 30 (shared hosting, random 500s) |
| Refused at admission | 0 | 538: 483 fraud vendor during lane resizes in the first 6 s; 55 analytics |
| Ordering violations | 0 of 12,224 pairs | 0 of 243,227 pairs |
| p99 first attempt, all except ERPs | 0.88 s | 0.89 s (events after the first 6 s) |
| Lanes reached: analytics · fraud vendor | 40 · 80 | 500 · 500 |
| Goroutines (peak) | 9,545 | 14,053 |
| Memory (peak, Sys) | 270 MB | 589 MB |
| CPU while sending | 0.51 cores | 1.35 cores |

v1 was fast because nothing left memory, and that was also its weakness: a crash lost every queued event, and an event could be committed by the payments core but never reach the channel. v2 exists to fix that. v2 also has no admission refusal: an endpoint whose queue is full keeps its overflow in a bank (below) instead of turning events away.

</details>

## How it works

This section has three levels: the short version, then the vocabulary, then the full journey of an event with the code. Stop wherever you have enough.

### The short version

A **webhook** is an HTTP request a payment company sends to a merchant's server when something happens: "payment captured", "refund settled". The merchant registers a URL (an **endpoint**), and we POST each event to it.

That sounds simple until you add the real constraints:

1. **Order matters.** If "refund settled" arrives before "refund created", the merchant's system breaks. Events about the same thing (a payment, a refund: a **resource**) must arrive in the order they happened.
2. **Receivers differ wildly.** One endpoint answers in 50 ms and takes 1,000 requests at once. Another takes 5 s and only takes 2. Some go down for minutes. Nobody tells us their limits.
3. **Nothing may be lost**, even if our process crashes.

The design in one paragraph: every event is first saved in Postgres. A poller picks up new events and creates one **delivery** per subscribed endpoint. Each endpoint then works independently: it has its own queue and a set of **lanes** (goroutines), and all deliveries for one resource always go to the same lane, so they're sent one after another, in order. Different resources use different lanes and go out in parallel. Each endpoint learns how fast it can be sent to by watching its responses: speed up on success, slow down on `429 Too Many Requests`. Failures are retried with growing gaps, and every result is written back to Postgres, so after a crash we know exactly what's left to do.

An analogy: think of each endpoint as a post office with several counters (lanes). Every customer (resource) is always sent to the same counter, so their letters go out in the order they arrived. The post office adds counters when it gets busy, and slows down when the recipient complains. One slow post office never holds up another.

### Vocabulary

| Term | Meaning |
|---|---|
| **event** | something that happened, e.g. `payment.captured`. Stored once. |
| **resource** | the thing an event is about (a payment, refund, dispute…). Ordering is per resource. |
| **endpoint** | a merchant's URL that receives webhooks. 1,142 in the tests. |
| **subscription** | which endpoints want which event types from which merchant. |
| **delivery** | one event going to one endpoint. One event usually becomes ~2.2 deliveries (fan-out). |
| **attempt** | one HTTP request for a delivery. A delivery may need several. |
| **lane** | a goroutine plus channel that sends one endpoint's deliveries one at a time. A resource always maps to the same lane (`hash(resource) % lanes`), which is what keeps order. |
| **token** | permission to have one request in flight. An endpoint's token count is its concurrency limit, learned at runtime. |
| **rate limit / pace** | the minimum gap between sends on a lane, also learned at runtime. |
| **resize** | doubling an endpoint's lanes when all its tokens are busy (5 → 10 → … → 500). |
| **circuit breaker** | after 4 failures in a row, the endpoint pauses and probes its URL until it recovers. |
| **parked** | a delivery that failed all 6 attempts. Later deliveries for the same resource continue. |
| **poller** | a goroutine that claims new events from Postgres and creates their deliveries. |
| **bank** | an in-memory overflow list per endpoint, so a full queue never blocks anyone else. |
| **seq** | the event's sequence number, assigned by Postgres on insert. "The order things happened" means `seq` order. |

### The full journey

![System diagram](docs/img/system_diagram_v2.png)

*Left: the database path (new in v2). Middle: what each endpoint runs, the same as v1. Bottom: the batch writer that stores every result. The v1 diagram is [here](docs/img/system_diagram.png).*

The easiest way to describe it is to follow an event through the system.

#### 1. From the database to an endpoint queue (v2)

**Ingest.** The generator stands in for the payments core. It replays a trace at the trace's rate, and for each event it queues an upsert of the event's resource (the payment, refund or dispute moving to its new state) and an insert of the event row. Every 20 ms it sends what it has as one batch, ending with a `NOTIFY`. Events get a sequence number (`seq`) from the database in the order they are inserted, and that is the order the system preserves.

**Discovery.** A listener holds one connection on `LISTEN new_events`. A notification, or a 60 s ticker as a fallback, starts a poll round. Notifications that arrive mid-round merge into one.

**Polling.** There are two pollers. Each event is assigned to a poller by a hash of its resource ID when it is stored, so all events for one resource are always claimed by the same poller, in `seq` order. Polling on two connections gives more capacity without letting two pollers race on one resource. A round is a single statement: mark the poller's unhandled events as handled, insert one delivery per subscribed endpoint (already in state `delivering`), and return them ordered by `seq`. Claiming and fanning out together keeps a round to one round trip.

**The bank.** The rounds' deliveries go to one goroutine that owns every endpoint's bank. Deliveries move from the bank into the endpoint's queue (capacity 200) as soon as there's room, checked again every 20 ms. The queue stays bounded, so lanes never see a burst bigger than they can rehash during a resize, and a slow endpoint's backlog sits in its own bank without blocking anyone else.

**Restart.** On a poller's first round after start-up, it also reloads its deliveries left in `queued`, `delivering` or `retry_wait`, together with their earlier attempts, in the same `seq` order as new ones. Deliveries that are `successful` or `parked` are never reloaded.

#### 2. Through the lanes (the same as v1)

*The code screenshots are from v1.0. In v2 the only additions are the state writes after each attempt and saving the endpoint's learned pacing.*

From the endpoint queue, the `lanework` function hands each delivery to one of the endpoint's lanes by hashing its resource ID, so one resource always uses one lane. Each lane also has a second channel for retries, and its own goroutine.

![lanework](docs/img/code/lanework.png)

The lane goroutine selects over the main lane, the retry lane, and a waker used when lanes are being added. If an earlier delivery for the same resource is waiting for a retry, this one is held behind it. Next, the delivery waits for a token. Tokens are how the endpoint's concurrency limit is enforced: the number of tokens is the number of deliveries that can be in flight at once.

![lane](docs/img/code/lane.png)

With a token, the `deliver` function sends it. First it waits out whatever is left of the endpoint's current gap between sends (the rate limit). Then it posts the payload with a 10 s timeout. The endpoint keeps a short history of its last 10 attempts.

On success, `checkpace` tries to increase the pace.

<details>
<summary><b>checkpace details</b></summary>

![checkpace](docs/img/code/checkpace.png)

If any attempt in the history was rate-limited, it returns. If the last two responses were successful and in-flight requests are at the concurrency limit, it adds a token. If the last attempt took less than the current gap, it shortens the gap, down to a configured minimum.

</details>

On a 429, `reducepace` slows it down.

<details>
<summary><b>reducepace details</b></summary>

![reducepace](docs/img/code/reducepace.png)

It removes a token; if there's only one token left, it lengthens the gap between sends instead.

</details>

On any other failure, the endpoint's consecutive-failure counter goes up, and the delivery is put in the retry map by resource ID with a retry time from `backoff` (exponential with jitter, 1 s base, 60 s cap).

<details>
<summary><b>backoff details</b></summary>

![backoff](docs/img/code/backoff.png)

</details>

When consecutive failures reach the limit (4), the endpoint holds all its deliveries and probes the URL until it answers. This is the circuit breaker, in `lanehold`.

![lanehold](docs/img/code/lanehold.png)

<details>
<summary><b>probe details</b></summary>

![probe](docs/img/code/probe.png)

![healthcheck](docs/img/code/healthcheck.png)

The probe marks itself active and requests the endpoint's URL every 10 s until it gets a success, then resets the failure count.

</details>

A delivery that has used all 6 attempts is parked, and the deliveries behind it for that resource carry on.

The `retrywork` function runs every 100 ms. It uses `getresources` to collect every due retry, plus the next held delivery for any resource whose head has finished, and sends them to their lanes' retry channels. Because it touches the lanes, it has to be idle while a resize is in progress.

![retrywork](docs/img/code/retrywork.png)

<details>
<summary><b>getresources details</b></summary>

![getresources](docs/img/code/getresources.png)

</details>

Every outcome (successful, retry_wait or parked, with its attempt) goes on a channel to the **batch writer**. Every 50 ms the writer sends one statement: an `unnest` update with the latest state of each delivery in the batch, plus an `unnest` insert of every attempt. Lanes never wait on the database for their own row.

#### 3. Growing lanes at runtime

All endpoints start with 5 lanes, so the concurrency limit starts at 5 at most. That's fine for most endpoints, but the fraud vendor and analytics take hundreds of requests at a time. Giving every endpoint 40 lanes from the start ran into the limits of the approach at 1,000+ endpoints: 49,749 goroutines, and the fraud vendor still topped out near 267 deliveries/s (run 48).

![Run 48: fraud vendor capped by 40 fixed lanes](docs/img/run48-fraud-ceiling.png)
*Run 48, 750 events/s with 40 fixed lanes per endpoint: the fraud vendor tops out near 267 deliveries/s and starts refusing.*

`resizelane` doubles an endpoint's lanes when every token is in use, up to 500. This was the hardest part. A lot of work happens around the lanes, ordering has to hold, nothing can be lost, and the lane count is part of the hash that maps a resource to its lane.

![resizelane](docs/img/code/resizelane.png)

It sets a flag that a resize has started and wakes anything sleeping or waiting, then waits until every lane and the retry helper have acknowledged. Once everyone is idle, it creates the new lanes, raises the lane count, and rehashes every waiting delivery into its new lane, so order is kept. Closing a channel signals that the resize is done. I ran into problems here: new lanes tried to take part in the resize, and the logger's 1 s sleep meant every resize waited a second for it (run 49).

![Run 49: every resize waits for the logger](docs/img/run49-logger-stall.png)
*Run 49: lanes grow exactly once per second (the logger's sleep), and analytics refuses 5,807.*

![Run 50: the logger wakes on resize](docs/img/run50-barrier-fixed.png)
*Run 50: the logger wakes on the resize signal, pauses drop to one request, nothing is refused.*

Starting every endpoint at 5 lanes instead of 40 cut goroutines by 81% (run 51):

| | Run 50 · start 40 lanes | Run 51 · start 5 lanes |
|---|---|---|
| Goroutines (median) | 49,368 | 9,482 |
| Memory peak (Sys) | 912 MB | 274 MB |
| Delivered | 33,520 + 2 dead-lettered | 33,522 |

A resize briefly pauses the endpoint. In v1 that filled the 200-slot queue and refused events (483 at the fraud vendor in run 61). In v2 the overflow waits in the bank instead.

![Run 61: fraud vendor doubling to 500 lanes at 3,000/s](docs/img/run61-doubling.png)
*Run 61 (v1), 3,000 events/s: the fraud vendor doubles 5 → 500 lanes in seven steps by t+5.5 s. With +10 lanes per step instead of doubling (run 57) it took 19 s and refused 1,604.*

## Getting v2 to 3,000 events/s

The first busiest-day run through the database (run 70) was correct but slow: ingest managed about 520 events/s, and an event waited a median of 5 s for its first attempt. These are the changes that closed most of the gap, in order:

| Step | Runs | Change | Effect |
|---|---|---|---|
| Cheaper poll | 71–75 | Fan-out per event → one statement; partial indexes; claim and read together | Poll 6 ms → 1 ms; first attempt median 5 s → 9 ms |
| HTTP client cap | D13 | `MaxConnsPerHost` etc. 6,000 → 2,000 | Connection errors 78,969 → 5,723; dispatcher CPU 5.6 → 0.8 cores (it had been reopening connections) |
| Set-based writer | D13 | One `unnest` update + insert per batch instead of one statement per result | 0 lanes blocked on the writer (was 4,570) |
| Two pollers | D13 | Events partitioned by resource hash | Poll headroom without breaking order |
| WAL size | 95–97 | `max_wal_size` 1 GB → 16 GB | 55 forced checkpoints → 0; ingest 155 s → 33 s behind at minute 9 |
| Ordered keys | 98–100 | Random UUIDv4 → time-ordered UUIDv7 | Database time 1.06 → 0.93 ms per event; poll's full-page images 51,231 → 613 |
| Tried and reverted | 102 | 2,000 → 7,000 connections | Dispatcher CPU 2.3 → 3.3 cores, everything slower |

Some findings along the way:

- **The checkpoint storm (run 95).** Costs climbed steadily through the run, and it wasn't the cache (98–100% hits). With a 1 GB WAL limit, Postgres forced checkpoints up to 8 a minute. After each one, random UUID keys made nearly every write copy a whole 8 KB page into the WAL again.
- **Where the database time goes (run 99).** The poll took 46%, the writer 28% and ingest 26%: about 10 row writes and 15 index entries per event.
- **One-second poll rounds are a symptom.** With CPU to spare, a round takes 5–20 ms. Near the limit, a slow round leaves a bigger backlog, so the next round is bigger and slower, until rounds settle at about one a second (run 104).
- **Variance is large.** Three runs of identical code gave a p50 of 2.4, 4.2 and 0.3 s. A change is judged on more than one run, and the laptop must be plugged in: on battery the same code was 2–3× slower.

## Schema

Six tables, created by versioned migrations in [migrations/](migrations/):

| Table | Holds |
|---|---|
| `endpoint` | URL, learned lane count and rate, consecutive failures, active flag |
| `subscriptions` | merchant + event type → endpoint |
| `resource` | each payment, refund, dispute… and its latest state |
| `event` | the event, its `seq`, owning poller, and whether it has been fanned out (`handled`) |
| `delivery` | one per event per endpoint: state (`queued`, `delivering`, `successful`, `retry_wait`, `parked`, `cancelled`), attempt count, retry time |
| `attempt` | append-only: every request's time, status, error and duration |

## Testing

To test it, I built a receiver that simulates the six merchant types, with outages and errors:

| Profile | Endpoints | Response time | Concurrent requests allowed | Behaviour |
|---|---|---|---|---|
| 1. Merchant order backends | 600 | 100 ms | 10 | 1% random 500s; endpoint `/0` has scheduled outages (60–150 s and 270–300 s) |
| 2. On-prem ERP connectors | 40 | 5 s | 2 | 429 above 2 concurrent; 1% random 500s |
| 3. Fraud scoring vendor | 1 | 150 ms | 500 | 429 above 500 concurrent; 1% random 500s |
| 4. Internal analytics pipeline | 1 | 50 ms | 1,000 | 1% random 500s |
| 5. Small merchants on shared hosting | 300 | 800 ms | 3 | 429 above 3 concurrent; 30% random 500s |
| 6. Ops notifiers | 200 | 50 ms | 1 | 1 request per second per endpoint, 429 above that |

The 1,142 endpoints are split in the typical ratios. On the busiest-day trace, analytics gets 45% of deliveries, merchant backends 31.5%, the fraud vendor 16.1%, shared hosting 4.5%, ERPs 2.2% and ops notifiers 0.7%.

The test events come from a seeded trace generator, [tracegen](tracegen/README.md), that models the merchant classes and event lifecycles (payments authorized then captured, refunds, disputes, renewals). Claude wrote the generator. The system logs every attempt, rejected or failed ingests, per-second endpoint snapshots, goroutines/memory/CPU, and every poll round, all to CSV files. For each run I had Claude build a report from those logs, the CPU profiles and Postgres statistics. The reports are in [docs/runs](docs/runs/README.md). There have been over 100 runs, so the design at the start is very different from what it is now.

## How to run

Requires Go 1.27, PostgreSQL 18 (for `uuidv7()`), and Python 3 for the trace generator.

1. Create a database and put its URL in a `.env` file at the repo root:

   ```
   DATABASE_URL=postgres://user:password@localhost:5432/webhooks
   ```

   For 10-minute runs, set `max_wal_size = 16GB` in `postgresql.conf` (see run 97).

2. Apply the migrations in order (with [golang-migrate](https://github.com/golang-migrate/migrate), or `psql -f` each `*.up.sql`), then seed the endpoints and subscriptions from the repo root:

   ```
   psql $DATABASE_URL -f scripts/seed.sql
   ```

   The seed clears endpoints, subscriptions, deliveries and attempts. For a clean run, also clear the events and resources: `TRUNCATE attempt, delivery, event, resource;`

3. Generate a trace (the normal-day trace, `events_15000_200ps.csv`, is included):

   ```
   cd tracegen
   python tracegen.py A=600 B=40 E=300 F=200 events=1800000 rate=3000
   ```

   Set the trace file in `readevents` in `webhook_delivery_system/generator.go`.

4. Start the test receiver (listens on `:8080`). Restart it before every run: the outage schedule for endpoint `/0` starts at the first delivery it receives.

   ```
   cd webhook_receiver
   go run .
   ```

5. In a second terminal, start the dispatcher:

   ```
   cd webhook_delivery_system
   go run .
   ```

   It replays the trace, drains when the trace ends, and writes its CSV logs into `webhook_delivery_system/`. The ERP connectors drain last: about 20 minutes after a 100-second trace, and much longer after a 10-minute one.

6. Optional, while it runs: a CPU profile.

   ```
   curl -o cpu.pprof "http://localhost:6060/debug/pprof/profile?seconds=30"
   go tool pprof -top cpu.pprof
   ```

## What is still missing

For v2 to be complete:

- **Retry schedule:** 8 attempts over 24 hours that survive restarts (now 6 attempts, up to a minute apart)
- **Endpoint lifecycle:** disable on 410 Gone, after 100 consecutive failures, or after 24 h with no success
- **Parked deliveries:** a way to replay them
- **Producer:** one transaction per event with realistic concurrency, deliberate rollbacks, and handling of events that commit out of order
- **Database outages:** today a database error stops the process
- **Retention:** old rows removed without slowing the dispatcher
- **Merchant query API:** list, filter, detail, cached endpoint stats, replay
- **Tests against a real database**
- **Duplicates at the receiver:** counted after a crash, not just bounded
- **Start-up and outage bursts:** thousands of lanes doing the same thing at once are the last misses at 2,250/s

## Up next

- finish the list above
- advanced logging and metrics: slog / Prometheus
- production hardening
