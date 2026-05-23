# Async UDP Telemetry & Observability Pipeline

A scalable asynchronous UDP telemetry ingestion system built in Python using `asyncio`, custom binary packet schemas, bounded queues, concurrent worker pipelines, Prometheus metrics, structured telemetry logging, and HTTP health dashboards.

This project began as a simple thread-based networking monitor and evolved through multiple redesigns after intentionally stress testing, breaking, and hardening the system under increasingly realistic failure conditions.

The primary goal of the project was not just to “make networking code work,” but to understand:

* how concurrent systems fail
* how backpressure develops
* how observability pipelines behave under stress
* how malformed traffic impacts protocol handlers
* how architectural bottlenecks emerge at scale
* how infrastructure systems degrade under operational pressure

The project gradually evolved from:

* a fragile threaded prototype
  → into a bounded producer/consumer system
  → into a fully asynchronous observability-oriented ingestion architecture.

---

# Project Evolution

## Phase 1: Initial Threaded Prototype

The original version implemented:

* UDP packet ingestion
* background health checks
* queue-based processing
* structured JSON telemetry logs

However, early stress testing revealed multiple architectural failures:

* receiver thread crashes from malformed packets
* queue misuse and ineffective buffering
* unsafe string formatting
* blocking processing paths
* unhandled decode failures
* poor shutdown behavior
* limited visibility into queue pressure

This phase helped identify fundamental networking and concurrency problems in real-time packet ingestion systems.

---

## Phase 2: Producer / Consumer Refactor

The architecture was redesigned into a proper producer/consumer pipeline using:

* bounded thread-safe queues
* separated packet ingestion and processing
* structured telemetry events
* defensive UTF-8 decoding
* queue overflow handling
* fault isolation

Additional stress testing included:

* packet floods
* malformed UDP payloads
* queue saturation scenarios
* artificial processing bottlenecks
* concurrent senders

This revealed important systems concepts including:

* backpressure behavior
* queue buildup under slow consumers
* packet dropping under saturation
* throughput limitations of serial processing
* hidden bottlenecks caused by blocking operations

---

## Phase 3: Asyncio-Based Scalable Architecture

The final architecture replaced the threaded design with a fully asynchronous event-driven pipeline using:

* `asyncio.DatagramProtocol`
* async worker pools
* bounded async queues
* concurrent packet processors
* buffered async logging
* Prometheus metrics
* health dashboard APIs
* rate limiting
* source-IP tracking
* cardinality protection
* graceful shutdown and queue draining

This redesign focused on:

* throughput scalability
* operational observability
* fault tolerance
* bounded memory behavior
* async lifecycle management
* resilient degradation under load

---

# Features

## Networking & Protocols

* UDP packet ingestion using `asyncio.DatagramProtocol`
* Custom binary telemetry packet schema
* Structured packet parsing
* Malformed packet detection
* UTF-8 payload handling

## Concurrency & Scalability

* Fully asynchronous architecture using `asyncio`
* Bounded async queues for backpressure management
* Concurrent worker pool for packet processing
* Queue overflow protection
* Graceful shutdown and queue draining

## Observability

* Prometheus metrics integration
* Structured JSON telemetry logging
* Async buffered logging pipeline
* HTTP health dashboard using `aiohttp`
* Queue visibility and packet counters
* Source-IP traffic tracking

## Reliability & Security

* Per-IP rate limiting
* Cardinality protection for source tracking
* Fault isolation for malformed packets
* Defensive payload decoding
* Bounded memory growth protections

---

# Architecture

```text id="zhl3l7"
                    ┌──────────────────┐
                    │ UDP SOCKET       │
                    │ asyncio Datagram │
                    └────────┬─────────┘
                             │
                             ▼
                  ┌────────────────────┐
                  │ PACKET VALIDATOR   │
                  │ schema + parsing   │
                  └────────┬───────────┘
                           │
                           ▼
                  ┌────────────────────┐
                  │ RATE LIMITER       │
                  │ per-source-IP      │
                  └────────┬───────────┘
                           │
                           ▼
                  ┌────────────────────┐
                  │ ASYNC QUEUE        │
                  │ backpressure       │
                  └────────┬───────────┘
                           │
        ┌──────────────────┼──────────────────┐
        ▼                  ▼                  ▼
 ┌──────────────┐  ┌──────────────┐  ┌──────────────┐
 │ JSON LOGGER  │  │ PROMETHEUS   │  │ DASHBOARD    │
 │ async disk   │  │ metrics      │  │ health API   │
 └──────────────┘  └──────────────┘  └──────────────┘
```

---

# Packet Schema

The system uses a simple binary telemetry frame:

| Field     | Size     | Type         |
| --------- | -------- | ------------ |
| packet_id | 4 bytes  | unsigned int |
| timestamp | 8 bytes  | double       |
| payload   | variable | UTF-8 string |

Binary layout:

```text id="ecgkhn"
[ packet_id ][ timestamp ][ payload ]
```

---

# Installation

## Install Dependencies

```bash id="1hwsk5"
pip install aiohttp prometheus_client
```

---

# Running the System

## Start Monitor

```bash id="c2mzv7"
python async_monitor.py
```

## Start Sender

In another terminal:

```bash id="z8txk9"
python sender.py
```

---

# Dashboard & Metrics

## Health Dashboard

Open:

```text id="89sq0n"
http://localhost:8080/health
```

## Prometheus Metrics

Open:

```text id="pfddlx"
http://localhost:8000
```

Metrics include:

* packets received
* packets processed
* packets dropped
* malformed packets
* queue size

---

# Failure & Stress Testing

A major focus of the project was intentionally creating and analyzing system failures.

## Tests Performed

### Packet Flooding

Stress tested queue growth, worker throughput, and backpressure behavior under sustained UDP floods.

### Queue Saturation

Artificially slowed consumers to observe:

* backlog buildup
* overflow behavior
* packet dropping
* graceful degradation

### Malformed Packet Injection

Injected invalid binary payloads and malformed UTF-8 data to validate parser isolation and receiver stability.

### Throughput Bottleneck Analysis

Compared:

* single-worker processing
* multi-worker async pipelines
* threaded vs async architectures

### Shutdown Lifecycle Testing

Validated:

* queue draining
* log flushing
* worker termination
* socket shutdown behavior

---

# Key Engineering Concepts Explored

* asynchronous networking
* UDP packet processing
* producer/consumer systems
* backpressure management
* observability engineering
* queue-based concurrency
* protocol framing
* binary parsing
* rate limiting
* fault isolation
* graceful degradation
* operational resilience
* scalability bottlenecks
* lifecycle management

---

# Future Improvements

Potential future extensions:

* Grafana dashboards
* protobuf schemas
* TLS/DTLS transport security
* distributed ingestion nodes
* adaptive worker scaling
* persistent queue backends
* Kubernetes deployment
* eBPF tracing
* real-time analytics pipelines

---

# Disclaimer

This project was built as a systems engineering and networking learning project focused on asynchronous packet ingestion, observability, concurrency, and infrastructure resilience concepts. The emphasis was placed on iterative architectural improvement through stress testing and failure analysis rather than production deployment readiness.
