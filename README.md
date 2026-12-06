# Flink: Kafka → filter → HTTP

A small, end-to-end Apache Flink 2.2 example. A Flink job reads payment events from Kafka,
keeps only one business unit's events, and POSTs them in batches to a Spring Boot REST service.

```
┌──────────────────────┐    ┌───────────────────────────────────┐    ┌──────────────────────────┐
│ Kafka (KRaft)        │    │ Flink session cluster             │    │ payment-receiver         │
│ topic:               │──▶ │ flink-job:                        │──▶ │ Spring Boot on host :8080│
│ global-payment-events│    │ KafkaSource → filter → HttpSink   │    │ POST /api/payments/batch │
└──────────────────────┘    └───────────────────────────────────┘    └──────────────────────────┘
        broker:29092              Docker (docker-compose.yml)          host.docker.internal:8080
```

## What's in here

| Path | What it is |
|---|---|
| `docker-compose.yml` | Single-node Kafka (KRaft, no ZooKeeper) plus a Flink JobManager and TaskManager. The connector jars are mounted into `/opt/flink/lib`. |
| `flink-job/` | The streaming job (`Main.java`). |
| `payment-receiver/` | Spring Boot app that receives the batches. It returns `202 Accepted` and processes them on a thread pool. |
| `scripts/download-connectors.sh` | Downloads the Kafka and HTTP connector jars from Maven Central into `connectors/`. |
| `scripts/produce-sample-events.sh` | Sends `sample-events.jsonl` to the Kafka topic. |

## The job, step by step (`flink-job/src/main/java/org/example/Main.java`)

1. **Source**: a `KafkaSource` reads `global-payment-events` with consumer group `bu-finance-stream-group`.
   It starts from the group's committed offsets, or from the earliest offset the first time the group runs.
2. **Checkpointing** every 5 seconds. Each checkpoint commits the Kafka offsets, so a restarted job
   continues from where it stopped.
3. **Filter**: `BusinessUnitFilter` keeps events where `businessUnit == "bgotaxiprebooked"` and drops
   malformed JSON. The `ObjectMapper` is `transient` and created in `open()` because Flink serializes
   the function and ships it to the TaskManagers.
4. **Sink**: the official `flink-connector-http` `HttpSink` runs in batch mode. It sends up to 100 events
   as one JSON array per POST.

Every dependency in `flink-job/pom.xml` is `provided`. Flink itself is in the image, and the connectors are
mounted into `/opt/flink/lib`, so the job jar contains only your code. The job compiles against the
*shaded* Kafka SQL connector (`org.apache.flink.kafka.shaded.*`) because that's the jar the cluster runs,
and it targets Java 17 to match the `flink:2.2` image.

## Running it

Requires Docker, Java 21+ and Maven.

```bash
# 1. Fetch connector jars, then start Kafka + Flink
./scripts/download-connectors.sh
docker compose up -d                       # Flink UI: http://localhost:8081

# 2. Start the receiver on the host
(cd payment-receiver && mvn spring-boot:run)

# 3. Build and submit the job
(cd flink-job && mvn package)
docker compose cp flink-job/target/flink-job-1.0-SNAPSHOT.jar jobmanager:/tmp/job.jar
docker compose exec jobmanager flink run -d /tmp/job.jar
#    (or upload the jar under "Submit New Job" in the web UI)

# 4. Send some events
./scripts/produce-sample-events.sh
```

The receiver should log the three `bgotaxiprebooked` payments. The `bgofood` event and the
non-JSON line are filtered out.

To try Flink SQL as well: `docker compose run --rm sql-client`.

## Things worth knowing

- **Delivery guarantees end at the 202.** The HTTP sink counts a request as done once it gets a 2xx.
  The receiver acknowledges *before* processing, so if processing fails afterwards, that batch is gone.
  For at-least-once delivery from start to finish, respond only after the data is durably stored
  (and make the handler idempotent, because retries and replays will resend events).
- **Two Kafka listeners.** Containers use `broker:29092`. Tools on your machine use `localhost:9092`.
- **Reaching the host from a container.** The sink calls `host.docker.internal`. Docker Desktop
  provides that name automatically; the `extra_hosts` entry makes it work on Linux too.
