# Binance Historical Data Loader

[![CI](https://github.com/stitch80-trading-system/binance-historical-data-loader/actions/workflows/ci.yml/badge.svg?branch=develop)](https://github.com/stitch80-trading-system/binance-historical-data-loader/actions/workflows/ci.yml)

> [!WARNING]
> **Portfolio project. Not for real trading.**
> This repository is part of a trading system built as a systems-engineering example.
> It is not financial advice and must not be used to trade real money. The strategy it
> implements was reviewed and **failed** its own pre-registered test
> ([review](https://github.com/stitch80-trading-system/docs/blob/main/reports/2026-12-22-ema-wave-go-no-go-review.md)).
> The system only generates signals; it contains no order-execution code. It is provided
> as is, with no warranty, and the author accepts no liability for any use of it.

Backfills historical klines from the Binance REST API into Kafka.

Part of a multi-repository system; the architecture and reports are in the [docs repository](https://github.com/stitch80-trading-system/docs).

## What it does

A Spring Boot (WebFlux, Kotlin coroutines) service. A REST request names a symbol, an
interval and a time range; a background job fetches the candles from Binance USDT-M futures
and publishes them to Kafka as Avro, where the processing core replays them.

## How it works

```mermaid
flowchart LR
    C[Client] -- "POST /api/v1/jobs/klines" --> J[JobService]
    J -- "create or clear topic" --> K[(Kafka)]
    J -- "GET /fapi/v1/klines" --> B[Binance futures REST]
    B -- "up to 1000 rows per page" --> J
    J -- "Avro, one awaited send per candle" --> K
    J -. schema .-> SR[Schema Registry]
    K -- "hist.binance.klines.*" --> P[Processing core]
```

- **Source.** `GET https://fapi.binance.com/fapi/v1/klines`. Futures rather than spot because
  the instrument universe is perpetuals; some contracts exist only on futures, and others
  resolve on spot as a different instrument with different prices.
- **Pagination.** Pages of up to 1000 rows. The cursor moves to the last `closeTime` plus one;
  an empty or short page ends the job.
- **Rate limiting.** A `limit=1000` call costs 5 weight out of 2400 per minute. The delay of
  150 ms between pages is about 2000 weight per minute for one job.
- **Retry.** A page request that ends in an IO error, a timeout, HTTP 429 or HTTP 5xx is
  repeated, by default up to 5 attempts in all, with a wait that starts at 1 s, doubles up to
  30 s, and is never shorter than the request delay or a `Retry-After` header. A `Retry-After`
  above 5 minutes fails the job instead. Other statuses, including 418 (an IP ban), fail the job
  at once. The job's error message names the status and the attempts.
- **Closed candles only.** A candle is published only if it had closed at least 2 s (the
  safety margin for clock differences) before the job started fetching, so the candle still
  forming is left out.
- **Topics.** `hist.binance.klines.<symbol>.<interval>`, for example
  `hist.binance.klines.btcusdt.5m`. Created with 1 partition, replication factor 1 and
  unlimited retention. An existing topic is emptied before the job writes to it.
- **Records.** Schema [`HistoricalKlineEvent.avsc`](src/main/resources/avro/HistoricalKlineEvent.avsc),
  prices and volumes as strings, `dataSource = "venue"`. The key is the uppercase symbol, so a
  symbol stays on one partition number. Every record has an `X-Warmup` header; the first of a
  job also has `X-Warmup-Reset`, which tells the processor to reset its state.

## API

| Method and path | Purpose |
|---|---|
| `POST /api/v1/jobs/klines` | Start a job; returns 202 with the job |
| `GET /api/v1/jobs/{id}` | Job status, record count and API call count |
| `GET /api/v1/jobs` | All jobs, newest first |

```bash
curl -X POST http://localhost:8090/api/v1/jobs/klines \
  -H "Content-Type: application/json" \
  -d '{"symbol": "BTCUSDT", "interval": "4h", "startTime": 1704067200000, "endTime": 1706745600000}'
```

`startTime` and `endTime` are epoch milliseconds; `endTime` defaults to now and `limit`
(1 to 1000) is optional. Health and metrics are at `/health`, `/info`, `/metrics` and `/prometheus`.

## Configuration

[`application.yml`](src/main/resources/application.yml):

| Key | Default | Environment variable |
|---|---|---|
| `server.port` | `8090` | |
| `binance.base-url` | `https://fapi.binance.com` | `BINANCE_BASE_URL` |
| `binance.klines-path` | `/fapi/v1/klines` | `BINANCE_KLINES_PATH` |
| `binance.max-limit` | `1000` | |
| `binance.request-delay-ms` | `150` | |
| `binance.retry.max-attempts` | `5` | |
| `binance.retry.initial-backoff-ms` | `1000` | |
| `binance.retry.max-backoff-ms` | `30000` | |
| `binance.retry.request-timeout-ms` | `30000` | |
| `binance.retry.max-retry-after-ms` | `300000` | |
| `binance.closed-candle-margin-ms` | `2000` | |
| `kafka.bootstrap-servers` | `localhost:9092` | `KAFKA_BOOTSTRAP_SERVERS` |
| `kafka.schema-registry-url` | `http://localhost:8081` | `SCHEMA_REGISTRY_URL` |
| `kafka.topic-prefix` | `hist.binance.klines` | |
| `kafka.producer.*` | `acks: all`, idempotent, snappy | |
| `kafka.topic.*` | 1 partition, RF 1, retention -1 | |
| `job.progress-log-interval` | `500` | |

## Build, run, test

It needs a JDK 17 toolchain, and at run time a Kafka broker and a Confluent Schema Registry.
The [devops repository](https://github.com/stitch80-trading-system/devops) has a Docker Compose stack with both.

```bash
./gradlew build     # compile and test
./gradlew bootRun   # start on port 8090
```

The tests cover closed-candle filtering, request retry, job results, topic naming, record
keying, Avro mapping and the data classes. They need no network or broker.

## Known limitations

- The delay paces one job only. Jobs are not throttled against each other, so submit bulk
  backfills one at a time.
- Job state is held in memory and is lost on restart.
- Loading the same symbol and interval again deletes the topic's previous records.

## License

[MIT](LICENSE)
