# Streaming PostgreSQL `COPY FROM STDIN` in PHP Backends

![CI](https://github.com/Eelprofesor14/php-pgsql-copy-streaming/actions/workflows/ci.yml/badge.svg)

Companion reference implementation for the **PHP Architect** accepted feature article:
*Eliminating Bulk Ingestion Bottlenecks: Streaming PostgreSQL COPY FROM STDIN in PHP Backends*.

## Architectural Problem & Solution
Traditional ORM loops or multi-row `INSERT` batches create severe PHP memory spikes, WAL bloat, and HTTP/worker timeouts when ingesting 100k+ records.

`PgCopyStreamer` streams rows from any PHP `Generator` directly into PostgreSQL using `COPY FROM STDIN` (`PDO::pgsqlCopyFromArray`), keeping PHP memory flat (`O(1)`) while preserving strict identifier validation and safe `\N` / tab escaping.

## Quick Example

```php
$streamer = new PgCopyStreamer($pdo, batchSize: 5000);
$inserted = $streamer->copyFromIterable('telemetry_events', ['device_id', 'metric', 'value'], $rowGenerator);
```
