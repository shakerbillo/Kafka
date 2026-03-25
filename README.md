# Apache Kafka (KafkaJS + TypeScript)

Minimal local Kafka setup with topic creation, producer, and consumer scripts.

## Prerequisites

- Docker Desktop running
- Node.js 20+

## Setup

1. Install dependencies:

```bash
npm install
```

2. Create your env file:

```bash
cp .env.example .env
```

3. Start local Kafka:

```bash
npm run infra:start
```

## Commands

Create topic:

```bash
npm run topic:create
```

Send a message:

```bash
npm run producer:send -- "hello"
```

Run consumer:

```bash
npm run consumer:run
```

Stop infra:

```bash
npm run infra:stop
```

## Notes

- Consumer group rebalancing logs are normal when multiple consumers in the same group start/stop.
- If you want to read only new messages, set `KAFKA_FROM_BEGINNING=false` in `.env`.
- To stop the consumer cleanly, use Ctrl+C.
