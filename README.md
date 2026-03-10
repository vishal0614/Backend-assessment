# Backend Assessment

This project is a backend assessment demonstrating a Node.js API that processes CSV uploads, interacts with a PostgreSQL database, utilizes Redis for caching, and publishes events to Apache Kafka.

## Prerequisites

- [Docker](https://docs.docker.com/get-docker/) and Docker Compose
- [Node.js](https://nodejs.org/) (v20+ recommended)
- [npm](https://www.npmjs.com/)

## Infrastructure Setup

This project uses Docker Compose to run the required infrastructure dependencies: PostgreSQL, Redis, and Apache Kafka.

1. Start the infrastructure:
   ```bash
   docker-compose up -d
   ```
2. The following services will be available:
   - **PostgreSQL**: `localhost:5433` 
   - **Redis**: `localhost:6379`
   - **Kafka**: `localhost:9092`

## Application Setup

1. Install dependencies:
   ```bash
   npm install
   ```
2. The environment variables are configured in the `.env` file.

### Environment Variables

| Variable | Default Value | Description |
| :--- | :--- | :--- |
| `PORT` | `3000` | Port for the API server |
| `DB_HOST` | `localhost` | PostgreSQL host |
| `DB_PORT` | `5433` | PostgreSQL port |
| `DB_USER` | `postgres` | PostgreSQL user |
| `DB_PASSWORD` | `postgres` | PostgreSQL password |
| `DB_NAME` | `assessment` | PostgreSQL database name |
| `REDIS_URL` | `redis://localhost:6379` | Redis connection URL |
| `KAFKA_BROKERS` | `localhost:9092` | Kafka broker addresses |
| `KAFKA_TOPIC` | `CSV_UPLOADED` | Kafka topic for upload events |
| `KAFKA_CLIENT_ID`| `backend-assessment-client`| Kafka client identifier |
| `KAFKA_GROUP_ID` | `backend-assessment-group` | Kafka consumer group ID |

3. Start the application (API and Kafka Consumer):
   ```bash
   npm run start
   ```

## API Endpoints

### 1. Upload CSV (`POST /upload`)

Uploads a CSV file containing `id`, `name`, and `email` columns. The records are parsed, upserted into the PostgreSQL database, and a `CSV_UPLOADED` event is published to Kafka.

**Request:**
- **Method:** `POST`
- **Content-Type:** `multipart/form-data`
- **Body:** `file` (Your CSV file)

**Example with cURL:**
```bash
curl -F "file=@test.csv" http://localhost:3001/upload
```

**CSV Format Example:**
```csv
id,name,email
123,Test User,test@example.com
456,Another User,another@example.com
```

### 2. Fetch Records (`GET /records`)

Retrieves all records, ordered by creation date descending. This endpoint utilizes a cache-aside pattern: it attempts to fetch from Redis first, and falls back to PostgreSQL if the cache is empty (updating the cache in the background).

**Request:**
- **Method:** `GET`

**Example with cURL:**
```bash
curl http://localhost:3001/records
```

## Kafka Consumer Worker

The application includes a Kafka Consumer that listens to the `CSV_UPLOADED` topic. When an event is received (indicating that new records were added to the database), the worker automatically fetches the latest data from PostgreSQL and updates the Redis cache. This ensures the `/records` endpoint serves fresh data quickly.
