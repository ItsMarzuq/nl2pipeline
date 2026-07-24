# NL2Pipeline Frontend

React + Vite frontend connected to the existing FastAPI backend.

The UI is intentionally scoped to the NL2Pipeline demonstration flow:

1. Describe a Big Data pipeline in natural language.
2. Stream generation and validation progress from the backend.
3. Inspect the generated Python pipeline.
4. Review validation status, correction attempts, execution time, and details.
5. Open the backend-provided data environment metadata when prompt context is needed.

## Setup

### Docker Compose

From the repository root:

```bash
docker compose up -d --build
```

The frontend is served at `http://localhost:5173` and calls the backend at `http://localhost:8000`.

Use these root `.env` values if you need different ports:

```bash
FRONTEND_PORT=5173
FRONTEND_API_URL=http://localhost:8000
BACKEND_PORT=8000
```

### Local Vite Development

1. Ensure `frontend/.env` contains `VITE_API_URL=http://localhost:8000`.
2. Start the backend/Docker stack from the repository root.
3. In this folder run:
   ```bash
   npm install
   npm run dev
   ```
4. Open `http://localhost:5173`.

## Connected Backend APIs

- `GET /health` - live backend status.
- `GET /environments` - environment catalogue using `user_visible_catalog` when present.
- `GET /runs` - recent generation history from Cassandra when available.
- `POST /generate` - prompt generation via POST Server-Sent Events (SSE).

The frontend sends one `/generate` request and displays the backend's validation and automatic retry events. It does not call Ollama, Ruff, Spark, or Cassandra directly.
