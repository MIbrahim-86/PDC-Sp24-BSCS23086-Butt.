M. Ibrahim Butt BSCS23086

## PDC-Sp24-BSCS23086-Butt

StudySync backend — FastAPI implementation solving three distributed-systems problems:

| # | Problem | Pattern |
|---|---------|---------|
| 1 | Concurrent edits (Lost Update) | Optimistic Locking with version numbers |
| 2 | Dropped Clerk webhook | Idempotency keys + deduplication store |
| 3 | LLM API hangs (chosen for code) | Circuit Breaker + Fallback response |

Every API response includes the required `X-Student-ID: BSCS23086` header via FastAPI middleware.

---

## Prerequisites

```
Python 3.10+
pip install fastapi uvicorn httpx
```

---

## Run the Server

```bash
cd PDC-Sp24-BSCS23086-Butt
uvicorn app.main:app --reload --port 8000
```

Visit http://localhost:8000/docs for the interactive Swagger UI.

---

## Run the Tests

Open a second terminal (server must be running):

```bash
python tests/test_all.py
```

The test script:
1. Verifies `X-Student-ID` header on every route
2. Simulates two users writing simultaneously → proves 409 Conflict on stale version
3. Fires the same Clerk webhook twice → proves idempotent deduplication
4. Trips the circuit breaker by injecting LLM failures → proves instant fallback, then recovery

Expected output: all lines prefixed with `✓` and a final `All tests passed!`.

---

## Demo Video

The 2-minute screen-share demo shows:

- **Without fix:** LLM fail mode on, direct `httpx` call blocks/crashes with a 500
- **With fix:** Same prompt returns a 503 with a user-friendly fallback message and `"source": "fallback"`, and the circuit auto-recovers after 10 seconds

---

## Project Structure

```
app/
  main.py          ← FastAPI app (middleware, circuit breaker, locking, webhooks)
tests/
  test_all.py      ← End-to-end test covering all 3 problems
README.md
```
