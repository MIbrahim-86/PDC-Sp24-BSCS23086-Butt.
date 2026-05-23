"""
StudySync Backend - FastAPI Application
Implements: Circuit Breaker Pattern (Problem 3 - Fault Tolerance)
Also includes: Optimistic Locking (Problem 1) and Idempotent Webhooks (Problem 2)
"""

from fastapi import FastAPI, HTTPException, Header, Request, Depends
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from starlette.middleware.base import BaseHTTPMiddleware
import asyncio, time, httpx, uuid, hashlib
from enum import Enum
from typing import Optional, Dict, Any
from pydantic import BaseModel
from collections import defaultdict

# ─────────────────────────────────────────────
# MIDDLEWARE: X-Student-ID header on every response
# ─────────────────────────────────────────────
STUDENT_ID = "BSCS23086"          # ← replace with your real ID before submission

class StudentIDMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request: Request, call_next):
        response = await call_next(request)
        response.headers["X-Student-ID"] = STUDENT_ID
        return response


# ─────────────────────────────────────────────
# CIRCUIT BREAKER (Problem 3 – Fault Tolerance)
# ─────────────────────────────────────────────
class CircuitState(str, Enum):
    CLOSED   = "CLOSED"    # Normal operation
    OPEN     = "OPEN"      # Failing – reject calls immediately
    HALF_OPEN = "HALF_OPEN" # Probe: allow one call through

class CircuitBreaker:
    def __init__(
        self,
        failure_threshold: int = 3,
        recovery_timeout:  int = 10,   # seconds before trying again
        success_threshold: int = 1,
    ):
        self.failure_threshold = failure_threshold
        self.recovery_timeout  = recovery_timeout
        self.success_threshold = success_threshold

        self.state          = CircuitState.CLOSED
        self.failure_count  = 0
        self.success_count  = 0
        self.last_failure_time: Optional[float] = None

    # ── state transitions ──────────────────────
    def _trip(self):
        self.state = CircuitState.OPEN
        self.last_failure_time = time.time()
        print(f"[CB] ⚡ Circuit OPENED after {self.failure_count} failures")

    def _reset(self):
        self.state         = CircuitState.CLOSED
        self.failure_count = 0
        self.success_count = 0
        print("[CB] ✅ Circuit CLOSED – service recovered")

    def _check_recovery(self):
        if self.state == CircuitState.OPEN:
            elapsed = time.time() - (self.last_failure_time or 0)
            if elapsed >= self.recovery_timeout:
                self.state = CircuitState.HALF_OPEN
                print("[CB] 🔍 Circuit HALF-OPEN – probing…")

    # ── main call wrapper ─────────────────────
    async def call(self, coro_fn, *args, **kwargs):
        self._check_recovery()

        if self.state == CircuitState.OPEN:
            raise CircuitOpenError("Circuit is OPEN – LLM service unavailable")

        try:
            result = await coro_fn(*args, **kwargs)

            # Success path
            if self.state == CircuitState.HALF_OPEN:
                self.success_count += 1
                if self.success_count >= self.success_threshold:
                    self._reset()
            else:
                self.failure_count = 0   # reset on any success in CLOSED

            return result

        except Exception as exc:
            self.failure_count += 1
            self.success_count = 0
            print(f"[CB] ❌ Failure #{self.failure_count}: {exc}")

            if self.failure_count >= self.failure_threshold:
                self._trip()

            raise

    @property
    def status(self) -> dict:
        return {
            "state":          self.state,
            "failure_count":  self.failure_count,
            "last_failure":   self.last_failure_time,
        }

class CircuitOpenError(Exception):
    pass


# ─────────────────────────────────────────────
# OPTIMISTIC LOCKING (Problem 1 – Sync)
# ─────────────────────────────────────────────
class Document(BaseModel):
    doc_id:  str
    content: str
    version: int = 1

class DocumentUpdate(BaseModel):
    content:          str
    expected_version: int        # client must send the version it read

# In-memory store – replace with a real DB in prod
_documents: Dict[str, Document] = {
    "doc-1": Document(doc_id="doc-1", content="Welcome to StudySync!", version=1)
}
_doc_lock = asyncio.Lock()       # guards the in-memory dict


# ─────────────────────────────────────────────
# IDEMPOTENT WEBHOOKS (Problem 2 – Coordination)
# ─────────────────────────────────────────────
class WebhookEvent(BaseModel):
    event_type:    str            # e.g. "subscription.cancelled"
    user_id:       str
    idempotency_key: str          # Clerk sends a stable key per event

_processed_events: Dict[str, str] = {}   # idempotency_key → result
_user_premium: Dict[str, bool]    = defaultdict(lambda: True)   # everyone starts premium


# ─────────────────────────────────────────────
# APP SETUP
# ─────────────────────────────────────────────
app = FastAPI(title="StudySync API", version="1.0.0")
app.add_middleware(StudentIDMiddleware)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"], allow_methods=["*"], allow_headers=["*"]
)

llm_breaker = CircuitBreaker(failure_threshold=3, recovery_timeout=10)


# ─────────────────────────────────────────────
# SIMULATED LLM CALL (can be made to fail)
# ─────────────────────────────────────────────
_llm_fail_mode = False

async def _call_llm(prompt: str) -> str:
    """Simulate an external LLM API call that may hang or fail."""
    if _llm_fail_mode:
        await asyncio.sleep(0.3)          # short pause then crash (fast for demo)
        raise httpx.ReadTimeout("LLM API timed out after 60 s")
    await asyncio.sleep(0.1)             # normal latency
    return f"LLM response for: {prompt[:60]}"


# ─────────────────────────────────────────────
# ROUTES
# ─────────────────────────────────────────────

@app.get("/health")
async def health():
    return {"status": "ok", "student_id": STUDENT_ID}


# ── Circuit Breaker / LLM ─────────────────────
@app.post("/llm/ask")
async def ask_llm(request: Request):
    body    = await request.json()
    prompt  = body.get("prompt", "")

    fallback = {
        "source":   "fallback",
        "response": "Our AI tutor is temporarily unavailable. "
                    "Please try again in a few seconds, or browse your saved notes.",
        "circuit":  llm_breaker.status,
    }

    try:
        answer = await llm_breaker.call(_call_llm, prompt)
        return {"source": "llm", "response": answer, "circuit": llm_breaker.status}
    except CircuitOpenError:
        return JSONResponse(status_code=503, content=fallback)
    except Exception as exc:
        # Still return fallback – don't let LLM errors bubble to a 500
        fallback["error"] = str(exc)
        return JSONResponse(status_code=503, content=fallback)


@app.post("/llm/set-fail-mode")
async def set_fail_mode(request: Request):
    global _llm_fail_mode
    body           = await request.json()
    _llm_fail_mode = bool(body.get("fail", False))
    return {"llm_fail_mode": _llm_fail_mode}


@app.get("/llm/circuit-status")
async def circuit_status():
    return llm_breaker.status


# ── Document / Optimistic Locking ─────────────
@app.get("/documents/{doc_id}")
async def get_document(doc_id: str):
    doc = _documents.get(doc_id)
    if not doc:
        raise HTTPException(404, "Document not found")
    return doc


@app.put("/documents/{doc_id}")
async def update_document(doc_id: str, update: DocumentUpdate):
    async with _doc_lock:
        doc = _documents.get(doc_id)
        if not doc:
            raise HTTPException(404, "Document not found")

        if doc.version != update.expected_version:
            raise HTTPException(
                409,
                {
                    "error":            "Version conflict – document was modified by another user",
                    "current_version":  doc.version,
                    "expected_version": update.expected_version,
                    "hint":             "Re-fetch the document and merge your changes",
                }
            )

        _documents[doc_id] = Document(
            doc_id  = doc_id,
            content = update.content,
            version = doc.version + 1,
        )
        return _documents[doc_id]


# ── Webhook / Idempotency ─────────────────────
@app.post("/webhooks/clerk")
async def clerk_webhook(event: WebhookEvent):
    key = event.idempotency_key

    # Already processed → return cached result (idempotent)
    if key in _processed_events:
        return {"status": "already_processed", "result": _processed_events[key]}

    if event.event_type == "subscription.cancelled":
        _user_premium[event.user_id] = False
        result = f"User {event.user_id} downgraded to free"
    else:
        result = f"Event '{event.event_type}' acknowledged"

    _processed_events[key] = result
    return {"status": "processed", "result": result}


@app.get("/users/{user_id}/premium")
async def user_premium_status(user_id: str):
    return {"user_id": user_id, "is_premium": _user_premium[user_id]}
