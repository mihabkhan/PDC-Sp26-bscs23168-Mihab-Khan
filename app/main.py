import asyncio
import hashlib
import time
import uuid
from contextlib import asynccontextmanager
from datetime import datetime
from enum import Enum
from typing import Optional

from fastapi import FastAPI, HTTPException, Header, Request, Response
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

documents_db: dict[str, dict] = {
    "doc-001": {
        "id": "doc-001",
        "title": "Intro to Distributed Systems",
        "content": "Original content here.",
        "version": 1,
        "updated_at": datetime.utcnow().isoformat(),
    }
}

users_db: dict[str, dict] = {
    "user-001": {"id": "user-001", "email": "alice@example.com", "is_premium": True},
    "user-002": {"id": "user-002", "email": "bob@example.com",   "is_premium": True},
}

processed_webhooks: set[str] = set()

dead_letter_queue: list[dict] = []

# Circuit Breaker State

class CircuitState(str, Enum):
    CLOSED   = "CLOSED"  
    OPEN     = "OPEN"      
    HALF_OPEN = "HALF_OPEN" 

class CircuitBreaker:
    FAILURE_THRESHOLD = 3       
    RECOVERY_TIMEOUT  = 10.0    
    REQUEST_TIMEOUT   = 5.0     

    def __init__(self):
        self.state            = CircuitState.CLOSED
        self.failure_count    = 0
        self.last_failure_time: Optional[float] = None

    def record_success(self):
        self.failure_count = 0
        self.state = CircuitState.CLOSED

    def record_failure(self):
        self.failure_count += 1
        self.last_failure_time = time.time()
        if self.failure_count >= self.FAILURE_THRESHOLD:
            self.state = CircuitState.OPEN

    def can_attempt(self) -> bool:
        if self.state == CircuitState.CLOSED:
            return True
        if self.state == CircuitState.OPEN:
            elapsed = time.time() - (self.last_failure_time or 0)
            if elapsed > self.RECOVERY_TIMEOUT:
                self.state = CircuitState.HALF_OPEN
                return True
            return False
        return True

llm_circuit = CircuitBreaker()

_llm_should_hang = False
_llm_hang_seconds = 60

async def _simulate_llm_call(prompt: str) -> str:
    """Simulates an LLM API. Hangs when _llm_should_hang is True."""
    if _llm_should_hang:
        await asyncio.sleep(_llm_hang_seconds)  
    await asyncio.sleep(0.3)                  
    return f"LLM response to: '{prompt[:40]}...'" if len(prompt) > 40 else f"LLM response to: '{prompt}'"

# App lifecycle

@asynccontextmanager
async def lifespan(app: FastAPI):
    print("✅ StudySync API started")
    yield
    print("🛑 StudySync API stopped")

app = FastAPI(title="StudySync API", version="1.0.0", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


STUDENT_ID = "bscs23168"  

@app.middleware("http")
async def add_student_id_header(request: Request, call_next):
    response: Response = await call_next(request)
    response.headers["X-Student-ID"] = STUDENT_ID
    return response


# ROOT

@app.get("/")
async def root():
    return {
        "app": "StudySync API",
        "fixes": [
            "Optimistic Locking (version field)",
            "Idempotent Webhook Handler",
            "Circuit Breaker + Async Timeout for LLM",
        ],
    }

# FIX 1: OPTIMISTIC LOCKING — Document Editing

class DocumentUpdate(BaseModel):
    title:   Optional[str] = None
    content: Optional[str] = None
    version: int        


@app.get("/documents/{doc_id}")
async def get_document(doc_id: str):
    doc = documents_db.get(doc_id)
    if not doc:
        raise HTTPException(status_code=404, detail="Document not found")
    return doc


@app.put("/documents/{doc_id}")
async def update_document(doc_id: str, update: DocumentUpdate):
    """
    FIX 1 — Optimistic Locking.

    Before writing, we compare the client's `version` to the stored version.
    If they differ, another writer already committed — we reject with 409 Conflict
    instead of silently overwriting (the Lost Update anomaly).
    """
    doc = documents_db.get(doc_id)
    if not doc:
        raise HTTPException(status_code=404, detail="Document not found")

    if update.version != doc["version"]:
        raise HTTPException(
            status_code=409,
            detail={
                "error":    "Version conflict — document was modified by another user.",
                "hint":     "Re-fetch the document and retry your changes.",
                "expected": update.version,
                "current":  doc["version"],
            },
        )

    if update.title   is not None: doc["title"]   = update.title
    if update.content is not None: doc["content"]  = update.content
    doc["version"]    += 1
    doc["updated_at"]  = datetime.utcnow().isoformat()

    return {"message": "Document updated", "document": doc}


# FIX 2: IDEMPOTENT WEBHOOK HANDLER — Clerk subscription events

class WebhookPayload(BaseModel):
    event_id:   str       
    event_type: str       
    user_id:    str
    data:       dict = {}


@app.post("/webhooks/clerk")
async def clerk_webhook(payload: WebhookPayload):
    """
    FIX 2 — Idempotent Webhook Handler.

    Steps:
      1. Compute a deterministic fingerprint from event_id.
      2. If we have already processed this event_id, return 200 immediately
         (safe replay — Clerk retries on non-2xx).
      3. Otherwise, process and persist the event_id so future replays no-op.
      4. On processing error, push to dead-letter queue so we can inspect/replay.
    """
    event_fingerprint = hashlib.sha256(payload.event_id.encode()).hexdigest()

    if event_fingerprint in processed_webhooks:
        return {"message": "Event already processed — skipped (idempotent)", "event_id": payload.event_id}

    try:
        if payload.event_type == "subscription.cancelled":
            user = users_db.get(payload.user_id)
            if not user:
                raise ValueError(f"User {payload.user_id} not found")
            user["is_premium"] = False

        elif payload.event_type == "subscription.created":
            user = users_db.get(payload.user_id)
            if not user:
                raise ValueError(f"User {payload.user_id} not found")
            user["is_premium"] = True

        else:
            pass

        processed_webhooks.add(event_fingerprint)

        return {"message": "Webhook processed", "event_id": payload.event_id, "event_type": payload.event_type}

    except Exception as exc:
        dead_letter_queue.append({
            "event_id":   payload.event_id,
            "payload":    payload.model_dump(),
            "error":      str(exc),
            "queued_at":  datetime.utcnow().isoformat(),
        })
        raise HTTPException(
            status_code=500,
            detail=f"Webhook processing failed — added to dead-letter queue. Error: {exc}",
        )


@app.get("/webhooks/dead-letter")
async def get_dead_letter_queue():
    return {"count": len(dead_letter_queue), "items": dead_letter_queue}


@app.get("/users/{user_id}")
async def get_user(user_id: str):
    user = users_db.get(user_id)
    if not user:
        raise HTTPException(status_code=404, detail="User not found")
    return user


# FIX 3: CIRCUIT BREAKER + ASYNC TIMEOUT — LLM endpoint

class LLMRequest(BaseModel):
    prompt: str
    user_id: Optional[str] = None


@app.post("/llm/generate")
async def llm_generate(req: LLMRequest):
    """
    FIX 3 — Circuit Breaker + asyncio timeout.

    - If circuit is OPEN (LLM has been failing), return a cached fallback instantly.
    - Otherwise, wrap the LLM call in asyncio.wait_for() with a tight timeout.
    - On success → record_success() (resets breaker).
    - On failure → record_failure() (increments counter; trips at THRESHOLD).
    """
    if not llm_circuit.can_attempt():
        return {
            "source":   "fallback",
            "response": "⚠️ AI assistant is temporarily unavailable. Please try again in a moment.",
            "circuit":  llm_circuit.state,
        }

    try:
        result = await asyncio.wait_for(
            _simulate_llm_call(req.prompt),
            timeout=llm_circuit.REQUEST_TIMEOUT,
        )
        llm_circuit.record_success()
        return {"source": "llm", "response": result, "circuit": llm_circuit.state}

    except asyncio.TimeoutError:
        llm_circuit.record_failure()
        raise HTTPException(
            status_code=503,
            detail={
                "error":   "LLM request timed out",
                "circuit": llm_circuit.state,
                "hint":    "Retry shortly or use fallback.",
            },
        )
    except Exception as exc:
        llm_circuit.record_failure()
        raise HTTPException(status_code=502, detail=f"LLM error: {exc}")


@app.get("/llm/circuit-status")
async def circuit_status():
    return {
        "state":         llm_circuit.state,
        "failure_count": llm_circuit.failure_count,
        "threshold":     llm_circuit.FAILURE_THRESHOLD,
        "timeout_s":     llm_circuit.REQUEST_TIMEOUT,
    }

@app.post("/test/llm/set-hanging")
async def set_llm_hanging(hang: bool = True):
    global _llm_should_hang
    _llm_should_hang = hang
    return {"llm_hanging": _llm_should_hang}

@app.post("/test/llm/reset-circuit")
async def reset_circuit():
    llm_circuit.state         = CircuitState.CLOSED
    llm_circuit.failure_count = 0
    return {"circuit": llm_circuit.state}

@app.post("/test/webhooks/reset")
async def reset_webhooks():
    processed_webhooks.clear()
    dead_letter_queue.clear()
    return {"message": "Webhook state cleared"}

@app.post("/test/documents/reset")
async def reset_documents():
    documents_db["doc-001"] = {
        "id": "doc-001",
        "title": "Intro to Distributed Systems",
        "content": "Original content here.",
        "version": 1,
        "updated_at": datetime.utcnow().isoformat(),
    }
    return {"message": "Documents reset"}
