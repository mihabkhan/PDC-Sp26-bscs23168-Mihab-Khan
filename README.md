# Mihab Khan — bscs23168

## StudySync — PDC Assignment 


| # | Problem | Fix |
|---|---------|-----|
| 1 | Lost Update (concurrent document edits) | Optimistic Locking with `version` field |
| 2 | Dropped Clerk webhook → ghost premium user | Idempotency keys + dead-letter queue |
| 3 | Synchronous LLM call hangs entire server | Circuit Breaker + `asyncio.wait_for` timeout |

---

## How to Run

### 1. Install dependencies
```bash
pip install -r requirements.txt
```

### 2. Start the API server
```bash
uvicorn app.main:app --reload
```
Server runs at `http://127.0.0.1:8000`  
Interactive docs: `http://127.0.0.1:8000/docs`

### 3. Run the demo / tests (in a second terminal)
```bash
python tests/test_all.py
```

This script walks through all three problems, showing the **failure** scenario first, then the **fixed** behaviour.

---

## API Endpoints

### Documents (Problem 1 — Optimistic Locking)
| Method | Path | Description |
|--------|------|-------------|
| GET | `/documents/{id}` | Fetch document (includes `version`) |
| PUT | `/documents/{id}` | Update — requires `version` field; returns 409 on conflict |

### Webhooks (Problem 2 — Idempotency)
| Method | Path | Description |
|--------|------|-------------|
| POST | `/webhooks/clerk` | Receive Clerk event (idempotent) |
| GET | `/webhooks/dead-letter` | Inspect failed events |

### LLM (Problem 3 — Circuit Breaker)
| Method | Path | Description |
|--------|------|-------------|
| POST | `/llm/generate` | Generate response (with circuit breaker) |
| GET | `/llm/circuit-status` | Inspect circuit state |

### Test Controls (demo only)
| Method | Path | Description |
|--------|------|-------------|
| POST | `/test/llm/set-hanging?hang=true` | Simulate LLM going down |
| POST | `/test/llm/reset-circuit` | Reset circuit breaker |
| POST | `/test/documents/reset` | Reset documents DB |
| POST | `/test/webhooks/reset` | Clear processed webhook log |

---

## Required Header
Every API response includes:
```
X-Student-ID: YOUR-STUDENT-ID
```
Implemented as FastAPI middleware in `app/main.py`.

---

## Project Structure
```
studysync/
├── app/
│   └── main.py         
├── tests/
│   └── test_all.py     
├── requirements.txt
└── README.md
```
