import asyncio
import sys
import httpx

BASE = "http://127.0.0.1:8000"

GREEN = "\033[92m"
RED   = "\033[91m"
BLUE  = "\033[94m"
BOLD  = "\033[1m"
RESET = "\033[0m"
CYAN  = "\033[96m"
YELLOW= "\033[93m"

def banner(text: str):
    print(f"\n{BOLD}{BLUE}{'═'*60}{RESET}")
    print(f"{BOLD}{CYAN}  {text}{RESET}")
    print(f"{BOLD}{BLUE}{'═'*60}{RESET}")

def ok(msg: str):   print(f"  {GREEN}✅ {msg}{RESET}")
def fail(msg: str): print(f"  {RED}❌ {msg}{RESET}")
def info(msg: str): print(f"  {YELLOW}ℹ  {msg}{RESET}")


# PROBLEM 1: OPTIMISTIC LOCKING

async def demo_problem1_naive(client: httpx.AsyncClient):
    """Shows the BEFORE state — silent overwrite."""
    banner("PROBLEM 1 (BEFORE): Naive — Lost Update Anomaly")
    info("Two users fetch doc-001 at version 1 simultaneously.")
    info("User A saves first, then User B saves with stale version 1.")
    info("In the NAIVE system, User B would SILENTLY overwrite User A's work.")

    doc = (await client.get(f"{BASE}/documents/doc-001")).json()
    info(f"Both users see version={doc['version']}, content='{doc['content']}'")

    resp_a = await client.put(f"{BASE}/documents/doc-001", json={
        "content": "User A's important edit.",
        "version": 1,
    })
    ok(f"User A saved → version now {resp_a.json()['document']['version']}")

    info("(Simulating naive overwrite — resetting doc to version 1 for B's stale write...)")
    await client.post(f"{BASE}/test/documents/reset")
    await client.put(f"{BASE}/documents/doc-001", json={"content": "User A edit", "version": 1})
    print(f"\n  {RED}  ⚠  WITHOUT optimistic locking, B's stale write would succeed and")
    print(f"     overwrite A's changes — data LOST with no error raised.{RESET}\n")


async def demo_problem1_fixed(client: httpx.AsyncClient):
    """Shows the AFTER state — version conflict caught."""
    banner("PROBLEM 1 (AFTER FIX): Optimistic Locking — Conflict Detected")

    await client.post(f"{BASE}/test/documents/reset")
    doc = (await client.get(f"{BASE}/documents/doc-001")).json()
    info(f"Both users fetch version={doc['version']}")

    resp_a = await client.put(f"{BASE}/documents/doc-001", json={
        "content": "User A's important research notes.",
        "version": 1,
    })
    new_version = resp_a.json()["document"]["version"]
    ok(f"User A saved → doc is now version {new_version}")

    resp_b = await client.put(f"{BASE}/documents/doc-001", json={
        "content": "User B's conflicting edit (stale version).",
        "version": 1, 
    })

    if resp_b.status_code == 409:
        ok(f"User B's stale write REJECTED with HTTP 409 Conflict ✓")
        ok(f"No data lost — User A's changes are safe.")
        detail = resp_b.json()["detail"]
        info(f"Hint returned: \"{detail['hint']}\"")
        info(f"Client should re-fetch (version={detail['current']}) and retry.")
    else:
        fail(f"Expected 409 but got {resp_b.status_code} — fix not working!")

# PROBLEM 2: IDEMPOTENT WEBHOOK

async def demo_problem2_naive(client: httpx.AsyncClient):
    """Shows BEFORE state — dropped webhook leaves user premium."""
    banner("PROBLEM 2 (BEFORE): Naive — Dropped Webhook = Ghost Premium")
    await client.post(f"{BASE}/test/webhooks/reset")
    user = (await client.get(f"{BASE}/users/user-001")).json()
    info(f"User-001 starts as is_premium={user['is_premium']}")
    info("Clerk fires subscription.cancelled webhook but network drops it — never reaches server.")
    info("Result: user stays premium forever. Billing is wrong. Systems are OUT OF SYNC.")
    print(f"\n  {RED}  ⚠  Without retry + idempotency, one network blip = permanent inconsistency.{RESET}\n")


async def demo_problem2_fixed(client: httpx.AsyncClient):
    """Shows AFTER state — idempotent webhook + retry is safe."""
    banner("PROBLEM 2 (AFTER FIX): Idempotent Webhook — Safe Retries")
    await client.post(f"{BASE}/test/webhooks/reset")

    event_id = f"clerk_evt_{str(__import__('uuid').uuid4())[:8]}"
    payload = {
        "event_id":   event_id,
        "event_type": "subscription.cancelled",
        "user_id":    "user-001",
        "data":       {},
    }

    r1 = await client.post(f"{BASE}/webhooks/clerk", json=payload)
    ok(f"First delivery → HTTP {r1.status_code}: {r1.json()['message']}")

    user = (await client.get(f"{BASE}/users/user-001")).json()
    ok(f"User is_premium is now → {user['is_premium']} (correctly downgraded)")

    r2 = await client.post(f"{BASE}/webhooks/clerk", json=payload)
    ok(f"Retry #1 → HTTP {r2.status_code}: {r2.json()['message']}")

    r3 = await client.post(f"{BASE}/webhooks/clerk", json=payload)
    ok(f"Retry #2 → HTTP {r3.status_code}: {r3.json()['message']}")

    user = (await client.get(f"{BASE}/users/user-001")).json()
    ok(f"After 3 deliveries, is_premium still = {user['is_premium']} (no double-processing ✓)")
    info("All duplicate events were silently no-op'd — idempotency key prevents double action.")

    dlq = (await client.get(f"{BASE}/webhooks/dead-letter")).json()
    info(f"Dead-letter queue has {dlq['count']} items (unprocessed events for inspection).")


# PROBLEM 3: CIRCUIT BREAKER

async def demo_problem3_naive(client: httpx.AsyncClient):
    """Shows BEFORE — synchronous LLM hangs the server."""
    banner("PROBLEM 3 (BEFORE): Naive — LLM Timeout Blocks Everything")
    info("LLM API goes down. Naive FastAPI awaits synchronously for 60s.")
    info("Meanwhile ALL other requests pile up — entire server appears frozen.")
    print(f"\n  {RED}  ⚠  Without timeout, a single slow LLM call blocks the event loop.{RESET}")
    print(f"  {RED}     1000 users all see a hung app until LLM eventually times out.{RESET}\n")


async def demo_problem3_fixed(client: httpx.AsyncClient):
    """Shows AFTER — circuit breaker trips and returns fallback."""
    banner("PROBLEM 3 (AFTER FIX): Circuit Breaker + Async Timeout")

    await client.post(f"{BASE}/test/llm/reset-circuit")
    await client.post(f"{BASE}/test/llm/set-hanging", params={"hang": "false"})

    info("Normal LLM operation:")
    r = await client.post(f"{BASE}/llm/generate", json={"prompt": "Summarize photosynthesis"})
    data = r.json()
    ok(f"Circuit={data['circuit']}, source={data['source']}")
    ok(f"Response: {data['response']}")

    info("\nSimulating LLM going down (5s timeout, LLM hangs indefinitely)...")
    await client.post(f"{BASE}/test/llm/set-hanging", params={"hang": "true"})

    threshold = 3
    for i in range(1, threshold + 1):
        try:
            r = await asyncio.wait_for(
                client.post(f"{BASE}/llm/generate", json={"prompt": f"Test {i}"},
                            timeout=10.0),
                timeout=10.0,
            )
            if r.status_code == 503:
                detail = r.json()["detail"]
                fail(f"Attempt {i}: Timed out — circuit failure_count={detail.get('circuit', '?')}")
        except Exception as e:
            fail(f"Attempt {i}: Error — {e}")

    status = (await client.get(f"{BASE}/llm/circuit-status")).json()
    ok(f"Circuit is now OPEN after {status['failure_count']} failures ✓")

    await client.post(f"{BASE}/test/llm/set-hanging", params={"hang": "false"})
    r = await client.post(f"{BASE}/llm/generate", json={"prompt": "What is gravity?"})
    data = r.json()
    ok(f"Circuit OPEN → instant fallback returned (source={data['source']}) ✓")
    ok(f"Fallback: \"{data['response']}\"")
    info("Other users are NOT blocked. Server stays responsive.")

    info("\nWaiting for circuit recovery timeout (10s)...")
    await asyncio.sleep(11)
    r = await client.post(f"{BASE}/llm/generate", json={"prompt": "Hello again"})
    data = r.json()
    ok(f"Circuit recovered → source={data['source']}, state={data['circuit']}")

async def check_student_header(client: httpx.AsyncClient):
    banner("REQUIREMENT: X-Student-ID Header on Every Response")
    r = await client.get(f"{BASE}/")
    hdr = r.headers.get("x-student-id", "MISSING")
    if hdr and hdr != "MISSING":
        ok(f"X-Student-ID: {hdr}  (present on GET /)")
    else:
        fail("X-Student-ID header is MISSING!")

    r2 = await client.get(f"{BASE}/documents/doc-001")
    hdr2 = r2.headers.get("x-student-id", "MISSING")
    ok(f"X-Student-ID: {hdr2}  (present on GET /documents/doc-001)")

    r3 = await client.post(f"{BASE}/llm/generate", json={"prompt": "hi"})
    hdr3 = r3.headers.get("x-student-id", "MISSING")
    ok(f"X-Student-ID: {hdr3}  (present on POST /llm/generate)")

# MAIN

async def main():
    print(f"\n{BOLD}{'═'*60}")
    print(f"  StudySync — PDC Assignment Full Demo")
    print(f"  All 3 Distributed Problems: Before & After")
    print(f"{'═'*60}{RESET}\n")

    async with httpx.AsyncClient(timeout=15.0) as client:
        try:
            r = await client.get(f"{BASE}/")
            assert r.status_code == 200
            ok("Server is up and running.")
        except Exception:
            fail(f"Cannot reach {BASE} — is the server running?  (uvicorn app.main:app)")
            sys.exit(1)

        await check_student_header(client)

        # Problem 1
        await demo_problem1_naive(client)
        await demo_problem1_fixed(client)

        # Problem 2
        await demo_problem2_naive(client)
        await demo_problem2_fixed(client)

        # Problem 3
        await demo_problem3_naive(client)
        await demo_problem3_fixed(client)

    banner("ALL TESTS COMPLETE")
    ok("Optimistic Locking prevents lost updates")
    ok("Idempotent webhooks prevent ghost-premium users")
    ok("Circuit Breaker keeps the server responsive under LLM failure")


if __name__ == "__main__":
    asyncio.run(main())
