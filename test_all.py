"""
StudySync – Test Suite
Covers all three distributed-systems problems.

Run:
    pip install httpx pytest pytest-asyncio --break-system-packages
    uvicorn app.main:app --port 8000 &
    python tests/test_all.py
"""

import asyncio, httpx, time

BASE = "http://localhost:8000"

GREEN = "\033[92m"
RED   = "\033[91m"
CYAN  = "\033[96m"
BOLD  = "\033[1m"
RESET = "\033[0m"

def hdr(title: str):
    print(f"\n{BOLD}{CYAN}{'─'*60}{RESET}")
    print(f"{BOLD}{CYAN}  {title}{RESET}")
    print(f"{BOLD}{CYAN}{'─'*60}{RESET}")

def ok(msg):  print(f"  {GREEN}✓ {msg}{RESET}")
def err(msg): print(f"  {RED}✗ {msg}{RESET}")


# ══════════════════════════════════════════════
# PROBLEM 1 – Optimistic Locking
# ══════════════════════════════════════════════
async def test_optimistic_locking(client: httpx.AsyncClient):
    hdr("PROBLEM 1 — Optimistic Locking (Lost-Update Prevention)")

    # Fetch initial doc
    r = await client.get(f"{BASE}/documents/doc-1")
    doc = r.json()
    print(f"  Initial: version={doc['version']}, content='{doc['content'][:40]}'")

    # User A updates successfully
    r_a = await client.put(f"{BASE}/documents/doc-1", json={
        "content": "User A's changes",
        "expected_version": doc["version"],
    })
    assert r_a.status_code == 200, f"User A failed: {r_a.text}"
    ok(f"User A saved (new version={r_a.json()['version']})")

    # User B tries with stale version → must get 409
    r_b = await client.put(f"{BASE}/documents/doc-1", json={
        "content": "User B's stale changes",
        "expected_version": doc["version"],   # same old version
    })
    assert r_b.status_code == 409, f"Expected 409, got {r_b.status_code}"
    ok(f"User B correctly rejected (409 Conflict): {r_b.json()['detail']['error']}")

    # User B re-fetches and retries → must succeed
    r_refetch = await client.get(f"{BASE}/documents/doc-1")
    new_doc = r_refetch.json()
    r_b2 = await client.put(f"{BASE}/documents/doc-1", json={
        "content": "User B's merged changes",
        "expected_version": new_doc["version"],
    })
    assert r_b2.status_code == 200
    ok(f"User B retried successfully (version={r_b2.json()['version']})")


# ══════════════════════════════════════════════
# PROBLEM 2 – Idempotent Webhook
# ══════════════════════════════════════════════
async def test_idempotent_webhook(client: httpx.AsyncClient):
    hdr("PROBLEM 2 — Idempotent Webhooks (Clerk Subscription Cancelled)")

    user_id = "user-clerk-123"
    key     = "evt_idem_abc999"
    payload = {
        "event_type":       "subscription.cancelled",
        "user_id":          user_id,
        "idempotency_key":  key,
    }

    # Confirm user is premium
    r = await client.get(f"{BASE}/users/{user_id}/premium")
    assert r.json()["is_premium"] is True
    ok("User starts as premium=True")

    # Fire webhook once
    r1 = await client.post(f"{BASE}/webhooks/clerk", json=payload)
    assert r1.json()["status"] == "processed"
    ok("Webhook processed (first delivery)")

    # Simulate network retry → same webhook fires again
    r2 = await client.post(f"{BASE}/webhooks/clerk", json=payload)
    assert r2.json()["status"] == "already_processed"
    ok("Duplicate webhook safely deduplicated (idempotent)")

    # User should now be free
    r = await client.get(f"{BASE}/users/{user_id}/premium")
    assert r.json()["is_premium"] is False
    ok("User is now premium=False ✓ (subscription correctly cancelled)")


# ══════════════════════════════════════════════
# PROBLEM 3 – Circuit Breaker
# ══════════════════════════════════════════════
async def test_circuit_breaker(client: httpx.AsyncClient):
    hdr("PROBLEM 3 — Circuit Breaker (LLM Fault Tolerance)")

    prompt = {"prompt": "Explain photosynthesis"}

    # ── Phase 1: normal operation ─────────────
    print("\n  [Phase 1] LLM healthy – circuit CLOSED")
    await client.post(f"{BASE}/llm/set-fail-mode", json={"fail": False})
    r = await client.post(f"{BASE}/llm/ask", json=prompt)
    assert r.status_code == 200
    assert r.json()["source"] == "llm"
    ok(f"Got real LLM response: {r.json()['response'][:50]}")

    # ── Phase 2: LLM starts failing ──────────
    print("\n  [Phase 2] LLM broken – tripping circuit after 3 failures")
    await client.post(f"{BASE}/llm/set-fail-mode", json={"fail": True})

    for i in range(3):
        r = await client.post(f"{BASE}/llm/ask", json=prompt)
        status_val = r.json().get("circuit", {}).get("state", "?")
        print(f"    Attempt {i+1}: HTTP {r.status_code} | circuit={status_val}")

    # ── Phase 3: circuit is OPEN → instant fallback ──
    print("\n  [Phase 3] Circuit OPEN – all calls get instant fallback")
    r = await client.post(f"{BASE}/llm/ask", json=prompt)
    assert r.status_code == 503
    data = r.json()
    assert data["source"] == "fallback"
    assert data["circuit"]["state"] == "OPEN"
    ok(f"Fallback returned: '{data['response'][:60]}…'")
    ok(f"Circuit state: {data['circuit']['state']}")

    # Verify header present
    assert r.headers.get("x-student-id") == "BSCS23086", "Missing X-Student-ID header!"
    ok(f"X-Student-ID header present: {r.headers['x-student-id']}")

    # ── Phase 4: recovery ─────────────────────
    print(f"\n  [Phase 4] Waiting for recovery timeout (10 s)…")
    await client.post(f"{BASE}/llm/set-fail-mode", json={"fail": False})
    await asyncio.sleep(11)

    r = await client.post(f"{BASE}/llm/ask", json=prompt)
    assert r.status_code == 200
    assert r.json()["source"] == "llm"
    ok(f"Circuit recovered → CLOSED | response: {r.json()['response'][:50]}")


# ══════════════════════════════════════════════
# HEADER CHECK
# ══════════════════════════════════════════════
async def test_student_header(client: httpx.AsyncClient):
    hdr("MIDDLEWARE — X-Student-ID Header Present on All Responses")
    routes = ["/health", "/documents/doc-1", "/llm/circuit-status"]
    for route in routes:
        r = await client.get(f"{BASE}{route}")
        hdr_val = r.headers.get("x-student-id", "MISSING")
        if hdr_val != "MISSING":
            ok(f"{route:30s} → X-Student-ID: {hdr_val}")
        else:
            err(f"{route:30s} → X-Student-ID MISSING!")


# ══════════════════════════════════════════════
# MAIN
# ══════════════════════════════════════════════
async def main():
    print(f"\n{BOLD}StudySync – Distributed Systems Test Suite{RESET}")
    print(f"Target: {BASE}\n")

    async with httpx.AsyncClient(timeout=30) as client:
        # Wait for server
        for _ in range(10):
            try:
                await client.get(f"{BASE}/health")
                break
            except Exception:
                time.sleep(1)

        await test_student_header(client)
        await test_optimistic_locking(client)
        await test_idempotent_webhook(client)
        await test_circuit_breaker(client)

    print(f"\n{BOLD}{GREEN}All tests passed! ✓{RESET}\n")

if __name__ == "__main__":
    asyncio.run(main())
