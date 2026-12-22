#!/usr/bin/env python3
"""
Reproducible benchmark for Article 1 (Back to Basics):
AI-generated async Python + SQLite service collapsing under 50 concurrent clients,
fixed step-by-step using 4 CS fundamentals:
  Stage 0: Naive AI-generated async def (blocking event loop + DELETE journal + N+1 + no composite index)
  Stage 1: Offload blocking CPU/DB work to bounded ThreadPoolExecutor (fixes event-loop lag)
  Stage 2: SQLite WAL mode + busy_timeout + batched write transactions (fixes lock contention)
  Stage 3: Eliminate N+1 queries with batched IN (...) fetch (21 queries -> 2 queries)
  Stage 4: Add composite B-Tree index + FK index (SCAN -> SEARCH in EXPLAIN QUERY PLAN)
"""
import asyncio
import concurrent.futures
import hashlib
import json
import os
import platform
import random
import sqlite3
import statistics
import time

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DB_PATH = os.path.join(BASE_DIR, "bench.db")
OUT_PATH = os.path.join(BASE_DIR, "results.json")

N_ORDERS = 120_000
N_TENANTS = 80
STATUSES = ("pending", "paid", "shipped", "cancelled", "refunded")
CONCURRENCY = 50
READ_REQUESTS_PER_STAGE = 150   # 50 concurrent clients x 3 requests each
WRITE_EVENTS_COUNT = 200        # concurrent audit/event writes during load


def pct(values, p):
    if not values:
        return 0.0
    s = sorted(values)
    idx = min(len(s) - 1, max(0, int(round((p / 100.0) * (len(s) - 1)))))
    return s[idx]


def build_database(path: str):
    if os.path.exists(path):
        os.remove(path)
    for suffix in ("-wal", "-shm", "-journal"):
        if os.path.exists(path + suffix):
            os.remove(path + suffix)

    rng = random.Random(42)
    conn = sqlite3.connect(path)
    conn.execute("PRAGMA synchronous = OFF")
    conn.execute("PRAGMA journal_mode = MEMORY")
    conn.executescript("""
        CREATE TABLE orders (
            id INTEGER PRIMARY KEY,
            tenant_id INTEGER NOT NULL,
            status TEXT NOT NULL,
            amount_cents INTEGER NOT NULL,
            created_at INTEGER NOT NULL,
            payload TEXT NOT NULL
        );
        CREATE TABLE order_items (
            id INTEGER PRIMARY KEY,
            order_id INTEGER NOT NULL,
            sku TEXT NOT NULL,
            qty INTEGER NOT NULL,
            price_cents INTEGER NOT NULL
        );
        CREATE TABLE audit_events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            tenant_id INTEGER NOT NULL,
            event_type TEXT NOT NULL,
            created_at INTEGER NOT NULL
        );
    """)

    base_ts = 1735000000
    orders_batch = []
    items_batch = []
    item_id = 1
    for oid in range(1, N_ORDERS + 1):
        tid = rng.randint(1, N_TENANTS)
        st = STATUSES[oid % len(STATUSES)]
        amt = rng.randint(500, 150_000)
        ts = base_ts + rng.randint(0, 30 * 86400)
        orders_batch.append((oid, tid, st, amt, ts, f"order-{oid}-meta"))
        n_items = rng.randint(2, 4)
        for j in range(n_items):
            items_batch.append((item_id, oid, f"SKU-{rng.randint(100, 999)}", rng.randint(1, 5), amt // n_items))
            item_id += 1
        if len(orders_batch) >= 10_000:
            conn.executemany("INSERT INTO orders VALUES (?,?,?,?,?,?)", orders_batch)
            conn.executemany("INSERT INTO order_items VALUES (?,?,?,?,?)", items_batch)
            orders_batch.clear()
            items_batch.clear()
    if orders_batch:
        conn.executemany("INSERT INTO orders VALUES (?,?,?,?,?,?)", orders_batch)
        conn.executemany("INSERT INTO order_items VALUES (?,?,?,?,?)", items_batch)
    conn.commit()
    total_items = conn.execute("SELECT COUNT(*) FROM order_items").fetchone()[0]
    conn.execute("PRAGMA journal_mode = DELETE")
    conn.execute("PRAGMA synchronous = FULL")
    conn.close()
    return total_items


def get_query_plans(path: str):
    conn = sqlite3.connect(path)
    p1 = conn.execute(
        "EXPLAIN QUERY PLAN SELECT id, amount_cents, created_at FROM orders "
        "WHERE tenant_id = ? AND status = ? ORDER BY created_at DESC LIMIT 20",
        (7, "paid")
    ).fetchall()
    p2 = conn.execute(
        "EXPLAIN QUERY PLAN SELECT order_id, sku, qty, price_cents FROM order_items WHERE order_id = ?",
        (100,)
    ).fetchall()
    p3 = conn.execute(
        "EXPLAIN QUERY PLAN SELECT order_id, sku, qty, price_cents FROM order_items WHERE order_id IN (1,2,3,4,5)"
    ).fetchall()
    conn.close()
    return {
        "orders_feed": [r[3] for r in p1],
        "items_single": [r[3] for r in p2],
        "items_batch_in": [r[3] for r in p3],
    }


def sign_response(tenant_id: int, total_cents: int) -> str:
    # Realistic CPU-bound work (e.g., HMAC/PBKDF2 audit token or signature) ~2ms
    return hashlib.pbkdf2_hmac("sha256", f"{tenant_id}:{total_cents}".encode(), b"salt-v1", 3000).hex()[:16]


def fetch_feed_sync(path: str, tenant_id: int, status: str, use_batch: bool, wal_timeout: float):
    conn = sqlite3.connect(path, timeout=wal_timeout)
    try:
        rows = conn.execute(
            "SELECT id, amount_cents, created_at FROM orders "
            "WHERE tenant_id = ? AND status = ? ORDER BY created_at DESC LIMIT 20",
            (tenant_id, status)
        ).fetchall()
        queries = 1
        order_ids = [r[0] for r in rows]
        items_by_order = {}
        if not use_batch:
            # Classic N+1 pattern
            for oid in order_ids:
                items_by_order[oid] = conn.execute(
                    "SELECT sku, qty, price_cents FROM order_items WHERE order_id = ?",
                    (oid,)
                ).fetchall()
                queries += 1
        else:
            if order_ids:
                placeholders = ",".join("?" for _ in order_ids)
                for oid, sku, qty, price in conn.execute(
                    f"SELECT order_id, sku, qty, price_cents FROM order_items WHERE order_id IN ({placeholders})",
                    order_ids
                ).fetchall():
                    items_by_order.setdefault(oid, []).append((sku, qty, price))
                queries += 1
        total_cents = sum(r[1] for r in rows)
        sig = sign_response(tenant_id, total_cents)
        return len(rows), sum(len(v) for v in items_by_order.values()), queries, sig
    finally:
        conn.close()


def write_single_event_sync(path: str, tenant_id: int, timeout: float):
    conn = sqlite3.connect(path, timeout=timeout)
    try:
        conn.execute(
            "INSERT INTO audit_events (tenant_id, event_type, created_at) VALUES (?, ?, ?)",
            (tenant_id, "feed_view", int(time.time()))
        )
        conn.commit()
    finally:
        conn.close()


def write_batch_events_sync(path: str, events: list, timeout: float):
    conn = sqlite3.connect(path, timeout=timeout)
    try:
        conn.execute("BEGIN IMMEDIATE")
        conn.executemany(
            "INSERT INTO audit_events (tenant_id, event_type, created_at) VALUES (?, ?, ?)",
            events
        )
        conn.commit()
    finally:
        conn.close()


async def measure_stage(
    name: str,
    offload_threads: bool,
    use_wal_and_batch_writes: bool,
    use_batch_reads: bool,
    n_reads: int = READ_REQUESTS_PER_STAGE,
    n_writes: int = WRITE_EVENTS_COUNT,
):
    # Configure journal mode
    conn = sqlite3.connect(DB_PATH)
    if use_wal_and_batch_writes:
        conn.execute("PRAGMA journal_mode = WAL")
        conn.execute("PRAGMA synchronous = NORMAL")
    else:
        conn.execute("PRAGMA journal_mode = DELETE")
        conn.execute("PRAGMA synchronous = FULL")
    conn.execute("DELETE FROM audit_events")
    conn.commit()
    conn.close()

    timeout = 5.0 if use_wal_and_batch_writes else 0.05
    loop = asyncio.get_running_loop()
    executor = concurrent.futures.ThreadPoolExecutor(max_workers=8) if offload_threads else None

    # Event-loop lag monitor: wakes every 10ms and records overshoot
    lag_samples_ms = []
    stop_monitor = False

    async def lag_monitor():
        interval = 0.010
        while not stop_monitor:
            t0 = time.perf_counter()
            await asyncio.sleep(interval)
            lag_ms = max(0.0, (time.perf_counter() - t0 - interval) * 1000.0)
            lag_samples_ms.append(lag_ms)

    monitor_task = asyncio.create_task(lag_monitor())

    read_latencies_ms = []
    e2e_latencies_ms = []
    read_errors = 0
    write_errors = 0
    queries_per_req = []

    sem = asyncio.Semaphore(CONCURRENCY)

    async def do_read(i: int):
        nonlocal read_errors
        tid = (i % N_TENANTS) + 1
        t_submit = time.perf_counter()
        async with sem:
            t0 = time.perf_counter()
            try:
                if offload_threads:
                    _, _, q_cnt, _ = await loop.run_in_executor(
                        executor, fetch_feed_sync, DB_PATH, tid, "paid", use_batch_reads, timeout
                    )
                else:
                    # Naive AI pattern: sync I/O + CPU directly inside async def!
                    _, _, q_cnt, _ = fetch_feed_sync(DB_PATH, tid, "paid", use_batch_reads, timeout)
                queries_per_req.append(q_cnt)
            except sqlite3.OperationalError:
                read_errors += 1
            now = time.perf_counter()
            read_latencies_ms.append((now - t0) * 1000.0)
            e2e_latencies_ms.append((now - t_submit) * 1000.0)

    write_queue = []

    async def do_write(i: int):
        nonlocal write_errors
        tid = (i % N_TENANTS) + 1
        if use_wal_and_batch_writes:
            write_queue.append((tid, "feed_view", int(time.time())))
            return
        async with sem:
            try:
                if offload_threads:
                    await loop.run_in_executor(executor, write_single_event_sync, DB_PATH, tid, timeout)
                else:
                    write_single_event_sync(DB_PATH, tid, timeout)
            except sqlite3.OperationalError:
                write_errors += 1

    async def flush_batches():
        nonlocal write_errors
        # Flush in batches of 50 while reads run
        flushed = 0
        while flushed < n_writes:
            await asyncio.sleep(0.02)
            if write_queue:
                batch = write_queue[:50]
                del write_queue[:50]
                try:
                    if offload_threads:
                        await loop.run_in_executor(executor, write_batch_events_sync, DB_PATH, batch, timeout)
                    else:
                        write_batch_events_sync(DB_PATH, batch, timeout)
                except sqlite3.OperationalError:
                    write_errors += len(batch)
                flushed += len(batch)

    t_start = time.perf_counter()
    tasks = [asyncio.create_task(do_read(i)) for i in range(n_reads)]
    tasks += [asyncio.create_task(do_write(i)) for i in range(n_writes)]
    if use_wal_and_batch_writes:
        tasks.append(asyncio.create_task(flush_batches()))
    await asyncio.gather(*tasks)
    elapsed_s = time.perf_counter() - t_start

    stop_monitor = True
    await monitor_task
    if executor:
        executor.shutdown(wait=True)

    # Also measure standalone write throughput (200 events)
    t_w0 = time.perf_counter()
    w_events = [((i % N_TENANTS) + 1, "bench_write", int(time.time())) for i in range(500)]
    if use_wal_and_batch_writes:
        write_batch_events_sync(DB_PATH, w_events, 5.0)
    else:
        for ev in w_events[:100]:
            write_single_event_sync(DB_PATH, ev[0], 5.0)
    w_elapsed = time.perf_counter() - t_w0
    write_eps = (len(w_events) if use_wal_and_batch_writes else 100) / w_elapsed

    res = {
        "stage": name,
        "elapsed_s": round(elapsed_s, 3),
        "read_rps": round((n_reads - read_errors) / elapsed_s, 2),
        "read_p50_ms": round(pct(read_latencies_ms, 50), 2),
        "read_p95_ms": round(pct(read_latencies_ms, 95), 2),
        "read_p99_ms": round(pct(read_latencies_ms, 99), 2),
        "e2e_p50_ms": round(pct(e2e_latencies_ms, 50), 2),
        "e2e_p95_ms": round(pct(e2e_latencies_ms, 95), 2),
        "e2e_p99_ms": round(pct(e2e_latencies_ms, 99), 2),
        "read_errors": read_errors,
        "write_errors": write_errors,
        "queries_per_req": round(statistics.mean(queries_per_req), 1) if queries_per_req else 0,
        "event_loop_lag_p50_ms": round(pct(lag_samples_ms, 50), 2),
        "event_loop_lag_p95_ms": round(pct(lag_samples_ms, 95), 2),
        "event_loop_lag_max_ms": round(max(lag_samples_ms) if lag_samples_ms else 0.0, 2),
        "write_throughput_eps": round(write_eps, 1),
    }
    print(f"[{name}] RPS={res['read_rps']:7.1f}  e2e_p95={res['e2e_p95_ms']:8.1f}ms  hdl_p95={res['read_p95_ms']:7.1f}ms  lag_max={res['event_loop_lag_max_ms']:7.1f}ms  q/req={res['queries_per_req']:4.1f}  r_err={read_errors} w_err={write_errors}  w_eps={res['write_throughput_eps']}")
    return res


async def main():
    print("Building SQLite database (120k orders, ~360k order_items)...")
    t0 = time.perf_counter()
    total_items = build_database(DB_PATH)
    db_size_mb = round(os.path.getsize(DB_PATH) / (1024 * 1024), 2)
    print(f"DB built in {time.perf_counter() - t0:.2f}s: {N_ORDERS} orders, {total_items} order_items, {db_size_mb} MB")

    plans_before = get_query_plans(DB_PATH)
    print("Plans BEFORE indexes:", json.dumps(plans_before, ensure_ascii=False))

    stages = []
    # Stage 0: Naive AI baseline (use fewer reads=50 so it doesn't take 5 minutes if very slow, let's check!)
    # Wait: let's time 1 query first to pick a clean uniform n_reads across stages!
    t1 = time.perf_counter()
    fetch_feed_sync(DB_PATH, 1, "paid", use_batch=False, wal_timeout=5.0)
    single_n1_ms = (time.perf_counter() - t1) * 1000.0
    print(f"Single unindexed N+1 request: {single_n1_ms:.1f} ms")

    n_reads = 60 if single_n1_ms > 200 else 150
    print(f"Using n_reads={n_reads}, concurrency={CONCURRENCY}, n_writes={WRITE_EVENTS_COUNT}")

    stages.append(await measure_stage(
        "0_ai_naive",
        offload_threads=False,
        use_wal_and_batch_writes=False,
        use_batch_reads=False,
        n_reads=n_reads,
    ))
    stages.append(await measure_stage(
        "1_threadpool_offload",
        offload_threads=True,
        use_wal_and_batch_writes=False,
        use_batch_reads=False,
        n_reads=n_reads,
    ))
    stages.append(await measure_stage(
        "2_wal_and_batch_writes",
        offload_threads=True,
        use_wal_and_batch_writes=True,
        use_batch_reads=False,
        n_reads=n_reads,
    ))
    stages.append(await measure_stage(
        "3_no_n_plus_1",
        offload_threads=True,
        use_wal_and_batch_writes=True,
        use_batch_reads=True,
        n_reads=n_reads,
    ))

    # Now add composite B-Tree index + FK index
    conn = sqlite3.connect(DB_PATH)
    t_idx = time.perf_counter()
    conn.execute("CREATE INDEX idx_orders_tenant_status_created ON orders(tenant_id, status, created_at DESC)")
    conn.execute("CREATE INDEX idx_items_order_id ON order_items(order_id)")
    conn.execute("ANALYZE")
    conn.commit()
    idx_time_ms = round((time.perf_counter() - t_idx) * 1000.0, 1)
    conn.close()

    plans_after = get_query_plans(DB_PATH)
    print(f"Indexes created in {idx_time_ms} ms")
    print("Plans AFTER indexes:", json.dumps(plans_after, ensure_ascii=False))

    # Run Stage 4 with same n_reads AND also a heavier 500-read run to show sustained RPS
    stages.append(await measure_stage(
        "4_composite_btree_index",
        offload_threads=True,
        use_wal_and_batch_writes=True,
        use_batch_reads=True,
        n_reads=n_reads,
    ))
    stage4_sustained = await measure_stage(
        "4_sustained_500_reads",
        offload_threads=True,
        use_wal_and_batch_writes=True,
        use_batch_reads=True,
        n_reads=500,
    )

    s0 = stages[0]
    s4 = stages[4]
    summary = {
        "rps_speedup_x": round(s4["read_rps"] / max(s0["read_rps"], 0.001), 1),
        "p95_speedup_x": round(s0["read_p95_ms"] / max(s4["read_p95_ms"], 0.001), 1),
        "p99_speedup_x": round(s0["read_p99_ms"] / max(s4["read_p99_ms"], 0.001), 1),
        "e2e_p95_speedup_x": round(s0["e2e_p95_ms"] / max(s4["e2e_p95_ms"], 0.001), 1),
        "lag_max_reduction_x": round(s0["event_loop_lag_max_ms"] / max(s4["event_loop_lag_max_ms"], 0.01), 1),
        "write_speedup_x": round(s4["write_throughput_eps"] / max(s0["write_throughput_eps"], 0.01), 1),
    }
    print("SUMMARY:", json.dumps(summary, ensure_ascii=False))

    out = {
        "env": {
            "python": platform.python_version(),
            "sqlite": sqlite3.sqlite_version,
            "cpu_count": os.cpu_count(),
            "n_orders": N_ORDERS,
            "n_items": total_items,
            "db_size_mb": db_size_mb,
            "concurrency": CONCURRENCY,
            "n_reads": n_reads,
            "n_writes": WRITE_EVENTS_COUNT,
            "index_build_ms": idx_time_ms,
        },
        "plans_before": plans_before,
        "plans_after": plans_after,
        "stages": stages,
        "stage4_sustained": stage4_sustained,
        "summary": summary,
    }
    with open(OUT_PATH, "w", encoding="utf8") as f:
        json.dump(out, f, ensure_ascii=False, indent=2)
    print("Saved results to", OUT_PATH)


if __name__ == "__main__":
    asyncio.run(main())
