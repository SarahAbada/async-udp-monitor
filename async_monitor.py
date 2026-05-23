import asyncio
import json
import socket
import struct
import time
from collections import defaultdict, deque, OrderedDict

from aiohttp import web
from prometheus_client import Counter, Gauge, start_http_server

# ============================================================
# CONFIG
# ============================================================

UDP_PORT = 5005

MAX_QUEUE_SIZE = 1000

WORKER_COUNT = 4

LOG_FILE = "telemetry.log"

RATE_LIMIT = 50
RATE_WINDOW = 5

MAX_TRACKED_IPS = 1000

LOG_BATCH_SIZE = 50
LOG_FLUSH_INTERVAL = 1.0

# ============================================================
# GLOBALS
# ============================================================

RUNNING = True

packet_queue = asyncio.Queue(maxsize=MAX_QUEUE_SIZE)

log_queue = asyncio.Queue()

# OrderedDict gives bounded cardinality eviction
source_tracker = OrderedDict()

rate_tracker = defaultdict(deque)

health_state = {
    "received": 0,
    "processed": 0,
    "dropped": 0,
    "malformed": 0
}

# ============================================================
# PROMETHEUS METRICS
# ============================================================

packets_received_metric = Counter(
    "udp_packets_received_total",
    "Total UDP packets received"
)

packets_processed_metric = Counter(
    "udp_packets_processed_total",
    "Total UDP packets processed"
)

packets_dropped_metric = Counter(
    "udp_packets_dropped_total",
    "Dropped UDP packets"
)

packets_malformed_metric = Counter(
    "udp_packets_malformed_total",
    "Malformed UDP packets"
)

queue_size_metric = Gauge(
    "udp_queue_size",
    "Current queue size"
)

# ============================================================
# METRIC HELPER
# ============================================================

def update_queue_metric():
    queue_size_metric.set(packet_queue.qsize())

# ============================================================
# ASYNC LOGGING
# ============================================================

async def enqueue_log(event, status, message, metrics=None):

    payload = {
        "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "event": event,
        "status": status,
        "message": message,
        "metrics": metrics or {}
    }

    await log_queue.put(json.dumps(payload))

async def log_writer():

    buffer = []

    while RUNNING or not log_queue.empty():

        try:
            item = await asyncio.wait_for(
                log_queue.get(),
                timeout=LOG_FLUSH_INTERVAL
            )

            buffer.append(item)

            if len(buffer) >= LOG_BATCH_SIZE:
                flush_logs(buffer)
                buffer.clear()

        except asyncio.TimeoutError:

            if buffer:
                flush_logs(buffer)
                buffer.clear()

    # final flush
    if buffer:
        flush_logs(buffer)

def flush_logs(buffer):

    with open(LOG_FILE, "a") as f:

        for line in buffer:
            f.write(line + "\n")
            print(line)

# ============================================================
# RATE LIMITER
# ============================================================

def is_rate_limited(ip):

    now = time.time()

    history = rate_tracker[ip]

    # cleanup old timestamps
    while history and now - history[0] > RATE_WINDOW:
        history.popleft()

    if len(history) >= RATE_LIMIT:
        return True

    history.append(now)

    return False

# ============================================================
# SOURCE TRACKING
# ============================================================

def track_source(ip):

    if ip in source_tracker:
        source_tracker.move_to_end(ip)
        source_tracker[ip] += 1
        return

    source_tracker[ip] = 1

    # cardinality protection
    if len(source_tracker) > MAX_TRACKED_IPS:
        source_tracker.popitem(last=False)

# ============================================================
# PACKET PARSER
# ============================================================

"""
Packet schema:

| 4 bytes | packet_id |
| 8 bytes | timestamp |
| N bytes | utf8 payload |
"""

def parse_packet(data):

    if len(data) < 12:
        raise ValueError("Packet too small")

    packet_id, timestamp = struct.unpack("!Id", data[:12])

    try:
        payload = data[12:].decode("utf-8", errors="replace")

    except Exception:
        payload = "<decode_error>"

    return {
        "packet_id": packet_id,
        "timestamp": timestamp,
        "payload": payload
    }

# ============================================================
# UDP SERVER
# ============================================================

class UDPServer(asyncio.DatagramProtocol):

    def datagram_received(self, data, addr):

        ip = addr[0]

        track_source(ip)

        # --------------------------------------------
        # RATE LIMIT
        # --------------------------------------------

        if is_rate_limited(ip):

            health_state["dropped"] += 1
            packets_dropped_metric.inc()

            asyncio.create_task(
                enqueue_log(
                    "SECURITY",
                    "RATE_LIMIT",
                    f"Rate limit exceeded for {ip}"
                )
            )

            return

        # --------------------------------------------
        # PARSE
        # --------------------------------------------

        try:
            packet = parse_packet(data)

        except Exception as e:

            health_state["malformed"] += 1

            packets_malformed_metric.inc()

            asyncio.create_task(
                enqueue_log(
                    "SECURITY",
                    "MALFORMED",
                    str(e)
                )
            )

            return

        # --------------------------------------------
        # QUEUE
        # --------------------------------------------

        try:

            packet_queue.put_nowait((packet, addr))

            health_state["received"] += 1

            packets_received_metric.inc()

            update_queue_metric()

        except asyncio.QueueFull:

            health_state["dropped"] += 1

            packets_dropped_metric.inc()

            asyncio.create_task(
                enqueue_log(
                    "QUEUE",
                    "OVERFLOW",
                    "Packet queue full"
                )
            )

# ============================================================
# PROCESSOR WORKERS
# ============================================================

async def packet_processor(worker_id):

    await enqueue_log(
        "WORKER",
        "START",
        f"Processor-{worker_id} online"
    )

    while RUNNING or not packet_queue.empty():

        try:

            packet, addr = await asyncio.wait_for(
                packet_queue.get(),
                timeout=1
            )

        except asyncio.TimeoutError:
            continue

        # simulate work
        await asyncio.sleep(0.02)

        health_state["processed"] += 1

        packets_processed_metric.inc()

        update_queue_metric()

        await enqueue_log(
            "TRAFFIC",
            "PROCESSED",
            f"Worker-{worker_id} processed packet",
            {
                "source_ip": addr[0],
                "packet_id": packet["packet_id"],
                "payload_preview": packet["payload"][:50],
                "queue_size": packet_queue.qsize()
            }
        )

        packet_queue.task_done()

# ============================================================
# DASHBOARD
# ============================================================

async def dashboard(request):

    top_sources = dict(
        sorted(
            source_tracker.items(),
            key=lambda x: x[1],
            reverse=True
        )[:10]
    )

    return web.json_response({
        "health": health_state,
        "queue_size": packet_queue.qsize(),
        "top_sources": top_sources
    })

# ============================================================
# MAIN
# ============================================================

async def main():

    global RUNNING

    # --------------------------------------------
    # PROMETHEUS
    # --------------------------------------------

    start_http_server(8000)

    # --------------------------------------------
    # DASHBOARD
    # --------------------------------------------

    app = web.Application()

    app.router.add_get("/health", dashboard)

    runner = web.AppRunner(app)

    await runner.setup()

    site = web.TCPSite(runner, "0.0.0.0", 8080)

    await site.start()

    # --------------------------------------------
    # UDP SOCKET
    # --------------------------------------------

    loop = asyncio.get_running_loop()

    transport, protocol = await loop.create_datagram_endpoint(
        lambda: UDPServer(),
        local_addr=("0.0.0.0", UDP_PORT)
    )

    # --------------------------------------------
    # LOGGING TASK
    # --------------------------------------------

    log_task = asyncio.create_task(log_writer())

    # --------------------------------------------
    # WORKERS
    # --------------------------------------------

    workers = [
        asyncio.create_task(packet_processor(i))
        for i in range(WORKER_COUNT)
    ]

    await enqueue_log(
        "SYSTEM",
        "ONLINE",
        "Async UDP monitor operational"
    )

    # --------------------------------------------
    # MAIN LOOP
    # --------------------------------------------

    try:

        while True:
            await asyncio.sleep(1)

    except KeyboardInterrupt:

        RUNNING = False

        await enqueue_log(
            "SYSTEM",
            "SHUTDOWN",
            "Shutdown initiated"
        )

    finally:

        # stop receiving
        transport.close()

        # wait for queue drain
        await packet_queue.join()

        # wait workers
        await asyncio.gather(*workers, return_exceptions=True)

        # wait logger
        await log_task

        await enqueue_log(
            "SYSTEM",
            "OFFLINE",
            "Shutdown complete"
        )

# ============================================================
# ENTRY
# ============================================================

if __name__ == "__main__":

    asyncio.run(main())
