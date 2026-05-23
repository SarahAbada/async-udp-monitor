import socket
import struct
import time
import random

TARGET_IP = "127.0.0.1"
TARGET_PORT = 5005

sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)

packet_id = 0

try:

    while True:

        packet_id += 1

        timestamp = time.time()

        payload = f"telemetry-{random.randint(1000,9999)}"

        packet = struct.pack(
            "!Id",
            packet_id,
            timestamp
        )

        packet += payload.encode("utf-8")

        sock.sendto(packet, (TARGET_IP, TARGET_PORT))

        print(f"Sent packet {packet_id}")

        time.sleep(0.01)

except KeyboardInterrupt:

    print("Sender stopped")
