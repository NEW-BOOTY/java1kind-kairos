import json, os, socket, time

sock = socket.create_connection((os.environ["KAIROS_HEARTBEAT_HOST"],
                                 int(os.environ["KAIROS_HEARTBEAT_PORT"])))
beat = (json.dumps({"type": "heartbeat",
                    "token": os.environ["KAIROS_HEARTBEAT_TOKEN"]}) + "\n").encode()

for i in range(10):
    sock.sendall(beat)
    print("working", i, flush=True)
    time.sleep(1)

while True:   # simulated livelock: stops sending heartbeats
    pass