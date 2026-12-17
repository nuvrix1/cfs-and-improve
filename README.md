# CFS

Hold Responses API requests until you select which sessions may run. CFS provides a Linux loopback proxy and a terminal panel with a local control socket.

## Run

Use Python 3.11 or later. Run the client, gateway and trusted HTTP backend as the same Linux user. CFS checks connection ownership through the kernel TCP tables, which may be unavailable in restricted containers.

Start your backend, then supply its local HTTP origin. For a backend listening on port 9000, run the following in this directory.

```sh
python3 -m venv .venv
. .venv/bin/activate
python3 -m pip install -r requirements.txt
python3 gateway.py serve --upstream http://127.0.0.1:9000 --port 8000
```

Set the client's API base to `http://127.0.0.1:8000/v1`. Each generation request needs a `session-id` header containing a canonical UUID. The gateway accepts POST requests to `/responses` and `/responses/compact`, with or without a `/v1` prefix. GET and HEAD requests to `/models` and `/v1/models` pass without a grant. WebSocket upgrades are unsupported.

In another terminal in the same directory, activate the environment and open the panel.

```sh
. .venv/bin/activate
./cfs
```

| Key | Action |
| --- | --- |
| Up / Down | Select a session |
| Enter, then y | Permit the selected session |
| n or Esc | Cancel confirmation |
| f | Expand or collapse a fork group |
| p | Clear all grants and hold new requests |
| q | Close the panel |

## Scripting and privacy

Use `./cfs --allow "$SESSION_ID"` with one or more UUIDs to **replace the entire permitted set**. Use `./cfs --pause` to clear it. Work already in progress can finish. Restarting discards all grants and queued work. See `python3 gateway.py serve --help` for queue and memory limits.

Use `./cfs --json --brief` for counts and the admission mode. Full status includes session identifiers. The gateway keeps queued bodies in memory and forwards client headers, including credentials, to the selected backend. Only use a trusted backend. For separate instances use distinct gateway ports and a different private `--runtime-dir` for each gateway and its matching controller.

HTTP 429, 503 or repeated 502 responses suspend generation. If the gateway has not forwarded output, it can retry the failed request after a new grant. Check whether repeating the work is safe before resuming. A structured 503 inside an event stream suspends new generation and passes the stream through once.
