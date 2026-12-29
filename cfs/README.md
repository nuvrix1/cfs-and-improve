<h1 align="center"><a href="https://github.com/nuvrix1/course-workflow/blob/main/docs/rights.md#readme-mascot"><img src="https://raw.githubusercontent.com/nuvrix1/course-workflow/6772d27847125b85609e429a3a9aa2395612d0a0/docs/previews/gpt-dragon.svg" width="52" align="absmiddle" alt="GPT, the white dragon girl" title="White dragon girl by ZipZipPipe · Noncommercial use"></a> CFS</h1>
<p align="center"><strong>GPT is the GOAT</strong></p>

Queue Responses API requests and choose which sessions can run.

## Start the gateway

Use Python 3.11+ on Linux. Run the client, gateway and trusted HTTP backend as the same user. CFS checks socket ownership in `/proc/self/net` and forwards credentials to the backend.

From `cfs/`, replace port 9000 with your backend port.

```sh
python3 -m venv .venv
. .venv/bin/activate
python3 -m pip install -r requirements.txt
python3 gateway.py serve --upstream http://127.0.0.1:9000 --port 8000
```

Set the client base URL to `http://127.0.0.1:8000/v1`. Send a canonical UUID in `session-id` with each POST to `/responses` or `/responses/compact`. GET and HEAD to `/models` pass without approval. The `/v1` prefix is optional. WebSockets are unsupported.

## Allow a session

In a second terminal in `cfs/`, run `. .venv/bin/activate` and `./cfs`.

| Key | Action |
| --- | --- |
| ↑ / ↓ | Select a session |
| Enter, then y | Allow it |
| n or Esc | Cancel |
| f | Fold or expand forks |
| p | Pause new generation requests |
| q | Close the panel |

`./cfs --allow UUID [UUID ...]` replaces **all** grants. `./cfs --pause` clears them. Active requests can finish. Restarting drops grants and queued requests. Use `./cfs --json --brief` for counts without session IDs.

HTTP 429, 503 or repeated 502 errors pause new requests. Before resuming, check whether retrying is safe. CFS can retry requests with no forwarded output. It never replays a partial stream.

For multiple gateways, use separate ports and private `--runtime-dir` paths. Give each controller its gateway’s path.
