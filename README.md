# Studio Dispatch

**Zero-dependency, crash-safe distributed GPU render & ComfyUI job dispatch system** built with Python 3.10+ standard library only.

Designed for multi-machine AI video and image generation pipelines where GPU time is expensive and blind retries cause duplicate renders, corrupted outputs, or resource contention.

## Key Features

- **Zero External Dependencies**: Pure Python 3.10+ standard library (`sqlite3`, `http.server`, `urllib`, `hashlib`, `unittest`). No `pip` or `npm` dependencies required.
- **Deterministic Idempotency & Content-Addressed Workflows**:
  - Canonical JSON serialization (`schemas/validator.py`) computes deterministic `workflow_hash` and `prompt_id` values.
  - Strict path traversal & safety checks on `model_manifest` and `inputs` relative paths.
- **Crash-Safe Lease & Pre-Submit Fence (`control/store.py`, `workers/comfy.py`)**:
  - SQLite transactional state machine: `ready -> leased -> submitting -> running -> rendered -> transferring -> complete` (with `reconciling` recovery).
  - Durable `pre_submit.json` journal (`prepared` -> `sending`) prevents duplicate ComfyUI `POST /prompt` submissions across worker crashes and network timeouts.
  - Lease fencing & project revision gates (`pause` / `resume` / `hold`) isolate stale worker callbacks.
- **Cross-OS Admission & Lock Broker (`workers/admission.py`, `workers/probes.py`)**:
  - Supports daytime user-idle yielding, native queue checks, read-only GPU memory gating, and a Windows/WSL HTTP lock broker so mixed-OS workers never collide on the same physical GPU.
- **Chunked Resumable Artifact Transfer (`workers/transfer.py`)**:
  - Separates the JSON control plane from binary media transfer with chunked resumable uploads, SHA-256 verification, atomic rename, and idempotent transfer receipts.
- **Automated Objective Media QC (`qc/film_qc.py`)**:
  - FFmpeg/FFprobe-based prescreen for black frames, frozen frames, loudness (LUFS), frame-count/FPS/duration contracts, and multi-frame contact sheets.

## Repository Layout

| Path | Purpose |
|---|---|
| `schemas/shot_spec.json` | Shot specification schema and numeric constraints |
| `schemas/validator.py` | Strict field validation, safe path checks, canonical JSON & hash |
| `control/store.py` | SQLite transactional job store, leases, revisions, reconciliation |
| `control/api.py` | Authenticated JSON HTTP/HTTPS control-plane server & client |
| `workers/admission.py` | Time-window admission, local process lock, and Windows/WSL lock broker |
| `workers/probes.py` | Fail-closed user activity, native queue, and read-only GPU probes |
| `workers/comfy.py` | Deterministic ComfyUI adapter, pre-submit journal, history collector |
| `workers/transfer.py` | Resumable chunked artifact receiver & SHA-256 verified uploader |
| `workers/agent.py` | Worker daemon CLI with independent heartbeat & crash recovery |
| `qc/film_qc.py` | Automated FFmpeg/FFprobe media prescreen & contact-sheet generator |
| `tests/` | 21-test fault-matrix, media QC, and TLS pinning verification suite |

## Quick Verification

Run the full test suite (uses CPU-only mock executor, temp SQLite, and loopback HTTP; requires `ffmpeg`/`ffprobe` in `PATH` for `test_film_qc.py` and `openssl` for TLS pinning test):

```bash
python -B -m unittest discover -s tests -v
```

## Minimal Local Setup

1. **Start the Control Plane**:

```bash
# Configure JSON principal map in STUDIO_PRINCIPALS with high-entropy tokens
python -B -m control.api --db var/control.sqlite3 --host 127.0.0.1 --port 8765
```

2. **Start the Artifact Receiver**:

```bash
python -B -m workers.transfer --root var/received --host 127.0.0.1 --port 8766
```

3. **Start a Worker Agent**:

```bash
python -B -m workers.agent \
  --control http://127.0.0.1:8765 \
  --comfy http://127.0.0.1:8188 \
  --receiver http://127.0.0.1:8766 \
  --worker worker-01 \
  --device gpu-0 \
  --root runs \
  --assets assets \
  --workflow-dir workflows \
  --node-classes KSampler,VAEDecode,SaveImage \
  --night-start 22:00 \
  --night-end 08:00 \
  --lock var/gpu0.lock
```

## License

[MIT](LICENSE)
