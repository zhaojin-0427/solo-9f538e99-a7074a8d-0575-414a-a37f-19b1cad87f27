"""Solo capture-chunk relay: relay + independent index/cold receivers.

Stdlib-only implementation (Python 3.11) so the exact same code runs in the
verification sandbox (direct processes) and inside the Docker Compose stack.
"""

__version__ = "1.0.0"
BASELINE_BUILD_TAG = "baseline-1.0.0"
MAX_CHUNK_BYTES = 256 * 1024
SHA256_RE = __import__("re").compile(r"^[0-9a-fA-F]{64}$")
