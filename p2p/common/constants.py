"""Protocol constants (SPEC section 0). Import these everywhere; never hard-code."""

PIECE_SIZE = 524288            # 512 KiB; the last piece may be smaller
BLOCK_SIZE = 16384             # 16 KiB; unit of REQUEST/PIECE
MAX_FRAME_LEN = 1048576        # 1 MiB; bigger frames are rejected

KEEPALIVE_INTERVAL = 0.5       # s: send KEEP-ALIVE if nothing sent for this long
PEER_TIMEOUT = 1.5             # s: nothing received for this long -> peer is dead
CONNECT_TIMEOUT = 1.0          # s
REQUEST_TIMEOUT = 3.0          # s: undelivered block is released and re-requested
PIPELINE_DEPTH = 8             # max outstanding block requests per peer

ANNOUNCE_INTERVAL = 5          # s: periodic tracker announce
ANNOUNCE_RETRY_INTERVAL = 1    # s: announce period while we have no peers (SPEC 5)
TRACKER_PEER_EXPIRY = 15       # s: tracker drops peers silent for this long
TRACKER_PORT = 9000
TRACKER_MAX_LINE = 65536       # 64 KiB max request/response line
TRACKER_MAX_PEERS = 50         # peers returned per announce

MAX_HASH_FAILS_PER_PEER = 3

DEFAULT_UPLOAD_LIMIT = 0       # bytes/s, 0 = unlimited
DEFAULT_POLICY = "rarest"      # "rarest" or "sequential"
POLICIES = ("rarest", "sequential")
DEFAULT_CORRUPT_RATE = 0.0     # test hook only

MANIFEST_VERSION = 1
ID_LEN = 20                    # peer_id and info_hash length in bytes
