#!/usr/bin/env python3
"""
do_downloader.py — DigitalOcean Spaces Downloader
==================================================
Downloads all files from a configured DO Space prefix to a local directory.

Features:
  • Reads credentials and paths from config.ini (never hard-coded)
  • SQLite database tracks download state (pending / completed / failed)
  • Resumes interrupted downloads without re-downloading completed files
  • Parallel downloads with configurable worker count
  • Rich progress display: per-file bars + overall summary
  • Preserves original file names and relative directory structure
  • Cross-platform: Windows, Linux, macOS
  • Retries failed downloads up to max_retries times

Run via:   python run.py          (recommended — handles venv setup)
    or:    python do_downloader.py  (if venv already active)
"""

# ── Standard library ──────────────────────────────────────────────────────────
import sys
import time
import sqlite3
import platform
import threading
import configparser
import traceback
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

# ── Third-party (installed by run.py) ─────────────────────────────────────────
try:
    import boto3
    import botocore
    from botocore.exceptions import ClientError, NoCredentialsError
    from tqdm import tqdm
    from colorama import init as colorama_init, Fore, Style
except ImportError as e:
    sys.exit(
        f"Missing dependency: {e}\n"
        "Please run  python run.py  to set up the environment automatically."
    )

# ── Init colorama (needed for Windows ANSI colours) ───────────────────────────
colorama_init(autoreset=True)

# ── Paths ─────────────────────────────────────────────────────────────────────
SCRIPT_DIR  = Path(__file__).parent.resolve()
CONFIG_FILE = SCRIPT_DIR / "config.ini"
DB_FILE     = SCRIPT_DIR / "download_state.db"

# ─────────────────────────────────────────────────────────────────────────────
# 1. CONFIGURATION
# ─────────────────────────────────────────────────────────────────────────────

def load_config() -> dict:
    """Parse config.ini and return a flat settings dict."""
    if not CONFIG_FILE.exists():
        sys.exit(
            f"ERROR: config.ini not found at {CONFIG_FILE}\n"
            "Copy config.ini into the same folder as this script and fill in your credentials."
        )

    cfg = configparser.ConfigParser()
    cfg.read(CONFIG_FILE, encoding="utf-8")

    def get(section, key, fallback=None):
        return cfg.get(section, key, fallback=fallback).strip()

    settings = {
        "access_key":     get("spaces", "access_key"),
        "secret_key":     get("spaces", "secret_key"),
        "bucket_name":    get("spaces", "bucket_name"),
        "region":         get("spaces", "region",          fallback="nyc3"),
        "endpoint_url":   get("spaces", "endpoint_url"),
        "remote_prefix":  get("download", "remote_prefix",  fallback=""),
        "local_directory": get("download", "local_directory", fallback="./downloaded_files"),
        "max_workers":    int(get("download", "max_workers",  fallback="4")),
        "resume_enabled": get("download", "resume_enabled",  fallback="true").lower() == "true",
        "max_retries":    int(get("download", "max_retries",  fallback="3")),
    }

    # Validate required fields
    for field in ("access_key", "secret_key", "bucket_name", "endpoint_url"):
        if not settings[field] or settings[field].startswith("YOUR_"):
            sys.exit(
                f"ERROR: '{field}' in config.ini has not been set.\n"
                f"Please open config.ini and enter your DigitalOcean Spaces credentials."
            )

    return settings


# ─────────────────────────────────────────────────────────────────────────────
# 2. DATABASE  (SQLite — tracks state per file per session)
# ─────────────────────────────────────────────────────────────────────────────

class DownloadDB:
    """Thread-safe SQLite wrapper for download state tracking."""

    CREATE_TABLE = """
    CREATE TABLE IF NOT EXISTS downloads (
        id            INTEGER PRIMARY KEY AUTOINCREMENT,
        s3_key        TEXT    NOT NULL UNIQUE,
        local_path    TEXT    NOT NULL,
        file_size     INTEGER NOT NULL DEFAULT 0,
        status        TEXT    NOT NULL DEFAULT 'pending',
        attempts      INTEGER NOT NULL DEFAULT 0,
        error_msg     TEXT,
        created_at    TEXT    DEFAULT (datetime('now')),
        updated_at    TEXT    DEFAULT (datetime('now'))
    );
    """

    def __init__(self, db_path: Path):
        self._path = str(db_path)
        self._lock = threading.Lock()
        self._init_db()

    def _connect(self):
        return sqlite3.connect(self._path, check_same_thread=False)

    def _init_db(self):
        with self._lock:
            con = self._connect()
            con.execute(self.CREATE_TABLE)
            con.commit()
            con.close()

    def upsert_pending(self, s3_key: str, local_path: str, file_size: int):
        """Insert a new record only if it doesn't exist yet."""
        with self._lock:
            con = self._connect()
            con.execute(
                """INSERT OR IGNORE INTO downloads (s3_key, local_path, file_size, status)
                   VALUES (?, ?, ?, 'pending')""",
                (s3_key, local_path, file_size),
            )
            con.commit()
            con.close()

    def set_status(self, s3_key: str, status: str, error_msg: str = None):
        with self._lock:
            con = self._connect()
            con.execute(
                """UPDATE downloads
                   SET status = ?, error_msg = ?,
                       attempts = attempts + 1,
                       updated_at = datetime('now')
                   WHERE s3_key = ?""",
                (status, error_msg, s3_key),
            )
            con.commit()
            con.close()

    def get_status(self, s3_key: str) -> str | None:
        with self._lock:
            con = self._connect()
            row = con.execute(
                "SELECT status FROM downloads WHERE s3_key = ?", (s3_key,)
            ).fetchone()
            con.close()
            return row[0] if row else None

    def get_attempts(self, s3_key: str) -> int:
        with self._lock:
            con = self._connect()
            row = con.execute(
                "SELECT attempts FROM downloads WHERE s3_key = ?", (s3_key,)
            ).fetchone()
            con.close()
            return row[0] if row else 0

    def summary(self) -> dict:
        with self._lock:
            con = self._connect()
            rows = con.execute(
                "SELECT status, COUNT(*) FROM downloads GROUP BY status"
            ).fetchall()
            con.close()
            return {r[0]: r[1] for r in rows}


# ─────────────────────────────────────────────────────────────────────────────
# 3. S3 / DO SPACES CLIENT
# ─────────────────────────────────────────────────────────────────────────────

def build_s3_client(cfg: dict):
    session = boto3.session.Session()
    client = session.client(
        "s3",
        region_name=cfg["region"],
        endpoint_url=cfg["endpoint_url"],
        aws_access_key_id=cfg["access_key"],
        aws_secret_access_key=cfg["secret_key"],
        config=botocore.config.Config(
            retries={"max_attempts": 1},   # we handle retries ourselves
            max_pool_connections=cfg["max_workers"] + 2,
        ),
    )
    return client


def list_remote_objects(client, bucket: str, prefix: str) -> list[dict]:
    """Return all objects under prefix as list of {key, size}."""
    objects = []
    paginator = client.get_paginator("list_objects_v2")
    page_iter = paginator.paginate(Bucket=bucket, Prefix=prefix)

    print(Fore.CYAN + f"[info] Listing objects in  s3://{bucket}/{prefix} …")
    for page in page_iter:
        for obj in page.get("Contents", []):
            key = obj["Key"]
            # Skip "folder" placeholder objects (zero-byte keys ending with /)
            if key.endswith("/"):
                continue
            objects.append({"key": key, "size": obj["Size"]})

    return objects


# ─────────────────────────────────────────────────────────────────────────────
# 4. DOWNLOAD WORKER
# ─────────────────────────────────────────────────────────────────────────────

# tqdm position lock so bars don't collide across threads
_tqdm_lock = threading.Lock()
_tqdm_positions: dict[str, int] = {}
_next_position = 1          # 0 is reserved for the overall bar


def _assign_position(thread_id: str) -> int:
    with _tqdm_lock:
        if thread_id not in _tqdm_positions:
            global _next_position
            _tqdm_positions[thread_id] = _next_position
            _next_position += 1
        return _tqdm_positions[thread_id]


def download_one(
    client,
    cfg: dict,
    db: DownloadDB,
    obj: dict,
    overall_bar: tqdm,
) -> bool:
    """
    Download a single object. Returns True on success, False on failure.
    Retries up to cfg['max_retries'] times.
    """
    s3_key     = obj["key"]
    file_size  = obj["size"]
    remote_prefix = cfg["remote_prefix"].rstrip("/")

    # Build local path — strip the remote prefix so structure is preserved
    relative_key = s3_key
    if remote_prefix and s3_key.startswith(remote_prefix):
        relative_key = s3_key[len(remote_prefix):].lstrip("/")

    local_path = Path(cfg["local_directory"]) / Path(relative_key)

    # Register in DB (idempotent)
    db.upsert_pending(s3_key, str(local_path), file_size)

    # Skip already-completed files (resume logic)
    if cfg["resume_enabled"]:
        if db.get_status(s3_key) == "completed" and local_path.exists():
            overall_bar.update(file_size)
            return True

    # Check retry budget
    attempts = db.get_attempts(s3_key)
    if attempts >= cfg["max_retries"]:
        db.set_status(s3_key, "failed", "Max retries exceeded")
        overall_bar.update(file_size)
        return False

    # Ensure parent directories exist
    local_path.parent.mkdir(parents=True, exist_ok=True)

    thread_id = threading.current_thread().name
    bar_pos   = _assign_position(thread_id)
    short_name = local_path.name[:45] + "…" if len(local_path.name) > 46 else local_path.name

    for attempt in range(1, cfg["max_retries"] + 1):
        try:
            with tqdm(
                total=file_size,
                unit="B",
                unit_scale=True,
                unit_divisor=1024,
                desc=f"  {Fore.GREEN}{short_name}{Style.RESET_ALL}",
                position=bar_pos,
                leave=False,
                colour="green",
            ) as pbar:
                # Streaming download via callback
                tmp_path = local_path.with_suffix(local_path.suffix + ".part")
                client.download_file(
                    Bucket=cfg["bucket_name"],
                    Key=s3_key,
                    Filename=str(tmp_path),
                    Callback=lambda bytes_transferred: (
                        pbar.update(bytes_transferred),
                        overall_bar.update(bytes_transferred),
                    ),
                )

            # Atomic rename: .part → final name (no partial files left behind)
            if local_path.exists():
                local_path.unlink()
            tmp_path.rename(local_path)

            db.set_status(s3_key, "completed")
            return True

        except (ClientError, Exception) as exc:
            # Clean up incomplete .part file
            try:
                if tmp_path.exists():
                    tmp_path.unlink()
            except Exception:
                pass

            err_str = str(exc)
            db.set_status(s3_key, "retrying", err_str)

            if attempt < cfg["max_retries"]:
                wait = 2 ** attempt   # exponential back-off: 2s, 4s, 8s …
                tqdm.write(
                    Fore.YELLOW +
                    f"[warn] {short_name} — attempt {attempt} failed, "
                    f"retrying in {wait}s … ({err_str[:80]})"
                )
                time.sleep(wait)
            else:
                db.set_status(s3_key, "failed", err_str)
                tqdm.write(
                    Fore.RED +
                    f"[fail] {short_name} — gave up after {attempt} attempts. "
                    f"Error: {err_str[:100]}"
                )
                return False

    return False


# ─────────────────────────────────────────────────────────────────────────────
# 5. ORCHESTRATOR
# ─────────────────────────────────────────────────────────────────────────────

def run_downloads(cfg: dict, client, db: DownloadDB):
    objects = list_remote_objects(client, cfg["bucket_name"], cfg["remote_prefix"])

    if not objects:
        print(Fore.YELLOW + "[warn] No objects found. Check your config (remote_prefix, bucket_name).")
        return

    total_bytes = sum(o["size"] for o in objects)
    total_files = len(objects)

    print(Fore.CYAN + f"[info] Found {total_files} file(s) — "
          f"{total_bytes / 1_073_741_824:.2f} GB total.")
    print(Fore.CYAN + f"[info] Saving to: {Path(cfg['local_directory']).resolve()}")
    print(Fore.CYAN + f"[info] Workers: {cfg['max_workers']} | Resume: {cfg['resume_enabled']}\n")

    Path(cfg["local_directory"]).mkdir(parents=True, exist_ok=True)

    success_count = 0
    fail_count    = 0

    # Overall progress bar at position 0
    with tqdm(
        total=total_bytes,
        unit="B",
        unit_scale=True,
        unit_divisor=1024,
        desc=Fore.BLUE + "  OVERALL" + Style.RESET_ALL,
        position=0,
        colour="blue",
    ) as overall_bar:

        with ThreadPoolExecutor(
            max_workers=cfg["max_workers"],
            thread_name_prefix="worker",
        ) as executor:
            futures = {
                executor.submit(
                    download_one, client, cfg, db, obj, overall_bar
                ): obj
                for obj in objects
            }

            for future in as_completed(futures):
                obj = futures[future]
                try:
                    ok = future.result()
                    if ok:
                        success_count += 1
                    else:
                        fail_count += 1
                except Exception as exc:
                    fail_count += 1
                    tqdm.write(
                        Fore.RED + f"[error] Unexpected error on {obj['key']}: {exc}"
                    )

    # Move cursor below all bars
    print("\n" * (_next_position + 1))

    return success_count, fail_count


# ─────────────────────────────────────────────────────────────────────────────
# 6. ENTRY POINT
# ─────────────────────────────────────────────────────────────────────────────

def print_banner():
    banner = f"""
{Fore.CYAN}╔══════════════════════════════════════════════════════╗
║         DigitalOcean Space Downloader  v1.0 by CMK         ║
║         Platform : {platform.system()} {platform.machine():<30}║
╚══════════════════════════════════════════════════════╝{Style.RESET_ALL}
"""
    print(banner)


def main():
    print_banner()

    # ── Load config ───────────────────────────────────────────────────────────
    cfg = load_config()

    # ── Init database ─────────────────────────────────────────────────────────
    db = DownloadDB(DB_FILE)
    print(Fore.CYAN + f"[info] State database: {DB_FILE}")

    # ── Build S3 client ───────────────────────────────────────────────────────
    try:
        client = build_s3_client(cfg)
        # Quick connectivity check
        client.head_bucket(Bucket=cfg["bucket_name"])
        print(Fore.GREEN + f"[ok]   Connected to bucket '{cfg['bucket_name']}'")
    except NoCredentialsError:
        sys.exit(Fore.RED + "ERROR: Invalid credentials. Check access_key / secret_key in config.ini.")
    except ClientError as e:
        code = e.response["Error"]["Code"]
        sys.exit(Fore.RED + f"ERROR: Could not access bucket ({code}). "
                 "Check bucket_name, region, and endpoint_url in config.ini.")

    # ── Run ───────────────────────────────────────────────────────────────────
    start_time = time.time()
    result = run_downloads(cfg, client, db)

    elapsed = time.time() - start_time
    summary = db.summary()

    print(Fore.CYAN + "─" * 56)
    if result:
        success, fail = result
        print(Fore.GREEN + f"  ✔  Completed : {summary.get('completed', 0)}")
        print(Fore.RED   + f"  ✘  Failed    : {summary.get('failed', 0)}")
        print(Fore.CYAN  + f"  ⏱  Time      : {elapsed:.1f}s")
    print(Fore.CYAN + "─" * 56)

    if summary.get("failed", 0) > 0:
        print(Fore.YELLOW + "\n[hint] Some files failed. Re-run the tool to retry them.")

    print(Fore.CYAN + "\nPress ENTER to exit …")
    input()


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print(Fore.YELLOW + "\n\n[interrupted] Download stopped by user.")
        sys.exit(0)
    except Exception:
        print(Fore.RED + "\n[fatal error]")
        traceback.print_exc()
        print(Fore.CYAN + "\nPress ENTER to exit …")
        input()
        sys.exit(1)
