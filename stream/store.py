"""Persist finalized windows and rejected events for local replay experiments."""
import sqlite3

METRICS = ("requests", "input_tokens", "output_tokens")
MINUTE_MS = 60_000


def minute_start(event_ms):
    return event_ms // MINUTE_MS * MINUTE_MS


def connect(path):
    conn = sqlite3.connect(path, timeout=30)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.executescript("""
        CREATE TABLE IF NOT EXISTS windows (
            window_ms INTEGER PRIMARY KEY, requests INTEGER NOT NULL,
            input_tokens INTEGER NOT NULL, output_tokens INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS window_writes (
            window_ms INTEGER PRIMARY KEY, writes INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS late (
            event_id TEXT PRIMARY KEY, event_ms INTEGER NOT NULL,
            input_tokens INTEGER NOT NULL, output_tokens INTEGER NOT NULL
        );
    """)
    return conn


def replace_window(conn, window_ms, requests, input_tokens, output_tokens):
    conn.execute("""
        INSERT INTO windows VALUES (?, ?, ?, ?)
        ON CONFLICT(window_ms) DO UPDATE SET requests=excluded.requests,
          input_tokens=excluded.input_tokens, output_tokens=excluded.output_tokens
    """, (window_ms, requests, input_tokens, output_tokens))


def write_stream_window(conn, window_ms, requests, input_tokens, output_tokens):
    """Record each sink commit and replace the complete window in one transaction."""
    replace_window(conn, window_ms, requests, input_tokens, output_tokens)
    conn.execute("""
        INSERT INTO window_writes VALUES (?, 1)
        ON CONFLICT(window_ms) DO UPDATE SET writes=window_writes.writes+1
    """, (window_ms,))
