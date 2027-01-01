"""SQLite checkpoint for a single topic backfill output and settings."""

from hashlib import sha256
import json
import sqlite3

from processors.dedup import url_key


class BackfillCheckpoint:
    def __init__(self, path, settings):
        self.path = path
        self.settings = json.dumps(settings, sort_keys=True)
        self.db = None

    def __enter__(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(self.path)
        try:
            with self.db:
                self.db.execute("PRAGMA journal_mode=WAL")
                self.db.execute("CREATE TABLE IF NOT EXISTS scope (id INTEGER PRIMARY KEY, settings TEXT NOT NULL)")
                self.db.execute("CREATE TABLE IF NOT EXISTS candidates (id INTEGER PRIMARY KEY, payload TEXT NOT NULL)")
                self.db.execute("CREATE TABLE IF NOT EXISTS results (signature TEXT PRIMARY KEY, payload TEXT NOT NULL)")
                self.db.execute("CREATE TABLE IF NOT EXISTS discovered (key TEXT PRIMARY KEY, payload TEXT NOT NULL)")
                self.db.execute("CREATE TABLE IF NOT EXISTS discovery (key TEXT PRIMARY KEY, payload TEXT NOT NULL)")
                self.db.execute("INSERT OR IGNORE INTO scope VALUES (1, ?)", (self.settings,))
                stored = self.db.execute("SELECT settings FROM scope WHERE id = 1").fetchone()[0]
                if stored != self.settings:
                    raise ValueError(f"Backfill checkpoint belongs to different settings: {self.path}")
            return self
        except BaseException:
            self.db.close()
            raise

    def __exit__(self, *exc):
        self.db.close()

    def saved_candidates(self):
        row = self.db.execute("SELECT payload FROM candidates WHERE id = 1").fetchone()
        return json.loads(row[0]) if row else []

    def save_candidates(self, candidates):
        with self.db:
            self.db.execute("INSERT OR REPLACE INTO candidates VALUES (1, ?)",
                            (json.dumps(candidates, ensure_ascii=False),))

    @staticmethod
    def _candidate_key(url):
        return json.dumps(url_key(url))

    def saved_discovered(self):
        return [json.loads(payload) for _, payload in self.db.execute("SELECT key, payload FROM discovered ORDER BY rowid")]

    def save_discovered(self, items):
        with self.db:
            self.db.executemany(
                "INSERT OR REPLACE INTO discovered VALUES (?, ?)",
                [(self._candidate_key(item["url"]), json.dumps(item, ensure_ascii=False)) for item in items],
            )

    def discovery_units(self):
        return {key: json.loads(payload) for key, payload in self.db.execute("SELECT key, payload FROM discovery")}

    def save_discovery_unit(self, key, payload):
        with self.db:
            self.db.execute("INSERT OR REPLACE INTO discovery VALUES (?, ?)",
                            (key, json.dumps(payload, ensure_ascii=False)))

    @staticmethod
    def signature(item):
        url, _, captures = item
        return sha256(json.dumps([url, sorted(captures)]).encode()).hexdigest()

    def completed(self):
        return {signature: json.loads(payload) for signature, payload in
                self.db.execute("SELECT signature, payload FROM results")}

    def save_result(self, signature, status, row, evidence):
        if status != "accepted" and (
            status == "fetch_failed" or any(attempt["status"] == "fetch_failed" for attempt in evidence.get("attempts", ()))
        ):
            return
        with self.db:
            self.db.execute("INSERT OR REPLACE INTO results VALUES (?, ?)",
                            (signature, json.dumps([status, row, evidence], ensure_ascii=False)))
