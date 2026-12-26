"""Persist completed checks for immutable revisions of local data tasks."""

import json
import sqlite3
from contextlib import closing
from hashlib import sha256
from time import time


class ContractCheckpoints:
    def __init__(self, path, scope, revision, validator_version):
        self.path = path
        self.key = sha256(json.dumps([scope, revision, validator_version]).encode()).hexdigest()

    def load(self, stage):
        if not self.path.is_file():
            return None
        try:
            with closing(sqlite3.connect(self.path, timeout=0.5)) as db:
                row = db.execute(
                    "SELECT payload FROM checkpoints WHERE key=? AND stage=? AND saved_at>=?",
                    (self.key, stage, int(time()) - 86400),
                ).fetchone()
            return json.loads(row[0]) if row else None
        except (OSError, sqlite3.Error, ValueError):
            return None

    def save(self, stage, payload):
        now = int(time())
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            with closing(sqlite3.connect(self.path, timeout=0.5)) as db, db:
                db.execute("""CREATE TABLE IF NOT EXISTS checkpoints (
                    key TEXT, stage TEXT, payload TEXT NOT NULL, saved_at INTEGER NOT NULL,
                    PRIMARY KEY(key, stage)
                )""")
                db.execute("""INSERT INTO checkpoints VALUES (?, ?, ?, ?)
                    ON CONFLICT(key, stage) DO UPDATE SET payload=excluded.payload, saved_at=excluded.saved_at
                """, (self.key, stage, json.dumps(payload), now))
                db.execute("DELETE FROM checkpoints WHERE saved_at < ?", (now - 86400,))
                db.execute("""DELETE FROM checkpoints WHERE rowid IN
                    (SELECT rowid FROM checkpoints ORDER BY saved_at DESC, rowid DESC LIMIT -1 OFFSET 512)
                """)
        except (OSError, sqlite3.Error):
            return
