"""Private SQLite attempt ledger plus a process lock; never opens Nexus storage."""
from contextlib import contextmanager
import fcntl
import os
from pathlib import Path
import sqlite3
import uuid


class Ledger:
    def __init__(self, path):
        self.path = Path(path)
        self.path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        # Create privately before SQLite opens it. Do not chmod a preexisting operator directory.
        fd = os.open(self.path, os.O_CREAT | os.O_RDWR, 0o600)
        os.close(fd)
        self.db = sqlite3.connect(self.path, timeout=0)
        self.db.row_factory = sqlite3.Row
        try:
            with self.exclusive():
                self.db.executescript('''
            CREATE TABLE IF NOT EXISTS attempts (
                key TEXT PRIMARY KEY, agent TEXT NOT NULL, session TEXT NOT NULL,
                revision INTEGER NOT NULL, created REAL NOT NULL, last_sent REAL NOT NULL,
                command TEXT, state TEXT NOT NULL);
            CREATE INDEX IF NOT EXISTS agent_attempts ON attempts(agent, created);
            CREATE TABLE IF NOT EXISTS clock (singleton INTEGER PRIMARY KEY CHECK(singleton=1), now REAL NOT NULL);
                ''')
        except BaseException:
            self.db.close()
            raise

    @contextmanager
    def exclusive(self):
        fd = os.open(str(self.path) + '.lock', os.O_CREAT | os.O_RDWR, 0o600)
        try:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise RuntimeError('another readiness controller holds this ledger') from None
            yield
        finally:
            os.close(fd)

    def now(self, wall):
        row = self.db.execute('SELECT now FROM clock WHERE singleton=1').fetchone()
        now = max(wall, row['now'] if row else wall)
        with self.db:
            self.db.execute('INSERT OR REPLACE INTO clock VALUES (1, ?)', (now,))
        return now

    def pending(self, agent):
        return self.db.execute("SELECT * FROM attempts WHERE agent=? AND state='pending' ORDER BY created LIMIT 1", (agent,)).fetchone()

    def invalidate_absent(self, ids):
        with self.db:
            rows = self.db.execute("SELECT key, agent FROM attempts WHERE state='pending'").fetchall()
            for row in rows:
                if row['agent'] not in ids:
                    self.db.execute("UPDATE attempts SET state='invalidated' WHERE key=?", (row['key'],))

    def finish(self, key, state):
        with self.db:
            self.db.execute('UPDATE attempts SET state=? WHERE key=?', (state, key))

    def sent(self, key, now, command=None):
        with self.db:
            self.db.execute('UPDATE attempts SET last_sent=?, command=COALESCE(?, command) WHERE key=?', (now, command, key))

    def reserve(self, policy, session, revision, now):
        # Retain one day of history: changing/toggling a smaller window cannot erase the budget
        # of any supported larger window. Pending commands are never pruned by age.
        with self.db:
            self.db.execute("DELETE FROM attempts WHERE state!='pending' AND created<?", (now - 86400,))
            rows = self.db.execute('SELECT created FROM attempts WHERE agent=? AND created>? ORDER BY created DESC',
                                   (policy.agent_id, now - policy.restart_window_seconds)).fetchall()
            latest = self.db.execute('SELECT MAX(created) FROM attempts WHERE agent=?', (policy.agent_id,)).fetchone()[0]
            if len(rows) >= policy.attempt_cap or (latest is not None and now - latest < policy.backoff_seconds):
                return None
            key = 'readiness-' + uuid.uuid4().hex
            self.db.execute('INSERT INTO attempts VALUES (?, ?, ?, ?, ?, ?, NULL, ?)',
                            (key, policy.agent_id, session, revision, now, now, 'pending'))
        return self.pending(policy.agent_id)

    def close(self):
        self.db.close()
