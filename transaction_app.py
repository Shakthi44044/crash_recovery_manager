"""
transaction_app.py -- Minimal Chat Server + Client (WAL-enabled)

Run as server:
  python transaction_app.py server

Run as client:
  python transaction_app.py client

Server responsibilities:
- Maintain `wal.log` and `disk.json`.
- Enforce Write-Ahead Logging: write log record and fsync before updating disk.
- Map each client connection to a transaction (T1, T2, ...). On connect -> BEGIN.
- Client messages to rooms A/B/C produce WRITE records that increment message counts.
- Client can send `/commit` to commit its transaction; otherwise, disconnecting without commit leaves it uncommitted (a loser).
- Server accepts `/crash` from any client to simulate a system crash (exits immediately).

Client responsibilities:
- Connect to server, send lines like `A: hello` to post to room A, or `/commit`, `/quit`, `/crash`.

This app is independent from the recovery manager; recovery runs only by reading `wal.log` and `disk.json`.
"""

import socket
import threading
import json
import os
import sys
from datetime import datetime

BASE_DIR = os.path.dirname(__file__)
WAL_PATH = os.path.join(BASE_DIR, "wal.log")
DISK_PATH = os.path.join(BASE_DIR, "disk.json")


class WAL:
    def __init__(self, path, fresh=False):
        self.path = path
        # By default do NOT truncate the WAL so recovery can see history.
        if fresh:
            open(self.path, "w").close()
        # initialize lsn based on existing file length (approx)
        self._lsn = 0
        if os.path.exists(self.path):
            try:
                with open(self.path, "r", encoding="utf-8") as f:
                    for line in f:
                        line = line.strip()
                        if not line:
                            continue
                        try:
                            rec = json.loads(line)
                            l = rec.get("LSN", 0)
                            if isinstance(l, int) and l > self._lsn:
                                self._lsn = l
                        except Exception:
                            continue
            except Exception:
                # if reading fails, leave lsn at 0
                pass

    def next_lsn(self):
        self._lsn += 1
        return self._lsn

    def append(self, rec):
        with open(self.path, "a", encoding="utf-8") as f:
            f.write(json.dumps(rec) + "\n")
            f.flush()
            try:
                os.fsync(f.fileno())
            except OSError:
                pass


def read_disk(path):
    if not os.path.exists(path):
        return None
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def write_disk_atomic(path, pages):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(pages, f, indent=2)
        f.flush()
        try:
            os.fsync(f.fileno())
        except OSError:
            pass
    os.replace(tmp, path)


def timestamp():
    return datetime.now().strftime("%H:%M:%S")


class ChatServer:
    def __init__(self, host="127.0.0.1", port=9000, fresh_log=False):
        self.host = host
        self.port = port
        # pass fresh_log to WAL; default is persistent append
        self.wal = WAL(WAL_PATH, fresh=fresh_log)
        self.lock = threading.Lock()
        self.tid_counter = 0
        # init disk
        if not os.path.exists(DISK_PATH):
            write_disk_atomic(DISK_PATH, {"A": 100, "B": 200, "C": 300})

    def next_tid(self):
        with self.lock:
            self.tid_counter += 1
            return f"T{self.tid_counter}"

    def log_op(self, tid, op, page=None, before=None, after=None):
        lsn = self.wal.next_lsn()
        rec = {"LSN": lsn, "TID": tid, "OP": op, "Page": page, "Before": before, "After": after}
        self.wal.append(rec)
        return rec

    def handle_client(self, conn, addr):
        tid = self.next_tid()
        conn_file = conn.makefile(mode="rw", encoding="utf-8", newline="\n")
        self.log_op(tid, "BEGIN")
        committed = False
        try:
            conn_file.write(f"WELCOME {tid}. Send messages as 'A: hello' or commands /commit /quit /crash\n")
            conn_file.flush()
            while True:
                line = conn_file.readline()
                if not line:
                    break
                line = line.strip()
                if not line:
                    continue
                if line.startswith("/quit"):
                    conn_file.write("BYE\n")
                    conn_file.flush()
                    break
                if line.startswith("/commit"):
                    self.log_op(tid, "COMMIT")
                    committed = True
                    conn_file.write("COMMIT OK\n")
                    conn_file.flush()
                    continue
                if line.startswith("/crash"):
                    # simulate system crash immediately
                    print(f"{timestamp()} - CRASH command received. Crashing now.")
                    os._exit(1)

                # expect format 'A: message' where A is room name
                if ":" in line:
                    page = line.split(":", 1)[0].strip().upper()
                    if page not in ("A", "B", "C"):
                        conn_file.write("Unknown room. Use A, B or C.\n")
                        conn_file.flush()
                        continue
                    # apply write: increment message count by 1
                    with self.lock:
                        pages = read_disk(DISK_PATH)
                        before = pages.get(page, 0)
                        after = before + 1
                        # WAL before update
                        self.log_op(tid, "WRITE", page=page, before=before, after=after)
                        pages[page] = after
                        write_disk_atomic(DISK_PATH, pages)
                    conn_file.write(f"{page} count -> {after}\n")
                    conn_file.flush()
                    continue

                conn_file.write("Unrecognized input. Use 'A: msg' or /commit, /quit, /crash\n")
                conn_file.flush()
        finally:
            conn_file.close()
            conn.close()
            print(f"{timestamp()} - Connection {addr} closed (TID={tid}, committed={committed})")

    def serve_forever(self):
        print(f"{timestamp()} - Chat server starting on {self.host}:{self.port}")
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        s.bind((self.host, self.port))
        s.listen(5)
        try:
            while True:
                conn, addr = s.accept()
                print(f"{timestamp()} - Connection from {addr}")
                t = threading.Thread(target=self.handle_client, args=(conn, addr), daemon=True)
                t.start()
        finally:
            s.close()


def run_server(fresh_log=False):
    server = ChatServer(fresh_log=fresh_log)
    server.serve_forever()


def run_client(host="127.0.0.1", port=9000):
    print(f"Connecting to chat server at {host}:{port} (type /quit to exit)...")
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.connect((host, port))
    f = s.makefile(mode="rw", encoding="utf-8", newline="\n")
    # print welcome
    welcome = f.readline()
    if welcome:
        print(welcome.strip())
    try:
        while True:
            line = input()
            f.write(line + "\n")
            f.flush()
            # read response (may be multiple lines). We'll try to read one line response.
            resp = f.readline()
            if not resp:
                print("Server closed connection")
                break
            print(resp.strip())
            if line.strip() == "/quit":
                break
    finally:
        f.close()
        s.close()


def usage():
    print("Usage:")
    print("  python transaction_app.py server    # start server")
    print("    optional flag: --fresh-log   # start server with empty wal.log")
    print("  python transaction_app.py client    # start a simple client")


if __name__ == "__main__":
    if len(sys.argv) < 2:
        usage()
        sys.exit(1)
    mode = sys.argv[1].lower()
    if mode == "server":
        # optional flag --fresh-log to truncate wal on start
        fresh = "--fresh-log" in sys.argv[2:]
        run_server(fresh_log=fresh)
    elif mode == "client":
        run_client()
    else:
        usage()
        sys.exit(1)
