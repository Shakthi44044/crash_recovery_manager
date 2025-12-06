"""
recovery_manager.py

Standalone Recovery Manager implementing a simplified ARIES recovery
algorithm using the WAL (`wal.log`) and disk image (`disk.json`) produced
by `transaction_app.py`.

Behavior:
- Read WAL (JSON lines) and disk.json
- Phase 1 (ANALYSIS): determine winner (committed) and loser transactions
- Phase 2 (REDO): reapply all WRITE operations from the WAL (in LSN order)
- Phase 3 (UNDO): rollback WRITE operations of loser transactions using before values
- Overwrite `disk.json` with the recovered state and print beginner-friendly output

This app never runs transactions; it only reads log and disk files.
"""
import json
import os
from collections import defaultdict

WAL_PATH = os.path.join(os.path.dirname(__file__), "wal.log")
DISK_PATH = os.path.join(os.path.dirname(__file__), "disk.json")


def read_wal(path):
    if not os.path.exists(path):
        return []
    records = []
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                rec = json.loads(line)
                records.append(rec)
            except Exception:
                # ignore malformed lines
                continue
    # sort by LSN just in case
    records.sort(key=lambda r: r.get("LSN", 0))
    return records


def read_disk(path):
    if not os.path.exists(path):
        return {}
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def write_disk_atomic(path, pages):
    tmp = path + ".recovered.tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(pages, f, indent=2)
        f.flush()
        try:
            os.fsync(f.fileno())
        except OSError:
            pass
    os.replace(tmp, path)


def analysis_phase(records):
    started = set()
    committed = set()
    for r in records:
        tid = r.get("TID")
        op = r.get("OP")
        if op == "BEGIN":
            started.add(tid)
        elif op == "COMMIT":
            committed.add(tid)
    winners = sorted(list(committed))
    losers = sorted([t for t in started if t not in committed])
    return winners, losers


def redo_phase(records, disk):
    redo_ops = []
    # Reapply all WRITE operations in LSN order
    for r in records:
        if r.get("OP") == "WRITE":
            page = r.get("Page")
            after = r.get("After")
            # idempotent apply
            disk[page] = after
            redo_ops.append(f"LSN {r.get('LSN')}: REDO {r.get('TID')} -> set {page} = {after}")
    return redo_ops


def undo_phase(records, disk, losers):
    undo_ops = []
    # Build per-transaction writes list (LSN order)
    writes_by_txn = defaultdict(list)
    for r in records:
        if r.get("OP") == "WRITE":
            writes_by_txn[r.get("TID")].append(r)

    # For each loser, undo writes in reverse LSN order
    for txn in losers:
        txn_writes = writes_by_txn.get(txn, [])
        for r in sorted(txn_writes, key=lambda x: x.get("LSN", 0), reverse=True):
            page = r.get("Page")
            before = r.get("Before")
            disk[page] = before
            undo_ops.append(f"LSN {r.get('LSN')}: UNDO {txn} -> restore {page} = {before}")
    return undo_ops


def main():
    print("=== RECOVERY MANAGER START ===\n")

    records = read_wal(WAL_PATH)
    disk = read_disk(DISK_PATH)

    print("=== WAL RECORDS READ ===")
    if not records:
        print("(no wal.log found or log empty)")
    else:
        for r in records:
            print(json.dumps(r, indent=2))

    print("\n=== DISK IMAGE BEFORE RECOVERY ===")
    print(json.dumps(disk, indent=2))

    # Phase 1: Analysis
    winners, losers = analysis_phase(records)
    print("\n=== PHASE 1: ANALYSIS ===")
    print("Winner Transactions:", winners)
    print("Loser Transactions:", losers)

    # Phase 2: REDO
    print("\n=== PHASE 2: REDO ===")
    redo_ops = redo_phase(records, disk)
    if not redo_ops:
        print("(no redo operations)")
    else:
        for op in redo_ops:
            print(op)

    # Phase 3: UNDO
    print("\n=== PHASE 3: UNDO ===")
    undo_ops = undo_phase(records, disk, losers)
    if not undo_ops:
        print("(no undo operations)")
    else:
        for op in undo_ops:
            print(op)

    # Final state
    print("\n=== FINAL RECOVERED DATABASE STATE ===")
    print(json.dumps(disk, indent=2))

    # Save final recovered disk
    write_disk_atomic(DISK_PATH, disk)
    print(f"\nRecovered database written to `{os.path.basename(DISK_PATH)}`")

    print("\n=== RECOVERY MANAGER COMPLETE ===")


if __name__ == "__main__":
    main()
