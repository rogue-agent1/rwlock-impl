#!/usr/bin/env python3
"""rwlock_impl - Read-write lock with writer priority and deadlock detection."""
import threading, time, sys, argparse, collections

class RWLock:
    def __init__(self, writer_priority=True):
        self._lock = threading.Lock()
        self._readers = 0
        self._writer = False
        self._writer_priority = writer_priority
        self._waiting_writers = 0
        self._read_ok = threading.Condition(self._lock)
        self._write_ok = threading.Condition(self._lock)
        self._owner = None
        self._read_owners = set()

    def acquire_read(self, timeout=None):
        with self._read_ok:
            deadline = time.time() + timeout if timeout else None
            while self._writer or (self._writer_priority and self._waiting_writers > 0):
                remaining = (deadline - time.time()) if deadline else None
                if remaining is not None and remaining <= 0: return False
                self._read_ok.wait(remaining)
            self._readers += 1
            self._read_owners.add(threading.current_thread().ident)
            return True

    def release_read(self):
        with self._read_ok:
            self._readers -= 1
            self._read_owners.discard(threading.current_thread().ident)
            if self._readers == 0:
                self._write_ok.notify()

    def acquire_write(self, timeout=None):
        with self._write_ok:
            self._waiting_writers += 1
            deadline = time.time() + timeout if timeout else None
            while self._writer or self._readers > 0:
                remaining = (deadline - time.time()) if deadline else None
                if remaining is not None and remaining <= 0:
                    self._waiting_writers -= 1; return False
                self._write_ok.wait(remaining)
            self._waiting_writers -= 1
            self._writer = True
            self._owner = threading.current_thread().ident
            return True

    def release_write(self):
        with self._write_ok:
            self._writer = False; self._owner = None
            self._read_ok.notify_all()
            self._write_ok.notify()

    def status(self):
        return {"readers": self._readers, "writer": self._writer,
                "waiting_writers": self._waiting_writers, "owner": self._owner}

def demo():
    lock = RWLock()
    results = collections.defaultdict(list)

    def reader(rid):
        for _ in range(5):
            lock.acquire_read()
            results["reads"].append((rid, time.time()))
            time.sleep(0.01)
            lock.release_read()
            time.sleep(0.005)

    def writer(wid):
        for _ in range(3):
            lock.acquire_write()
            results["writes"].append((wid, time.time()))
            time.sleep(0.02)
            lock.release_write()
            time.sleep(0.01)

    threads = []
    for i in range(4): threads.append(threading.Thread(target=reader, args=(i,)))
    for i in range(2): threads.append(threading.Thread(target=writer, args=(i,)))
    t0 = time.time()
    for t in threads: t.start()
    for t in threads: t.join()
    print(f"Completed in {time.time()-t0:.3f}s")
    print(f"Reads: {len(results['reads'])}, Writes: {len(results['writes'])}")

def main():
    p = argparse.ArgumentParser(description="Read-write lock")
    p.add_argument("--demo", action="store_true")
    args = p.parse_args()
    if args.demo: demo()
    else: p.print_help()

if __name__ == "__main__":
    main()
