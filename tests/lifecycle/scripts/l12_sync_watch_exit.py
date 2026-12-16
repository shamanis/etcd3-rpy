"""The interpreter exits while a daemon thread is blocked in sync next().

The process must terminate cleanly: exit code 0, empty stderr.
"""

import os
import sys
import threading
import time

import etcd3_rpy


def main() -> int:
    client = etcd3_rpy.Client.connect([os.environ["ETCD_URL"]])
    stream = client.watch.watch(b"l12/sync-exit")

    started = threading.Event()

    def block() -> None:
        started.set()
        for _ in stream:
            pass

    thread = threading.Thread(target=block, daemon=True)
    thread.start()
    started.wait(5)
    time.sleep(0.5)  # give the thread time to block in the native call
    return 0


sys.exit(main())
