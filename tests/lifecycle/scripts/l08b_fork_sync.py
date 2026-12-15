"""L8 sync: the child of a sync-runtime parent must fail fast."""

import os
import signal

from etcd3_rpy import Client, EtcdRuntimeError

url = os.environ["ETCD_URL"]


import warnings

warnings.filterwarnings(
    "ignore",
    category=DeprecationWarning,
    message=".*multi-threaded.*",
)
with Client.connect([url]) as client:
    client.kv.put(b"l08b", b"parent")

pid = os.fork()
if pid == 0:  # child: the inherited sync runtime is dead here
    signal.alarm(5)
    try:
        child = Client.connect([url])
        child.kv.get(b"l08b")
        print("l08b child: unexpectedly worked", flush=True)
        os._exit(1)
    except EtcdRuntimeError:
        print("l08b child: refused as expected", flush=True)
        os._exit(0)
    except BaseException as err:  # noqa: BLE001 - recorded by the exit code
        print(f"l08b child: wrong failure {type(err).__name__}: {err}", flush=True)
        os._exit(1)

_, status = os.waitpid(pid, 0)
code = os.waitstatus_to_exitcode(status)
assert code == 0, f"the child exited with {code}: must fail fast, not hang"
print("l08b ok")
