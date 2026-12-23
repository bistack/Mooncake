"""Probe only fresh keys. Require writeback before removing probe DRAM replicas."""

import ctypes
import json
import os
import uuid
from pathlib import Path
from mooncake.store import MooncakeDistributedStore


def check():
    cfg = json.loads(Path(os.environ["MOONCAKE_CONFIG_PATH"]).read_text())
    params = os.environ.pop("MOONCAKE_NVME_POOL_LIB")

    def connect():
        c = MooncakeDistributedStore()
        rc = c.setup(
            os.environ["VLLM_HOST_IP"],
            cfg["metadata_server"],
            0,
            256 * 1024 * 1024,
            cfg["protocol"],
            cfg["device_name"].split(",")[0],
            cfg["master_server_address"],
        )
        if rc != 0:
            raise RuntimeError(f"setup returned {rc}")
        return c

    mem = connect()
    os.environ["MOONCAKE_NVME_POOL_LIB"] = params
    both = connect()
    prefix = "probe-" + uuid.uuid4().hex
    keys = [prefix + "-" + str(i) for i in range(32)]
    values = [bytes([i + 1]) * (1024 * 1024) for i in range(len(keys))]
    assert mem.batch_is_exist(keys) == [0] * len(keys)
    assert both.batch_is_exist(keys) == [0] * len(keys)
    rc = mem.put_batch(keys, values)
    print(prefix, "put_batch", rc, flush=True)
    assert mem.batch_is_exist(keys) == [1] * len(keys)
    print("Check kept_dram=1 markers on the master before continuing.", flush=True)
    if input().strip() != "landed":
        raise RuntimeError("no writeback confirmation")
    assert mem.batch_is_exist(keys) == [1] * len(keys)
    for k in keys:
        assert mem.remove(k, True) == 0
    assert mem.batch_is_exist(keys) == [0] * len(keys)
    assert both.batch_is_exist(keys) == [1] * len(keys)
    bufs = [ctypes.create_string_buffer(len(v)) for v in values]
    addrs = [ctypes.addressof(b) for b in bufs]
    for a, b in zip(addrs, bufs):
        assert both.register_buffer(a, len(b)) == 0
    ret = both.batch_get_into_multi_buffers(
        keys, [[a] for a in addrs], [[len(b)] for b in bufs]
    )
    print("external-only reads", ret, flush=True)
    assert ret == [len(v) for v in values]
    assert all(b.raw == v for b, v in zip(bufs, values))
    for a in addrs:
        both.unregister_buffer(a)
    print("PASS: 32 external-only payloads verified", flush=True)
    both.close()
    mem.close()


if __name__ == "__main__":
    check()
