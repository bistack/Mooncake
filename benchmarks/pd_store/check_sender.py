import ast
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock
import threading
import time
import logging
import sys
from concurrent.futures import ThreadPoolExecutor
from prepare_isolated import render


def test(root, target, role):
    reference, original = render(Path(root), Path(target), role, False)
    assert reference == (Path(root) / "mooncake_connector.py").read_text()
    direct = (
        original
        if role == "d"
        else original["kv_connector_extra_config"]["connectors"][0]
    )
    assert len(set(direct["kv_connector_extra_config"]["device_name"].values())) == 8
    assert direct["kv_connector_extra_config"]["num_workers"] == 10
    pd, cfg = render(Path(root), Path(target), role, False, isolate=True)
    if role == "d":
        return
    mod = ast.parse(pd)
    (fn,) = [
        n
        for n in ast.walk(mod)
        if isinstance(n, ast.FunctionDef) and n.name == "_send_blocks"
    ]
    env = {"time": time, "threading": threading, "logger": logging.getLogger()}
    exec(compile(ast.Module(body=[fn], type_ignores=[]), "<test>", "exec"), env)
    run = env["_send_blocks"]
    ctx = SimpleNamespace(engine=MagicMock(), xfer_stats=MagicMock(), _peer_locks={})
    write = ctx.engine.batch_transfer_sync_write
    write.return_value = 0
    ids = list(range(70010))
    assert run(ctx, "a", ids, ids, ids) == 0
    assert write.call_count == 18
    for j in (1, 2, 3):
        assert [i for c in write.call_args_list for i in c.args[j]] == ids
    ctx.xfer_stats.record_transfer.assert_called_once()
    write.reset_mock()
    write.side_effect = [0, -1]
    assert run(ctx, "a", ids, ids, ids) == -1 and write.call_count == 2
    ctx.xfer_stats.record_failed_transfer.assert_called_once()
    gate = threading.Barrier(2, timeout=3)
    entered = threading.Event()

    def invoke(peer, src, *rest):
        if src == [0]:
            entered.set()
            gate.wait()
        elif src == [1]:
            assert gate.broken or gate.n_waiting == 0
        else:
            gate.wait()
        return 0

    write.side_effect = invoke
    with ThreadPoolExecutor(3) as pool:
        a = pool.submit(run, ctx, "a", [0], [1], [2])
        assert entered.wait(3)
        b = pool.submit(run, ctx, "a", [1], [1], [2])
        c = pool.submit(run, ctx, "b", [2], [1], [2])
        assert [a.result(), b.result(), c.result()] == [0, 0, 0]
    print("PASS: 70010 descriptors, error propagation, per-peer serialization")


if __name__ == "__main__":
    test(*sys.argv[1:])
