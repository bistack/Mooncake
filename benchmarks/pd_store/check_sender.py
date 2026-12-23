import ast
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock
import time
import logging
import sys
from prepare_isolated import render


def test(root, target, role):
    reference, original = render(Path(root), Path(target), role, False, batch_limit=0)
    assert reference == (Path(root) / "mooncake_connector.py").read_text()
    direct = (
        original
        if role == "d"
        else original["kv_connector_extra_config"]["connectors"][0]
    )
    assert len(set(direct["kv_connector_extra_config"]["device_name"].values())) == 8
    assert direct["kv_connector_extra_config"]["num_workers"] == 10
    pd, cfg = render(Path(root), Path(target), role, False)
    if role == "d":
        return
    mod = ast.parse(pd)
    (fn,) = [
        n
        for n in ast.walk(mod)
        if isinstance(n, ast.FunctionDef) and n.name == "_send_blocks"
    ]
    env = {"time": time, "logger": logging.getLogger()}
    exec(compile(ast.Module(body=[fn], type_ignores=[]), "<test>", "exec"), env)
    run = env["_send_blocks"]
    ctx = SimpleNamespace(engine=MagicMock(), xfer_stats=MagicMock())
    write = ctx.engine.batch_transfer_sync_write
    write.return_value = 0
    ids = list(range(70010))
    assert run(ctx, "a", ids, ids, ids) == 0
    assert write.call_count == 5
    for j in (1, 2, 3):
        assert [i for c in write.call_args_list for i in c.args[j]] == ids
    ctx.xfer_stats.record_transfer.assert_called_once()
    write.reset_mock()
    write.side_effect = [0, -1]
    assert run(ctx, "a", ids, ids, ids) == -1 and write.call_count == 2
    ctx.xfer_stats.record_failed_transfer.assert_called_once()
    write.reset_mock()
    write.side_effect = None
    for size in (1, 16384, 16385):
        items = ids[:size]
        assert run(ctx, "a", items, items, items) == 0
        assert write.call_count == (size + 16383) // 16384
        assert max(len(c.args[1]) for c in write.call_args_list) <= 16384
        if size <= 16384:
            assert write.call_args.args[1] is items
        write.reset_mock()
    print("PASS: PD boundaries, 70010 descriptors, partial failure")


if __name__ == "__main__":
    test(*sys.argv[1:])
