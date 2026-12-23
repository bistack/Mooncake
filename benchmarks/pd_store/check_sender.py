import ast
import os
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
    unit = int(os.environ.get("MC_SLICE_SIZE", "65536"))
    lengths = [unit] * len(ids)
    assert run(ctx, "a", ids, ids, lengths) == 0
    assert write.call_count == 69
    for j, ref in enumerate((ids, ids, lengths), 1):
        assert [i for c in write.call_args_list for i in c.args[j]] == ref
    ctx.xfer_stats.record_transfer.assert_called_once()
    write.reset_mock()
    write.side_effect = [0, -1]
    assert run(ctx, "a", ids, ids, lengths) == -1 and write.call_count == 2
    ctx.xfer_stats.record_failed_transfer.assert_called_once()
    write.reset_mock()
    write.side_effect = None
    for size in (1, 1024, 1025):
        items = ids[:size]
        assert run(ctx, "a", items, items, lengths[:size]) == 0
        assert write.call_count == (size + 1023) // 1024
        assert max(len(c.args[1]) for c in write.call_args_list) <= 1024
        if size <= 1024:
            assert write.call_args.args[1] is items
        write.reset_mock()
    # A single large descriptor and a short tail must preserve both offsets.
    cap = 1024 * unit
    sizes = [1, cap * 2 + 7, unit + 1, 1023 * unit]
    assert run(ctx, "a", [2, 4, 6, 8], [3, 5, 7, 9], sizes) == 0
    assert [c.args[1:] for c in write.call_args_list] == [
        ([2], [3], [1]),
        ([4], [5], [cap]),
        ([4 + cap], [5 + cap], [cap]),
        ([4 + 2 * cap], [5 + 2 * cap], [7]),
        ([6], [7], [unit + 1]),
        ([8], [9], [1023 * unit]),
    ]
    write.reset_mock()
    write.side_effect = [0, -1]
    assert run(ctx, "a", [1], [2], [3 * cap]) == -1
    assert write.call_count == 2
    print("PASS: PD slice limits, offsets, 70010 descriptors, partial failure")


if __name__ == "__main__":
    test(*sys.argv[1:])
