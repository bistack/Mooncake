"""Apply the M31 experiment to the image's already generated, topology-aware config."""

import json
import os
import sys
from pathlib import Path


def render(root, target, role, install, batch_limit=16384):
    pd_path = root / "mooncake_connector.py"
    pd = pd_path.read_text()
    cfg = json.loads((root / "kv-transfer.json").read_text())
    is_p = role in ("p0", "p1")
    direct = cfg["kv_connector_extra_config"]["connectors"][0] if is_p else cfg
    if role not in {"d", "p0", "p1"}:
        raise ValueError(role)
    assert direct["kv_connector"] == "MooncakeConnector"
    config = direct["kv_connector_extra_config"]
    local = config["device_name"]
    assert sorted(local.values()) == [f"mlx5_{i}" for i in range(10, 18)]
    prefix = os.environ.get("M31_ENGINE_PREFIX", "m31-rel314")
    cfg["engine_id"] = prefix + "-" + role
    if is_p:
        cfg["kv_connector_extra_config"]["connectors"] = [
            direct,
            {
                "kv_connector": "MooncakeStoreConnector",
                "kv_role": "kv_both",
                "kv_load_failure_policy": "recompute",
                "kv_connector_extra_config": {
                    "cache_prefix": prefix + "-shared",
                    "enable_lookup": True,
                    "lookup_async": True,
                    "load_async": True,
                    "enable_ssd_prefetch": False,
                    "save_decode_cache": False,
                },
            },
        ]
    if batch_limit < 0:
        raise ValueError("Negative PD batch limit")
    if is_p and batch_limit:
        send = """        ret_value = self.engine.batch_transfer_sync_write(
            remote_session, src_ptrs, dst_ptrs, lengths
        )"""
        assert pd.count(send) == 1
        pd = pd.replace(
            send,
            f"""        if not (len(src_ptrs) == len(dst_ptrs) == len(lengths)):
            raise ValueError("Mismatched PD buffer vectors")
        limit = {batch_limit}
        if len(lengths) <= limit:
            ret_value = self.engine.batch_transfer_sync_write(
                remote_session, src_ptrs, dst_ptrs, lengths
            )
        else:
            # Each synchronous call must finish before the next. A partial
            # failure fails the whole logical transfer without sending its tail.
            for begin in range(0, len(lengths), limit):
                span = slice(begin, begin + limit)
                ret_value = self.engine.batch_transfer_sync_write(
                    remote_session, src_ptrs[span], dst_ptrs[span], lengths[span]
                )
                if ret_value != 0:
                    break""",
        )
    compile(pd, str(pd_path), "exec")
    if install:
        (target / "mooncake_connector.py").write_text(pd)
        (root / "kv-transfer.json").write_text(json.dumps(cfg, indent=2) + "\n")
    print(
        role,
        "PD",
        sorted(set(config["device_name"].values())),
        "Store",
        "as configured" if is_p else "owner only",
        "PD batch limit",
        batch_limit,
        flush=True,
    )
    return pd, cfg


if __name__ == "__main__":
    render(
        Path(sys.argv[1]),
        Path(sys.argv[2]),
        sys.argv[3],
        sys.argv[4] == "install",
        int(sys.argv[5]) if len(sys.argv) > 5 else 16384,
    )
