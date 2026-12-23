"""Apply the M31 experiment to the image's already generated, topology-aware config."""

import hashlib
import json
import sys
from pathlib import Path


def render(root, target, role, install, isolate=False):
    pd_path = root / "mooncake_connector.py"
    worker = target / "store/worker.py"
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
    store_ports = {
        gpu: "mlx5_" + str(int(hca.split("_")[1]) & ~1) for gpu, hca in local.items()
    }
    if isolate:
        config["device_name"] = {
            gpu: "mlx5_" + str(int(hca.split("_")[1]) | 1) for gpu, hca in local.items()
        }
        assert set(store_ports.values()).isdisjoint(config["device_name"].values())
        config["num_workers"] = 4
    cfg["engine_id"] = "m31-iso23-" + role
    if is_p:
        cfg["kv_connector_extra_config"]["connectors"] = [
            direct,
            {
                "kv_connector": "MooncakeStoreConnector",
                "kv_role": "kv_both",
                "kv_load_failure_policy": "recompute",
                "kv_connector_extra_config": {
                    "cache_prefix": "m31-iso23-shared",
                    "enable_lookup": True,
                    "lookup_async": True,
                    "load_async": True,
                    "enable_ssd_prefetch": False,
                    "save_decode_cache": False,
                },
            },
        ]
    if is_p and isolate:
        source = worker.read_text()
        assert (
            hashlib.sha256(source.encode()).hexdigest()
            == "c7776eaeda1d96457d6b1929b1e83ee908ef221dff351980848e7bdd6d5a8338"
        )
        anchor = "        store_config = MooncakeStoreConfig.load_from_config()\n"
        assert source.count(anchor) == 1
        source = source.replace(
            anchor,
            anchor
            + f"""        gpu = str(torch.cuda.get_device_properties(torch.cuda.current_device()).uuid).lower().removeprefix("gpu-")
        store_config.device_name = {store_ports!r}[gpu]
        logger.info("Store binding GPU %s HCA %s", gpu, store_config.device_name)
""",
        )
        compile(source, str(worker), "exec")
        if install:
            worker.write_text(source)
        lock = "        self._sender_transfer_sequence = 0\n"
        assert pd.count(lock) == 1
        pd = pd.replace(lock, lock + "        self._peer_locks = {}\n")
        send = """        ret_value = self.engine.batch_transfer_sync_write(
            remote_session, src_ptrs, dst_ptrs, lengths
        )"""
        assert pd.count(send) == 1
        pd = pd.replace(
            send,
            """        if not (len(src_ptrs) == len(dst_ptrs) == len(lengths)):
            raise ValueError("Mismatched PD buffer vectors")
        ret_value = 0
        # Serialize writes on a given peer QP. Distinct peers can progress together.
        with self._peer_locks.setdefault(remote_session, threading.Lock()):
            for begin in range(0, len(lengths), 4096):
                span = slice(begin, begin + 4096)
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
        sorted(set(store_ports.values())) if is_p else "owner only",
        flush=True,
    )
    return pd, cfg


if __name__ == "__main__":
    render(
        Path(sys.argv[1]),
        Path(sys.argv[2]),
        sys.argv[3],
        sys.argv[4] == "install",
        "--isolate" in sys.argv[5:],
    )
