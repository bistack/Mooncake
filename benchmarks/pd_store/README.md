# PD and FBS external Store on Mooncake v0.3.14

The release base is e1ea5d31. Use one build of the classic engine, Python
Store extension, master and owners. No cancellation backport is required.
The master and clients use an extended Ping response. Upgrade them together
in a separate test environment. Use a different namespace for each cold run.

The launcher for the M31 image generates a GPU-specific configuration and
a connector in a scratch directory. Work on a disposable copy of that
directory and a writable copy of the image's connector package.

* In each producer container with the same library path as the model,
  run `python check_fbs_runtime.py`. The FBS reader opens librdmacm on demand.
  A host test or a successful write cannot verify this path. Provide the
  matching rdma-core runtime and RDMA CM device before starting workers.
* Set the same fresh `M31_ENGINE_PREFIX` on all roles for a cold run. Use
  a new FBS namespace on the owners and readers as well.
* Run `python check_sender.py GENERATED CONNECTOR_DIR ROLE` before installation
  for roles p0, p1 and d. The mock checks boundary sizes, order and failure
  propagation. It does not measure network performance.
* Run `python prepare_isolated.py GENERATED CONNECTOR_DIR ROLE install 1024`.
  Both producers use the same cache prefix. The helper preserves the image's
  eight GPU-local NICs and sender concurrency. The last argument limits the
  estimated number of RDMA slices per synchronous write. The default slice
  is 64 KiB. Set MC_SLICE_SIZE consistently during configuration and
  execution. Registration boundaries may split slices further. Zero disables
  splitting.
  A failed chunk stops the logical send. Earlier writes are not rolled back.
  Each call has the release engine's own timeout.
* Configure the external pool library, client options, Store configuration and
  VLLM_HOST_IP in each producer container. Run `python check_eager.py`.
  Enter `landed` only after all 32 distinct probe keys have appeared in the
  master's successful writeback log with kept_dram=1. The probe removes its
  own DRAM replicas and verifies the external payloads byte for byte.
  External objects remain until the test namespace expires.

Enable MOONCAKE_EXTERNAL_POOL_ENABLED on the master. Owners can set
MOONCAKE_EXTERNAL_POOL_WRITERS from 2 to 32 for plugins that support
simultaneous Put calls on one handle. The default is serial. Limit outstanding
tasks per owner with MOONCAKE_EXTERNAL_POOL_MAX_TASKS. Monitor successful
writebacks and errors directly. Allocated and evicted DRAM bytes are not
external write counters.

For large FBS reads, set `MOONCAKE_EXTERNAL_POOL_READ_BATCH_KEYS=24` on the
producers to limit each plugin call after deduplication. Unset or zero keeps
one call. Allocate enough `MOONCAKE_EXTERNAL_POOL_STAGE_BUFFERS` for concurrent
calls. For example, 96 slots allow four simultaneous 24-key reads per client
if every key fits one slot. The memory cost per process is the number of slots
times the payload capacity plus a 64-byte header per slot. The direct read
path also needs a plugin supporting registration. Monitor direct_keys, pinned_keys,
per-key results and plugin deadlines. A batch selection count alone cannot
establish read success. Each sub-batch has its own plugin deadline.

Set `MOONCAKE_EXTERNAL_POOL_DRAM_FAST_PATH=1` on the producers to return a
complete Mooncake metadata hit without waiting for FBS. The two backends
are queried concurrently when a worker is available. Each client has two
workers and at most two queued speculative lookups. An unused queued
lookup can be skipped. Lookups already inside the plugin run to completion.
If a DRAM data read subsequently fails, the client can still fetch the key
from FBS. The `external_meta_skipped` log field counts batches for which
the caller did not consume an FBS metadata result.

With `MOONCAKE_EXTERNAL_POOL_SPLIT_EXISTS_BATCH=1`, an external metadata
lookup deduplicates its keys and splits lists larger than 1024 keys. At most
two sub-batches run concurrently on each client's sub-batch workers. Small
lookups use the regular plugin call. A failed sub-batch applies its error to
its own keys. If the master satisfies the whole lookup via the fast path,
sub-batches still waiting to start can be skipped. This setting controls
metadata lookup independently of the external data read batch size.
