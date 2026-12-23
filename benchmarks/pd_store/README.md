# PD and external Store probes

These scripts target the M31 vLLM image with an existing topology preparation step.
Use a fresh disposable generated directory and a writable copy of the image's
mooncake connector directory. Do not edit a running service.

* Run `python check_sender.py GENERATED CONNECTOR_DIR p0` (and p1, d) before
  installing. It checks the default mapping, then simulates a large transfer
  and a partial failure using a mock sender. It does not measure throughput.
* Run `python prepare_isolated.py GENERATED CONNECTOR_DIR ROLE install`.
  The default preserves the PD sender, all eight GPU-local NIC bindings and
  the sender concurrency. Use a fresh external namespace for each cold run.
  Both producers must use the same cache prefix, model and hash seed.
  The optional `--isolate` experiment assumes paired HCAs numbered 10 to 17,
  uses odd HCAs for PD and even HCAs for the Store, and bounds submissions
  per peer. Verify topology first. It may reduce peak PD bandwidth.
* Set the external pool plugin, client options, Store configuration and
  VLLM_HOST_IP in a disposable test client. Run `python check_eager.py`.
  Enter `landed` only after observing all 32 distinct probe keys in the
  master's successful writeback logs with kept_dram=1. The test removes
  only its own generated DRAM replicas and verifies all external payloads.
  External probe objects remain until the test namespace expires.

For a thread-safe plugin the owner can opt in to concurrent writes with
MOONCAKE_EXTERNAL_POOL_WRITERS (2 to 32, default serial). The master limits
tasks per owner with MOONCAKE_EXTERNAL_POOL_MAX_TASKS. Measure writeback
results directly. DRAM allocation and eviction counters do not measure
published external bytes.
