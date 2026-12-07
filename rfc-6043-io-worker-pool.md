# [RFC] Affinity I/O worker pool and task groups for Mooncake Store

**Status:** Draft for author review

**Author:** Sun Zhenyuan (@bistack)

## Motivation

The SSD offload work has two units of concurrency. A coordinator can submit
independent bucket files, and a file can be split into smaller I/O jobs that
finish as one group. In both cases, a single coordinator should be able to
publish several groups, wait for one group's result, and let the workers
continue processing eligible jobs while it waits. Stable worker affinity also
lets a storage path reuse thread-local I/O state, such as an io_uring ring.
[kvcache-ai/Mooncake#6068](https://github.com/kvcache-ai/Mooncake/issues/6068)

Store's existing `ThreadPool` uses a shared queue and serves callers that
already depend on it. The SSD scheduling work needs per-worker affinity
queues and a way to observe completion, cancellation, and errors for an
individual group. The proposal is one worker pool shared by the new SSD
schedulers at the implementation level. Each scheduler can own its own
instance.
[Existing ThreadPool](https://github.com/kvcache-ai/Mooncake/blob/9e38c3e24d542ce130dfb5d9b0652fb39c93e931/mooncake-store/include/thread_pool.h)

## Changes proposed

Introduce a Store-internal `IoWorkerPool` with resident workers and one FIFO
per worker. Jobs with the same affinity key in the same pool execute serially
on one worker. A group may span multiple queues. Jobs sharing a worker remain subject to FIFO ordering and worker
availability.
[kvcache-ai/Mooncake#6043](https://github.com/kvcache-ai/Mooncake/pull/6043)

| Operation | Contract |
| --- | --- |
| `SubmitGroup` | Publishes one group and returns its handle without waiting for execution. |
| `SubmitGroups` | Publishes all prepared jobs together or rejects the submission before any job is visible. Group handles are returned in input order. |
| `TaskGroup::Wait` | Waits for that group's jobs and finalizer, then returns the group's result. The caller must keep any borrowed data valid through completion. |
| `RunAll` | Convenience wrapper for publishing and waiting on one group. |
| `Shutdown` | Rejects further work, cancels queued jobs, and joins the workers after started callbacks and published group finalizers finish. |

A failed job cancels its own queued siblings. Already started jobs can finish.
A published nonempty group's finalizer runs once after all its jobs settle,
including when shutdown cancels queued jobs. The group reports the first job
error, or the finalizer's error if its jobs succeeded. Callback exceptions
become `INTERNAL_ERROR`. After a callback, the worker reports completion
and takes the next eligible job. Group waits run on the coordinator or another thread
outside the pool, so a worker cannot wait on jobs queued behind itself.

## Integration and scope

1. Land the worker pool and its tests in #6043. SSD offload keeps its current
   production paths and configuration in this step. The component has no
   throughput claim on its own.
   [kvcache-ai/Mooncake#6043](https://github.com/kvcache-ai/Mooncake/pull/6043)
2. Build `BatchIoScheduler` on that implementation in #5831. It prepares
   caller-defined jobs, attaches a per-file finalizer, then publishes the jobs
   and returns independent handles. The synchronous entry point remains
   available. Its optional readiness gate applies to its entire pool and
   preserves FIFO ordering during backoff.
   [kvcache-ai/Mooncake#5831](https://github.com/kvcache-ai/Mooncake/pull/5831)
3. Wire production callers separately. Keep the choice of whole-bucket
   concurrency, sub-batch sizing, read priority, and configuration with the
   relevant integration. Review whole-bucket admission and cleanup alongside
   #5339 and sub-batch scheduling alongside #5020.
   [kvcache-ai/Mooncake#5339](https://github.com/kvcache-ai/Mooncake/pull/5339) ·
   [kvcache-ai/Mooncake#5020](https://github.com/kvcache-ai/Mooncake/pull/5020)

## Validation

The macOS standalone C++ runs passed 6 worker-pool tests and 26 tests in the
stacked scheduler branch, each repeated 10 times. The tests cover independent
waits, affinity FIFO, cancellation, finalizers, rejection before publication,
and shutdown. Changed-file pre-commit checks passed. The full Linux Store
build and SSD integration tests have not been run. Production integration
should measure throughput and foreground tail latency under sustained
writeback using the roadmap benchmarks.
[kvcache-ai/Mooncake#6068](https://github.com/kvcache-ai/Mooncake/issues/6068)

## Feedback requested

- Are FIFO affinity and independent group completion the right guarantees for
  the first read and write consumers?
- Should the first production consumer be the minimal bucket-read path, with
  write admission left to the existing writeback work?

## AI assistance

Sun Zhenyuan led the design and upstream coordination. Codex assisted with
implementation, tests, and drafting this RFC.
