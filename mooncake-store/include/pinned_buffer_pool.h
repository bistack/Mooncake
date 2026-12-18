#pragma once

#include <limits>
#include <memory>
#include <mutex>
#include <utility>
#include <vector>

#include "device/accelerator_registry.h"
#include "pinned_host_buffer.h"

namespace mooncake {

/**
 * PinnedBufferPool: Thread-safe pool of reusable pinned host memory buffers.
 *
 * Platform-specific pinned host allocation is delegated to AcceleratorDevice.
 *
 * Pinned memory provides 10x~100x higher D2H bandwidth than pageable memory.
 * Falls back to new char[] if pinned allocation fails.
 *
 * The pool enforces a maximum number of cached buffers (kDefaultMaxPoolSize).
 * When the pool is full, Release() frees the buffer immediately instead of
 * caching it, preventing unbounded pinned memory growth.
 */
class PinnedBufferPool {
   public:
    static constexpr size_t kDefaultMaxPoolSize = 32;

    struct Buffer {
        PinnedHostBuffer pinned_host;
        std::unique_ptr<char[]> pageable_host;
        char* data = nullptr;
        size_t capacity = 0;

        Buffer() = default;
        explicit Buffer(PinnedHostBuffer pinned_host)
            : pinned_host(std::move(pinned_host)),
              data(static_cast<char*>(this->pinned_host.addr)),
              capacity(this->pinned_host.size) {}

        static Buffer Pageable(size_t size) {
            Buffer buf;
            buf.pageable_host = std::make_unique<char[]>(size);
            buf.data = buf.pageable_host.get();
            buf.capacity = size;
            return buf;
        }

        Buffer(const Buffer&) = delete;
        Buffer& operator=(const Buffer&) = delete;
        Buffer(Buffer&& other) noexcept
            : pinned_host(std::move(other.pinned_host)),
              pageable_host(std::move(other.pageable_host)),
              data(other.data),
              capacity(other.capacity) {
            other.data = nullptr;
            other.capacity = 0;
        }
        Buffer& operator=(Buffer&& other) noexcept {
            if (this != &other) {
                pinned_host = std::move(other.pinned_host);
                pageable_host = std::move(other.pageable_host);
                data = other.data;
                capacity = other.capacity;
                other.data = nullptr;
                other.capacity = 0;
            }
            return *this;
        }
    };

    explicit PinnedBufferPool(size_t max_pool_size = kDefaultMaxPoolSize)
        : max_pool_size_(max_pool_size) {}

    ~PinnedBufferPool() { Clear(); }

    Buffer Acquire(size_t size) {
        {
            std::lock_guard<std::mutex> lk(mutex_);
            for (size_t i = 0; i < pool_.size(); ++i) {
                if (pool_[i].capacity >= size) {
                    Buffer buf = std::move(pool_[i]);
                    if (i != pool_.size() - 1) {
                        pool_[i] = std::move(pool_.back());
                    }
                    pool_.pop_back();
                    return buf;
                }
            }
        }
        return AllocNew(size);
    }

    // Never falls back to pageable memory.
    static Buffer AllocatePinned(size_t size) {
        auto accelerators =
            device::GetAcceleratorRegistry().RuntimeAccelerators();
        for (auto* accelerator : accelerators.Devices()) {
            auto host = accelerator->AllocatePinnedHost(size);
            if (host.addr) return Buffer(std::move(host));
        }
        return {};
    }

    void Release(Buffer buf) {
        std::lock_guard<std::mutex> lk(mutex_);
        if (pool_.size() < max_pool_size_) {
            pool_.push_back(std::move(buf));
        } else {
            // Pool full: free immediately to bound pinned memory usage.
            FreeBuffer(buf);
        }
    }

    void Clear() {
        std::lock_guard<std::mutex> lk(mutex_);
        for (auto& buf : pool_) {
            FreeBuffer(buf);
        }
        pool_.clear();
    }

   private:
    static Buffer AllocNew(size_t size) {
        auto pinned = AllocatePinned(size);
        if (pinned.data) return pinned;
        return Buffer::Pageable(size);
    }

    static void FreeBuffer(Buffer& buf) {
        buf.pinned_host.reset();
        buf.pageable_host.reset();
        buf = {};
    }

    const size_t max_pool_size_;
    std::mutex mutex_;
    std::vector<Buffer> pool_;
};

/**
 * PinnedStagingPool: contiguous pinned staging slab for external NVMe pool
 * device readback.
 *
 * The whole slab is allocated once at client startup (page-locked) and carved
 * into fixed-size slots. Every slot reserves kPageHeaderBytes of writable
 * space immediately before its payload pointer. That layout lets an external
 * pool plugin register the slab once as its RDMA read pool and write the page
 * (header + payload) directly into the slot, so the readback only copies once
 * (pinned slot -> device). Slots are reused across requests; the request path
 * never allocates.
 *
 * When no slot is available or a request exceeds slot_bytes, Acquire returns
 * a pageable fallback buffer (pinned == false) so the request still succeeds.
 */
class PinnedStagingPool {
   public:
    // Page header space reserved before every slot payload. The charm
    // kvstore plugin's direct-read layout expects 64 writable bytes before
    // the destination pointer (page header prefix).
    static constexpr size_t kPageHeaderBytes = 64;

    struct Buffer {
        char* data = nullptr;   // payload start; header space at data - 64
        size_t capacity = 0;
        bool pinned = false;
        bool direct = false;    // true when backed by a registered slab slot
        size_t slot = 0;
        PinnedBufferPool::Buffer fallback;  // owns pageable/shared-pool buffer

        static Buffer FromPoolBuffer(PinnedBufferPool::Buffer buf) {
            Buffer out;
            out.data = buf.data;
            out.capacity = buf.capacity;
            out.pinned = buf.pinned_host.addr != nullptr;
            out.fallback = std::move(buf);
            return out;
        }
    };

    PinnedStagingPool() = default;
    PinnedStagingPool(const PinnedStagingPool&) = delete;
    PinnedStagingPool& operator=(const PinnedStagingPool&) = delete;

    // Allocates one contiguous pinned region of
    // slot_count * (kPageHeaderBytes + slot_bytes) bytes. Returns false when
    // no accelerator can allocate it; the pool then stays uninitialized and
    // Acquire falls back to pageable memory.
    bool Initialize(size_t slot_count, size_t slot_bytes) {
        if (slot_count == 0 || slot_bytes == 0) return false;
        const size_t stride = kPageHeaderBytes + slot_bytes;
        if (slot_count > std::numeric_limits<size_t>::max() / stride) {
            return false;
        }
        const size_t total = slot_count * stride;
        auto accelerators =
            device::GetAcceleratorRegistry().RuntimeAccelerators();
        for (auto* accelerator : accelerators.Devices()) {
            auto host = accelerator->AllocatePinnedHost(total);
            if (host.addr) {
                slab_ = std::move(host);
                break;
            }
        }
        if (!slab_.addr) return false;
        slot_count_ = slot_count;
        slot_bytes_ = slot_bytes;
        stride_ = stride;
        free_slots_.clear();
        free_slots_.reserve(slot_count);
        for (size_t i = slot_count; i > 0; --i) {
            free_slots_.push_back(i - 1);
        }
        return true;
    }

    Buffer Acquire(size_t size) {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (slab_.addr != nullptr && size <= slot_bytes_ &&
                !free_slots_.empty()) {
                const size_t slot = free_slots_.back();
                free_slots_.pop_back();
                Buffer buf;
                buf.data = static_cast<char*>(slab_.addr) + slot * stride_ +
                           kPageHeaderBytes;
                buf.capacity = slot_bytes_;
                buf.pinned = true;
                buf.direct = true;
                buf.slot = slot;
                return buf;
            }
        }
        Buffer buf;
        buf.fallback = PinnedBufferPool::Buffer::Pageable(size);
        buf.data = buf.fallback.data;
        buf.capacity = buf.fallback.capacity;
        return buf;
    }

    void Release(Buffer buf) {
        if (!buf.direct) return;  // pageable fallback frees on destruction
        std::lock_guard<std::mutex> lock(mutex_);
        if (slab_.addr != nullptr && buf.slot < slot_count_) {
            free_slots_.push_back(buf.slot);
        }
    }

    void* region_base() const { return slab_.addr; }
    size_t region_bytes() const { return slab_.size; }
    size_t slot_count() const { return slot_count_; }
    size_t slot_bytes() const { return slot_bytes_; }

   private:
    PinnedHostBuffer slab_;
    size_t slot_count_ = 0;
    size_t slot_bytes_ = 0;
    size_t stride_ = 0;
    std::vector<size_t> free_slots_;
    std::mutex mutex_;
};

}  // namespace mooncake
