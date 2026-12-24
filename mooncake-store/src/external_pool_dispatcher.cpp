#include "external_pool_dispatcher.h"

#include <algorithm>
#include <utility>

namespace mooncake {

std::optional<uint64_t> ExternalPoolTaskDispatcher::Enqueue(
    const UUID& client_id, ExternalWritebackTask task, Clock::time_point now,
    std::chrono::milliseconds timeout) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto& queue = queues_[client_id];
    if (queue.pending.size() >= max_pending_per_client_) {
        return std::nullopt;
    }
    const uint64_t token = next_token_++;
    if (next_token_ == 0) {
        next_token_ = 1;
    }
    task.token = token;
    queue.pending.push_back(
        Entry{.task = std::move(task), .deadline = now + timeout});
    return token;
}

std::vector<ExternalWritebackTask> ExternalPoolTaskDispatcher::TakePending(
    const UUID& client_id, size_t max_tasks, size_t max_in_flight,
    Clock::time_point now, std::chrono::milliseconds timeout) {
    std::vector<ExternalWritebackTask> tasks;
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = queues_.find(client_id);
    if (it == queues_.end()) {
        return tasks;
    }
    auto& queue = it->second;
    const size_t room = queue.in_flight.size() < max_in_flight
                            ? max_in_flight - queue.in_flight.size()
                            : 0;
    const size_t count = std::min({max_tasks, room, queue.pending.size()});
    tasks.reserve(count);
    for (size_t i = 0; i < count; ++i) {
        ExternalWritebackTask task = std::move(queue.pending.front().task);
        queue.pending.pop_front();
        // Tells the client how long the source stays pinned for this task.
        task.timeout_ms = static_cast<uint64_t>(timeout.count());
        queue.in_flight.emplace(task.token,
                                Entry{.task = task, .deadline = now + timeout});
        tasks.push_back(std::move(task));
    }
    if (queue.empty()) {
        queues_.erase(it);
    }
    return tasks;
}

std::optional<uint64_t> ExternalPoolTaskDispatcher::Acknowledge(
    const UUID& client_id, uint64_t token) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = queues_.find(client_id);
    if (it == queues_.end()) {
        return std::nullopt;
    }
    auto& in_flight = it->second.in_flight;
    auto entry = in_flight.find(token);
    if (entry == in_flight.end()) {
        return std::nullopt;
    }
    const uint64_t length = entry->second.task.length;
    in_flight.erase(entry);
    if (it->second.empty()) {
        queues_.erase(it);
    }
    return length;
}

std::vector<ExternalWritebackTask> ExternalPoolTaskDispatcher::TakeAllTasks(
    const UUID& client_id) {
    std::vector<ExternalWritebackTask> tasks;
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = queues_.find(client_id);
    if (it == queues_.end()) {
        return tasks;
    }
    auto& queue = it->second;
    tasks.reserve(queue.pending.size() + queue.in_flight.size());
    for (auto& entry : queue.pending) {
        tasks.push_back(std::move(entry.task));
    }
    for (auto& [token, entry] : queue.in_flight) {
        (void)token;
        tasks.push_back(std::move(entry.task));
    }
    queues_.erase(it);
    return tasks;
}

void ExternalPoolTaskDispatcher::CancelObjectInQueue(
    ClientQueue& queue, const std::string& tenant_id, const std::string& key) {
    for (auto it = queue.pending.begin(); it != queue.pending.end();) {
        if (it->task.tenant_id == tenant_id && it->task.key == key) {
            it = queue.pending.erase(it);
        } else {
            ++it;
        }
    }
    for (auto it = queue.in_flight.begin(); it != queue.in_flight.end();) {
        if (it->second.task.tenant_id == tenant_id &&
            it->second.task.key == key) {
            it = queue.in_flight.erase(it);
        } else {
            ++it;
        }
    }
}

void ExternalPoolTaskDispatcher::CancelTasksForObject(
    const std::string& tenant_id, const std::string& key) {
    std::lock_guard<std::mutex> lock(mutex_);
    for (auto it = queues_.begin(); it != queues_.end();) {
        CancelObjectInQueue(it->second, tenant_id, key);
        if (it->second.empty()) {
            it = queues_.erase(it);
        } else {
            ++it;
        }
    }
}

std::vector<ExternalWritebackTask> ExternalPoolTaskDispatcher::ReapExpired(
    Clock::time_point now) {
    std::vector<ExternalWritebackTask> expired;
    std::lock_guard<std::mutex> lock(mutex_);
    for (auto it = queues_.begin(); it != queues_.end();) {
        auto& queue = it->second;
        for (auto pending = queue.pending.begin();
             pending != queue.pending.end();) {
            if (pending->deadline <= now) {
                expired.push_back(std::move(pending->task));
                pending = queue.pending.erase(pending);
            } else {
                ++pending;
            }
        }
        for (auto inflight = queue.in_flight.begin();
             inflight != queue.in_flight.end();) {
            if (inflight->second.deadline <= now) {
                expired.push_back(std::move(inflight->second.task));
                inflight = queue.in_flight.erase(inflight);
            } else {
                ++inflight;
            }
        }
        if (queue.empty()) {
            it = queues_.erase(it);
        } else {
            ++it;
        }
    }
    return expired;
}

size_t ExternalPoolTaskDispatcher::PendingFor(const UUID& client_id) const {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = queues_.find(client_id);
    return it == queues_.end() ? 0 : it->second.pending.size();
}

size_t ExternalPoolTaskDispatcher::InFlightFor(const UUID& client_id) const {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = queues_.find(client_id);
    return it == queues_.end() ? 0 : it->second.in_flight.size();
}

}  // namespace mooncake
