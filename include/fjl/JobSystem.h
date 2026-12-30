/*
 * Copyright (C) 2016 The Android Open Source Project
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

// Modified for filament-jobs-lite. See NOTICE for the upstream revision and changes.

#pragma once

#include <fjl/detail/Allocator.h>
#include <fjl/detail/Condition.h>
#include <fjl/detail/Mutex.h>
#include <fjl/detail/architecture.h>
#include <fjl/detail/memalign.h>

#include <algorithm>
#include <atomic>
#include <cassert>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <new>
#include <type_traits>
#include <utility>

namespace fjl {

namespace detail {
template<typename VALUE> class ThreadMap;
}

namespace jobs::details {
template<typename F> struct ParallelForJobData;
}

class JobSystem {
public:
    static constexpr size_t MAX_JOB_COUNT = 1 << 14;
    static constexpr uint32_t MAX_THREADS = 32;
    static constexpr uint32_t SINGLE_THREADED = UINT32_MAX;
    using ThreadId = uint8_t;
    static constexpr ThreadId invalidThreadId = 0xff;

    class alignas(detail::CACHELINE_SIZE) Job {
    public:
        static constexpr size_t JOB_STORAGE_SIZE_BYTES = 48;
        Job(const Job&) = delete;
        Job& operator=(const Job&) = delete;

    private:
        friend class JobSystem;
        template<typename, typename, typename, typename> friend class detail::Arena;
        Job() noexcept {}

        // A null system requests destruction of a cancelled, unsubmitted job.
        std::byte storage[JOB_STORAGE_SIZE_BYTES];
        void (*function)(void*, JobSystem*, Job*) noexcept;
        uint16_t parent;
        ThreadId id = invalidThreadId;
        std::atomic<uint8_t> refCount{1};
        std::atomic<uint32_t> runningJobCount{1};
    };
    static_assert(sizeof(Job) == 64);

    // 0 selects a worker count automatically. External callers must adopt().
    explicit JobSystem(uint32_t userThreadCount = 0, uint32_t adoptableThreadsCount = 1);
    ~JobSystem();
    JobSystem(const JobSystem&) = delete;
    JobSystem& operator=(const JobSystem&) = delete;

    void adopt();
    void emancipate();

    // Create a group, or a callback taking (JobSystem&, Job*). The parent
    // completes only after its own callback and all descendants have finished.
    // Creation returns nullptr if all MAX_JOB_COUNT slots are in use.
    [[nodiscard]] Job* createJob(Job* parent = nullptr) noexcept;

    template<typename T>
    [[nodiscard]] Job* createJob(Job* parent, T functor) noexcept {
        return emplaceJob<T>(parent, std::move(functor));
    }

    template<typename T, typename... Args>
    [[nodiscard]] Job* emplaceJob(Job* parent, Args&&... args) noexcept {
        return emplace<T>(parent, [](void* storage, JobSystem* js, Job* job) noexcept {
            T* const that = static_cast<T*>(storage);
            if (js) {
                (*that)(*js, job);
            }
            that->~T();
        }, std::forward<Args>(args)...);
    }

    template<typename T, void(T::*method)(JobSystem&, Job*)>
    [[nodiscard]] Job* createJob(Job* parent, T* data) noexcept {
        return createJob(parent, [data](JobSystem& js, Job* job) {
            (data->*method)(js, job);
        });
    }

    template<typename T, void(T::*method)(JobSystem&, Job*)>
    [[nodiscard]] Job* createJob(Job* parent, T data) noexcept {
        return emplaceJob<T, method>(parent, std::move(data));
    }

    template<typename T, void(T::*method)(JobSystem&, Job*), typename... Args>
    [[nodiscard]] Job* emplaceJob(Job* parent, Args&&... args) noexcept {
        return emplace<T>(parent, [](void* storage, JobSystem* js, Job* job) noexcept {
            auto* const that = static_cast<T*>(storage);
            if (js) {
                (that->*method)(*js, job);
            }
            that->~T();
        }, std::forward<Args>(args)...);
    }

    // Each successful creation must be submitted once or cancelled before submission.
    void cancel(Job*& job) noexcept;
    void run(Job*& job) noexcept;
    void run(Job*&& job) noexcept { run(job); }
    // The id must belong to the calling thread (getThreadId inside a job).
    void run(Job*& job, ThreadId id) noexcept;
    void run(Job*&& job, ThreadId id) noexcept { run(job, id); }
    void runAndWait(Job*& job) noexcept;
    void runAndWait(Job*&& job) noexcept { runAndWait(job); }

    // Keep one reference per waiter. Waiting also executes available work.
    [[nodiscard]] static Job* retain(Job* job) noexcept;
    [[nodiscard]] Job* runAndRetain(Job* job) noexcept;
    void release(Job*& job) noexcept;
    void waitAndRelease(Job*& job) noexcept;


    // set the name of the current thread (on OSes that support it)
    static void setThreadName(const char* threadName) noexcept;

    enum class Priority {
        NORMAL,
        DISPLAY,
        URGENT_DISPLAY,
        BACKGROUND
    };

    static void setThreadPriority(Priority priority) noexcept;
    static void setThreadAffinityById(size_t id) noexcept;

    size_t getThreadCount() const noexcept { return mThreadCount; }
    // High-water mark including external slots, even after emancipate().
    size_t getActiveThreadCount() const noexcept {
        return mActiveThreadCount.load(std::memory_order_relaxed);
    }
    static ThreadId getThreadId(Job const* job) noexcept {
        assert(job && job->id != invalidThreadId);
        return job->id;
    }

private:
    // Low bits count unfinished jobs, high bits count sleeping waiters.
    static constexpr uint32_t WAITER_COUNT_SHIFT = 24;
    static constexpr uint32_t JOB_COUNT_MASK = (1u << WAITER_COUNT_SHIFT) - 1;
    static constexpr uint16_t NO_JOB = UINT16_MAX;
    static_assert(MAX_JOB_COUNT < NO_JOB && MAX_JOB_COUNT <= JOB_COUNT_MASK);

    template<typename F> friend struct jobs::details::ParallelForJobData;
    using JobFunc = void(*)(void*, JobSystem*, Job*) noexcept;
    template<typename T, typename... Args>
    Job* emplace(Job* parent, JobFunc func, Args&&... args) noexcept {
        static_assert(sizeof(T) <= Job::JOB_STORAGE_SIZE_BYTES,
                "Job too large. Capture large objects by reference.");
        static_assert(alignof(T) <= alignof(Job));
        Job* const job = createJob(parent);
        if (job) {
            ::new (static_cast<void*>(job->storage)) T(std::forward<Args>(args)...);
            job->function = func;
        }
        return job;
    }

    struct ThreadState;
    using Mutex = detail::Mutex;
    using Condition = detail::Condition;
    using UniqueLock = detail::UniqueLock<Mutex>;
    using LockGuard = detail::LockGuard<Mutex>;
    ThreadState& getState();

    void decRef(Job* job) noexcept;

    ThreadState* getStateToStealFrom(ThreadState& state) noexcept;
    static bool hasJobCompleted(Job const* job) noexcept;

    void requestExit() noexcept;
    bool exitRequested() const noexcept;
    bool hasActiveJobs() const noexcept;

    void loop(ThreadState* state);
    bool execute(ThreadState& state) noexcept;
    Job* steal(ThreadState& state) noexcept;
    void finish(Job* job) noexcept;

    void put(ThreadState& state, Job const* job) noexcept;
    Job* pop(ThreadState& state) noexcept;
    Job* stealFrom(ThreadState& victim) noexcept;

    [[nodiscard]]
    uint32_t wait(UniqueLock& lock, Job* job) noexcept;
    void waitForWork(UniqueLock& lock) noexcept;
    void waitForJob(UniqueLock& lock) noexcept;
    void wakeWaiters() noexcept;
    void wakeOne() noexcept;

    static constexpr uint32_t SLEEPING_WORKER_ONE = 1 << 16;
    static constexpr uint32_t SLEEPING_WAITER_ONE = 1;
    static constexpr uint32_t SLEEPING_WORKER_MASK = 0xFFFF0000;
    static constexpr uint32_t SLEEPING_WAITER_MASK = 0x0000FFFF;

    // these have thread contention, keep them together
    Mutex mWaiterLock;
    Condition mWorkCondition;
    Condition mJobCondition;

    std::atomic<int32_t> mActiveJobs = { 0 };
    std::atomic<uint32_t> mSleepingCounts = { 0 };

    detail::Arena<detail::ThreadSafeObjectPoolAllocator<Job>, detail::LockingPolicy::NoLock> mJobPool;

    template<typename T>
    using aligned_vector = std::vector<T, detail::STLAlignedAllocator<T>>;

    aligned_vector<ThreadState> mThreadStates;
    std::atomic<bool> mExitRequested{false};
    std::atomic<uint32_t> mAdoptableSlotsMask{0};
    std::atomic<uint16_t> mActiveThreadCount{0};
    Job* const mJobStorageBase;
    uint16_t mThreadCount = 0;
    std::unique_ptr<detail::ThreadMap<ThreadState*>> mThreadMap;
};

namespace jobs {

// Split the range into at most 2^MAX_SPLITS chunks of at least COUNT items
// (except the tail). A custom policy can supply getChunkSize(count, threads).
template<size_t COUNT = 1, size_t MAX_SPLITS = 12>
class CountSplitter {
public:
    static_assert(COUNT > 0 && MAX_SPLITS < 32);
    static constexpr size_t CHUNK_SIZE = COUNT;
    static constexpr size_t MAX_CHUNKS = size_t{1} << MAX_SPLITS;
    size_t getChunkSize(size_t totalCount, size_t) const noexcept {
        size_t const dynamicChunk = (totalCount + MAX_CHUNKS - 1) >> MAX_SPLITS;
        return (std::max)(COUNT, dynamicChunk);
    }
};

namespace details {

// Traits helper to extract the chunk size from a splitter.
// Splitters must define getChunkSize() or getChunkSize(count, threadCount).
template<typename S>
struct SplitterTraits {
    template<typename T>
    static auto test_0(int) -> decltype(std::declval<T>().getChunkSize(), std::true_type{});
    template<typename>
    static auto test_0(...) -> std::false_type;

    template<typename T>
    static auto test_2(int) -> decltype(std::declval<T>().getChunkSize(uint32_t(), uint32_t()), std::true_type{});
    template<typename>
    static auto test_2(...) -> std::false_type;

    static constexpr bool has_chunk_size_0 = decltype(test_0<S>(0))::value;
    static constexpr bool has_chunk_size_2 = decltype(test_2<S>(0))::value;

    static_assert(has_chunk_size_0 || has_chunk_size_2,
            "Custom splitter must define getChunkSize() or getChunkSize(count, threadCount). "
            "The old split() method is no longer supported.");

    static size_t getChunkSize(const S& splitter, uint32_t const totalCount, uint32_t const threadCount) noexcept {
        if constexpr (has_chunk_size_2) {
            return std::max<size_t>(1, splitter.getChunkSize(totalCount, (std::max)(1u, threadCount)));
        } else if constexpr (has_chunk_size_0) {
            return std::max<size_t>(1, splitter.getChunkSize());
        }
    }
};


template<typename F>
struct ParallelForJobData {
    using Functor = F;

    static_assert(std::is_invocable_v<const Functor&, uint32_t, uint32_t>,
            "parallel_for functor must be const-invocable because a single functor instance "
            "is shared and invoked concurrently across all worker threads. "
            "Mutable lambdas or functors with non-const operator() are prohibited. "
            "If mutable state is required across workers, pass it via thread-safe references (e.g. std::ref) "
            "with atomic or synchronized operations.");

    ParallelForJobData(uint32_t first, uint32_t length, uint32_t chunk,
            uint32_t totalWorkers, Functor callback) noexcept
            : start(first),
              count(length),
              chunkSize(std::max<uint32_t>(1, chunk)),
              activeWorkers(totalWorkers),
              functor(std::move(callback)) {
    }

    // Work-stealing loop: dynamically claims slices of chunkSize items until exhaustion.
    void process() noexcept {
        uint64_t offset;
        while ((offset = nextOffset.fetch_add(chunkSize, std::memory_order_relaxed)) < count) {
            uint32_t const chunk = std::min<uint32_t>(chunkSize, count - uint32_t(offset));
            std::as_const(functor)(start + uint32_t(offset), chunk);
        }
    }

    // Invoked by the root job: spawns helper jobs for other threads, then processes chunks itself.
    void runRoot(JobSystem& js, JobSystem::Job* root) noexcept {
        uint32_t const total = activeWorkers.load(std::memory_order_relaxed);
        uint32_t const helperCount = total > 0 ? total - 1 : 0;

        JobSystem::ThreadId const id = JobSystem::getThreadId(root);

        for (uint32_t i = 0; i < helperCount; ++i) {
            JobSystem::Job* helper =
                    js.createJob<ParallelForJobData, &ParallelForJobData::runHelper>(root, this);
            if (FJL_LIKELY(helper)) {
                js.run(helper, id);
            } else {
                // Failed to allocate a helper job; decrement active workers refcount.
                finishWorker();
            }
        }

        process();
        finishWorker();
    }

    // Invoked by child helper jobs on other worker threads.
    void runHelper(JobSystem&, JobSystem::Job*) noexcept {
        process();
        finishWorker();
    }

    // Decrements active worker count and destroys when the last worker finishes.
    void finishWorker() noexcept {
        if (activeWorkers.fetch_sub(1, std::memory_order_acq_rel) == 1) {
            this->~ParallelForJobData();
        }
    }

    static JobSystem::Job* create(JobSystem& js, JobSystem::Job* parent, uint32_t start,
            uint32_t count, uint32_t chunkSize, uint32_t workers, F functor) noexcept {
        return js.emplace<ParallelForJobData>(parent,
                [](void* storage, JobSystem* pool, JobSystem::Job* root) noexcept {
                    auto* data = static_cast<ParallelForJobData*>(storage);
                    if (pool) {
                        data->runRoot(*pool, root);
                    } else {
                        data->~ParallelForJobData();
                    }
                }, start, count, chunkSize, workers, std::move(functor));
    }

    // Several helpers may claim past the end. Use a wide cursor to avoid wraparound.
    std::atomic<uint64_t> nextOffset = { 0 };
    uint32_t start = 0;
    uint32_t count = 0;
    uint32_t chunkSize = 1;
    std::atomic<uint32_t> activeWorkers = { 0 };
    Functor functor;
};

} // namespace details

// Returns a job. Each callback gets (first index, number of items), not an end index.
template<typename S, typename F>
[[nodiscard]] JobSystem::Job* parallel_for(JobSystem& js, JobSystem::Job* parent,
        uint32_t start, uint32_t count, F functor, const S& splitter) noexcept {
    if (!count) {
        return js.createJob(parent);
    }
    if (count > 0x7fffffffu || uint64_t(start) + count > 0x100000000ull) {
        return nullptr;
    }
    uint32_t const threads = (std::max)(1u, uint32_t(js.getActiveThreadCount()));
    size_t const requested = details::SplitterTraits<S>::getChunkSize(splitter, count, threads);
    uint32_t const chunkSize = uint32_t(std::clamp<size_t>(requested, 1, count));
    uint32_t const numChunks = ((count - 1) / chunkSize) + 1;
    return details::ParallelForJobData<F>::create(js, parent, start, count, chunkSize,
            (std::min)(threads, numChunks), std::move(functor));
}

template<typename F>
[[nodiscard]] JobSystem::Job* parallel_for(JobSystem& js, JobSystem::Job* parent,
        uint32_t const start, uint32_t const count, F functor) noexcept {
    return parallel_for(js, parent, start, count, std::move(functor), CountSplitter<16>{});
}

template<typename T, typename S, typename F>
[[nodiscard]] JobSystem::Job* parallel_for(JobSystem& js, JobSystem::Job* parent,
        T* const data, uint32_t const count, F functor, const S& splitter) noexcept {
    static_assert(std::is_invocable_v<const std::remove_reference_t<F>&, T*, size_t> ||
                  std::is_invocable_v<const std::remove_reference_t<F>&, T*, uint32_t>,
            "parallel_for functor must be const-invocable because a single functor instance "
            "is shared and invoked concurrently across all worker threads.");
    auto user = [data, f = std::move(functor)](uint32_t const s, uint32_t const c) {
        std::as_const(f)(data + s, c);
    };
    return parallel_for(js, parent, 0, count, std::move(user), splitter);
}

template<typename T, typename F>
[[nodiscard]] JobSystem::Job* parallel_for(JobSystem& js, JobSystem::Job* parent,
        T* const data, uint32_t const count, F functor) noexcept {
    return parallel_for(js, parent, data, count, std::move(functor), CountSplitter<16>{});
}

} // namespace jobs
} // namespace fjl
