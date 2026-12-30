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

#include <utils/Allocator.h>
#include <utils/Condition.h>
#include <utils/Mutex.h>
#include <utils/Slice.h>
#include <utils/WorkStealingDequeue.h>
#include <utils/architecture.h>
#include <utils/memalign.h>

#include <algorithm>
#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <new>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

namespace utils {

namespace detail {
template<typename VALUE> class ThreadMap;
}

namespace jobs {
namespace details {
template<typename F> struct ParallelForJobData;
}
}

class JobSystem {
public:
    static constexpr size_t MAX_JOB_COUNT = 1 << 14;
    static constexpr uint32_t MAX_THREADS = 32;
    static constexpr uint32_t SINGLE_THREADED = UINT32_MAX;
    using ThreadId = uint8_t;
    static constexpr ThreadId invalidThreadId = 0xff;

    class Job;
    using JobFunc = void(*)(void*, JobSystem&, Job*);

    class alignas(detail::CACHELINE_SIZE) Job {
    public:
        static constexpr size_t JOB_STORAGE_SIZE_BYTES =
                sizeof(std::function<void()>) > 48 ? sizeof(std::function<void()>) : 48;
        static constexpr size_t JOB_STORAGE_SIZE_WORDS =
                (JOB_STORAGE_SIZE_BYTES + sizeof(void*) - 1) / sizeof(void*);
        Job() noexcept {}
        Job(const Job&) = delete;
        Job(Job&&) = delete;
        Job& operator=(const Job&) = delete;

    private:
        friend class JobSystem;
        // Keep storage first for alignment. Explicitly account for cache-line
        // padding when std::function needs more than 48 bytes (MSVC x64).
        static constexpr size_t METADATA_BYTES = sizeof(JobFunc) + 8;
        static constexpr size_t LINES = (JOB_STORAGE_SIZE_BYTES + METADATA_BYTES
                + detail::CACHELINE_SIZE - 1) / detail::CACHELINE_SIZE;
        unsigned char storage[LINES * detail::CACHELINE_SIZE - METADATA_BYTES];
        JobFunc function;
        uint16_t parent;
        ThreadId id = invalidThreadId;
        std::atomic<uint8_t> refCount{1};
        std::atomic<uint32_t> runningJobCount{1};
    };
    static_assert(Job::JOB_STORAGE_SIZE_BYTES > 48 || sizeof(Job) == 64,
            "A job with 48 bytes of storage must fit in one cache line");

    // 0 selects a worker count automatically. External callers must adopt().
    explicit JobSystem(uint32_t userThreadCount = 0, uint32_t adoptableThreadsCount = 1);
    ~JobSystem();
    JobSystem(const JobSystem&) = delete;
    JobSystem& operator=(const JobSystem&) = delete;

    void adopt();
    void emancipate();

    // A null parent selects the system-wide root. Set it before creating children.
    Job* setRootJob(Job* job) noexcept {
        mRootJob.store(job, std::memory_order_release);
        return job;
    }
    [[deprecated("Use setRootJob instead")]]
    Job* setMasterJob(Job* job) noexcept { return setRootJob(job); }

    // Raw callbacks own the lifetime of their payload. Cancellation skips them.
    FJL_NODISCARD Job* create(Job* parent, JobFunc func) noexcept;

    template<typename T, typename... Args>
    FJL_NODISCARD Job* emplaceJobRaw(Job* parent, JobFunc func, Args&&... args) noexcept {
        static_assert(sizeof(T) <= Job::JOB_STORAGE_SIZE_BYTES, "Job payload too large");
        static_assert(alignof(T) <= alignof(Job), "Job payload requires stricter alignment");
        Job* const job = create(parent, func);
        if (job) {
            ::new (static_cast<void*>(job->storage)) T(std::forward<Args>(args)...);
        }
        return job;
    }

    // Create a group, or a callback taking (JobSystem&, Job*). The parent
    // completes only after its own callback and all descendants have finished.
    // Creation returns nullptr if all MAX_JOB_COUNT slots are in use.
    FJL_NODISCARD Job* createJob(Job* parent = nullptr) noexcept {
        return create(parent, nullptr);
    }

    template<typename T>
    FJL_NODISCARD Job* createJob(Job* parent, T functor) noexcept {
        return emplaceJob<T>(parent, std::move(functor));
    }

    template<typename T, typename... Args>
    FJL_NODISCARD Job* emplaceJob(Job* parent, Args&&... args) noexcept {
        return emplace<T>(parent, [](void* storage, JobSystem& js, Job* job) noexcept {
            T* const that = static_cast<T*>(storage);
            if (job) {
                (*that)(js, job);
            }
            that->~T();
        }, std::forward<Args>(args)...);
    }

    template<typename T, void(T::*method)(JobSystem&, Job*)>
    FJL_NODISCARD Job* createJob(Job* parent, T* data) noexcept {
        return createJob(parent, [data](JobSystem& js, Job* job) {
            (data->*method)(js, job);
        });
    }

    template<typename T, void(T::*method)(JobSystem&, Job*)>
    FJL_NODISCARD Job* createJob(Job* parent, T data) noexcept {
        return emplaceJob<T, method>(parent, std::move(data));
    }

    template<typename T, void(T::*method)(JobSystem&, Job*), typename... Args>
    FJL_NODISCARD Job* emplaceJob(Job* parent, Args&&... args) noexcept {
        return emplace<T>(parent, [](void* storage, JobSystem& js, Job* job) noexcept {
            auto* const that = static_cast<T*>(storage);
            if (job) {
                (that->*method)(js, job);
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
    FJL_NODISCARD static Job* retain(Job* job) noexcept;
    FJL_NODISCARD Job* runAndRetain(Job* job) noexcept;
    void release(Job*& job) noexcept;
    void release(Job*&& job) noexcept { release(job); }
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
        return job ? job->id : invalidThreadId;
    }

private:
    // Low bits count unfinished jobs, high bits count sleeping waiters.
    static constexpr uint32_t WAITER_COUNT_SHIFT = 24;
    static constexpr uint32_t JOB_COUNT_MASK = (1u << WAITER_COUNT_SHIFT) - 1;
    // The high bit marks typed callbacks that accept a null Job* for cleanup.
    static constexpr uint16_t MANAGED = 0x8000;
    static constexpr uint16_t NO_JOB = 0x7fff;
    static_assert(MAX_JOB_COUNT < NO_JOB && MAX_JOB_COUNT <= JOB_COUNT_MASK,
            "Job indices and unfinished counts must fit in their fields");

    template<typename F> friend struct jobs::details::ParallelForJobData;
    template<typename T, typename... Args>
    Job* emplace(Job* parent, JobFunc func, Args&&... args) noexcept {
        Job* const job = emplaceJobRaw<T>(parent, func, std::forward<Args>(args)...);
        if (job) {
            job->parent |= MANAGED;
        }
        return job;
    }

    struct alignas(detail::CACHELINE_SIZE) ThreadState {
        class default_random_engine {
            static constexpr uint32_t m = 0x7fffffffu;
            uint32_t mState; // must be 0 < seed < 0x7fffffff
        public:
            using result_type = uint32_t;

            static constexpr result_type (min)() noexcept {
                return 1;
            }

            static constexpr result_type (max)() noexcept {
                return m - 1;
            }

            constexpr explicit default_random_engine(uint32_t const seed = 1u) noexcept
                    : mState(((seed % m) == 0u) ? 1u : seed % m) {
            }

            uint32_t operator()() noexcept {
                return mState = uint32_t((uint64_t(mState) * 48271u) % m);
            }
        };
        // Keep nextJob next to the deque indices, isolated from owner-only fields.
        struct Shared {
            std::atomic<uint16_t> nextJob{0};
            detail::WorkStealingDequeue<uint16_t, MAX_JOB_COUNT> workQueue;
        } shared;
        unsigned char sharedPadding[detail::CACHELINE_SIZE - sizeof(Shared) % detail::CACHELINE_SIZE];

        struct Owner {
            JobSystem* js = nullptr;
            std::thread thread;
            default_random_engine rndGen;
        } owner;
        unsigned char ownerPadding[detail::CACHELINE_SIZE - sizeof(Owner) % detail::CACHELINE_SIZE];
    };

    using Mutex = detail::Mutex;
    using Condition = detail::Condition;
    using UniqueLock = detail::UniqueLock<Mutex>;
    using LockGuard = detail::LockGuard<Mutex>;
    ThreadState& getState();

    void decRef(Job* job) noexcept;
    void clearRoot(Job* job) noexcept;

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

    FJL_NODISCARD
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
    std::atomic<Job*> mRootJob{nullptr};
    std::unique_ptr<detail::ThreadMap<ThreadState*>> mThreadMap;
};

namespace jobs {

namespace details {

struct BoundJob {
    explicit BoundJob(std::function<void()> callback) noexcept : function(std::move(callback)) {}
    void operator()(JobSystem&, JobSystem::Job*) noexcept { function(); }
    std::function<void()> function;
};

} // namespace details

// Filament's convenience overloads bind the supplied arguments only. The bound
// callable must be copyable and may allocate, unlike an inline js.createJob().
template<typename Callable, typename... Args>
FJL_NODISCARD JobSystem::Job* createJob(JobSystem& js, JobSystem::Job* parent,
        Callable&& func, Args&&... args) noexcept {
    return js.emplaceJob<details::BoundJob>(parent,
            std::bind(std::forward<Callable>(func), std::forward<Args>(args)...));
}

template<typename Callable, typename T, typename... Args,
        typename = std::enable_if_t<
                std::is_member_function_pointer<std::remove_reference_t<Callable>>::value>>
FJL_NODISCARD JobSystem::Job* createJob(JobSystem& js, JobSystem::Job* parent,
        Callable&& func, T&& object, Args&&... args) noexcept {
    return js.emplaceJob<details::BoundJob>(parent,
            std::bind(std::forward<Callable>(func), std::forward<T>(object),
                    std::forward<Args>(args)...));
}

// Split the range into at most 2^MAX_SPLITS chunks of at least COUNT items
// (except the tail). A custom policy can supply getChunkSize(count, threads).
template<size_t COUNT = 1, size_t MAX_SPLITS = 12>
class CountSplitter {
public:
    static_assert(COUNT > 0 && MAX_SPLITS < 32, "Invalid chunk size or split count");
    static constexpr size_t CHUNK_SIZE = COUNT;
    static constexpr size_t MAX_CHUNKS = size_t{1} << MAX_SPLITS;
    size_t getChunkSize(size_t totalCount, size_t) const noexcept {
        size_t const dynamicChunk = (totalCount + MAX_CHUNKS - 1) >> MAX_SPLITS;
        return (std::max)(COUNT, dynamicChunk);
    }
};

#if !FJL_CXX17
template<size_t COUNT, size_t MAX_SPLITS>
constexpr size_t CountSplitter<COUNT, MAX_SPLITS>::CHUNK_SIZE;
template<size_t COUNT, size_t MAX_SPLITS>
constexpr size_t CountSplitter<COUNT, MAX_SPLITS>::MAX_CHUNKS;
#endif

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

    static size_t getChunkSize(const S& splitter, uint32_t count, uint32_t threads) noexcept {
        return chunk(splitter, count, threads, std::integral_constant<bool, has_chunk_size_2>{});
    }

private:
    static size_t chunk(const S& splitter, uint32_t count, uint32_t threads, std::true_type) noexcept {
        return std::max<size_t>(1, splitter.getChunkSize(count, (std::max)(1u, threads)));
    }

    static size_t chunk(const S& splitter, uint32_t, uint32_t, std::false_type) noexcept {
        return std::max<size_t>(1, splitter.getChunkSize());
    }
};

// Check the actual const call expression in C++14, including generic lambdas.
template<typename F, typename First>
struct IsRangeCallback {
    template<typename T>
    static auto test(int) -> decltype(
            void(std::declval<const T&>()(std::declval<First>(), uint32_t{})), std::true_type{});
    template<typename>
    static auto test(...) -> std::false_type;
    static constexpr bool value = decltype(test<F>(0))::value;
};

template<typename F>
struct ParallelForJobData {
    using Functor = F;

    static_assert(IsRangeCallback<Functor, uint32_t>::value,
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
            static_cast<const Functor&>(functor)(start + uint32_t(offset), chunk);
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
                [](void* storage, JobSystem& pool, JobSystem::Job* root) noexcept {
                    auto* data = static_cast<ParallelForJobData*>(storage);
                    if (root) {
                        data->runRoot(pool, root);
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
FJL_NODISCARD JobSystem::Job* parallel_for(JobSystem& js, JobSystem::Job* parent,
        uint32_t start, uint32_t count, F functor, const S& splitter) noexcept {
    if (!count) {
        return js.createJob(parent);
    }
    if (count > 0x7fffffffu || uint64_t(start) + count > 0x100000000ull) {
        return nullptr;
    }
    uint32_t const threads = js.getThreadCount() == 0 ? 1u :
            (std::max)(uint32_t(js.getThreadCount()), uint32_t(js.getActiveThreadCount()));
    size_t const requested = details::SplitterTraits<S>::getChunkSize(splitter, count, threads);
    uint32_t const chunkSize = uint32_t(std::min<size_t>(requested, count));
    uint32_t const numChunks = ((count - 1) / chunkSize) + 1;
    return details::ParallelForJobData<F>::create(js, parent, start, count, chunkSize,
            (std::min)(threads, numChunks), std::move(functor));
}

template<typename F>
FJL_NODISCARD JobSystem::Job* parallel_for(JobSystem& js, JobSystem::Job* parent,
        uint32_t const start, uint32_t const count, F functor) noexcept {
    return parallel_for(js, parent, start, count, std::move(functor), CountSplitter<16>{});
}

template<typename T, typename S, typename F>
FJL_NODISCARD JobSystem::Job* parallel_for(JobSystem& js, JobSystem::Job* parent,
        T* const data, uint32_t const count, F functor, const S& splitter) noexcept {
    static_assert(details::IsRangeCallback<F, T*>::value,
            "parallel_for functor must be const-invocable because a single functor instance "
            "is shared and invoked concurrently across all worker threads.");
    auto user = [data, f = std::move(functor)](uint32_t const s, uint32_t const c) {
        f(data + s, c);
    };
    return parallel_for(js, parent, 0, count, std::move(user), splitter);
}

template<typename T, typename F>
FJL_NODISCARD JobSystem::Job* parallel_for(JobSystem& js, JobSystem::Job* parent,
        T* const data, uint32_t const count, F functor) noexcept {
    return parallel_for(js, parent, data, count, std::move(functor), CountSplitter<16>{});
}

template<typename T, typename S, typename F>
FJL_NODISCARD JobSystem::Job* parallel_for(JobSystem& js, JobSystem::Job* parent,
        Slice<T> slice, F functor, const S& splitter) noexcept {
    if (slice.size() > 0x7fffffffu) {
        return nullptr;
    }
    return parallel_for(js, parent, slice.data(), uint32_t(slice.size()),
            std::move(functor), splitter);
}

template<typename T, typename F>
FJL_NODISCARD JobSystem::Job* parallel_for(JobSystem& js, JobSystem::Job* parent,
        Slice<T> slice, F functor) noexcept {
    return parallel_for(js, parent, slice, std::move(functor), CountSplitter<16>{});
}

} // namespace jobs
} // namespace utils
