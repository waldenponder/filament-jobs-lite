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

#include <fjl/JobSystem.h>
#include "WorkStealingDequeue.h"

#include "Allocator.inl"
#include "ThreadMap.h"
#include <fjl/detail/algorithm.h>

#include <cstring>
#include <exception>
#include <stdexcept>
#include <string>
#include <thread>

#if defined(_WIN32)
#    ifndef NOMINMAX
#        define NOMINMAX
#    endif
#    include <windows.h>
#else
#    include <pthread.h>
#endif

#ifdef __ANDROID__
#    include "linux/Mutex.inl"
#    include "linux/Condition.inl"
#    include <sys/time.h>
#    include <sys/resource.h>
#    include <unistd.h>
#    ifndef ANDROID_PRIORITY_URGENT_DISPLAY
#        define ANDROID_PRIORITY_URGENT_DISPLAY (-8)
#    endif
#    ifndef ANDROID_PRIORITY_DISPLAY
#        define ANDROID_PRIORITY_DISPLAY (-4)
#    endif
#    ifndef ANDROID_PRIORITY_NORMAL
#        define ANDROID_PRIORITY_NORMAL (0)
#    endif
#    ifndef ANDROID_PRIORITY_BACKGROUND
#        define ANDROID_PRIORITY_BACKGROUND (10)
#    endif
#elif defined(__linux__)
#    include <sched.h>
#endif

namespace fjl {

void JobSystem::setThreadName(const char* threadName) noexcept {
#if defined(__linux__)
    constexpr size_t MAX_PTHREAD_NAME_LEN = 16;
    char buf[MAX_PTHREAD_NAME_LEN];
    strncpy(buf, threadName, MAX_PTHREAD_NAME_LEN - 1);
    buf[MAX_PTHREAD_NAME_LEN - 1] = '\0';
    pthread_setname_np(pthread_self(), buf);
#elif defined(__APPLE__)
    pthread_setname_np(threadName);
#elif defined(_WIN32)
    const int size = MultiByteToWideChar(CP_UTF8, MB_ERR_INVALID_CHARS, threadName, -1, nullptr, 0);
    if (size > 0) {
        std::wstring u16name(static_cast<size_t>(size), L'\0');
        if (MultiByteToWideChar(CP_UTF8, MB_ERR_INVALID_CHARS, threadName, -1, u16name.data(), size)) {
            SetThreadDescription(GetCurrentThread(), u16name.c_str());
        }
    }
#else
    (void)threadName;
#endif
}

void JobSystem::setThreadPriority(Priority const priority) noexcept {
#ifdef __ANDROID__
    int androidPriority = 0;
    switch (priority) {
        case Priority::BACKGROUND:
            androidPriority = ANDROID_PRIORITY_BACKGROUND;
            break;
        case Priority::NORMAL:
            androidPriority = ANDROID_PRIORITY_NORMAL;
            break;
        case Priority::DISPLAY:
            androidPriority = ANDROID_PRIORITY_DISPLAY;
            break;
        case Priority::URGENT_DISPLAY:
            androidPriority = ANDROID_PRIORITY_URGENT_DISPLAY;
            break;
    }
    (void)setpriority(PRIO_PROCESS, 0, androidPriority);
#elif defined(__APPLE__)
    qos_class_t qosClass = QOS_CLASS_DEFAULT;
    switch (priority) {
        case Priority::BACKGROUND:
            qosClass = QOS_CLASS_BACKGROUND;
            break;
        case Priority::NORMAL:
            qosClass = QOS_CLASS_DEFAULT;
            break;
        case Priority::DISPLAY:
            qosClass = QOS_CLASS_USER_INTERACTIVE;
            break;
        case Priority::URGENT_DISPLAY:
            qosClass = QOS_CLASS_USER_INTERACTIVE;
            break;
    }
    (void)pthread_set_qos_class_self_np(qosClass, 0);
#else
    (void)priority;
#endif
}

void JobSystem::setThreadAffinityById(size_t id) noexcept {
#if defined(__linux__)
    if (id < CPU_SETSIZE) {
        cpu_set_t set;
        CPU_ZERO(&set);
        CPU_SET(id, &set);
        sched_setaffinity(0, sizeof(set), &set);
    }
#else
    (void)id;
#endif
}

struct alignas(detail::CACHELINE_SIZE) JobSystem::ThreadState {
    class default_random_engine {
        static constexpr uint32_t m = 0x7fffffffu;
        uint32_t mState; // must be 0 < seed < 0x7fffffff
    public:
        using result_type = uint32_t;

        static constexpr result_type min() noexcept {
            return 1;
        }

        static constexpr result_type max() noexcept {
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
    std::byte sharedPadding[detail::CACHELINE_SIZE - sizeof(Shared) % detail::CACHELINE_SIZE];

    struct Owner {
        JobSystem* js = nullptr;
        std::thread thread;
        default_random_engine rndGen;
    } owner;
    std::byte ownerPadding[detail::CACHELINE_SIZE - sizeof(Owner) % detail::CACHELINE_SIZE];
};

// malloc() doesn't guarantee Job's alignment, so the job pool gets alignof(Job) - 1 extra bytes
// and always fits MAX_JOB_COUNT jobs.
FJL_NOINLINE
JobSystem::JobSystem(uint32_t const userThreadCount, uint32_t adoptableThreadsCount)
    : mJobPool("JobSystem Job pool", MAX_JOB_COUNT * sizeof(Job) + alignof(Job) - 1),
      mJobStorageBase(static_cast<Job *>(mJobPool.getAllocator().getBase()))
{

    unsigned int threadPoolCount = userThreadCount;

    if (userThreadCount != SINGLE_THREADED) {
        if (threadPoolCount == 0) {
            // Default value depends on hardware concurrency.
            unsigned int hwThreads = std::thread::hardware_concurrency();
            if constexpr (FJL_HAS_HYPER_THREADING) {
                // For now we avoid using HT, this simplifies profiling.
                // TODO: figure-out what to do with Hyper-threading
                // since we assumed HT, always round-up to an even number of cores (to play it safe)
                hwThreads = (hwThreads + 1) / 2;
            }
            // one of the thread will be the user thread
            threadPoolCount = hwThreads > 1 ? hwThreads - 1 : 1;
        }
        // Clamp adoptableThreadsCount so it does not exceed MAX_THREADS - 1, ensuring room
        // for at least one pool worker thread.
        if (adoptableThreadsCount >= MAX_THREADS) {
            adoptableThreadsCount = MAX_THREADS - 1;
        } else if (adoptableThreadsCount == 0) {
            adoptableThreadsCount = 1;
        }

        // make sure we have at least one thread in the thread pool
        threadPoolCount = std::max(1u, threadPoolCount);

        // limit the pool such that threadPoolCount + adoptableThreadsCount <= MAX_THREADS
        const uint32_t maxThreadPoolCount = MAX_THREADS - adoptableThreadsCount;
        threadPoolCount = std::min(FJL_HAS_THREADING ? maxThreadPoolCount : 0u, threadPoolCount);
    } else {
        threadPoolCount = 0;
        adoptableThreadsCount = 1;
    }

    mThreadStates = aligned_vector<ThreadState>(threadPoolCount + adoptableThreadsCount);
    mThreadMap = std::make_unique<detail::ThreadMap<ThreadState*>>(threadPoolCount + adoptableThreadsCount);
    mThreadCount = uint16_t(threadPoolCount);
    mActiveThreadCount.store(mThreadCount, std::memory_order_relaxed);

    uint32_t adoptableMask = 0;
    for (uint32_t i = 0; i < adoptableThreadsCount; ++i) {
        adoptableMask |= (1u << (threadPoolCount + i));
    }
    mAdoptableSlotsMask.store(adoptableMask, std::memory_order_relaxed);

    static_assert(std::atomic<bool>::is_always_lock_free);
    static_assert(std::atomic<uint32_t>::is_always_lock_free);

    const size_t hardwareThreadCount = mThreadCount;
    auto& states = mThreadStates;

    for (size_t i = 0, n = states.size(); i < n; i++) {
        // don't use std::random_device because it forces the use of std::string
        constexpr uint32_t base_seed = 1337;
        uint32_t seed = base_seed + static_cast<uint32_t>(i);
        seed = (seed ^ 61) ^ (seed >> 16);
        seed = seed + (seed << 3);
        seed = seed ^ (seed >> 4);
        seed = seed * 0x27d4eb2d;
        seed = seed ^ (seed >> 15);

        auto& state = states[i];
        state.owner.rndGen = ThreadState::default_random_engine(seed);
        state.owner.js = this;
    }

    size_t started = 0;
    try {
        for (; started < hardwareThreadCount; ++started) {
            auto& state = states[started];
            state.owner.thread = std::thread(&JobSystem::loop, this, &state);
        }
    } catch (...) {
        requestExit();
        while (started) {
            states[--started].owner.thread.join();
        }
        throw;
    }
}

JobSystem::~JobSystem() {
    // External submitters must have stopped. Workers drain submitted jobs,
    // including children spawned by callbacks during shutdown.
    if (!mThreadCount && hasActiveJobs()) {
        adopt();
        while (execute(getState())) {}
    }
    if (mThreadMap->get()) {
        emancipate();
    }
    requestExit();
    for (uint16_t i = 0; i < mThreadCount; ++i) {
        mThreadStates[i].owner.thread.join();
    }
}

JobSystem::ThreadState& JobSystem::getState() {
    auto* const state = mThreadMap->get();
    if (FJL_UNLIKELY(!state)) {
        throw std::logic_error("Call JobSystem::adopt() before submitting or waiting");
    }
    return *state;
}

void JobSystem::adopt() {
    ThreadState const* const state = mThreadMap->get();
    if (state) {
        // we're already part of a JobSystem, do nothing.
        assert(this == state->owner.js);
        return;
    }

    uint32_t mask = mAdoptableSlotsMask.load(std::memory_order_relaxed);
    uint32_t bit = 0;
    do {
        if (FJL_UNLIKELY(!mask)) {
            throw std::logic_error("No external JobSystem slots available");
        }
        bit = 1u << detail::ctz(mask);
    } while (!mAdoptableSlotsMask.compare_exchange_weak(mask, mask & ~bit,
            std::memory_order_acquire, std::memory_order_relaxed));

    size_t const index = detail::ctz(bit);
    assert(index < mThreadStates.size());

    uint16_t const targetCount = uint16_t(index + 1);
    uint16_t current = mActiveThreadCount.load(std::memory_order_relaxed);
    while (targetCount > current && !mActiveThreadCount.compare_exchange_weak(current, targetCount,
            std::memory_order_relaxed, std::memory_order_relaxed)) {}

    // all threads adopted by the JobSystem need to run at the same priority
    setThreadPriority(Priority::DISPLAY);

    mThreadMap->set(uint32_t(index), &mThreadStates[index]);
}

void JobSystem::emancipate() {
    ThreadState const* const state = mThreadMap->get();
    if (!state || state->owner.js != this) {
        throw std::logic_error("This thread has not been adopted");
    }
    size_t const index = size_t(state - mThreadStates.data());
    if (index < mThreadCount) {
        throw std::logic_error("A worker cannot leave its own pool");
    }
    mThreadMap->erase();
    mAdoptableSlotsMask.fetch_or(1u << index, std::memory_order_release);
}

JobSystem::Job* JobSystem::createJob(Job* parent) noexcept {
    Job* const job = mJobPool.make<Job>();
    if (FJL_UNLIKELY(!job)) {
        return nullptr;
    }
    job->function = nullptr;
    job->parent = NO_JOB;
    if (parent) {
        assert(parent >= mJobStorageBase && parent < mJobStorageBase + MAX_JOB_COUNT);
        [[maybe_unused]] auto const before =
                parent->runningJobCount.fetch_add(1, std::memory_order_relaxed);
        assert((before & JOB_COUNT_MASK) > 0);
        job->parent = uint16_t(parent - mJobStorageBase);
    }
    return job;
}

JobSystem::Job* JobSystem::retain(Job* job) noexcept {
    if (job) {
        auto const refs = job->refCount.fetch_add(1, std::memory_order_relaxed);
        if (refs == UINT8_MAX) {
            std::terminate();
        }
    }
    return job;
}

void JobSystem::decRef(Job* job) noexcept {
    auto const refs = job->refCount.fetch_sub(1, std::memory_order_acq_rel);
    assert(refs > 0);
    if (refs == 1) {
        mJobPool.destroy(job);
    }
}

void JobSystem::requestExit() noexcept {
    mExitRequested.store(true);
    LockGuard const lock(mWaiterLock);
    mWorkCondition.notify_all();
    mJobCondition.notify_all();
}

inline bool JobSystem::exitRequested() const noexcept {
    // memory_order_relaxed is safe because the only action taken is to exit the thread
    return mExitRequested.load(std::memory_order_relaxed);
}

inline bool JobSystem::hasActiveJobs() const noexcept {
    return mActiveJobs.load(std::memory_order_relaxed) > 0;
}

inline bool JobSystem::hasJobCompleted(Job const* job) noexcept {
    if (!job) {
        return true;
    }
    return (job->runningJobCount.load(std::memory_order_acquire) & JOB_COUNT_MASK) == 0;
}

inline void JobSystem::waitForWork(UniqueLock& lock) noexcept {
    mWorkCondition.wait(lock);
}

inline void JobSystem::waitForJob(UniqueLock& lock) noexcept {
    mSleepingCounts.fetch_add(SLEEPING_WAITER_ONE, std::memory_order_seq_cst);
    // Complete the Dekker handshake before actually sleeping: re-check mActiveJobs
    // (seq_cst) so a producer -- put(), or steal() restoring a speculatively claimed
    // count -- either observes our SLEEPING_WAITER_ONE and calls wakeOne(), or we
    // observe its increment and skip the sleep entirely.
    //
    // Note: This must be an `if`, NOT a `while`. Unlike loop() (which wakes only when new work
    // arrives), a waiter also wakes when its awaited job completes. At that completion moment,
    // mActiveJobs is legitimately <= 0; a `while` would send the thread straight back to sleep
    // past finish()'s wake notification, causing a permanent deadlock.
    if (mActiveJobs.load(std::memory_order_seq_cst) <= 0) {
        mJobCondition.wait(lock);
    }
    mSleepingCounts.fetch_sub(SLEEPING_WAITER_ONE, std::memory_order_seq_cst);
}

inline uint32_t JobSystem::wait(UniqueLock& lock, Job* const job) noexcept {
    // signal we are waiting

    if (!job) {
        return 0;
    }

    uint32_t runningJobCount =
            job->runningJobCount.fetch_add(1 << WAITER_COUNT_SHIFT, std::memory_order_relaxed);

    if (runningJobCount & JOB_COUNT_MASK) {
        waitForJob(lock);
    }

    runningJobCount =
            job->runningJobCount.fetch_sub(1 << WAITER_COUNT_SHIFT, std::memory_order_acquire);

    assert((runningJobCount >> WAITER_COUNT_SHIFT) >= 1);

    return runningJobCount;
}

void JobSystem::wakeWaiters() noexcept {
    // wakeWaiters() is called when a job finishes (to wake up any thread that might be waiting on it)
    mWaiterLock.lock();
    // this empty critical section is needed -- it guarantees that notify_all() happens
    // either before the condition is checked, or after the condition variable sleeps.
    mWaiterLock.unlock();
    // notify_all() can be pretty slow, and it doesn't need to be inside the lock.
    mJobCondition.notify_all();
}

void JobSystem::wakeOne() noexcept {
    // wakeOne() is called when a new job is added to a queue or an un-stolen active job is restored
    mWaiterLock.lock();
    // this empty critical section is needed -- it guarantees that notify_one() happens
    // either before the condition is checked, or after the condition variable sleeps.
    mWaiterLock.unlock();
    // notify_one() can be pretty slow, and it doesn't need to be inside the lock.
    uint32_t const sleeping = mSleepingCounts.load(std::memory_order_relaxed);
    if (sleeping & SLEEPING_WORKER_MASK) {
        mWorkCondition.notify_one();
    } else if (sleeping & SLEEPING_WAITER_MASK) {
        mJobCondition.notify_one();
    }
}

void JobSystem::put(ThreadState& state, Job const* job) noexcept {
    if (FJL_UNLIKELY(!job)) {
        return;
    }

    assert(job >= mJobStorageBase && job < mJobStorageBase + MAX_JOB_COUNT);

    uint16_t const index = uint16_t(job - mJobStorageBase + 1);

    // Try to put into the fast 1-slot nextJob cache
    uint16_t const prev = state.shared.nextJob.exchange(index, std::memory_order_release);
    if (FJL_UNLIKELY(prev != 0)) {
        // If nextJob was already occupied, push the older job into the workQueue
        state.shared.workQueue.push(prev);
    }

    // Sequentially consistent write-read pairing (Dekker pattern):
    // Producer writes mActiveJobs (W1) before reading mSleepingCounts (R1).
    // Worker in loop() writes mSleepingCounts (W2) before reading mActiveJobs (R2).
    // Using memory_order_seq_cst guarantees that if the worker observes mActiveJobs == 0
    // and prepares to sleep, the producer is guaranteed to observe mSleepingCounts > 0
    // and invoke wakeOne(), preventing lost wakeups without acquiring mWaiterLock.
    mActiveJobs.fetch_add(1, std::memory_order_seq_cst);

    if (FJL_UNLIKELY(mSleepingCounts.load(std::memory_order_seq_cst) > 0)) {
        wakeOne();
    }
}

JobSystem::Job* JobSystem::pop(ThreadState& state) noexcept {
    // 1. First check our 1-slot nextJob continuation bypass
    uint16_t const nextIdx = state.shared.nextJob.exchange(0, std::memory_order_acquire);
    if (FJL_LIKELY(nextIdx != 0)) {
        mActiveJobs.fetch_sub(1, std::memory_order_relaxed);
        return &mJobStorageBase[nextIdx - 1];
    }

    // 2. Fall back to popping from our workQueue
    // By design, the owner thread must always attempt to pop from its own queue first without
    // inspecting or decrementing mActiveJobs. Popping from our own queue is wait-free and
    // contention-free. Gating pop() on global active job counters would cause owner threads to
    // starve and falsely skip their own runnable jobs if a concurrent stealer has speculatively
    // decremented mActiveJobs.
    size_t const index = state.shared.workQueue.pop();
    assert(index <= MAX_JOB_COUNT);
    Job* const job = !index ? nullptr : &mJobStorageBase[index - 1];
    if (FJL_LIKELY(job)) {
        mActiveJobs.fetch_sub(1, std::memory_order_relaxed);
    }
    return job;
}

JobSystem::Job* JobSystem::stealFrom(ThreadState& victim) noexcept {
    // 1. Try to steal from victim's workQueue
    size_t const index = victim.shared.workQueue.steal();
    if (index != 0) {
        assert(index <= MAX_JOB_COUNT);
        return &mJobStorageBase[index - 1];
    }

    // 2. If workQueue is empty, try to steal victim's nextJob
    uint16_t victimNext = victim.shared.nextJob.load(std::memory_order_relaxed);
    if (victimNext != 0) {
        if (victim.shared.nextJob.compare_exchange_strong(victimNext, 0,
                std::memory_order_acquire, std::memory_order_relaxed)) {
            return &mJobStorageBase[victimNext - 1];
        }
    }

    return nullptr;
}

inline JobSystem::ThreadState* JobSystem::getStateToStealFrom(ThreadState& state) noexcept {
    auto& threadStates = mThreadStates;
    uint16_t const threadCount = mActiveThreadCount.load(std::memory_order_relaxed);

    ThreadState* stateToStealFrom = nullptr;

    // don't try to steal from someone else if we're the only thread (infinite loop)
    if (threadCount >= 2) {
        do {
            // Fast range reduction (Lemire 2016, "Fast Random Integer Generation in an Interval",
            // ACM Transactions on Modeling and Computer Simulation): avoids expensive hardware
            // integer division (%) by scaling the 31-bit random integer as a fixed-point fraction.
            uint16_t const index = uint16_t((uint64_t(state.owner.rndGen()) * threadCount) >> 31);
            assert(index < threadStates.size());
            stateToStealFrom = &threadStates[index];
            // don't steal from our own queue
        } while (stateToStealFrom == &state);
    }
    return stateToStealFrom;
}

JobSystem::Job* JobSystem::steal(ThreadState& state) noexcept {

    // Fast check: if no jobs are active, avoid attempting to steal or touch atomics.
    if (FJL_UNLIKELY(!hasActiveJobs())) {
        return nullptr;
    }

    // Speculatively claim one job count before searching across queues.
    // If preempted while stealing or executing, mActiveJobs is already decremented,
    // allowing other threads to sleep rather than spin (preventing priority inversions).
    int32_t const prevActiveJobs = mActiveJobs.fetch_sub(1, std::memory_order_acquire);
    if (FJL_UNLIKELY(prevActiveJobs <= 0)) {
        // Another thread took the last available job; restore count and exit immediately.
        // Use seq_cst and wakeOne() in case a concurrent put() published work while
        // we were negative, restoring mActiveJobs to > 0.
        mActiveJobs.fetch_add(1, std::memory_order_seq_cst);
        if (FJL_UNLIKELY(mSleepingCounts.load(std::memory_order_seq_cst) > 0)) {
            wakeOne();
        }
        return nullptr;
    }

    Job* job = nullptr;
    uint16_t const activeThreads = mActiveThreadCount.load(std::memory_order_relaxed);

    // Search queues for the job we claimed, bounded strictly to activeThreads attempts.
    // Note: It is incorrect to check hasActiveJobs() in this loop because:
    // 1) mActiveJobs was already speculatively decremented above (so it may read 0 even if
    //    our claimed job is waiting in another queue).
    // 2) Checking hasActiveJobs() would turn this into an unbounded busy loop whenever jobs
    //    remain in other queues.
    // Bounding strictly to activeThreads guarantees prompt termination while giving a high
    // probability of finding available work.
    size_t attempts = 0;
    do {
        if (ThreadState* const stateToStealFrom = getStateToStealFrom(state)) {
            job = stealFrom(*stateToStealFrom);
        } else {
            break;
        }
        attempts++;
    } while (!job && attempts < activeThreads);

    if (FJL_UNLIKELY(!job)) {
        // If we couldn't find a job (e.g. consumed concurrently or missed by bounded probe),
        // restore the active job count.
        // Sequentially consistent store-load pairing (Dekker pattern):
        // We must announce the restored active job count with seq_cst and wake a sleeping worker
        // or waiter if any exist. If pool workers checked mActiveJobs during our speculative
        // decrement window (when mActiveJobs was temporarily <= 0) and went to sleep, failing to
        // wake them here would orphan the active job in its queue, causing a lost-wakeup deadlock.
        mActiveJobs.fetch_add(1, std::memory_order_seq_cst);
        if (FJL_UNLIKELY(mSleepingCounts.load(std::memory_order_seq_cst) > 0)) {
            wakeOne();
        }
    }

    return job;
}

bool JobSystem::execute(ThreadState& state) noexcept {

    Job* job = pop(state);

    // It is beneficial for some benchmarks to poll on steal() for a bit, because going back to
    // sleep and waking up is pretty expensive. However, it is unclear it helps in practice with
    // larger jobs or when parallel_for is used.
    constexpr size_t STEAL_TRY_COUNT = 1;
    for (size_t i = 0; FJL_UNLIKELY(!job && i < STEAL_TRY_COUNT); i++) {
        // our queue is empty, try to steal a job
        job = steal(state);
    }

    if (FJL_LIKELY(job)) {
        assert((job->runningJobCount.load(std::memory_order_relaxed) & JOB_COUNT_MASK) >= 1);
        if (FJL_LIKELY(job->function)) {
            job->id = ThreadId(&state - mThreadStates.data());
            job->function(job->storage, this, job);
            job->id = invalidThreadId;
        }
        finish(job);
    }
    return job != nullptr;
}

void JobSystem::loop(ThreadState* state) {
    setThreadName("JobSystem::loop");
    setThreadPriority(Priority::DISPLAY);

    // record our work queue
    size_t const index = size_t(state - mThreadStates.data());
    mThreadMap->set(uint32_t(index), state);

    for (;;) {
        if (!execute(*state)) {
            UniqueLock lock(mWaiterLock);
            mSleepingCounts.fetch_add(SLEEPING_WORKER_ONE, std::memory_order_seq_cst);
            while (!exitRequested() && mActiveJobs.load(std::memory_order_seq_cst) <= 0) {
                waitForWork(lock);
            }
            mSleepingCounts.fetch_sub(SLEEPING_WORKER_ONE, std::memory_order_seq_cst);
            if (exitRequested() && !hasActiveJobs()) {
                break;
            }
        }
    }
    mThreadMap->eraseAt(uint32_t(index));
}

FJL_NOINLINE
void JobSystem::finish(Job* job) noexcept {

    if (!job) {
        return;
    }

    bool notify = false;

    // terminate this job and notify its parent
    Job* const storage = mJobStorageBase;
    do {
        // std::memory_order_release here is needed to synchronize with JobSystem::wait()
        // which needs to "see" all changes that happened before the job terminated.
        uint32_t const v = job->runningJobCount.fetch_sub(1, std::memory_order_acq_rel);
        uint32_t const runningJobCount = v & JOB_COUNT_MASK;
        assert(runningJobCount > 0);

        if (runningJobCount == 1) {
            // no more work, destroy this job and notify its parent
            uint32_t const waiters = v >> WAITER_COUNT_SHIFT;
            if (waiters) {
                notify = true;
            }
            Job* const parent = job->parent == NO_JOB ? nullptr : &storage[job->parent];
            decRef(job);
            job = parent;
        } else {
            // there is still work (e.g.: children), we're done.
            break;
        }
    } while (job);

    // wake-up all threads that could potentially be waiting on this job finishing
    if (notify) {
        // but avoid calling notify_all() at all cost, because it's always expensive
        wakeWaiters();
    }
}

void JobSystem::cancel(Job*& job) noexcept {
    if (job) {
        if (job->function) {
            job->function(job->storage, nullptr, job);
        }
        finish(job);
        job = nullptr;
    }
}

void JobSystem::release(Job*& job) noexcept {
    if (job) {
        decRef(job);
        job = nullptr;
    }
}

void JobSystem::run(Job*& job) noexcept {

    if (!job) {
        return;
    }

    ThreadState& state(getState());

    put(state, job);

    // after run() returns, the job is virtually invalid (it'll die on its own)
    job = nullptr;
}

void JobSystem::run(Job*& job, uint8_t const id) noexcept {

    if (FJL_UNLIKELY(!job)) {
        return;
    }

    assert(id < mThreadStates.size());
    ThreadState& state = mThreadStates[id];
    assert(&state == &getState());

    put(state, job);

    // after run() returns, the job is virtually invalid (it'll die on its own)
    job = nullptr;
}

JobSystem::Job* JobSystem::runAndRetain(Job* job) noexcept {
    if (!job) {
        return nullptr;
    }
    Job* retained = retain(job);
    run(job);
    return retained;
}

void JobSystem::waitAndRelease(Job*& job) noexcept {
    if (!job) {
        return;
    }
    ThreadState& state(getState());
    while (!hasJobCompleted(job)) {
        if (!execute(state)) {
            UniqueLock lock(mWaiterLock);
            if ((wait(lock, job) & JOB_COUNT_MASK) == 0) {
                break;
            }
        }
    }
    release(job);
}

void JobSystem::runAndWait(Job*& job) noexcept {
    job = runAndRetain(job);
    waitAndRelease(job);
}

} // namespace fjl
