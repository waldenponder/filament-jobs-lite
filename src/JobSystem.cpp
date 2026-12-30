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

#include <exception>
#include <random>
#include <stdexcept>
#include <thread>

namespace fjl {

struct alignas(64) JobSystem::ThreadState {
    // Keep nextJob next to the deque indices, isolated from owner-only fields.
    struct Shared {
        std::atomic<uint16_t> nextJob{0};
        detail::WorkStealingDequeue<uint16_t, MAX_JOB_COUNT> workQueue;
    } shared;
    std::byte sharedPadding[64 - sizeof(Shared) % 64];

    struct Owner {
        JobSystem* js = nullptr;
        ThreadState* previous = nullptr;
        std::thread thread;
        std::minstd_rand rndGen;
        bool adopted = false; // guarded by mWaiterLock
    } owner;
    std::byte ownerPadding[64 - sizeof(Owner) % 64];
};

// Each thread can participate in multiple independent systems.
thread_local JobSystem::ThreadState* JobSystem::sCurrent = nullptr;

JobSystem::JobSystem(uint32_t workers, uint32_t external)
        : mJobs(new Job[MAX_JOB_COUNT]) {
    for (uint16_t i = 0; i < MAX_JOB_COUNT; ++i) {
        mJobs[i].parent = i + 1;
    }
    mJobs[MAX_JOB_COUNT - 1].parent = NO_JOB;

    if (workers == SINGLE_THREADED) {
        workers = 0;
        external = 1;
    } else {
        external = std::clamp(external, 1u, MAX_THREADS - 1);
        if (!workers) {
            const auto hw = std::thread::hardware_concurrency();
            workers = hw > 1 ? hw - 1 : 1;
        }
        workers = (std::min)(workers, MAX_THREADS - external);
    }
    mThreadCount = uint16_t(workers);
    mCapacity = uint16_t(workers + external);
    mActiveThreadCount.store(mThreadCount, std::memory_order_relaxed);
    mThreadStates = std::make_unique<ThreadState[]>(mCapacity);
    for (uint32_t i = 0; i < mCapacity; ++i) {
        auto& state = mThreadStates[i];
        state.owner.js = this;
        state.owner.rndGen.seed(1337u + i);
    }
    uint32_t started = 0;
    try {
        for (; started < workers; ++started) {
            auto& state = mThreadStates[started];
            state.owner.thread = std::thread(&JobSystem::loop, this, &state);
        }
    } catch (...) {
        requestExit();
        while (started) {
            mThreadStates[--started].owner.thread.join();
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
    if (findState()) {
        emancipate();
    }
    requestExit();
    for (uint16_t i = 0; i < mThreadCount; ++i) {
        mThreadStates[i].owner.thread.join();
    }
}

JobSystem::ThreadState* JobSystem::findState() const noexcept {
    for (auto* state = sCurrent; state; state = state->owner.previous) {
        if (state->owner.js == this) {
            return state;
        }
    }
    return nullptr;
}

JobSystem::ThreadState& JobSystem::getState() {
    auto* state = findState();
    if (!state) {
        throw std::logic_error("Call JobSystem::adopt() before submitting or waiting");
    }
    return *state;
}

void JobSystem::adopt() {
    if (findState()) {
        return;
    }
    std::lock_guard<std::mutex> lock(mWaiterLock);
    for (uint16_t i = mThreadCount; i < mCapacity; ++i) {
        auto& state = mThreadStates[i];
        if (!state.owner.adopted) {
            state.owner.adopted = true;
            state.owner.previous = sCurrent;
            sCurrent = &state;
            if (i >= mActiveThreadCount.load(std::memory_order_relaxed)) {
                mActiveThreadCount.store(uint16_t(i + 1), std::memory_order_relaxed);
            }
            return;
        }
    }
    throw std::logic_error("No external JobSystem slots available");
}

void JobSystem::emancipate() {
    auto& state = getState();
    std::lock_guard<std::mutex> lock(mWaiterLock);
    if (!state.owner.adopted) {
        throw std::logic_error("A worker cannot leave its own pool");
    }
    auto** link = &sCurrent;
    while (*link != &state) {
        link = &(*link)->owner.previous;
    }
    *link = state.owner.previous;
    state.owner.adopted = false;
    // Keep this queue visible to thieves even if it no longer has an owner.
}

JobSystem::Job* JobSystem::createJob(Job* parent) noexcept {
    Job* job;
    {
        std::lock_guard<std::mutex> lock(mPoolLock);
        if (mFreeHead == NO_JOB) {
            return nullptr;
        }
        job = &mJobs[mFreeHead];
        mFreeHead = job->parent;
    }
    job->refCount.store(1, std::memory_order_relaxed);
    job->runningJobCount.store(1, std::memory_order_relaxed);
    job->function = nullptr;
    job->parent = NO_JOB;
    if (parent) {
        assert(parent >= mJobs.get() && parent < mJobs.get() + MAX_JOB_COUNT);
        [[maybe_unused]] auto const before =
                parent->runningJobCount.fetch_add(1, std::memory_order_relaxed);
        assert((before & JOB_COUNT_MASK) > 0);
        job->parent = uint16_t(parent - mJobs.get());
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
        std::lock_guard<std::mutex> lock(mPoolLock);
        job->parent = mFreeHead;
        mFreeHead = uint16_t(job - mJobs.get());
    }
}

void JobSystem::requestExit() noexcept {
    mExitRequested.store(true);
    std::lock_guard<std::mutex> const lock(mWaiterLock);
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
    if (!job) {
        return;
    }

    assert(job >= mJobs.get() && job < mJobs.get() + MAX_JOB_COUNT);

    uint16_t const index = uint16_t(job - mJobs.get() + 1);

    // Try to put into the fast 1-slot nextJob cache
    uint16_t const prev = state.shared.nextJob.exchange(index, std::memory_order_release);
    if (prev != 0) {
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

    if (mSleepingCounts.load(std::memory_order_seq_cst) > 0) {
        wakeOne();
    }
}

JobSystem::Job* JobSystem::pop(ThreadState& state) noexcept {
    // 1. First check our 1-slot nextJob continuation bypass
    uint16_t const nextIdx = state.shared.nextJob.exchange(0, std::memory_order_acquire);
    if (nextIdx != 0) {
        mActiveJobs.fetch_sub(1, std::memory_order_relaxed);
        return &mJobs.get()[nextIdx - 1];
    }

    // 2. Fall back to popping from our workQueue
    // By design, the owner thread must always attempt to pop from its own queue first without
    // inspecting or decrementing mActiveJobs. Popping from our own queue is wait-free and
    // contention-free. Gating pop() on global active job counters would cause owner threads to
    // starve and falsely skip their own runnable jobs if a concurrent stealer has speculatively
    // decremented mActiveJobs.
    size_t const index = state.shared.workQueue.pop();
    assert(index <= MAX_JOB_COUNT);
    Job* const job = !index ? nullptr : &mJobs.get()[index - 1];
    if (job) {
        mActiveJobs.fetch_sub(1, std::memory_order_relaxed);
    }
    return job;
}

JobSystem::Job* JobSystem::stealFrom(ThreadState& victim) noexcept {
    // 1. Try to steal from victim's workQueue
    size_t const index = victim.shared.workQueue.steal();
    if (index != 0) {
        assert(index <= MAX_JOB_COUNT);
        return &mJobs.get()[index - 1];
    }

    // 2. If workQueue is empty, try to steal victim's nextJob
    uint16_t victimNext = victim.shared.nextJob.load(std::memory_order_relaxed);
    if (victimNext != 0) {
        if (victim.shared.nextJob.compare_exchange_strong(victimNext, 0,
                std::memory_order_acquire, std::memory_order_relaxed)) {
            return &mJobs.get()[victimNext - 1];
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
            assert(index < mCapacity);
            stateToStealFrom = &threadStates[index];
            // don't steal from our own queue
        } while (stateToStealFrom == &state);
    }
    return stateToStealFrom;
}

JobSystem::Job* JobSystem::steal(ThreadState& state) noexcept {

    // Fast check: if no jobs are active, avoid attempting to steal or touch atomics.
    if (!hasActiveJobs()) {
        return nullptr;
    }

    // Speculatively claim one job count before searching across queues.
    // If preempted while stealing or executing, mActiveJobs is already decremented,
    // allowing other threads to sleep rather than spin (preventing priority inversions).
    int32_t const prevActiveJobs = mActiveJobs.fetch_sub(1, std::memory_order_acquire);
    if (prevActiveJobs <= 0) {
        // Another thread took the last available job; restore count and exit immediately.
        // Use seq_cst and wakeOne() in case a concurrent put() published work while
        // we were negative, restoring mActiveJobs to > 0.
        mActiveJobs.fetch_add(1, std::memory_order_seq_cst);
        if (mSleepingCounts.load(std::memory_order_seq_cst) > 0) {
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

    if (!job) {
        // If we couldn't find a job (e.g. consumed concurrently or missed by bounded probe),
        // restore the active job count.
        // Sequentially consistent store-load pairing (Dekker pattern):
        // We must announce the restored active job count with seq_cst and wake a sleeping worker
        // or waiter if any exist. If pool workers checked mActiveJobs during our speculative
        // decrement window (when mActiveJobs was temporarily <= 0) and went to sleep, failing to
        // wake them here would orphan the active job in its queue, causing a lost-wakeup deadlock.
        mActiveJobs.fetch_add(1, std::memory_order_seq_cst);
        if (mSleepingCounts.load(std::memory_order_seq_cst) > 0) {
            wakeOne();
        }
    }

    return job;
}

bool JobSystem::execute(ThreadState& state) noexcept {

    Job* job = pop(state);

    if (!job) {
        job = steal(state);
    }

    if (job) {
        assert((job->runningJobCount.load(std::memory_order_relaxed) & JOB_COUNT_MASK) >= 1);
        if (job->function) {
            job->id = ThreadId(&state - mThreadStates.get());
            job->function(job->storage, this, job);
            job->id = invalidThreadId;
        }
        finish(job);
    }
    return job != nullptr;
}

void JobSystem::loop(ThreadState* state) {
    sCurrent = state;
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
    sCurrent = nullptr;
}

void JobSystem::finish(Job* job) noexcept {

    if (!job) {
        return;
    }

    bool notify = false;

    // terminate this job and notify its parent
    Job* const storage = mJobs.get();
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
