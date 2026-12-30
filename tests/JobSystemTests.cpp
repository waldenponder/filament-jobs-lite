#include <utils/JobSystem.h>
#include <utils/algorithm.h>

#include <atomic>
#include <array>
#include <chrono>
#include <cstdlib>
#include <functional>
#include <future>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <thread>
#include <vector>

using utils::JobSystem;
using Job = JobSystem::Job;
using utils::jobs::createJob;
using utils::jobs::parallel_for;
using namespace std::chrono_literals;

#define CHECK(expr) do { if (!(expr)) { \
    std::cerr << "Check failed at line " << __LINE__ << ": " #expr << std::endl; \
    std::abort(); \
} } while (false)

void compatibility() {
    utils::WorkStealingDequeue<int, 8> queue;
    CHECK(queue.getSize() == 8 && queue.getCount() == 0);
    queue.push(1);
    queue.push(2);
    CHECK(queue.getCount() == 2 && queue.steal() == 1);
    CHECK(queue.pop() == 2 && queue.getCount() == 0);

    // Taking addresses exercises the pre-C++17 definitions across translation units.
    using Splitter = utils::jobs::CountSplitter<16>;
    const volatile uint32_t* threads = &JobSystem::MAX_THREADS;
    const volatile size_t* chunk = &Splitter::CHUNK_SIZE;
    CHECK(*threads == 32 && *chunk == 16);
    const volatile size_t* words = &Job::JOB_STORAGE_SIZE_WORDS;
    CHECK(*words * sizeof(void*) >= sizeof(std::function<void()>));
    std::cout << "Job bytes = " << sizeof(Job) << ", inline bytes = "
              << Job::JOB_STORAGE_SIZE_BYTES << '\n';

    // Test the portable fallback even when this compiler has a ctz intrinsic.
    for (unsigned i = 0; i < 32; ++i) {
        const unsigned mask = 1u << i;
        CHECK(utils::detail::details::ctz(mask) == i);
        CHECK(utils::detail::ctz(mask) == i);
    }
}

void boundJobs(uint32_t workers) {
    JobSystem js(workers);
    js.adopt();
    int result = 0;
    js.runAndWait(utils::jobs::createJob(js, nullptr,
            [&](int a, int b) { result = a + b; }, 40, 2));
    CHECK(result == 42);

    struct Receiver {
        int value = 0;
        void add(int n) { value += n; }
        void operator()(JobSystem&, Job* parent, int n) {
            CHECK(!parent);
            add(n);
        }
    } receiver;
    js.runAndWait(createJob(js, nullptr, std::ref(receiver), std::ref(js), nullptr, 10));
    js.runAndWait(createJob(js, nullptr, &Receiver::add, &receiver, 20));
    js.runAndWait(createJob(js, nullptr, &Receiver::add, std::ref(receiver), 12));
    CHECK(receiver.value == 42);

    std::array<int, 128> big{};
    big.back() = 100;
    auto* group = js.createJob();
    auto* large = createJob(js, group, [big, &result] { result = big.back(); });
    auto keep = std::make_shared<int>(1);
    auto* cancelled = createJob(js, group, [keep] { (void)keep; CHECK(false); });
    CHECK(group && large && cancelled && keep.use_count() > 1);
    js.cancel(cancelled);
    CHECK(!cancelled && keep.use_count() == 1);
    js.run(large);
    js.runAndWait(group);
    CHECK(result == 100);
    js.emancipate();
}

void rootsAndRawJobs() {
    JobSystem js(JobSystem::SINGLE_THREADED);
    js.adopt();
    auto* root = js.setRootJob(js.createJob());
    CHECK(root);
    int result = 0;
    auto* child = createJob(js, nullptr, [&] { ++result; });
    CHECK(child);
    js.run(child);
    auto* extra = JobSystem::retain(root);
    js.runAndWait(root);
    CHECK(!root && result == 1);
    // The root must be cleared by the wait even while another reference is held.
    auto* next = js.setRootJob(js.createJob());
    js.release(std::move(extra));
    CHECK(next);
    struct Payload {
        explicit Payload(int* p) : out(p) {}
        ~Payload() { ++*out; }
        int* out;
    };
    JobSystem::JobFunc callback = [](void* data, JobSystem& pool, Job* self) {
        CHECK(pool.getThreadCount() == 0 && JobSystem::getThreadId(self) == 0);
        auto* payload = static_cast<Payload*>(data);
        *payload->out += 40;
        payload->~Payload();
    };
    auto* raw = js.emplaceJobRaw<Payload>(nullptr, callback, &result);
    CHECK(raw);
    js.run(raw);
    auto* skipped = js.create(nullptr, [](void*, JobSystem&, Job*) { CHECK(false); });
    CHECK(skipped);
    js.cancel(skipped);
    js.runAndWait(next);
    CHECK(!skipped && result == 42);
    auto* cancelledRoot = js.setRootJob(js.createJob());
    js.cancel(cancelledRoot);
    js.runAndWait(js.create(nullptr, [](void* storage, JobSystem&, Job* self) {
        CHECK(storage && self);
    }));
    js.emancipate();
}

void ranges(uint32_t workers) {
    JobSystem js(workers);
    js.adopt();
    if (workers == JobSystem::SINGLE_THREADED) {
        CHECK(js.getThreadCount() == 0);
    }
    std::vector<std::atomic<int>> hits(10010);
    for (auto& value : hits) {
        value.store(0);
    }
    auto* group = js.createJob();
    CHECK(group);
    auto* task = parallel_for(js, group, 5u, 10001u, [&](uint32_t start, uint32_t count) {
        CHECK(start >= 5 && start + count <= 10006);
        for (uint32_t i = start; i < start + count; ++i) {
            ++hits[i];
        }
    }, utils::jobs::CountSplitter<7>{});
    CHECK(task);
    js.run(task);
    CHECK(!task);
    js.runAndWait(group);
    CHECK(!group);
    for (size_t i = 0; i < hits.size(); ++i) {
        CHECK(hits[i] == int(i >= 5 && i < 10006));
    }

    int data[127]{};
    js.runAndWait(parallel_for(js, nullptr, data, 127, [](int* p, uint32_t count) {
        for (uint32_t i = 0; i < count; ++i) {
            ++p[i];
        }
    }));
    for (int value : data) {
        CHECK(value == 1);
    }
    utils::Slice<int> slice(data);
    js.runAndWait(parallel_for(js, nullptr, slice.subspan(1, 125),
            [](int* p, uint32_t count) {
                for (uint32_t i = 0; i < count; ++i) ++p[i];
            }));
    CHECK(data[0] == 1 && data[126] == 1);
    utils::Slice<const int> readOnly = slice;
    std::atomic<int> sum{0};
    js.runAndWait(parallel_for(js, nullptr, readOnly,
            [&](const int* p, size_t count) {
                for (size_t i = 0; i < count; ++i) sum += p[i];
            }, utils::jobs::CountSplitter<3>{}));
    CHECK(sum == 252);
    js.runAndWait(parallel_for(js, nullptr, utils::Slice<int>{},
            [](int*, uint32_t) { CHECK(false); }));

    auto never = [](uint32_t, uint32_t) { CHECK(false); };
    auto* empty = parallel_for(js, nullptr, 0u, 0u, never);
    CHECK(empty);
    js.runAndWait(empty);
    CHECK(!parallel_for(js, nullptr, UINT32_MAX, 2u, never));
    CHECK(!parallel_for(js, nullptr, 0u, 0x80000000u, never));
    uint32_t last = 0;
    js.runAndWait(parallel_for(js, nullptr, UINT32_MAX, 1u,
            [&](uint32_t first, uint32_t n) {
                CHECK(n == 1);
                last = first;
            }));
    CHECK(last == UINT32_MAX);
    js.emancipate();
}

void cancellationAndLifetime() {
    JobSystem js(2);
    js.adopt();
    auto* root = js.createJob();
    auto ref = std::make_shared<int>(1);
    auto* child = js.createJob(root, [ref](JobSystem&, Job*) { CHECK(false); });
    auto* range = parallel_for(js, root, 0u, 100u, [ref](uint32_t, uint32_t) { CHECK(false); });
    CHECK(root && child && range && ref.use_count() == 3);
    js.cancel(child);
    js.cancel(range);
    CHECK(!child && !range && ref.use_count() == 1);
    int value = 0;
    js.run(js.createJob(root, [p = std::make_unique<int>(42), &value](JobSystem&, Job*) {
        value = *p;
    }));
    js.runAndWait(root);
    CHECK(value == 42);
    js.emancipate();
}

void exhaustion() {
    JobSystem js(2);
    js.adopt();
    std::atomic<uint32_t> count{0};
    auto* job = parallel_for(js, nullptr, 0u, 1000u,
            [&](uint32_t, uint32_t n) { count += n; });
    std::vector<Job*> slots(JobSystem::MAX_JOB_COUNT - 1);
    for (auto& slot : slots) {
        slot = js.createJob();
        CHECK(slot);
    }
    CHECK(!js.createJob());
    CHECK(!createJob(js, nullptr, [] { CHECK(false); }));
    CHECK(!js.emplaceJobRaw<int>(nullptr, nullptr, 42));
    js.runAndWait(job); // No helper slots. The root must claim every chunk itself.
    CHECK(count == 1000);
    for (auto& slot : slots) {
        js.cancel(slot);
    }
    js.emancipate();

    JobSystem single(JobSystem::SINGLE_THREADED);
    single.adopt();
    for (int round = 0; round < 3; ++round) {
        int completed = 0;
        auto* root = single.createJob();
        for (size_t i = 1; i < JobSystem::MAX_JOB_COUNT; ++i) {
            auto* child = single.createJob(root, [&](JobSystem&, Job*) { ++completed; });
            CHECK(child);
            single.run(child);
        }
        CHECK(!single.createJob(root));
        single.runAndWait(root);
        CHECK(completed == JobSystem::MAX_JOB_COUNT - 1);
    }
    single.emancipate();
}

void stealingAndWaiters() {
    JobSystem js(2, 3);
    js.adopt();
    auto owner = std::this_thread::get_id();
    std::promise<void> started;
    std::promise<void> resume;
    auto gate = resume.get_future().share();
    int result = 0;
    auto* job = js.runAndRetain(js.createJob(nullptr, [&](JobSystem&, Job* self) {
        CHECK(std::this_thread::get_id() != owner);
        CHECK(JobSystem::getThreadId(self) < 2);
        started.set_value();
        gate.wait();
        result = 7;
    }));
    CHECK(started.get_future().wait_for(5s) == std::future_status::ready);
    std::atomic<int> ready{0};
    auto wait = [&](Job* retained) {
        js.adopt();
        ++ready;
        js.waitAndRelease(retained);
        CHECK(!retained && result == 7);
        js.emancipate();
    };
    std::thread a(wait, JobSystem::retain(job));
    std::thread b(wait, JobSystem::retain(job));
    while (ready != 2) {
        std::this_thread::yield();
    }
    resume.set_value();
    js.waitAndRelease(job);
    a.join();
    b.join();
    js.emancipate();
}

void concurrentTrees() {
    JobSystem js(4, 4);
    std::atomic<int> completed{0};
    auto submit = [&] {
        for (int round = 0; round < 100; ++round) {
            js.adopt();
            auto* root = js.createJob();
            CHECK(root);
            for (int n = 0; n < 32; ++n) {
                auto* child = js.createJob(root, [&](JobSystem& pool, Job* parent) {
                    auto* nested = pool.createJob(parent, [&](JobSystem&, Job*) { ++completed; });
                    CHECK(nested);
                    pool.runAndWait(nested);
                });
                CHECK(child);
                js.run(child);
            }
            js.runAndWait(root);
            js.emancipate();
        }
    };
    std::thread a(submit), b(submit), c(submit);
    submit();
    a.join();
    b.join();
    c.join();
    CHECK(completed == 4 * 100 * 32);
}

// Force every concurrent allocation through the recycled list rather than the bump pointer.
void recycledSlots() {
    JobSystem js(2, 4);
    std::vector<Job*> held(JobSystem::MAX_JOB_COUNT);
    for (auto& job : held) {
        job = js.createJob();
        CHECK(job && uintptr_t(job) % alignof(Job) == 0);
    }
    CHECK(!js.createJob());
    std::array<Job*, 4> slots{};
    std::array<std::atomic<bool>, 4> busy{};
    for (size_t i = 0; i < slots.size(); ++i) {
        slots[i] = held[i];
        busy[i].store(false);
        js.cancel(held[i]);
    }
    std::atomic<int> ready{0};
    auto churn = [&] {
        js.adopt();
        ++ready;
        while (ready.load() < 4) std::this_thread::yield();
        for (int n = 0; n < 10000; ++n) {
            auto* job = js.createJob();
            CHECK(job);
            size_t i = 0;
            while (i < slots.size() && slots[i] != job) ++i;
            CHECK(i < slots.size() && !busy[i].exchange(true));
            if ((n & 63) == 0) std::this_thread::yield();
            CHECK(busy[i].exchange(false));
            js.cancel(job);
        }
        js.emancipate();
    };
    std::thread a(churn), b(churn), c(churn);
    churn();
    a.join();
    b.join();
    c.join();
    for (size_t i = 0; i < slots.size(); ++i) {
        held[i] = js.createJob();
        CHECK(held[i]);
    }
    CHECK(!js.createJob());
    for (auto& job : held) js.cancel(job);
}

void registrationAndDispatch() {
    JobSystem first(1), second(1);
    first.adopt();
    second.adopt();
    first.adopt(); // Idempotent even while registered with another pool.
    std::thread other([&] {
        try {
            first.adopt();
            CHECK(false);
        } catch (const std::logic_error&) {
            // The single external slot is occupied.
        }
    });
    other.join();
    struct Counter {
        explicit Counter(int& out) : value(out) {}
        void add(JobSystem&, Job*) { ++value; }
        int& value;
    };
    int result = 0;
    Counter counter(result);
    first.runAndWait(first.createJob<Counter, &Counter::add>(nullptr, &counter));
    first.emancipate();
    second.runAndWait(second.emplaceJob<Counter, &Counter::add>(nullptr, result));
    CHECK(result == 2);
    struct Fixed {
        size_t getChunkSize() const { return 3; }
    };
    std::atomic<int> chunks{0};
    second.runAndWait(parallel_for(second, nullptr, 0u, 10u,
            [&](uint32_t start, uint32_t count) {
                CHECK(start % 3 == 0 && count == (start == 9 ? 1u : 3u));
                ++chunks;
            }, Fixed{}));
    CHECK(chunks == 4);
    second.emancipate();
}

void drain(uint32_t workers) {
    std::atomic<int> hits{0};
    {
        JobSystem js(workers);
        js.adopt();
        for (int i = 0; i < 1000; ++i) {
            js.run(js.createJob(nullptr, [&](JobSystem& pool, Job* parent) {
                pool.runAndWait(pool.createJob(parent, [&](JobSystem&, Job*) { ++hits; }));
            }));
        }
        js.emancipate();
    }
    CHECK(hits == 1000);
}

int main() {
    compatibility();
    boundJobs(JobSystem::SINGLE_THREADED);
    boundJobs(2);
    rootsAndRawJobs();
    ranges(JobSystem::SINGLE_THREADED);
    ranges(4);
    cancellationAndLifetime();
    exhaustion();
    stealingAndWaiters();
    concurrentTrees();
    recycledSlots();
    registrationAndDispatch();
    drain(JobSystem::SINGLE_THREADED);
    drain(3);
    std::cout << "All job system checks passed\n";
}
