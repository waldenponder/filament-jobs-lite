# filament-jobs-lite

A source-only C++14 extraction of the [Filament JobSystem](https://github.com/google/filament/tree/4ba9a34739acd325f3fad13cbd5fde3ca8b33eac/libs/utils).
The scheduler retains per-thread work-stealing queues, a one-job fast path, parent/child
completion, cooperative waits, and dynamically chunked `parallel_for`.

The required Filament utilities are included in the source tree. No Filament build,
logging framework, tracing backend or rendering engine is required.

## Implementation

- The pool uses Filament's `Arena<ThreadSafeObjectPoolAllocator<Job>, NoLock>`.
  The atomic free list uses a tagged head and a bump cursor. Recycled links are
  separate atomic indices so speculative reads cannot overlap a live job's payload.
  This adds 64 KiB for 16,384 slots on the tested 64-bit platforms.
- Filament's `ThreadMap` associates thread IDs with worker state. An atomic slot
  mask handles adoption. Queue selection uses the upstream random engine and seed mixing.
- Worker storage uses `STLAlignedAllocator` and Filament's cache-line alignment.
  The upstream `Mutex` and `Condition` wrappers select the generic standard-library
  backend on desktop Windows and Linux, and the futex implementation on Android.
- Platform hooks follow Filament. Thread naming is supported on Windows, Linux
  and Apple platforms. Priority hints apply on Android and Apple platforms.
  `setThreadAffinityById` is opt-in on Linux. Unsupported hooks do nothing.
- The scheduling API follows the [pinned Filament header](https://github.com/google/filament/blob/4ba9a34739acd325f3fad13cbd5fde3ca8b33eac/libs/utils/include/utils/JobSystem.h).
  The Filament diagnostic stream operator, tracing and unrelated utility APIs are
  omitted. Construction can propagate allocation or thread startup errors. Local
  changes include cleanup of cancelled typed jobs, draining submitted work at
  shutdown, atomic deque slots and a wide parallel range cursor.

## Use the source

The minimum language standard is C++14. C++17 builds are also tested. Include
`<utils/JobSystem.h>` and use `utils::JobSystem` and `utils::jobs`. The header layout
matches Filament. When upgrading, replace the old header tree and update your
include directives. The include root remains `include/` and the CMake targets are unchanged.
Use only one implementation of `utils::JobSystem` per binary to avoid collisions
with Filament's own utils library.

Place the repository under `third_party/filament-jobs-lite` and add these lines after
defining your application target.

```cmake
add_subdirectory(third_party/filament-jobs-lite)
target_link_libraries(my_app PRIVATE fjl::fjl)
```

`fjl` (alias `fjl::fjl`) is a CMake INTERFACE target. It adds `JobSystem.cpp` to
the consumer's compilation even with `BUILD_SHARED_LIBS=ON`. It produces no separate
fjl DLL, import library, or static archive. Add it once per final binary. The examples
and tests are only built when this repository is the top-level project.

For a Visual Studio project without CMake, enable C++14 or later, add `include` to the include
directories and compile `src/JobSystem.cpp` once. Copy the entire `include/` and
`src/` directories together with `LICENSE` and `NOTICE`. The implementation
includes the allocator and platform `.inl` files directly.

On a POSIX toolchain with pthreads, a direct build looks like this.

```sh
c++ -std=c++14 -pthread -Iinclude src/JobSystem.cpp examples/basic.cpp -o example
```

## Example

```cpp
#include <utils/JobSystem.h>
#include <vector>

int main() {
    utils::JobSystem js(3);  // Three background workers plus the caller
    js.adopt();
    std::vector<int> data(1000);
    auto* job = utils::jobs::parallel_for(js, nullptr, 0u, 1000u,
            [&data](uint32_t first, uint32_t count) {
                for (uint32_t i = first; i < first + count; ++i) {
                    data[i] = int(i + 1);
                }
            });
    if (!job) return 1;
    js.runAndWait(job);
    js.emancipate();
    return data.back() == 1000 ? 0 : 1;
}
```

To bind arguments, use the free function `utils::jobs::createJob`. It passes only
the arguments you provide. As in Filament, it uses `std::bind` and
`std::function<void()>`. The bound callable must be copyable and may allocate.

```cpp
// js is adopted. Keep borrowed objects alive through completion.
int result = 0;
auto* job = utils::jobs::createJob(js, nullptr,
        [](int& out, int n) { out = n; }, std::ref(result), 42);
if (!job) return 1;
js.runAndWait(job);

struct Receiver {
    int value = 0;
    void set(int n) { value = n; }
} receiver;
auto* member = utils::jobs::createJob(js, nullptr, &Receiver::set, &receiver, 42);
if (!member) return 1;
js.runAndWait(member);
```

For a group of independent tasks, create the children before submitting the parent.
The parent callback can run before its children. Waiting for the parent covers the whole tree.

```cpp
// js is adopted, and a and b are distinct int variables that outlive the wait.
auto* group = js.createJob();
if (!group) return 1;
auto* left  = js.createJob(group, [&](auto&, auto*) { a = 21; });
auto* right = js.createJob(group, [&](auto&, auto*) { b = 42; });
if (!left || !right) {
    js.cancel(left);
    js.cancel(right);
    js.cancel(group);
    return 1;
}
js.run(left);
js.run(right);
js.runAndWait(group);
```

## Lifetime and limits

- Call `adopt()` before submitting or waiting on an external thread. Pair it with
  `emancipate()` before that thread leaves. Pool workers are already registered.
  Automatic sizing follows Filament's CPU heuristic. With `__i386__` or
  `__x86_64__`, it halves the reported hardware thread count, rounding up.
  It then reserves one thread for the caller and clamps the worker count to fit.
  Pass an explicit worker count to bypass CPU detection.
  The second argument reserves external slots (default 1, total capacity 32).
  Use `JobSystem::SINGLE_THREADED` for caller-only execution.
- A system has 16,384 job slots. Check for `nullptr` on allocation failure.
  Submit each new job once or call `cancel(job)` before submission. Cancellation
  destroys typed captures and accounts for that child in its parent.
- `js.setRootJob(group)` makes a null parent refer to that group across the system.
  Install the root before creating children and finish attaching them before
  submitting the root. Waiting on or cancelling the root clears it. Use
  `js.setRootJob(nullptr)` to detach it earlier. Coordinate root changes with all
  submitters. The deprecated `setMasterJob` forwards to `setRootJob`.
- `run(job)` consumes the handle. For deferred waiting, keep the return value of
  `auto* pending = js.runAndRetain(job)` and call `js.waitAndRelease(pending)`.
  Do not reuse the original pointer after submission. Each additional waiter needs
  a separate `JobSystem::retain(pending)` before the original reference is released.
  Use `release` to drop an extra reference without waiting.
- Waits may run other jobs on the calling thread. Avoid cycles and waiting on an
  ancestor. Keep captures alive through completion and stop all external submitters
  before destroying the system. Destruction drains submitted work.
- Callbacks and their moves must not throw. Filament reserves the larger of 48
  bytes and `sizeof(std::function<void()>)` for inline storage. Check
  `JobSystem::Job::JOB_STORAGE_SIZE_BYTES` on your platform. MSVC x64 uses 64 bytes
  of storage in a 128-byte job. A 48-byte slot fits in a 64-byte job. Range
  callbacks share the slot with the range state and any data pointer. Use
  references for large captures and synchronize shared writes.
- `emplaceJob<T>` constructs a callable in the slot. Use `createJob<T, &T::method>`
  with an object pointer to call a member on a borrowed object, or pass the object
  by value to store it in the slot. The member takes `(JobSystem&, Job*)`.
- `create(parent, func)` and `emplaceJobRaw<T>(parent, func, args...)` take a
  `JobSystem::JobFunc` with signature `void(void*, JobSystem&, Job*)`. The latter
  constructs a payload in place. Raw payloads have no automatic destructor.
  The callback owns cleanup on execution. Cancellation skips the callback, so
  prefer typed jobs for resources that need cleanup on cancellation.
- `parallel_for` accepts an index range, a pointer and count, or a non-owning
  `utils::Slice<T>` with an optional splitter. Keep the underlying storage alive
  through completion. The callback receives a first index or pointer and a **count**. The same
  const callable can run on several threads. The default splitter is `CountSplitter<16>`.
  Custom splitters can provide `getChunkSize()` or `getChunkSize(count, threads)`.
  An empty range creates a no-op. Counts above 2^31 − 1 or ranges beyond 2^32 return
  `nullptr`. If helper allocation fails, remaining workers still cover the range.

## Build and test

From the repository root with CMake 3.15 or newer (CTest commands below use CMake 3.20+).

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release -DCMAKE_CXX_STANDARD=14
cmake --build build --config Release
ctest --test-dir build -C Release --output-on-failure
```

The [example](examples/basic.cpp) prints `sum = 500500`. The
[tests](tests/JobSystemTests.cpp) use no external test framework.

## Attribution

Based on Google Filament revision [4ba9a34739ac](https://github.com/google/filament/commit/4ba9a34739acd325f3fad13cbd5fde3ca8b33eac).
Retain the source notices, [LICENSE](LICENSE) and [NOTICE](NOTICE) when redistributing.
