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
- The public API is a subset. Local changes include destruction of cancelled
  captures, draining submitted work at shutdown, atomic deque slots and a wide
  parallel range cursor. See [NOTICE](NOTICE) for the pinned upstream revision.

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
  destroys the captured object and accounts for that child in its parent.
- `run(job)` consumes the handle. For deferred waiting, keep the return value of
  `auto* pending = js.runAndRetain(job)` and call `js.waitAndRelease(pending)`.
  Do not reuse the original pointer after submission. Each additional waiter needs
  a separate `JobSystem::retain(pending)` before the original reference is released.
  Use `release` to drop an extra reference without waiting.
- Waits may run other jobs on the calling thread. Avoid cycles and waiting on an
  ancestor. Keep captures alive through completion and stop all external submitters
  before destroying the system. Destruction drains submitted work.
- Callbacks and their moves must not throw. Each job has 48 bytes of inline storage.
  A range callback can use up to 24 bytes, including the data pointer for the pointer
  overload. Use references for larger captures and synchronize shared writes.
- `emplaceJob<T>` constructs a callable in the slot. Use `createJob<T, &T::method>`
  with an object pointer to call a member on a borrowed object, or pass the object
  by value to store it in the slot. The member takes `(JobSystem&, Job*)`.
- `parallel_for` passes a first index (or data pointer) and a **count**. The same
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
