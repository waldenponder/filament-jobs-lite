# filament-jobs-lite

A source-only C++17 extraction of the [Filament JobSystem](https://github.com/google/filament/tree/4ba9a34739acd325f3fad13cbd5fde3ca8b33eac/libs/utils).
The scheduler retains per-thread work-stealing queues, a one-job fast path, parent/child
completion, cooperative waits, and dynamically chunked `parallel_for`.

The only dependencies are the C++ standard library and platform thread support.
The implementation uses a fixed job pool with a mutex-protected free list, standard
condition variables and thread-local registration. It omits Filament's general allocator,
logging, tracing, CPU affinity, priorities, renderer, and platform-specific utilities.
This is a reduced API.

## Use the source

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

For a Visual Studio project without CMake, enable C++17, add `include` to the include
directories and compile `src/JobSystem.cpp` once. Keep these three files in place.

```text
include/fjl/JobSystem.h
src/JobSystem.cpp
src/WorkStealingDequeue.h
```

On a POSIX toolchain with pthreads, a direct build looks like this.

```sh
c++ -std=c++17 -pthread -Iinclude src/JobSystem.cpp examples/basic.cpp -o example
```

## Example

```cpp
#include <fjl/JobSystem.h>
#include <vector>

int main() {
    fjl::JobSystem js(3);  // Three background workers plus the caller
    js.adopt();
    std::vector<int> data(1000);
    auto* job = fjl::jobs::parallel_for(js, nullptr, 0u, 1000u,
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
  The default constructor uses the hardware thread count minus one, clamped to 1–31.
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
- `parallel_for` passes a first index (or data pointer) and a **count**. The same
  const callable can run on several threads. The default splitter is `CountSplitter<16>`.
  An empty range creates a no-op. Counts above 2^31 − 1 or ranges beyond 2^32 return
  `nullptr`. If helper allocation fails, remaining workers still cover the range.

## Build and test

From the repository root with CMake 3.15 or newer (CTest commands below use CMake 3.20+).

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --config Release
ctest --test-dir build -C Release --output-on-failure
```

The [example](examples/basic.cpp) prints `sum = 500500`. The
[tests](tests/JobSystemTests.cpp) use no external test framework.

## Attribution

Based on Google Filament revision [4ba9a34739ac](https://github.com/google/filament/commit/4ba9a34739acd325f3fad13cbd5fde3ca8b33eac).
Retain the source notices, [LICENSE](LICENSE) and [NOTICE](NOTICE) when redistributing.
