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

// Modified from Filament for fjl. See NOTICE for the source revision and changes.

#ifndef FJL_LINUX_MUTEX_H
#define FJL_LINUX_MUTEX_H

#include <fjl/detail/compiler.h>

#include <atomic>

#include <stdint.h>

namespace utils {
namespace detail {
namespace linuxutil {

/*
 * A very simple mutex class that can be used as an (almost) drop-in replacement
 * for std::mutex.
 * It is very low overhead as most of it is inlined.
 */

class FJL_CAPABILITY("mutex") Mutex {
public:
    constexpr Mutex() noexcept = default;
    Mutex(const Mutex&) = delete;
    Mutex& operator=(const Mutex&) = delete;

    void lock() noexcept FJL_ACQUIRE() {
        uint32_t old_state = UNLOCKED;
        if (FJL_UNLIKELY(!mState.compare_exchange_strong(old_state,
                LOCKED, std::memory_order_acquire, std::memory_order_relaxed))) {
            wait();
        }
    }

    bool try_lock() noexcept FJL_TRY_ACQUIRE(true) {
        uint32_t old_state = UNLOCKED;
        return mState.compare_exchange_strong(old_state,
                LOCKED, std::memory_order_acquire, std::memory_order_relaxed);
    }

    void unlock() noexcept FJL_RELEASE() {
        if (FJL_UNLIKELY(mState.exchange(UNLOCKED, std::memory_order_release) == LOCKED_CONTENDED)) {
            wake();
        }
    }

private:
    friend class Condition;

    enum {
        UNLOCKED = 0, LOCKED = 1, LOCKED_CONTENDED = 2
    };
    std::atomic<uint32_t> mState = { UNLOCKED };

    void wait() noexcept;
    void wake() noexcept;
};

} // namespace linuxutil

using Mutex = linuxutil::Mutex;

} // namespace detail
} // namespace utils

#endif // FJL_LINUX_MUTEX_H
