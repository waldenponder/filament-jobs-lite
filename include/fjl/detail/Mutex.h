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

#pragma once

#include <fjl/detail/compiler.h>
#if !defined(__ANDROID__)
#include <fjl/detail/generic/Mutex.h>
#endif
#if defined(__ANDROID__)
#include <fjl/detail/linux/Mutex.h>
#endif

#include <mutex>

namespace utils {
namespace detail {

/**
 * UniqueLock is an annotated wrapper subclass of C++ standard std::unique_lock.
 *
 * WHY IT EXISTS:
 * In standard C++ libraries, std::unique_lock is intentionally left UN-ANNOTATED
 * with thread safety capabilities. This is because std::unique_lock is a highly
 * dynamic lock guard that supports deferred locking (std::defer_lock), manual
 * unlock/lock cycles, and move semantics. Proving these dynamic states statically at
 * compile-time is undecidable in the general case, so standard library developers
 * avoid annotating it to prevent false-positive compile warnings.
 *
 * However, this means standard std::unique_lock cannot be used to access guarded
 * fields (FJL_GUARDED_BY) in methods that also synchronize via condition variables
 * (which strictly require std::unique_lock) without triggering static analysis errors.
 *
 * utils::detail::UniqueLock solves this by acting as a strictly lexical, scoped subclass
 * of std::unique_lock. It is explicitly decorated with Clang's SCOPED_CAPABILITY,
 * ACQUIRE, and RELEASE attributes. This allows low-level synchronization methods
 * (like condition waits) to be fully verified by compile-time thread checks.
 */
template <typename M>
class FJL_SCOPED_CAPABILITY UniqueLock : public std::unique_lock<M> {
public:
    UniqueLock(M& m) FJL_ACQUIRE(m) : std::unique_lock<M>(m) {}
    ~UniqueLock() FJL_RELEASE() {}

    void lock() FJL_ACQUIRE() { std::unique_lock<M>::lock(); }
    void unlock() FJL_RELEASE() { std::unique_lock<M>::unlock(); }
};

/**
 * LockGuard is an annotated wrapper subclass of C++ standard std::lock_guard.
 *
 * WHY IT EXISTS:
 * On some platforms and toolchains (such as the Android NDK sysroot toolchain), the
 * standard library's std::lock_guard class template is not annotated with the
 * 'scoped_lockable' capability attribute. This prevents Clang from verifying that
 * exclusive locks are held throughout the scope of a standard lock_guard object,
 * resulting in compiler errors when accessing guarded fields (FJL_GUARDED_BY) on Android.
 *
 * utils::detail::LockGuard solves this by subclassing std::lock_guard and explicitly adding the
 * FJL_SCOPED_CAPABILITY, FJL_ACQUIRE, and FJL_RELEASE attributes. This guarantees
 * platform-independent, warning-free compile-time thread checking for scoped locks.
 */
template <typename M>
class FJL_SCOPED_CAPABILITY LockGuard : public std::lock_guard<M> {
public:
    LockGuard(M& m) FJL_ACQUIRE(m) : std::lock_guard<M>(m) {}
    ~LockGuard() FJL_RELEASE() {}
};

} // namespace detail
} // namespace utils
