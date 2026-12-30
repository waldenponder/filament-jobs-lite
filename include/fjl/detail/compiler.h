/*
 * Copyright (C) 2015 The Android Open Source Project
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

#include <stddef.h>

#if __cplusplus >= 201703L || (defined(_MSVC_LANG) && _MSVC_LANG >= 201703L)
#    define FJL_CXX17 1
#    define FJL_NODISCARD [[nodiscard]]
#else
#    define FJL_CXX17 0
#    define FJL_NODISCARD
#endif

// compatibility with non-clang compilers...
#ifndef __has_attribute
#define __has_attribute(x) 0
#endif

#ifndef __has_feature
#define __has_feature(x) 0
#endif

#ifndef __has_builtin
#define __has_builtin(x) 0
#endif
#if __has_builtin(__builtin_expect)
#   ifdef __cplusplus
#      define FJL_LIKELY( exp )    (__builtin_expect( !!(exp), true ))
#      define FJL_UNLIKELY( exp )  (__builtin_expect( !!(exp), false ))
#   else
#      define FJL_LIKELY( exp )    (__builtin_expect( !!(exp), 1 ))
#      define FJL_UNLIKELY( exp )  (__builtin_expect( !!(exp), 0 ))
#   endif
#else
#   define FJL_LIKELY( exp )    (!!(exp))
#   define FJL_UNLIKELY( exp )  (!!(exp))
#endif

#if (defined(__i386__) || defined(__x86_64__))
#   define FJL_HAS_HYPER_THREADING 1      // on x86 we assume we have hyper-threading.
#else
#   define FJL_HAS_HYPER_THREADING 0
#endif

#if defined(FJL_SINGLE_THREADED)
#   define FJL_HAS_THREADING 0
#elif defined(__EMSCRIPTEN__)
#   if defined(__EMSCRIPTEN_PTHREADS__) && defined(FJL_WASM_THREADS)
#      define FJL_HAS_THREADING 1
#   else
#      define FJL_HAS_THREADING 0
#   endif
#else
#   define FJL_HAS_THREADING 1
#endif

#if __has_attribute(noinline)
#define FJL_NOINLINE __attribute__((noinline))
#else
#define FJL_NOINLINE
#endif
#if __has_attribute(always_inline)
#define FJL_ALWAYS_INLINE __attribute__((always_inline))
#else
#define FJL_ALWAYS_INLINE
#endif
#if defined(__clang__) && !defined(SWIG)
// We only enable Clang thread safety annotations if standard std::mutex annotations
// are manually activated via the _LIBCPP_ENABLE_THREAD_SAFETY_ANNOTATIONS define,
// AND multi-threading is enabled (FJL_HAS_THREADING is not 0).
// This prevents compile failures on single-threaded targets or builds where standard
// annotations are disabled by default in the platform's standard library headers.
#if defined(_LIBCPP_ENABLE_THREAD_SAFETY_ANNOTATIONS) && FJL_HAS_THREADING
#define FJL_THREAD_ANNOTATION_ATTRIBUTE(x)   __attribute__((x))
#else
#define FJL_THREAD_ANNOTATION_ATTRIBUTE(x)
#endif
#else
#define FJL_THREAD_ANNOTATION_ATTRIBUTE(x)
#endif

#define FJL_CAPABILITY(x) \
    FJL_THREAD_ANNOTATION_ATTRIBUTE(capability(x))

#define FJL_SCOPED_CAPABILITY \
    FJL_THREAD_ANNOTATION_ATTRIBUTE(scoped_lockable)

#define FJL_ACQUIRE(...) \
    FJL_THREAD_ANNOTATION_ATTRIBUTE(acquire_capability(__VA_ARGS__))
#define FJL_TRY_ACQUIRE(...) \
    FJL_THREAD_ANNOTATION_ATTRIBUTE(try_acquire_capability(__VA_ARGS__))
#define FJL_RELEASE(...) \
    FJL_THREAD_ANNOTATION_ATTRIBUTE(release_capability(__VA_ARGS__))
#define FJL_NO_THREAD_SAFETY_ANALYSIS \
    FJL_THREAD_ANNOTATION_ATTRIBUTE(no_thread_safety_analysis)
