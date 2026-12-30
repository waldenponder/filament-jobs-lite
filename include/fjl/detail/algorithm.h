/*
 * Copyright (C) 2017 The Android Open Source Project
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
#include <limits.h>
#include <type_traits>

namespace fjl::detail {
namespace details {
template<typename T, typename = std::enable_if_t<std::is_unsigned_v<T>>>
constexpr inline T ctz(T x) noexcept {
    static_assert(sizeof(T) * CHAR_BIT <= 64, "details::ctz() only support up to 64 bits");
    T c = sizeof(T) * CHAR_BIT;
#if defined(_MSC_VER)
    // equivalent to x & -x, but MSVC yield a warning for using unary minus operator on unsigned types
    x &= (~x + 1);
#else
    // equivalent to x & (~x + 1), but some compilers generate a better sequence on ARM
    x &= -x;
#endif
    if (x) c--;
    if constexpr (sizeof(T) * CHAR_BIT >= 64) {
        if (x & 0x00000000FFFFFFFFull) c -= 32;
    }
    if constexpr (sizeof(T) * CHAR_BIT >= 32) {
        if (x & 0x0000FFFF0000FFFFull) c -= 16;
    }
    if constexpr (sizeof(T) * CHAR_BIT >= 16) {
        if (x & 0x00FF00FF00FF00FFull) c -= 8;
    }
    if (x & 0x0F0F0F0F0F0F0F0Full) c -= 4;
    if (x & 0x3333333333333333ull) c -= 2;
    if (x & 0x5555555555555555ull) c -= 1;
    return c;
}
} // namespace details
constexpr inline
unsigned int FJL_ALWAYS_INLINE ctz(unsigned int x) noexcept {
#if __has_builtin(__builtin_ctz)
    return static_cast<unsigned int>(__builtin_ctz(x));
#else
    return details::ctz(x);
#endif
}
} // namespace fjl::detail
