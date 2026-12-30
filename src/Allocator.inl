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

#include <fjl/detail/Allocator.h>

namespace utils {
namespace detail {

FreeList::InitInfo FreeList::init(void* begin, void* end,
        size_t const elementSize, size_t const alignment, size_t const extra) noexcept
{
    void* const p = pointermath::align(begin, alignment, extra);
    void* const n = pointermath::align(pointermath::add(p, elementSize), alignment, extra);
    assert(p >= begin && p < end);
    assert(n >= begin && n <= end && n > p);

    const size_t d = uintptr_t(n) - uintptr_t(p);
    const size_t num = (uintptr_t(end) - uintptr_t(p)) / d;
    return { static_cast<Node*>(p), d, num };
}

FreeList::FreeList(void* begin, void* end,
        size_t const elementSize, size_t const alignment, size_t const extra) noexcept
{
    auto const info = init(begin, end, elementSize, alignment, extra);
    auto* const p = info.begin;
    size_t const d = info.stride;
    size_t const num = info.count;
    mCur = p;
    mEnd = pointermath::add(p, num * d);
    mBegin = p;
    mStride = uint32_t(d);
    mExtra = uint32_t(extra);
}

AtomicFreeList::AtomicFreeList(void* begin, void* end,
        size_t const elementSize, size_t const alignment, size_t const extra)
{
#ifdef __ANDROID__
    // on some platform (e.g. web) this returns false. we really only care about mobile though.
    assert(mHead.is_lock_free());
#endif
    auto const info = FreeList::init(begin, end, elementSize, alignment, extra);
    auto* const p = info.begin;
    size_t const d = info.stride;
    size_t const num = info.count;
    assert(d % sizeof(Node) == 0);
    assert(num <= INT32_MAX);
    mStorage = reinterpret_cast<unsigned char*>(p);
    mNext = std::make_unique<std::atomic<int32_t>[]>(num);
    mHead.store({ -1, 0 }, std::memory_order_relaxed);
    mCurOffset.store(0, std::memory_order_relaxed);
    mEndOffset = uint32_t(num);
    mStride = d;
    mExtra = uint32_t(extra);
}

} // namespace detail
} // namespace utils
