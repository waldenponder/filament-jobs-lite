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

#include <fjl/detail/compiler.h>
#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <mutex>
#include <new>
#include <type_traits>
#include <utility>

namespace utils {
namespace detail {

namespace pointermath {

template<typename P, typename T>
static P* add(P* a, T b) noexcept {
    return (P*) (uintptr_t(a) + uintptr_t(b));
}

template<typename P>
static P* align(P* p, size_t const alignment) noexcept {
    // alignment must be a power-of-two
    assert(alignment && !(alignment & (alignment - 1)));
    return (P*) ((uintptr_t(p) + alignment - 1) & ~(alignment - 1));
}

template<typename P>
static P* align(P* p, size_t alignment, size_t offset) noexcept {
    P* const r = align(add(p, offset), alignment);
    assert(r >= add(p, offset));
    return r;
}

}

class FreeList {
public:
    FreeList() noexcept = default;
    FreeList(void* begin, void* end, size_t elementSize, size_t alignment, size_t extra) noexcept;
    FreeList(const FreeList& rhs) = delete;
    FreeList& operator=(const FreeList& rhs) = delete;
    FreeList(FreeList&& rhs) noexcept = default;
    FreeList& operator=(FreeList&& rhs) noexcept = default;

    FJL_NODISCARD void* pop(size_t const stride, size_t const extra = 0) noexcept {
        assert(stride == mStride);
        assert(extra == mExtra);
        if (FJL_LIKELY(mHead != nullptr)) {
            Node* const head = mHead;
            mHead = head->next;
            // this could indicate a use after free
            assert(!mHead || (mHead >= mBegin && mHead < mEnd));
            return head;
        }
        if (FJL_LIKELY(mCur < mEnd)) {
            assert(stride > 0);
            void* const p = mCur;
            mCur = pointermath::add(p, stride);
            if (FJL_UNLIKELY(extra > 0)) {
                memset(static_cast<char*>(p) - extra, 0, extra);
            }
            return p;
        }
        return nullptr;
    }

    FJL_NODISCARD void* pop() noexcept {
        return pop(mStride, mExtra);
    }

    void push(void* p) noexcept {
        assert(p);
        assert(p >= mBegin && p < mEnd);
        // we use placement-new to properly manage the lifetime
        // this is noop already under O1
        Node* const head = new (p) Node;
        head->next = mHead;
        mHead = head;
    }

    void* getFirst() noexcept {
        return mBegin;
    }

    struct Node {
        Node* next;
    };

private:
    friend class AtomicFreeList;
    struct InitInfo {
        Node* begin;
        size_t stride;
        size_t count;
    };
    static InitInfo init(void* begin, void* end,
            size_t elementSize, size_t alignment, size_t extra) noexcept;

    Node* mHead = nullptr;
    void* mCur = nullptr;
    void* mEnd = nullptr;
    void* mBegin = nullptr;
    uint32_t mStride = 0;
    uint32_t mExtra = 0;
};

class AtomicFreeList {
public:
    AtomicFreeList() noexcept = default;
    AtomicFreeList(void* begin, void* end,
            size_t elementSize, size_t alignment, size_t extra);
    AtomicFreeList(const AtomicFreeList& rhs) = delete;
    AtomicFreeList& operator=(const AtomicFreeList& rhs) = delete;

    FJL_NODISCARD void* pop(size_t const stride, size_t const extra = 0) noexcept {
        assert(stride % sizeof(Node) == 0);
        assert(stride == mStride);
        assert(extra == mExtra);
        auto* const pStorage = mStorage;

        HeadPtr currentHead = mHead.load(std::memory_order_acquire);
        for (;;) {
            while (currentHead.offset >= 0) {
                // The tag detects an intervening pop/push. Keep speculative reads
                // out of the user payload so a losing thief cannot race a live Job.
                const auto slot = static_cast<uint32_t>(currentHead.offset);
                const int32_t next = mNext[slot].load(std::memory_order_relaxed);
                const HeadPtr newHead{ next, currentHead.tag + 1 };
                if (mHead.compare_exchange_weak(currentHead, newHead,
                        std::memory_order_acquire, std::memory_order_acquire)) {
                    return pStorage + slot * stride;
                }
            }

            // A stride of 0 would hand out the same slot forever.
            assert(stride > 0);
            uint32_t cur = mCurOffset.load(std::memory_order_relaxed);
            while (cur < mEndOffset) {
                if (mCurOffset.compare_exchange_weak(cur, cur + 1u,
                        std::memory_order_relaxed, std::memory_order_relaxed)) {
                    void* const p = pStorage + cur * stride;
                    if (FJL_UNLIKELY(extra > 0)) {
                        memset(static_cast<char*>(p) - extra, 0, extra);
                    }
                    return p;
                }
            }

            currentHead = mHead.load(std::memory_order_acquire);
            if (currentHead.offset < 0) {
                return nullptr;
            }
        }
    }

    FJL_NODISCARD void* pop() noexcept {
        return pop(mStride, mExtra);
    }

    void push(void* p) noexcept {
        assert(p && p >= mStorage);
        const auto slot = static_cast<uint32_t>((uintptr_t(p) - uintptr_t(mStorage)) / mStride);
        assert(slot < mEndOffset);
        HeadPtr currentHead = mHead.load(std::memory_order_relaxed);
        HeadPtr newHead{ int32_t(slot), 0 };
        do {
            newHead.tag = currentHead.tag + 1;
            mNext[slot].store(currentHead.offset, std::memory_order_relaxed);
        } while (!mHead.compare_exchange_weak(currentHead, newHead,
                std::memory_order_release, std::memory_order_relaxed));
    }

    void* getFirst() noexcept {
        return mStorage;
    }

    using Node = FreeList::Node;

private:
    // This struct is using a 32-bit offset into the arena rather than
    // a direct pointer, because together with the 32-bit tag, it needs to
    // fit into 8 bytes. If it was any larger, it would not be possible to
    // access it atomically.
    struct alignas(8) HeadPtr {
        int32_t offset;
        uint32_t tag;
    };

    std::atomic<HeadPtr> mHead{};
    std::atomic<uint32_t> mCurOffset{ 0 };

    // One 32-bit link per slot. Offsets are measured in whole slots.
    std::unique_ptr<std::atomic<int32_t>[]> mNext;
    unsigned char* mStorage = nullptr;
    uint32_t mEndOffset = 0;
    size_t mStride = 0;
    uint32_t mExtra = 0;
};

template <
        size_t ELEMENT_SIZE,
        size_t ALIGNMENT = alignof(std::max_align_t),
        size_t OFFSET = 0,
        typename FREELIST = FreeList>
class PoolAllocator {
    static_assert(ELEMENT_SIZE >= sizeof(typename FREELIST::Node),
            "ELEMENT_SIZE must accommodate at least a FreeList::Node");
    static_assert(ALIGNMENT && !(ALIGNMENT & (ALIGNMENT - 1)),
            "ALIGNMENT must be a power of 2");

    static constexpr size_t STRIDE =
            (ELEMENT_SIZE + OFFSET + ALIGNMENT - 1) & ~(ALIGNMENT - 1);
public:
    // our allocator concept
    FJL_NODISCARD void* alloc(size_t const size = ELEMENT_SIZE,
                size_t const alignment = ALIGNMENT, size_t const offset = OFFSET) noexcept {
        (void)size;
        (void)alignment;
        (void)offset;
        assert(size <= ELEMENT_SIZE);
        assert(alignment <= ALIGNMENT);
        assert(offset == OFFSET);
        return mFreeList.pop(STRIDE, OFFSET);
    }

    void free(void* p, size_t = ELEMENT_SIZE) noexcept {
        mFreeList.push(p);
    }

    constexpr size_t getSize() const noexcept { return ELEMENT_SIZE; }

    PoolAllocator(void* begin, void* end)
        : mFreeList(begin, end, ELEMENT_SIZE, ALIGNMENT, OFFSET) {
    }

    PoolAllocator(void* begin, size_t const size)
        : PoolAllocator(begin, static_cast<char *>(begin) + size) {
    }

    template<typename AREA>
    explicit PoolAllocator(const AREA& area)
        : PoolAllocator(area.begin(), area.end()) {
    }

    // Allocators can't be copied
    PoolAllocator(const PoolAllocator& rhs) = delete;
    PoolAllocator& operator=(const PoolAllocator& rhs) = delete;

    // Allocators can be moved
    PoolAllocator(PoolAllocator&& rhs) = default;
    PoolAllocator& operator=(PoolAllocator&& rhs) = default;

    PoolAllocator() noexcept = default;
    ~PoolAllocator() noexcept = default;

    // API specific to this allocator

    void *getBase() noexcept {
        return mFreeList.getFirst();
    }

private:
    FREELIST mFreeList;
};

#define FJL_MAX(a,b) ((a) > (b) ? (a) : (b))

template <typename T, size_t OFFSET = 0>
using ObjectPoolAllocator = PoolAllocator<sizeof(T),
        FJL_MAX(alignof(FreeList), alignof(T)), OFFSET>;

template <typename T, size_t OFFSET = 0>
using ThreadSafeObjectPoolAllocator = PoolAllocator<sizeof(T),
        FJL_MAX(alignof(FreeList), alignof(T)), OFFSET, AtomicFreeList>;

#undef FJL_MAX

namespace AreaPolicy {
class HeapArea {
public:
    HeapArea() noexcept = default;

    explicit HeapArea(size_t const size) {
        if (size) {
            // TODO: policy committing memory
            mBegin = malloc(size);
            if (!mBegin) throw std::bad_alloc();
            mEnd = pointermath::add(mBegin, size);
        }
    }

    ~HeapArea() noexcept {
        // TODO: policy for returning memory to system
        free(mBegin);
    }

    HeapArea(const HeapArea& rhs) = delete;
    HeapArea& operator=(const HeapArea& rhs) = delete;
    HeapArea(HeapArea&& rhs) noexcept = delete;
    HeapArea& operator=(HeapArea&& rhs) noexcept = delete;

    void* data() const noexcept { return mBegin; }
    void* begin() const noexcept { return mBegin; }
    void* end() const noexcept { return mEnd; }
    size_t size() const noexcept { return uintptr_t(mEnd) - uintptr_t(mBegin); }

    friend void swap(HeapArea& lhs, HeapArea& rhs) noexcept {
        using std::swap;
        swap(lhs.mBegin, rhs.mBegin);
        swap(lhs.mEnd, rhs.mEnd);
    }

private:
    void* mBegin = nullptr;
    void* mEnd = nullptr;
};
} // namespace AreaPolicy

namespace LockingPolicy {

struct NoLock {
    void lock() noexcept { }
    void unlock() noexcept { }
};

} // namespace LockingPolicy

namespace TrackingPolicy {

// default no-op tracker
struct Untracked {
    Untracked() noexcept = default;
    Untracked(const char* name, void const* base, size_t const size) noexcept {
        (void)name, void(base), (void)size;
    }
    void onAlloc(void const* p, size_t const size, size_t const alignment, size_t const extra) noexcept {
        (void)p, (void)size, (void)alignment, (void)extra;
    }
    void onFree(void const* p, size_t const size) noexcept { (void)p; (void)size; }
    void onLogicalFree(void const* p, size_t const size) noexcept { (void)p; (void)size; }
    void onReset() noexcept { }
    void onRewind(void const* addr) noexcept { (void)addr; }
    uint32_t getHighWatermark() const noexcept { return 0; }
    uint32_t getWastedBytes() const noexcept { return 0; }
    uint32_t getActiveAllocationCount() const noexcept { return 0; }
    uint32_t getActiveAllocationBytes() const noexcept { return 0; }
};
} // namespace TrackingPolicy

template<
        typename AllocatorPolicy,
        typename LockingPolicy,
        typename TrackingPolicy = TrackingPolicy::Untracked,
        typename AreaPolicy = AreaPolicy::HeapArea>
class Arena {
public:

    Arena() = default;

    // construct an arena with a name and forward argument to its allocator
    template<typename ... ARGS>
    Arena(const char* name, size_t size, ARGS&& ... args)
            : mArenaName(name),
              mArea(size),
              mAllocator(mArea, std::forward<ARGS>(args) ... ),
              mListener(name, mArea.data(), mArea.size()) {
    }

    // some allocators don't support the "extra" parameter
    FJL_NODISCARD void* alloc(size_t size, size_t alignment = alignof(std::max_align_t)) noexcept {
        std::lock_guard<LockingPolicy> guard(mLock);
        void* p = mAllocator.alloc(size, alignment);
        mListener.onAlloc(p, size, alignment, 0);
        return p;
    }

    void free(void* p, size_t size) noexcept {
        if (p) {
            std::lock_guard<LockingPolicy> guard(mLock);
            mListener.onFree(p, size);
            mAllocator.free(p, size);
        }
    }

    template<typename T, size_t ALIGN = alignof(T), typename... ARGS>
    FJL_NODISCARD T* make(ARGS&& ... args) noexcept {
        void* const p = this->alloc(sizeof(T), ALIGN);
        return p ? new(p) T(std::forward<ARGS>(args)...) : nullptr;
    }

    template<typename T>
    void destroy(T* p, size_t const size) noexcept {
        if (p) {
            static_assert(!std::is_polymorphic<T>::value || std::has_virtual_destructor<T>::value,
                    "Polymorphic types must declare a virtual destructor");
            p->~T();
            this->free((void*)p, size);
        }
    }

    // Visible if T is NOT polymorphic OR if T is final
    template<typename T, std::enable_if_t<!std::is_polymorphic<T>::value || std::is_final<T>::value, int> = 0>
    void destroy(T* p) noexcept {
        if (p) {
            p->~T();
            this->free((void*)p, sizeof(T));
        }
    }

    // -----------------------------------------------------------------------------

    char const* getName() const noexcept { return mArenaName; }

    AllocatorPolicy& getAllocator() noexcept { return mAllocator; }
    AllocatorPolicy const& getAllocator() const noexcept { return mAllocator; }

    TrackingPolicy& getListener() noexcept { return mListener; }
    TrackingPolicy const& getListener() const noexcept { return mListener; }

    AreaPolicy& getArea() noexcept { return mArea; }
    AreaPolicy const& getArea() const noexcept { return mArea; }
    Arena(Arena const& rhs) noexcept = delete;
    Arena& operator=(Arena const& rhs) noexcept = delete;
private:
    char const* mArenaName = nullptr;
    AreaPolicy mArea;
    // note: we should use something like compressed_pair for the members below
    AllocatorPolicy mAllocator;
    LockingPolicy mLock;
    TrackingPolicy mListener;
};

} // namespace detail
} // namespace utils
