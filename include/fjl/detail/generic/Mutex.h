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

#ifndef FJL_GENERIC_MUTEX_H
#define FJL_GENERIC_MUTEX_H

#include <mutex>

namespace utils {
namespace detail {
namespace generic {

using Mutex = std::mutex;

} // namespace generic

using Mutex = generic::Mutex;

} // namespace detail
} // namespace utils

#endif // FJL_GENERIC_MUTEX_H
