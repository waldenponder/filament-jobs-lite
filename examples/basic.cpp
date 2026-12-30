#include <utils/JobSystem.h>

#include <iostream>
#include <numeric>
#include <vector>

int main() {
    utils::JobSystem js;
    js.adopt();

    std::vector<int> values(1000);
    auto* job = utils::jobs::parallel_for(js, nullptr, 0u, uint32_t(values.size()),
            [&values](uint32_t first, uint32_t count) {
                for (uint32_t i = first; i < first + count; ++i) {
                    values[i] = int(i + 1);
                }
            });
    if (!job) {
        return 1;
    }
    js.runAndWait(job);
    js.emancipate();

    const auto sum = std::accumulate(values.begin(), values.end(), 0);
    std::cout << "sum = " << sum << '\n';
    return sum == 500500 ? 0 : 1;
}
