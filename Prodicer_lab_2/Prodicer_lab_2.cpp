#include <iostream>
#include <thread>
#include <vector>
#include <mutex>
#include <condition_variable>
#include <queue>
#include <chrono>
#include <atomic>
#include <random>
#include <string>
#include <iomanip>
#include <sstream>

using namespace std::chrono;

// ==================== Telemetry Packet ====================
struct TelemetryPacket {
    int sensorId;
    long long timestamp;
    double value;
    bool poisonPill = false;

    TelemetryPacket() = default;
    TelemetryPacket(int id, long long ts, double val)
        : sensorId(id), timestamp(ts), value(val) {}

    static TelemetryPacket makePoisonPill() {
        TelemetryPacket p;
        p.poisonPill = true;
        return p;
    }
};

// ==================== Thread-Safe Bounded Queue ====================
// Custom implementation using mutex + condition_variable (NO ready-made blocking queues)
class ThreadSafeBoundedQueue {
public:
    explicit ThreadSafeBoundedQueue(size_t capacity)
        : m_capacity(capacity), m_blockCount(0) {}

    // Producer pushes a packet. Blocks if the queue is full (NOT a spin-lock!)
    void push(const TelemetryPacket& packet) {
        std::unique_lock<std::mutex> lock(m_mutex);
        if (m_queue.size() >= m_capacity) {
            m_blockCount++;
            // Wait until a consumer frees at least one slot
            m_notFull.wait(lock, [this] {
                return m_queue.size() < m_capacity;
                });
        }
        m_queue.push(packet);
        m_notEmpty.notify_one(); // Wake up one consumer
    }

    // Consumer pops a packet. Blocks if the queue is empty
    bool pop(TelemetryPacket& out) {
        std::unique_lock<std::mutex> lock(m_mutex);
        m_notEmpty.wait(lock, [this] {
            return !m_queue.empty();
            });
        out = m_queue.front();
        m_queue.pop();
        m_notFull.notify_one(); // Wake up one producer
        return true;
    }

    size_t size() const {
        std::lock_guard<std::mutex> lock(m_mutex);
        return m_queue.size();
    }

    long long getBlockCount() const {
        return m_blockCount.load();
    }

private:
    std::queue<TelemetryPacket> m_queue;
    mutable std::mutex m_mutex;
    std::condition_variable m_notFull;
    std::condition_variable m_notEmpty;
    size_t m_capacity;
    std::atomic<long long> m_blockCount; // Block counter (for analytics)
};

// ==================== Producer (TelemetryReceiver) ====================
void producerThread(
    int producerId,
    int totalPackets,         // How many packets this producer generates
    ThreadSafeBoundedQueue& buffer,
    std::atomic<long long>& totalProduced
) {
    std::mt19937 rng(producerId * 1337);
    std::uniform_real_distribution<double> dist(0.0, 100.0);

    for (int i = 0; i < totalPackets; ++i) {
        long long ts = duration_cast<microseconds>(
            steady_clock::now().time_since_epoch()
        ).count();
        TelemetryPacket pkt(producerId, ts, dist(rng));
        buffer.push(pkt);
        totalProduced++;
    }
}

// ==================== Consumer (TelemetryAggregator) ====================
void consumerThread(
    int consumerId,
    int numConsumers,         // Total number of consumers (used for Poison Pill chaining)
    ThreadSafeBoundedQueue& buffer,
    std::atomic<long long>& totalConsumed,
    std::atomic<double>& sumValues
) {
    double localSum = 0.0;
    long long localCount = 0;

    while (true) {
        TelemetryPacket pkt;
        buffer.pop(pkt);

        if (pkt.poisonPill) {
            // Forward the Poison Pill to the next consumer in the chain
            buffer.push(TelemetryPacket::makePoisonPill());
            break;
        }

        // Simulate heavy processing - mathematical computations
        double result = pkt.value;
        for (int i = 0; i < 500; ++i) {
            result = std::sqrt(result + i * 0.001 + 1.0);
        }
        localSum += result;
        localCount++;
    }

    totalConsumed += localCount;
    // Atomic double addition via CAS loop
    double expected = sumValues.load();
    while (!sumValues.compare_exchange_weak(expected, expected + localSum)) {}
}

// ==================== Benchmark Result ====================
struct BenchmarkResult {
    int numProducers;
    int numConsumers;
    int bufferSize;
    long long totalPackets;
    double durationMs;
    double throughput;     // packets/sec
    long long blockCount;  // number of times a producer was blocked
};

// ==================== Run a single benchmark ====================
BenchmarkResult runBenchmark(
    int numProducers,
    int numConsumers,
    int bufferSize,
    long long totalPackets
) {
    ThreadSafeBoundedQueue buffer(bufferSize);
    std::atomic<long long> totalProduced{ 0 };
    std::atomic<long long> totalConsumed{ 0 };
    std::atomic<double> sumValues{ 0.0 };

    int packetsPerProducer = (int)(totalPackets / numProducers);
    // Adjust last producer so the total packet count matches exactly
    int lastProducerPackets = (int)(totalPackets - packetsPerProducer * (numProducers - 1));

    auto start = high_resolution_clock::now();

    // Start consumers first
    std::vector<std::thread> consumers;
    consumers.reserve(numConsumers);
    for (int i = 0; i < numConsumers; ++i) {
        consumers.emplace_back(consumerThread, i, numConsumers,
            std::ref(buffer), std::ref(totalConsumed), std::ref(sumValues));
    }

    // Start producers
    std::vector<std::thread> producers;
    producers.reserve(numProducers);
    for (int i = 0; i < numProducers; ++i) {
        int pkts = (i == numProducers - 1) ? lastProducerPackets : packetsPerProducer;
        producers.emplace_back(producerThread, i, pkts,
            std::ref(buffer), std::ref(totalProduced));
    }

    // Wait for all producers to finish
    for (auto& t : producers) t.join();

    // Send one Poison Pill - consumers forward it down the chain
    buffer.push(TelemetryPacket::makePoisonPill());

    // Wait for all consumers to finish
    for (auto& t : consumers) t.join();

    auto end = high_resolution_clock::now();
    double durationMs = duration_cast<microseconds>(end - start).count() / 1000.0;

    BenchmarkResult res;
    res.numProducers = numProducers;
    res.numConsumers = numConsumers;
    res.bufferSize = bufferSize;
    res.totalPackets = totalConsumed.load();
    res.durationMs = durationMs;
    res.throughput = (totalConsumed.load() / durationMs) * 1000.0;
    res.blockCount = buffer.getBlockCount();
    return res;
}

// ==================== Print helpers ====================
void printTableHeader(const std::string& title) {
    std::cout << "\n" << std::string(75, '=') << "\n";
    std::cout << "  " << title << "\n";
    std::cout << std::string(75, '=') << "\n";
}

void printExperiment1Table(const std::vector<BenchmarkResult>& results) {
    printTableHeader("EXPERIMENT 1: Thread count impact (100 000 packets, buffer=100)");
    std::cout << std::left
        << std::setw(14) << "Producers"
        << std::setw(14) << "Consumers"
        << std::setw(16) << "Time (ms)"
        << std::setw(20) << "Throughput (pkt/s)"
        << std::setw(16) << "Blocks\n";
    std::cout << std::string(75, '-') << "\n";
    for (const auto& r : results) {
        std::cout << std::left
            << std::setw(14) << r.numProducers
            << std::setw(14) << r.numConsumers
            << std::setw(16) << std::fixed << std::setprecision(1) << r.durationMs
            << std::setw(20) << std::fixed << std::setprecision(0) << r.throughput
            << std::setw(16) << r.blockCount << "\n";
    }
}

void printExperiment2Table(const std::vector<BenchmarkResult>& results) {
    printTableHeader("EXPERIMENT 2: Buffer size impact (5 producers / 5 consumers)");
    std::cout << std::left
        << std::setw(16) << "Buffer size"
        << std::setw(16) << "Time (ms)"
        << std::setw(20) << "Throughput (pkt/s)"
        << std::setw(16) << "Blocks\n";
    std::cout << std::string(75, '-') << "\n";
    for (const auto& r : results) {
        std::cout << std::left
            << std::setw(16) << r.bufferSize
            << std::setw(16) << std::fixed << std::setprecision(1) << r.durationMs
            << std::setw(20) << std::fixed << std::setprecision(0) << r.throughput
            << std::setw(16) << r.blockCount << "\n";
    }
}

void printConclusions(
    const std::vector<BenchmarkResult>& exp1,
    const std::vector<BenchmarkResult>& exp2
) {
    printTableHeader("CONCLUSIONS");

    // ---- Experiment 1 analysis ----
    auto best1 = std::max_element(exp1.begin(), exp1.end(),
        [](const BenchmarkResult& a, const BenchmarkResult& b) {
            return a.throughput < b.throughput;
        });
    auto worst1 = std::min_element(exp1.begin(), exp1.end(),
        [](const BenchmarkResult& a, const BenchmarkResult& b) {
            return a.throughput < b.throughput;
        });

    double speedupRatio1 = best1->throughput / worst1->throughput;

    std::cout << "\n[Experiment 1 - Thread count impact]\n";
    std::cout << "  Best config:   " << best1->numProducers << "P / " << best1->numConsumers << "C"
        << "  ->  throughput: " << std::fixed << std::setprecision(0) << best1->throughput
        << " pkt/s,  blocks: " << best1->blockCount << "\n";
    std::cout << "  Worst config:  " << worst1->numProducers << "P / " << worst1->numConsumers << "C"
        << "  ->  throughput: " << std::fixed << std::setprecision(0) << worst1->throughput
        << " pkt/s,  blocks: " << worst1->blockCount << "\n";
    std::cout << "  Speedup (best vs worst): " << std::fixed << std::setprecision(2)
        << speedupRatio1 << "x\n\n";

    // Dynamic analysis based on actual results
    // Check whether more consumers or more producers is better
    const BenchmarkResult* moreConsumers = nullptr;  // 1P/10C
    const BenchmarkResult* moreProducers = nullptr;  // 10P/1C
    for (const auto& r : exp1) {
        if (r.numConsumers > r.numProducers) moreConsumers = &r;
        if (r.numProducers > r.numConsumers) moreProducers = &r;
    }

    std::cout << "  Analysis:\n";
    if (moreConsumers && moreProducers) {
        if (moreConsumers->throughput > moreProducers->throughput) {
            std::cout << "  - More consumers (1P/10C) outperforms more producers (10P/1C).\n"
                << "    This means the consumer side (processing) is the bottleneck.\n"
                << "    Adding more consumers parallelizes the heavy work and reduces\n"
                << "    the time each packet waits in the buffer.\n";
        }
        else {
            std::cout << "  - More producers (10P/1C) outperforms more consumers (1P/10C).\n"
                << "    This means the producer side (data generation) is the bottleneck.\n"
                << "    The single consumer can keep up; adding more producers increases\n"
                << "    the overall data generation rate.\n";
        }
        std::cout << "  - 10P/1C had " << moreProducers->blockCount << " producer blocks vs "
            << moreConsumers->blockCount << " in 1P/10C. "
            << (moreProducers->blockCount > moreConsumers->blockCount
                ? "More blocks confirm producers were starved waiting for the consumer."
                : "Fewer blocks confirm the consumer kept up with all producers.")
            << "\n";
    }

    // ---- Experiment 2 analysis ----
    auto best2 = std::max_element(exp2.begin(), exp2.end(),
        [](const BenchmarkResult& a, const BenchmarkResult& b) {
            return a.throughput < b.throughput;
        });
    auto worst2 = std::min_element(exp2.begin(), exp2.end(),
        [](const BenchmarkResult& a, const BenchmarkResult& b) {
            return a.throughput < b.throughput;
        });

    double speedupRatio2 = best2->throughput / worst2->throughput;

    // Find smallest and largest buffer entries for block comparison
    const BenchmarkResult* smallBuf = &exp2.front();
    const BenchmarkResult* largeBuf = &exp2.back();
    for (const auto& r : exp2) {
        if (r.bufferSize < smallBuf->bufferSize) smallBuf = &r;
        if (r.bufferSize > largeBuf->bufferSize) largeBuf = &r;
    }

    std::cout << "\n[Experiment 2 - Buffer size impact]\n";
    std::cout << "  Best buffer size:   " << best2->bufferSize
        << "  ->  throughput: " << std::fixed << std::setprecision(0) << best2->throughput
        << " pkt/s,  blocks: " << best2->blockCount << "\n";
    std::cout << "  Worst buffer size:  " << worst2->bufferSize
        << "  ->  throughput: " << std::fixed << std::setprecision(0) << worst2->throughput
        << " pkt/s,  blocks: " << worst2->blockCount << "\n";
    std::cout << "  Speedup (best vs worst): " << std::fixed << std::setprecision(2)
        << speedupRatio2 << "x\n\n";

    std::cout << "  Analysis:\n";
    std::cout << "  - Buffer size " << smallBuf->bufferSize << " caused "
        << smallBuf->blockCount << " producer blocks vs "
        << largeBuf->blockCount << " blocks at size " << largeBuf->bufferSize << ".\n";

    if (smallBuf->blockCount > largeBuf->blockCount) {
        std::cout << "    A tiny buffer forces producers to block after nearly every packet,\n"
            << "    creating constant synchronization overhead and reducing throughput.\n";
    }

    // Check if there is a sweet spot (best is not the largest buffer)
    if (best2->bufferSize < largeBuf->bufferSize) {
        std::cout << "  - Optimal buffer size is " << best2->bufferSize
            << ", not the largest (" << largeBuf->bufferSize << ").\n"
            << "    Beyond the optimal size, throughput plateaus or slightly drops\n"
            << "    due to increased memory pressure and cache misses.\n";
    }
    else {
        std::cout << "  - Throughput kept improving with larger buffers, suggesting\n"
            << "    producers are bursty and benefit from more room to fill ahead.\n";
    }

    std::cout << "\n" << std::string(75, '=') << "\n";
}

// ==================== Main ====================
int main() {
    const long long TOTAL_PACKETS = 100000;

    std::cout << "Producer-Consumer: IoT Telemetry Simulation\n";
    std::cout << "Total packets: " << TOTAL_PACKETS << "\n";
    std::cout << "Running experiments...\n";

    // ----- Experiment 1: different thread configs, buffer=100 -----
    std::vector<std::pair<int, int>> exp1Configs = {
        {1, 10},
        {5, 5},
        {10, 1}
    };
    std::vector<BenchmarkResult> exp1Results;
    for (auto& [p, c] : exp1Configs) {
        std::cout << "  Test: " << p << "P / " << c << "C ..." << std::flush;
        auto res = runBenchmark(p, c, 100, TOTAL_PACKETS);
        exp1Results.push_back(res);
        std::cout << " " << std::fixed << std::setprecision(1) << res.durationMs << " ms\n";
    }

    // ----- Experiment 2: 5P/5C, different buffer sizes -----
    std::vector<int> bufferSizes = { 1, 10, 100, 1000 };
    std::vector<BenchmarkResult> exp2Results;
    for (int bs : bufferSizes) {
        std::cout << "  Test: 5P/5C, buffer=" << bs << " ..." << std::flush;
        auto res = runBenchmark(5, 5, bs, TOTAL_PACKETS);
        exp2Results.push_back(res);
        std::cout << " " << std::fixed << std::setprecision(1) << res.durationMs << " ms\n";
    }

    // ----- Print result tables -----
    printExperiment1Table(exp1Results);
    printExperiment2Table(exp2Results);
    printConclusions(exp1Results, exp2Results);

    return 0;
}