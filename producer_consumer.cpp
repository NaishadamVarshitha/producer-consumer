#include <iostream>
#include <thread>
#include <queue>
#include <mutex>
#include <condition_variable>
#include <atomic>
#include <chrono>
#include <vector>
#include <cstdlib>


using namespace std;
using steady = chrono::steady_clock;

class BoundedBuffer {
    queue<int> q;
    size_t capacity;
    mutex m;
    condition_variable not_full, not_empty;
public:
    BoundedBuffer(size_t cap): capacity(cap) {}

    void push(int v) {
        unique_lock<mutex> lk(m);
        not_full.wait(lk, [&]{ return q.size() < capacity; });
        q.push(v);
        lk.unlock();
        not_empty.notify_one();
    }
    int pop() {
        unique_lock<mutex> lk(m);
        not_empty.wait(lk, [&]{ return !q.empty(); });
        int v = q.front(); q.pop();
        lk.unlock();
        not_full.notify_one();
        return v;
    }
      bool empty() {
        unique_lock<mutex> lk(m);
        return q.empty();
    }
};
int main(int argc, char** argv) {
    int num_producers = (argc>1) ? atoi(argv[1]) : 2;
    int num_consumers = (argc>2) ? atoi(argv[2]) : 2;
    int items_per_producer = (argc>3) ? atoi(argv[3]) : 200000;
    int buffer_size = (argc>4) ? atoi(argv[4]) : 1024;

    size_t total_items = num_producers * (size_t)items_per_producer;
    BoundedBuffer buf(buffer_size);
    atomic<size_t> produced(0), consumed(0);

    auto start = steady::now();

    // Producers
    vector<thread> producers;
    for(int p=0; p<num_producers; ++p) {
    producers.emplace_back([&, p](){
        for(int i=0; i<items_per_producer; ++i) {
            buf.push(p);
            ++produced; // original item
        }
        // push sentinel for each consumer
        for(int c=0; c<num_consumers; ++c) {
            buf.push(-1);
        }
    });
}

    // Consumers
    vector<thread> consumers;
    for(int c=0; c<num_consumers; ++c) {
    consumers.emplace_back([&](){
        while(true){
            int v = buf.pop();
            if(v == -1) break;
            ++consumed;  // sentinel: stop consuming
        }
    });
}
    for(auto &t : producers) t.join();
    for(auto &t : consumers) t.join();

    auto end = steady::now();
    double elapsed = chrono::duration_cast<chrono::duration<double>>(end - start).count();

    cout << "Producers: " << num_producers << ", Consumers: " << num_consumers
         << ", Items total: " << total_items << ", Buffer size: " << buffer_size << "\n";
    cout << "Produced: " << produced.load() << ", Consumed: " << consumed.load() << "\n";
    cout << "Elapsed (s): " << elapsed << "\n";
    cout << "Throughput (items/sec): " << (consumed.load() / elapsed) << "\n";
    cout << "Avg time per item (microsec): " << (elapsed * 1e6 / consumed.load()) << "\n";

    return 0;
}
