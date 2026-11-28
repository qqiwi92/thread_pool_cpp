#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <iostream>
#include <mutex>
#include <queue>
#include <thread>
#include <vector>




using f_t = std::function<void(void)>;

struct thread_t {
  std::thread th_;
  std::queue<f_t> local_task_queue_;
};

struct th_pool_t {

  explicit th_pool_t(unsigned int k, unsigned int max_k = 0,
                     unsigned int batch_size = 10);
  ~th_pool_t();
  void submit(f_t f);
  void stop_now();
  void expand(unsigned int new_size);
  size_t size();

private:
  void execute();
  std::queue<f_t> global_task_queue_;
  std::mutex queue_mx_;
  std::condition_variable cd_;
  bool stop_{false};

  unsigned int max_threads_;
  unsigned int batch_size_;
  std::vector<std::thread> ths_;
};

th_pool_t::th_pool_t(unsigned int k, unsigned int max_k,
                     unsigned int batch_size)
    : max_threads_(max_k < k ? k * 2 : max_k), batch_size_(batch_size) {
  ths_.reserve(max_k);
  auto thf = [this]() { execute(); };
  for (; k; --k) {
    ths_.emplace_back(thf);
  }
}

th_pool_t::~th_pool_t() {
  {
    std::lock_guard lck(queue_mx_);
    stop_ = true;
  }
  cd_.notify_all();
  for (auto &&th : ths_) {
    if (th.joinable()) {
      th.join();
    }
  }
}

void th_pool_t::submit(f_t f) {
  {
    std::lock_guard lck(queue_mx_);
    if (stop_) {
      return;
    }
    global_task_queue_.push(std::move(f));
  }
  cd_.notify_one();
}

void th_pool_t::stop_now() {
  {
    std::lock_guard lck(queue_mx_);
    stop_ = true;
    std::queue<f_t> empty;
    std::swap(global_task_queue_, empty);
  }
  cd_.notify_all();
}

void th_pool_t::expand(unsigned int new_size) {
  std::lock_guard lck(queue_mx_);
  if (stop_ || new_size <= ths_.size()) {
    return;
  }

  unsigned int target = std::min(new_size, max_threads_);
  auto thf = [this]() { execute(); };

  while (ths_.size() < target) {
    ths_.emplace_back(thf);
  }
}

size_t th_pool_t::size() {
  std::lock_guard lck(queue_mx_);
  return ths_.size();
}

void th_pool_t::execute() {
  std::unique_lock lck(queue_mx_);
  do {
    auto proceed = [&]() { return !global_task_queue_.empty() || stop_; };
    cd_.wait(lck, proceed);
    if (global_task_queue_.empty()) {
      continue;
    }
    auto task = std::move(global_task_queue_.front());
    global_task_queue_.pop();
    lck.unlock();
    try {
      task();
    } catch (...) {
    }
    lck.lock();
  } while (!stop_ || !global_task_queue_.empty());
}

std::mutex io_mx{};

int main() {
  struct task_t {
    void operator()() {
      static std::atomic<int> a{0};
      int val = a.fetch_add(1);
      std::this_thread::sleep_for(std::chrono::milliseconds(20));
      std::string s = "hii " + std::to_string(val) + "\n";
      std::lock_guard<std::mutex> mx{io_mx};
      std::cout << s;
    }
  } run_td;

  th_pool_t pool(2, 6);
  std::cout << "initial threads: " << pool.size() << "\n";

  pool.expand(10);
  std::cout << "expanded threads: " << pool.size() << "\n";

  for (size_t i = 0; i < 100; i++) {
    pool.submit(run_td);
  }

  std::this_thread::sleep_for(std::chrono::milliseconds(100));

  std::cout << "stopping pool without finishing\n";
  pool.stop_now();
}
