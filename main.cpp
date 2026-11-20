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

struct th_pool_t {
  using f_t = std::function< void(void) >;

  explicit th_pool_t(unsigned int k, unsigned int max_k = 0);
  ~th_pool_t();
  void submit(f_t f);
  void stop_now();
  void expand(unsigned int new_size);
  size_t size();

private:
  void execute();
  std::queue< f_t > tasks_;
  std::mutex mx_;
  std::condition_variable cd_;
  bool stop_{false};

  unsigned int max_threads_;
  std::vector< std::thread > ths_;
};

th_pool_t::th_pool_t(unsigned int k, unsigned int max_k):
  max_threads_(max_k < k ? k * 2 : max_k)
{
  auto thf = [this]()
  {
    execute();
  };
  for (; k; --k) {
    ths_.emplace_back(thf);
  }
}

th_pool_t::~th_pool_t()
{
  {
    std::lock_guard lck(mx_);
    stop_ = true;
  }
  cd_.notify_all();
  for (auto && th : ths_) {
    if (th.joinable()) {
      th.join();
    }
  }
}

void th_pool_t::submit(f_t f)
{
  {
    std::lock_guard lck(mx_);
    if (stop_) {
      return;
    }
    tasks_.push(std::move(f));
  }
  cd_.notify_one();
}

void th_pool_t::stop_now()
{
  {
    std::lock_guard lck(mx_);
    stop_ = true;
    std::queue< f_t > empty;
    std::swap(tasks_, empty);
  }
  cd_.notify_all();
}

void th_pool_t::expand(unsigned int new_size)
{
  std::lock_guard lck(mx_);
  if (stop_ || new_size <= ths_.size()) {
    return;
  }

  unsigned int target = std::min(new_size, max_threads_);
  auto thf = [this]()
  {
    execute();
  };

  while (ths_.size() < target) {
    ths_.emplace_back(thf);
  }
}

size_t th_pool_t::size()
{
  std::lock_guard lck(mx_);
  return ths_.size();
}

void th_pool_t::execute()
{
  std::unique_lock lck(mx_);
  do {
    auto proceed = [&]()
    {
      return !tasks_.empty() || stop_;
    };
    cd_.wait(lck, proceed);
    if (tasks_.empty()) {
      continue;
    }
    auto task = std::move(tasks_.front());
    tasks_.pop();
    lck.unlock();
    try {
      task();
    } catch (...) {
    }
    lck.lock();
  } while (!stop_ || !tasks_.empty());
}

std::mutex io_mx{};

int main()
{
  struct task_t {
    void operator()()
    {
      static std::atomic< int > a{0};
      int val = a.fetch_add(1);
      std::this_thread::sleep_for(std::chrono::milliseconds(20));
      std::string s = "hii " + std::to_string(val) + "\n";
      std::lock_guard< std::mutex > mx{io_mx};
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
