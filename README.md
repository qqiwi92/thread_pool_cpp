# thread_pool_cpp

Простой пул потоков на C++17 (`std::thread`, `std::mutex`, `std::condition_variable`).

Что умеет `th_pool_t`:
- `submit(f)` - добавить задачу в очередь
- `expand(n)` - увеличить число рабочих потоков до `n` (но не больше `max_threads_`)
- `stop_now()` - очистить очередь и остановить пул
- `size()` - текущее количество потоков

## Сборка и запуск

```bash
make
make run
```
