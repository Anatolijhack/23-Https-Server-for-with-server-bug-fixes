#include "ThreadPool.h"
#include <atomic>
#include <chrono>
#include <iostream>
#include <mutex>
#include <thread>
#include <vector>
#include <stdexcept>

using namespace std::chrono;
using namespace std::chrono_literals;

static int g_failed = 0;

#define CHECK(cond, msg)                                                   \
    do {                                                                   \
        if (cond) std::cout << "  [PASS] " << msg << "\n";                 \
        else { std::cout << "  [FAIL] " << msg << "  (" #cond ")\n"; ++g_failed; } \
    } while (0)

// Ждёт условие, но не вечно: зависание пула станет FAIL, а не бесконечным ожиданием.
template<typename Pred>
static bool wait_until(Pred p, milliseconds timeout = 5000ms)
{
    const auto end = steady_clock::now() + timeout;
    while (!p())
    {
        if (steady_clock::now() > end) return false;
        std::this_thread::sleep_for(1ms);
    }
    return true;
}

static void submit_blocking(ThreadPool& pool, std::atomic<bool>& gate, std::atomic<int>& started)
{
    while (!pool.try_submit([&] { ++started; while (!gate) std::this_thread::sleep_for(1ms); }))
        std::this_thread::yield();
}

// 1. Ничего не теряется, 1 поток-производитель
static void test_count()
{
    std::cout << "\n[1] 1 000 000 задач, 1 производитель\n";
    ThreadPool pool(4, 1'000'000);
    std::atomic<long> done{ 0 };
    const auto t0 = steady_clock::now();

    for (int i = 0; i < 1'000'000; ++i)
        while (!pool.try_submit([&] { ++done; })) std::this_thread::yield();

    pool.shutdown();
    const auto ms = duration_cast<milliseconds>(steady_clock::now() - t0).count();
    std::cout << "  выполнено " << done << " за " << ms << " мс\n";
    CHECK(done == 1'000'000, "выполнены все задачи");
}

// 2. Несколько производителей одновременно (так и приходят запросы)
static void test_concurrent_producers()
{
    std::cout << "\n[2] 8 производителей ? 50 000 задач\n";
    ThreadPool pool(4, 1024);
    std::atomic<long> done{ 0 }, accepted{ 0 };

    std::vector<std::thread> producers;
    for (int p = 0; p < 8; ++p)
        producers.emplace_back([&] {
        for (int i = 0; i < 50'000; ++i)
        {
            while (!pool.try_submit([&] { ++done; })) std::this_thread::yield();
            ++accepted;
        }
            });
    for (auto& t : producers) t.join();
    pool.shutdown();

    std::cout << "  принято " << accepted << ", выполнено " << done << "\n";
    CHECK(accepted == 400'000 && done == accepted, "принято == выполнено, ничего не потеряно");
}

// 3. Перегрузка: отказ вместо блокировки и роста памяти
static void test_backpressure()
{
    std::cout << "\n[3] Backpressure\n";
    ThreadPool pool(2, 10);
    std::atomic<bool> gate{ false };
    std::atomic<int> started{ 0 }, executed{ 0 };

    for (int i = 0; i < 2; ++i) submit_blocking(pool, gate, started);
    CHECK(wait_until([&] { return started == 2; }), "оба воркера заняты");

    int accepted = 0, rejected = 0;
    const auto t0 = steady_clock::now();
    for (int i = 0; i < 100; ++i)
        pool.try_submit([&] { ++executed; }) ? ++accepted : ++rejected;
    const auto ms = duration_cast<milliseconds>(steady_clock::now() - t0).count();

    std::cout << "  принято " << accepted << ", отклонено " << rejected << ", время " << ms << " мс\n";
    CHECK(rejected > 0, "при переполнении есть отказы");
    CHECK(accepted <= 12, "очередь ограничена (max_pending + воркеры)");
    CHECK(ms < 500, "try_submit не блокирует вызывающий поток");

    gate = true;
    pool.shutdown();
    CHECK(executed == accepted, "все принятые задачи выполнены после освобождения");
}

// 4. Исключение в задаче не убивает воркера
static void test_exceptions()
{
    std::cout << "\n[4] Исключения в задачах\n";
    ThreadPool pool(2, 1000);
    std::atomic<int> ok{ 0 };

    for (int i = 0; i < 100; ++i)
        pool.try_submit([] { throw std::runtime_error("test"); });
    for (int i = 0; i < 100; ++i)
        pool.try_submit([&] { ++ok; });

    CHECK(wait_until([&] { return ok == 100; }), "после 100 исключений пул продолжает работать");
    pool.shutdown();
}

// 5. Приоритеты
static void test_priority()
{
    std::cout << "\n[5] Приоритеты (1 воркер)\n";
    ThreadPool pool(1, 100);
    std::atomic<bool> gate{ false };
    std::atomic<int> started{ 0 };
    std::mutex m;
    std::vector<char> order;

    submit_blocking(pool, gate, started);
    CHECK(wait_until([&] { return started == 1; }), "воркер занят");

    for (int i = 0; i < 5; ++i)
        pool.try_submit([&] { std::lock_guard<std::mutex> l(m); order.push_back('L'); }, 0);
    for (int i = 0; i < 5; ++i)
        pool.try_submit([&] { std::lock_guard<std::mutex> l(m); order.push_back('H'); }, 10);

    gate = true;
    pool.shutdown();

    std::string s(order.begin(), order.end());
    std::cout << "  порядок выполнения: " << s << "\n";
    CHECK(s.size() == 10, "выполнены все 10 задач");
    CHECK(s.substr(0, 5) == "HHHHH", "высокий приоритет выполнился раньше низкого");
}

// 6. Долгий запрос не блокирует остальные
static void test_slow_task_isolation()
{
    std::cout << "\n[6] Долгая задача не блокирует остальные (4 воркера)\n";
    ThreadPool pool(4, 10'000);
    std::atomic<bool> long_done{ false };
    std::atomic<int> quick{ 0 };

    pool.try_submit([&] { std::this_thread::sleep_for(800ms); long_done = true; });
    const auto t0 = steady_clock::now();
    for (int i = 0; i < 2000; ++i)
        pool.try_submit([&] { std::this_thread::sleep_for(100us); ++quick; });

    const bool ok = wait_until([&] { return quick == 2000; }, 3000ms);
    const auto ms = duration_cast<milliseconds>(steady_clock::now() - t0).count();
    std::cout << "  быстрые задачи завершены за " << ms << " мс, долгая всё ещё идёт: "
        << (long_done ? "нет" : "да") << "\n";
    CHECK(ok, "все быстрые задачи выполнены");
    CHECK(!long_done && ms < 700, "быстрые не ждали долгую");
    pool.shutdown();
}

// 7. Shutdown дорабатывает очередь и отказывает новым
static void test_shutdown()
{
    std::cout << "\n[7] Shutdown\n";
    ThreadPool pool(4, 10'000);
    std::atomic<int> done{ 0 };
    int accepted = 0;

    for (int i = 0; i < 1000; ++i)
        if (pool.try_submit([&] { std::this_thread::sleep_for(200us); ++done; })) ++accepted;

    const auto t0 = steady_clock::now();
    pool.shutdown();
    const auto ms = duration_cast<milliseconds>(steady_clock::now() - t0).count();

    std::cout << "  принято " << accepted << ", выполнено " << done << ", shutdown " << ms << " мс\n";
    CHECK(done == accepted, "shutdown дорабатывает принятые задачи");
    CHECK(!pool.try_submit([] {}), "после shutdown новые задачи отклоняются");
    pool.shutdown();
    CHECK(true, "повторный shutdown не виснет и не падает");
}

// 8. submit с future
static void test_future()
{
    std::cout << "\n[8] submit() с future\n";
    ThreadPool pool(2, 100);

    auto f = pool.submit(0, [](int a, int b) { return a + b; }, 40, 2);
    CHECK(f.wait_for(2s) == std::future_status::ready && f.get() == 42, "значение возвращается через future");

    auto g = pool.submit(0, []() -> int { throw std::runtime_error("boom"); });
    bool caught = false;
    try { g.get(); }
    catch (const std::runtime_error&) { caught = true; }
    CHECK(caught, "исключение приходит через future");
    pool.shutdown();
}

// 9. Создание и уничтожение без задач, и с задачами на лету
static void test_lifecycle()
{
    std::cout << "\n[9] Создание/уничтожение 200 раз\n";
    std::atomic<long> done{ 0 };
    long accepted = 0;
    for (int r = 0; r < 200; ++r)
    {
        ThreadPool pool(4, 1000);
        for (int i = 0; i < 50; ++i)
            if (pool.try_submit([&] { ++done; })) ++accepted;
    }   // деструктор = shutdown
    CHECK(done == accepted, "деструктор не теряет задачи и не виснет");
}

int RunThreadPoolTests()
{
    const auto t0 = steady_clock::now();
    test_count();
    test_concurrent_producers();
    test_backpressure();
    test_exceptions();
    test_priority();
    test_slow_task_isolation();
    test_shutdown();
    test_future();
    test_lifecycle();

    const auto s = duration_cast<seconds>(steady_clock::now() - t0).count();
    std::cout << "\n======== " << (g_failed == 0 ? "ВСЕ ТЕСТЫ ПРОЙДЕНЫ" : "ЕСТЬ ОШИБКИ")
        << " (провалено: " << g_failed << ", время: " << s << " с) ========\n";
    return g_failed == 0 ? 0 : 1;
}