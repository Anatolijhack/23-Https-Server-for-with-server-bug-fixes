#pragma once
#include <thread>
#include <functional>
#include <condition_variable>
#include <mutex>
#include <queue>
#include <future>
#include <memory>
#include "Logger.h"
struct Task
{
    int priority = 0;
    int order = 0;
    std::function<void()> f;
    bool operator < (const Task& other) const
    {
        if (priority == other.priority)
        {
            return order > other.order;
        }
        return priority < other.priority;
    }
};
class WorkQueue
{
public:
    using Task = std::function<void()>;

    void push(Task t, int priority)
    {
        std::lock_guard<std::mutex> lk(mtx_);
        (priority > 3 ? high_ : priority > 0 ? medium_ : low_).push_back(std::move(t));
    }

    bool try_pop(Task& out)                       // не блокируется
    {
        std::lock_guard<std::mutex> lk(mtx_);
        if (!high_.empty() && burst_ < 5) { take(high_, out, true);  ++burst_; }
        else if (!medium_.empty()) { take(medium_, out, true);  burst_ = 0; }
        else if (!low_.empty()) { take(low_, out, true);     burst_ = 0; }
        else if (!high_.empty()) { take(high_, out, true);    burst_ = 0; }
        else return false;
        return true;
    }

    bool try_steal(Task& out)                     // берём с хвоста
    {
        std::lock_guard<std::mutex> lk(mtx_);
        if (!high_.empty())        take(high_, out, false);
        else if (!medium_.empty()) take(medium_, out, false);
        else if (!low_.empty())    take(low_, out, false);
        else return false;
        return true;
    }

private:
    static void take(std::deque<Task>& q, Task& out, bool front)
    {
        if (front) { out = std::move(q.front()); q.pop_front(); }
        else { out = std::move(q.back());  q.pop_back(); }
    }

    std::mutex mtx_;
    std::deque<Task> high_, medium_, low_;
    int burst_ = 0;
};

class ThreadPool
{
public:
    using Task = std::function<void()>;

    explicit ThreadPool(std::size_t n, std::size_t max_pending = 256)
        : max_pending_(max_pending)
    {
        for (std::size_t i = 0; i < n; ++i) queues_.push_back(std::make_unique<WorkQueue>());
        for (std::size_t i = 0; i < n; ++i) threads_.emplace_back([this, i] { run(i); });
    }
    ~ThreadPool() { shutdown(); }

    bool try_submit(Task task, int priority = 0)
    {
        if (stop_.load()) return false;
        if (pending_.fetch_add(1) >= static_cast<std::int64_t>(max_pending_))
        {
            pending_.fetch_sub(1);
            return false;                          // перегрузка: 503
        }

        static std::atomic<std::size_t> rr{ 0 };
        auto& q = local_id_ >= 0 ? *queues_[local_id_]                     // из воркера: в свою
            : *queues_[rr.fetch_add(1) % queues_.size()];  // из сети: по кругу
        q.push(std::move(task), priority);
        queued_.fetch_add(1);

        { std::lock_guard<std::mutex> lk(cv_mtx_); }    // без потери пробуждения
        cv_.notify_one();
        return true;
    }

    template<typename F, typename... Args>
    auto submit(int priority, F&& f, Args&&... args) -> std::future<std::invoke_result_t<F, Args...>>
    {
        using R = std::invoke_result_t<F, Args...>;
        auto task = std::make_shared<std::packaged_task<R()>>(
            [f = std::forward<F>(f), tup = std::make_tuple(std::forward<Args>(args)...)]() mutable
            { return std::apply(std::move(f), std::move(tup)); });
        auto fut = task->get_future();
        if (!try_submit([task] { (*task)(); }, priority))
            throw std::runtime_error("ThreadPool stopped or queue full");
        return fut;
    }

    void wait()                                    // вернулся: все принятые задачи выполнены
    {
        std::unique_lock<std::mutex> lk(done_mtx_);
        done_cv_.wait(lk, [this] { return pending_.load() == 0; });
    }

    void shutdown()
    {
        if (stop_.exchange(true)) return;
        { std::lock_guard<std::mutex> lk(cv_mtx_); }
        cv_.notify_all();
        for (auto& t : threads_) if (t.joinable()) t.join();
    }

private:
    void run(std::size_t id)
    {
        local_id_ = static_cast<int>(id);
        for (;;)
        {
            Task task;
            bool got = queues_[id]->try_pop(task);
            for (std::size_t i = 1; !got && i < queues_.size(); ++i)          // обходим всех соседей
                got = queues_[(id + i) % queues_.size()]->try_steal(task);

            if (got)
            {
                queued_.fetch_sub(1);
                try { task(); }
                catch (const std::exception& e) { LOG_ERROR(std::string("Task exception: ") + e.what()); }
                catch (...) { LOG_ERROR("Task: unknown exception"); }

                if (pending_.fetch_sub(1) == 1)
                {
                    { std::lock_guard<std::mutex> lk(done_mtx_); }
                    done_cv_.notify_all();
                }
                continue;
            }

            std::unique_lock<std::mutex> lk(cv_mtx_);
            cv_.wait(lk, [this] { return stop_.load() || queued_.load() > 0; });
            if (stop_.load() && queued_.load() == 0) return;
        }
    }

    std::vector<std::thread> threads_;
    std::vector<std::unique_ptr<WorkQueue>> queues_;
    inline static thread_local int local_id_ = -1;

    std::atomic<std::int64_t> pending_{ 0 };   // принято и не завершено (для лимита и wait)
    std::atomic<std::int64_t> queued_{ 0 };    // ждёт в очереди (для сна воркеров)
    std::size_t max_pending_;
    std::atomic<bool> stop_{ false };
    std::mutex cv_mtx_, done_mtx_;
    std::condition_variable cv_, done_cv_;
};