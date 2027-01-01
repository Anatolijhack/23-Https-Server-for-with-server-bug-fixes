#include "Server.h"
#include <iostream>
#include "ProductController.h"
#include "ConnectionPool.h"
#include "Logger.h"
#include "Config.h"
#include "AuthController.h"
#include "PaymentController.h"
#include "CartController.h"
#include "SessionStore.h"
#include "OrderCleaner.h"
#include "SessionRepository.h"
#include "SessionCleaner.h"

using json = nlohmann::json;

int main()
{
    
    Logger::instance().init("server.log");
    LOG_INFO("Server starting...");
    Config config = Config::load("config.json");

    Router router;
    ConnectionPool db_pool(
        config.database.pool_size,
        config.database.to_connection_string()
    );
    SessionRepository session_repository(db_pool, std::chrono::minutes(30), std::chrono::hours(12));

    ProductController product_controller(db_pool, session_repository);

    PaymentController payment_controller(
        db_pool, session_repository,
        config.liqpay.public_key,
        config.liqpay.private_key,
        config.liqpay.result_url,
        config.liqpay.server_url
    );
    payment_controller.register_routes(router);

    AuthController auth_controller(db_pool, session_repository);
    auth_controller.register_routes(router);

    product_controller.register_routes(router);

    CartController cart_controller(db_pool, session_repository);   // исправлено
    cart_controller.register_routes(router);

    OrderRepository cleaner_repo(db_pool);
    OrderCleaner cleaner(cleaner_repo, 30);
    SessionCleaner session_cleaner(session_repository);

    router.add("GET", "/", [](const Request& req)
        {
            return Response{
                "<html><body><h1>Автозапчасти</h1></body></html>",
                "text/html"
            };
        });

    router.add("POST", "/order", [](const Request& req)
        {
            json request_json;

            try
            {
                request_json = json::parse(req.body);
            }
            catch (...)
            {
                return Response{
                    R"({"error":"Invalid JSON"})",
                    "application/json",
                    "400 Bad Request"
                };
            }

            json response = {
                {"status", "created"},
                {"data", request_json}
            };

            return Response{
                response.dump(),
                "application/json"
            };
        });
    ThreadPool pool(4);

    try
    {
        boost::asio::io_context io;   // объявлен раньше pool, значит разрушится позже него
        ThreadPool pool(4);
        Server server(io, 8080, pool, router);

        boost::asio::signal_set signals(io, SIGINT, SIGTERM, SIGBREAK);
        signals.async_wait([&io](const boost::system::error_code& ec, int sig)
            {
                if (ec) return;
                LOG_INFO("Signal " + std::to_string(sig) + ", stopping...");
                io.stop();
            });

        std::cout << "Server started on port 8080\n";
        io.run();
        LOG_INFO("Server stopped");
    }
    catch (const std::exception& e)
    {
        LOG_ERROR(std::string("Error: ") + e.what());
        return 1;
    }

    return 0;
    //constexpr long N = 1'000'000;

    //ThreadPool pool(4, N);
    //std::atomic<long> done{ 0 };

    //std::cout << "Старт: отправляю " << N << " задач...\n";
    //const auto t0 = std::chrono::steady_clock::now();

    //for (long i = 0; i < N; ++i)
    //{
    //    while (!pool.try_submit([&] { done.fetch_add(1); }))
    //        std::this_thread::yield();

    //    if ((i + 1) % 100'000 == 0)
    //        std::cout << "  отправлено " << (i + 1) << ", выполнено " << done.load() << "\n";
    //}

    //std::cout << "Все задачи отправлены, жду завершения (shutdown)...\n";
    //pool.shutdown();

    //const auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
    //    std::chrono::steady_clock::now() - t0).count();

    //std::cout << "Готово за " << ms << " мс, выполнено " << done.load() << " из " << N << "\n";
    //std::cout << (done == N ? "РЕЗУЛЬТАТ: OK\n" : "РЕЗУЛЬТАТ: ОШИБКА, задачи потеряны\n");
}