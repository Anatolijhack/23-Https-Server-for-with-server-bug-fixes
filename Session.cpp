#include "Session.h"
#include <algorithm>
#include <cctype>
#include <chrono>
#include <sstream>
#include <string>
#include "Logger.h"

using namespace std::chrono_literals;

namespace
{
    constexpr std::size_t MAX_HEADERS = 100;

    std::string to_lower(std::string v)
    {
        std::transform(v.begin(), v.end(), v.begin(),
            [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
        return v;
    }

    std::string trim(const std::string& s)
    {
        const auto b = s.find_first_not_of(" \t");
        if (b == std::string::npos) return "";
        const auto e = s.find_last_not_of(" \t");
        return s.substr(b, e - b + 1);
    }
}

Session::Session(tcp::socket sock, ThreadPool& pool, Router& router, boost::asio::ssl::context& ssl_context)
    : socket(std::move(sock), ssl_context),
    idle_timer(socket.get_executor()),
    pool(pool), router(router) {}

// ---------- жизненный цикл и таймеры ----------

void Session::arm_timer(std::chrono::seconds t)
{
    const auto gen = ++idle_gen;
    idle_timer.expires_after(t);
    idle_timer.async_wait(
        [this, self = shared_from_this(), gen](boost::system::error_code ec)
        {
            if (ec || gen != idle_gen) return;
            LOG_WARNING("Session timeout");
            force_close();
        });
}

void Session::force_close()
{
    shutting_down = true;
    ++idle_gen;
    idle_timer.cancel();
    boost::system::error_code ec;
    socket.next_layer().close(ec);       // обрывает все висящие операции
}

void Session::start()
{
    auto self = shared_from_this();
    arm_timer(10s);                      // медленный TLS-клиент

    socket.async_handshake(boost::asio::ssl::stream_base::server,
        [this, self](boost::system::error_code ec)
        {
            if (ec)
            {
                LOG_WARNING("TLS handshake failed: " + ec.message());
                force_close();
                return;
            }
            do_read();
        });
}

void Session::do_shutdown()
{
    if (shutting_down) return;
    shutting_down = true;
    auto self = shared_from_this();
    arm_timer(5s);                       // клиент может не ответить close_notify

    socket.async_shutdown(
        [this, self](boost::system::error_code ec)
        {
            if (ec && ec != boost::asio::error::eof && ec != boost::asio::error::operation_aborted)
                LOG_WARNING("TLS shutdown warning: " + ec.message());

            ++idle_gen;
            idle_timer.cancel();
            boost::system::error_code close_ec;
            socket.next_layer().close(close_ec);
        });
}

// Ошибка протокола: ответить и закрыть соединение (иначе цикл 400/413 при keep-alive)
void Session::fail(const std::string& body, const std::string& status)
{
    keep_alive = false;
    buffer.clear();
    send_response_safe(body, "text/plain", status);
}

// ---------- чтение и разбор ----------

void Session::do_read()
{
    auto self = shared_from_this();
    if (shutting_down) return;

    // Сначала разбираем то, что уже накопилось (pipelining)
    if (!buffer.empty())
    {
        if (buffer.size() > MAX_REQUEST_SIZE)
        {
            fail("Request too large", "413 Payload Too Large");
            return;
        }

        ParseResult result = parse();
        if (result == ParseResult::Complete)
        {
            process_request();
            reset_parser();
            return;
        }
        if (result == ParseResult::Error) return;
    }

    // 60 с простоя между запросами; как только пошли байты запроса,
    // 30 с на ВЕСЬ запрос (таймер внутри запроса не продлевается: защита от slowloris)
    if (!request_in_progress)
    {
        if (buffer.empty()) arm_timer(60s);
        else { request_in_progress = true; arm_timer(30s); }
    }

    socket.async_read_some(
        boost::asio::buffer(temp),
        [this, self](boost::system::error_code ec, std::size_t length)
        {
            if (ec)
            {
                if (ec != boost::asio::error::eof && ec != boost::asio::error::operation_aborted)
                    LOG_WARNING("Read error: " + ec.message());
                force_close();
                return;
            }

            if (!request_in_progress)
            {
                request_in_progress = true;
                arm_timer(30s);
            }

            buffer.append(temp.data(), length);

            if (buffer.size() > MAX_REQUEST_SIZE)
            {
                fail("Request too large", "413 Payload Too Large");
                return;
            }

            ParseResult result = parse();
            if (result == ParseResult::Complete)
            {
                process_request();
                reset_parser();
                return;
            }
            if (result == ParseResult::Error) return;

            do_read();   // Incomplete
        });
}

void Session::reset_parser()
{
    state = ParseState::RequestLine;
    method.clear();
    path.clear();
    version.clear();
    headers.clear();
    content_length = 0;
    body.clear();
    request_in_progress = false;
}

Session::ParseResult Session::parse()
{
    while (true)
    {
        if (state == ParseState::RequestLine)
        {
            auto pos = buffer.find("\r\n");
            if (pos == std::string::npos)
                return ParseResult::Incomplete;

            std::string line = buffer.substr(0, pos);
            buffer.erase(0, pos + 2);

            std::istringstream rl(line);
            std::string extra;
            if (!(rl >> method >> path >> version) || (rl >> extra) ||
                (version != "HTTP/1.1" && version != "HTTP/1.0"))
            {
                fail("Bad Request", "400 Bad Request");
                return ParseResult::Error;
            }

            state = ParseState::Header;
        }
        else if (state == ParseState::Header)
        {
            auto pos = buffer.find("\r\n");
            if (pos == std::string::npos)
                return ParseResult::Incomplete;

            std::string line = buffer.substr(0, pos);
            buffer.erase(0, pos + 2);

            if (line.empty())   // конец заголовков
            {
                // HTTP/1.0 по умолчанию закрывает соединение, 1.1 держит
                keep_alive = (version == "HTTP/1.1");
                auto conn = headers.find("connection");
                if (conn != headers.end())
                {
                    const std::string v = to_lower(conn->second);
                    if (v == "close") keep_alive = false;
                    else if (v == "keep-alive") keep_alive = true;
                }

                // chunked не поддерживаем: иначе тело разберётся как следующий запрос (smuggling)
                if (headers.count("transfer-encoding"))
                {
                    fail("Not Implemented", "501 Not Implemented");
                    return ParseResult::Error;
                }

                auto it = headers.find("content-length");
                if (it != headers.end())
                {
                    const std::string& cl = it->second;
                    if (cl.empty() || cl.size() > 10 ||
                        !std::all_of(cl.begin(), cl.end(),
                            [](unsigned char c) { return std::isdigit(c) != 0; }))
                    {
                        fail("Bad Request", "400 Bad Request");
                        return ParseResult::Error;
                    }

                    const unsigned long long value = std::stoull(cl);   // до 10 цифр, не бросает
                    if (value > MAX_REQUEST_SIZE)
                    {
                        fail("Payload Too Large", "413 Payload Too Large");
                        return ParseResult::Error;
                    }
                    content_length = static_cast<std::size_t>(value);
                }

                if (content_length > 0)
                    state = ParseState::Body;
                else
                    return ParseResult::Complete;
            }
            else
            {
                auto sep = line.find(':');
                if (sep == std::string::npos || sep == 0 ||
                    line.find_first_of(" \t") < sep)          // пробел в имени заголовка
                {
                    fail("Bad Request", "400 Bad Request");
                    return ParseResult::Error;
                }

                if (headers.size() >= MAX_HEADERS)
                {
                    fail("Too many headers", "431 Request Header Fields Too Large");
                    return ParseResult::Error;
                }

                const std::string key = to_lower(line.substr(0, sep));

                // два Content-Length с разным смыслом = request smuggling
                if (key == "content-length" && headers.count(key))
                {
                    fail("Bad Request", "400 Bad Request");
                    return ParseResult::Error;
                }

                headers[key] = trim(line.substr(sep + 1));
            }
        }
        else if (state == ParseState::Body)
        {
            if (buffer.size() < content_length)
                return ParseResult::Incomplete;

            body = buffer.substr(0, content_length);
            buffer.erase(0, content_length);
            return ParseResult::Complete;
        }
    }
}

// ---------- обработка и ответ ----------

void Session::process_request()
{
    auto self = shared_from_this();

    // CORS preflight: отвечаем сразу, без пула и авторизации
    if (method == "OPTIONS")
    {
        send_response_safe("", "text/plain", "204 No Content");
        return;
    }

    LOG_INFO(method + " " + path.substr(0, path.find('?')));   // без тела и query (там токены)

    Request req{ method, path, body, {}, headers };
    arm_timer(60s);

    const bool accepted = pool.try_submit([this, self, req]() mutable
        {
            Response res{ "Internal Server Error", "text/plain", "500 Internal Server Error" };
            try
            {
                res = router.route(req);
            }
            catch (const std::exception& e)
            {
                LOG_ERROR(std::string("Handler exception: ") + e.what());
            }
            catch (...)
            {
                LOG_ERROR("Handler unknown exception");
            }

            send_response_safe(res.body, res.content_type, res.status);
        });

    if (!accepted)
        fail("Service Unavailable", "503 Service Unavailable");   // перегрузка или остановка
}

void Session::send_response(const std::string& body,
    const std::string& type,
    const std::string& status)
{
    if (shutting_down) return;

    auto response = std::make_shared<std::string>(
        "HTTP/1.1 " + status + "\r\n" +
        "Content-Length: " + std::to_string(body.size()) + "\r\n" +
        "Content-Type: " + type + "\r\n" +
        "Connection: " + std::string(keep_alive ? "keep-alive" : "close") + "\r\n" +
        "Access-Control-Allow-Origin: *\r\n" +
        "Access-Control-Allow-Methods: GET, POST, PUT, DELETE, OPTIONS\r\n" +
        "Access-Control-Allow-Headers: Content-Type, Authorization\r\n" +
        "Access-Control-Max-Age: 600\r\n" +
        "\r\n" +
        body
    );

    write_queue.push_back(response);
    if (!writing)
        do_write();
}

void Session::send_response_safe(const std::string& body,
    const std::string& type,
    const std::string& status)
{
    auto self = shared_from_this();
    boost::asio::post(socket.get_executor(),
        [this, self, body, type, status]()
        {
            send_response(body, type, status);
        });
}

void Session::do_write()
{
    if (write_queue.empty())
    {
        writing = false;
        if (shutting_down) return;
        if (!keep_alive) { do_shutdown(); return; }
        do_read();
        return;
    }

    writing = true;
    auto self = shared_from_this();
    auto response = write_queue.front();

    arm_timer(30s);   // медленный получатель не держит сессию вечно

    boost::asio::async_write(socket,
        boost::asio::buffer(*response),
        [this, self, response](boost::system::error_code ec, std::size_t)
        {
            if (ec)
            {
                if (ec != boost::asio::error::operation_aborted)
                    LOG_ERROR("Write error: " + ec.message());
                writing = false;
                write_queue.clear();
                force_close();
                return;
            }

            write_queue.pop_front();
            do_write();
        });
}