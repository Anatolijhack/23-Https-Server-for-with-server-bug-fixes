#include "Server.h"
#include <iostream>
#include "Logger.h"

Server::Server(boost::asio::io_context& io, unsigned short port, ThreadPool& pool, Router& router)
    : acceptor(io, tcp::endpoint(tcp::v4(), port)),
    pool(pool), router(router),
    ssl_context(boost::asio::ssl::context::tls_server)
{
    ssl_context.set_options(
        boost::asio::ssl::context::default_workarounds |
        boost::asio::ssl::context::no_sslv2 |
        boost::asio::ssl::context::no_sslv3 |
        boost::asio::ssl::context::no_tlsv1 |
        boost::asio::ssl::context::no_tlsv1_1);

    ssl_context.use_certificate_chain_file("D:\\Мои проект\\Http Server for Order\\x64\\Release\\server.crt");
    ssl_context.use_private_key_file("D:\\Мои проект\\Http Server for Order\\x64\\Release\\server.key", boost::asio::ssl::context::pem);

    accept();
}

void Server::accept()
{
    acceptor.async_accept(
        boost::asio::make_strand(acceptor.get_executor()),
        [this](boost::system::error_code ec, tcp::socket socket)
        {
            if (ec == boost::asio::error::operation_aborted) return;   // остановка сервера

            if (!ec)
                std::make_shared<Session>(std::move(socket), pool, router, ssl_context)->start();
            else
                LOG_ERROR("Accept error: " + ec.message());

            accept();
        });
}

void Server::stop()
{
    boost::system::error_code ec;
    acceptor.close(ec);     // висящий async_accept завершится с operation_aborted
}
