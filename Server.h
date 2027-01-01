#pragma once
#include "Session.h"
#include <boost/asio/ssl.hpp>

class Server
{
private:
	tcp::acceptor acceptor;
	ThreadPool& pool;
	Router& router;
	boost::asio::ssl::context ssl_context;
public:
	void stop();
	Server(boost::asio::io_context& io, unsigned short port, ThreadPool& pool, Router& router);
	
	void accept();
};