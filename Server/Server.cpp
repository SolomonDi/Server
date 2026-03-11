#include<iostream>
#include<boost/asio.hpp>
#include<thread>
#include<vector>

class Server;

using tcp = boost::asio::ip::tcp;


class Session : public std::enable_shared_from_this<Session> {
private:

    tcp::socket socket;
    std::string receiveData;
    std::string messageBuffer;
    std::weak_ptr<Server> server;
    static constexpr uint16_t maxSize = 1024;
    char data[maxSize];

public:

    explicit Session(tcp::socket _socket, std::shared_ptr<Server> _server) : socket(std::move(_socket)), server(_server) { std::cout << "Connection is opened\n"; }

    ~Session();

public:

    void start() {
    
        doRead();
    }


    void send(const std::string& message) {

        auto msg = std::make_unique<std::string>(message);
        boost::asio::async_write(socket, boost::asio::buffer(*msg), [this, msg = std::move(msg)](boost::system::error_code ec, std::size_t) {

            if (ec) {

                socket.close();

            }

        });

    }


private:

    void doRead() {

        socket.async_read_some(boost::asio::buffer(data, maxSize), [self = shared_from_this()](boost::system::error_code ec, std::size_t lenght) {

            if (!ec) {

                
                self->messageBuffer.append(self->data, lenght);

                std::size_t pos {};

                while ((pos = self->messageBuffer.find('\n')) != std::string::npos) {

                    std::string line = self->messageBuffer.substr(0, pos);

                    if (!line.empty() && line.back() == '\r')
                        line.pop_back();

                    if (!line.empty()) {

                        self->receiveData = line;

                        std::cout << self->receiveData << std::endl;

                    }
                    self->messageBuffer.erase(0, pos + 1);
                }

                self->doRead();
            }
            else {

                self->socket.close();
            }

        });
    }


    void doWrite(std::size_t length) {

        boost::asio::async_write(socket, boost::asio::buffer(data, length), [self = shared_from_this()](boost::system::error_code ec, std::size_t) {


            if (!ec) {
              
                self->doRead();
            
            }
            else
            {
                self->socket.close();

            }
        });

    }



};



class Server : public std::enable_shared_from_this<Server> {
private:
    
    boost::asio::io_context& io_contex;
    tcp::acceptor acceptor;
    std::vector<std::shared_ptr<Session>> sessions;
    std::mutex sessions_mutex;

public:

    Server(boost::asio::io_context& _contex, uint16_t _port) : io_contex(_contex), acceptor(io_contex, tcp::endpoint(tcp::v4(), _port)) {

        std::cout << "Server is running on port:" << _port << '\n';
        doAccept();
    }


public:

    void deliver(const std::string& message, std::shared_ptr<Session> sender) {

        std::lock_guard<std::mutex> lock(sessions_mutex);
        for (auto& sess: sessions) {

            if (sess != sender)
                sess->send(message);
        }
    }


    void addSession(std::shared_ptr<Session> session) {

        std::lock_guard<std::mutex> lock(sessions_mutex);

        sessions.emplace_back(session);
    }

    void removeSession(std::shared_ptr<Session> session) {

        std::lock_guard<std::mutex> lock(sessions_mutex);
        std::erase_if(sessions, [&](const auto& sess) {

            return sess == session;
        });

    }

private:

    void doAccept() {
    
        acceptor.async_accept([this](boost::system::error_code ec, tcp::socket socket) { if (!ec) {


            auto session = std::make_shared<Session>(std::move(socket), shared_from_this());
            addSession(session);
            session->start();

        }
        else {

            doAccept();
        }
        });
    }
};

Session::~Session() {

    std::cout << "Connection is close\n"; if (auto srv = server.lock()) srv->removeSession(shared_from_this());

}



int main(void) {

    try {

        boost::asio::io_context contex;

        auto server = std::make_shared<Server>(contex, 12345);

        std::cout << "Server is waiting connections\n";

        std::vector<std::thread> threads;

        unsigned int thread_count = std::thread::hardware_concurrency();

        if (thread_count == 0) thread_count = 2;

        for (unsigned int i = 0; i < thread_count; ++i) {

            threads.emplace_back([&contex]() { contex.run(); });
        }

        for (auto& thread : threads)
            thread.join();

    }
    catch (std::exception& ec) {
        std::cout << ec.what() << '\n';
    }

}

