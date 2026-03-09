#include<iostream>
#include<boost/asio.hpp>
#include<thread>
#include<vector>



using tcp = boost::asio::ip::tcp;


class Session : public std::enable_shared_from_this<Session> {
private:

    tcp::socket socket;
    std::string receiveData;
    std::string messageBuffer;
    static constexpr uint16_t maxSize = 1024;
    char data[maxSize];

public:

    explicit Session(tcp::socket _socket) : socket(std::move(_socket)) { std::cout << "Connection is opened\n"; }

    ~Session() { std::cout << "Connection is close\n"; }

public:

    void start() {
    
        doRead();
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

                self->doWrite(lenght);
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



class Server {
private:
    
    boost::asio::io_context& io_contex;
    tcp::acceptor acceptor;

public:

    Server(boost::asio::io_context& _contex, uint16_t _port) : io_contex(_contex), acceptor(io_contex, tcp::endpoint(tcp::v4(), _port)) {

        std::cout << "Server is running on port:" << _port << '\n';
        doAccept();
    }

private:

    void doAccept() {
    
        acceptor.async_accept([this](boost::system::error_code ec, tcp::socket socket) { if (!ec) {

            std::make_shared<Session>(std::move(socket))->start();
        }
        else {

            doAccept();
        }
        });
    }
};







int main(void)
{

    try {

        boost::asio::io_context contex;

        Server server(contex, 12345);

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


