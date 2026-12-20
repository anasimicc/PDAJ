#include <asio.hpp>

#include <atomic>
#include <cstdlib>
#include <cstdint>
#include <exception>
#include <deque>
#include <iostream>
#include <memory>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <vector>

using asio::ip::tcp;
using asio::awaitable;
using asio::use_awaitable;

constexpr std::size_t WORKER_THREADS = 8;

class Session;

class Broker : public std::enable_shared_from_this<Broker> {
public:
    void add_client(std::uint64_t id, const std::shared_ptr<Session>& session);
    void subscribe(std::uint64_t id, const std::string& topic);
    void unsubscribe(std::uint64_t id, const std::string& topic);
    std::vector<std::shared_ptr<Session>> subscribers(const std::string& topic);
    void remove_client(std::uint64_t id);
    std::size_t client_count();

private:
    std::mutex mutex_;
    std::unordered_map<std::uint64_t, std::weak_ptr<Session>> clients_;
    std::unordered_map<std::string, std::unordered_set<std::uint64_t>> topics_;
};

class Session : public std::enable_shared_from_this<Session> {
public:
    Session(tcp::socket socket, std::shared_ptr<Broker> broker, std::uint64_t id)
        : socket_(std::move(socket)),
          strand_(asio::make_strand(socket_.get_executor())),
          broker_(std::move(broker)),
          id_(id) {}

    void start() {
        auto self = shared_from_this();
        asio::co_spawn(strand_, self->run(),
            [self](std::exception_ptr error) {
                if (error) {
                    try { std::rethrow_exception(error); }
                    catch (const std::exception& ex) {
                        std::cerr << "Client " << self->id_ << " error: " << ex.what() << '\n';
                    }
                }
                self->broker_->remove_client(self->id_);
                self->close_socket();
            });
    }

    // Called by the broker from any I/O thread. The strand serializes writes.
    void deliver(std::string message) {
        auto self = shared_from_this();
        asio::post(strand_, [self, message = std::move(message)]() mutable {
            const bool write_in_progress = !self->write_queue_.empty();
            self->write_queue_.push_back(std::move(message));
            if (!write_in_progress) {
                self->write_next();
            }
        });
    }

private:
    awaitable<void> run() {
        try {
            for (;;) {
                co_await asio::async_read_until(
                    socket_, asio::dynamic_buffer(input_buffer_), '\n', use_awaitable);

                const auto newline = input_buffer_.find('\n');
                std::string line = input_buffer_.substr(0, newline);
                input_buffer_.erase(0, newline + 1);

                if (!line.empty() && line.back() == '\r') {
                    line.pop_back();
                }
                handle_line(line);
            }
        } catch (const std::exception&) {
            // A closed client connection ends this session.
        }
        co_return;
    }

    void handle_line(const std::string& line) {
        std::istringstream input(line);
        std::string command;
        std::string topic;
        input >> command >> topic;

        if (command == "SUBSCRIBE" && !topic.empty()) {
            std::string extra;
            if (input >> extra) {
                deliver("ERROR Invalid command\n");
                return;
            }
            broker_->subscribe(id_, topic);
            deliver("OK SUBSCRIBE " + topic + "\n");
        } else if (command == "UNSUBSCRIBE" && !topic.empty()) {
            std::string extra;
            if (input >> extra) {
                deliver("ERROR Invalid command\n");
                return;
            }
            broker_->unsubscribe(id_, topic);
            deliver("OK UNSUBSCRIBE " + topic + "\n");
        } else if (command == "PUBLISH" && !topic.empty()) {
            std::string message;
            std::getline(input, message);
            if (!message.empty() && message.front() == ' ') {
                message.erase(0, 1);
            }

            const std::string outgoing = "MESSAGE " + topic + " " + message + "\n";
            for (const auto& subscriber : broker_->subscribers(topic)) {
                subscriber->deliver(outgoing);
            }
            deliver("OK PUBLISH " + topic + "\n");
        } else {
            deliver("ERROR Invalid command\n");
        }
    }

    void write_next() {
        if (write_queue_.empty()) {
            return;
        }

        auto self = shared_from_this();
        asio::async_write(
            socket_,
            asio::buffer(write_queue_.front()),
            asio::bind_executor(strand_,
                [self](const asio::error_code& error, std::size_t /*bytes*/) {
                    if (error) {
                        self->write_queue_.clear();
                        self->close_socket();
                        return;
                    }
                    self->write_queue_.pop_front();
                    if (!self->write_queue_.empty()) {
                        self->write_next();
                    }
                }));
    }

    void close_socket() {
        asio::error_code ignored;
        socket_.shutdown(tcp::socket::shutdown_both, ignored);
        socket_.close(ignored);
    }

    tcp::socket socket_;
    asio::strand<asio::any_io_executor> strand_;
    std::shared_ptr<Broker> broker_;
    std::uint64_t id_;
    std::string input_buffer_;
    std::deque<std::string> write_queue_;
};

void Broker::add_client(std::uint64_t id, const std::shared_ptr<Session>& session) {
    std::lock_guard lock(mutex_);
    clients_[id] = session;
}

void Broker::subscribe(std::uint64_t id, const std::string& topic) {
    std::lock_guard lock(mutex_);
    topics_[topic].insert(id);
}

void Broker::unsubscribe(std::uint64_t id, const std::string& topic) {
    std::lock_guard lock(mutex_);
    auto it = topics_.find(topic);
    if (it != topics_.end()) {
        it->second.erase(id);
        if (it->second.empty()) {
            topics_.erase(it);
        }
    }
}

std::vector<std::shared_ptr<Session>> Broker::subscribers(const std::string& topic) {
    std::vector<std::shared_ptr<Session>> result;
    std::lock_guard lock(mutex_);

    auto topic_it = topics_.find(topic);
    if (topic_it == topics_.end()) {
        return result;
    }

    result.reserve(topic_it->second.size());
    for (const auto id : topic_it->second) {
        auto client_it = clients_.find(id);
        if (client_it != clients_.end()) {
            if (auto session = client_it->second.lock()) {
                result.push_back(std::move(session));
            }
        }
    }
    return result;
}

void Broker::remove_client(std::uint64_t id) {
    std::lock_guard lock(mutex_);
    clients_.erase(id);

    for (auto it = topics_.begin(); it != topics_.end();) {
        it->second.erase(id);
        if (it->second.empty()) {
            it = topics_.erase(it);
        } else {
            ++it;
        }
    }
}

std::size_t Broker::client_count() {
    std::lock_guard lock(mutex_);
    return clients_.size();
}

awaitable<void> accept_loop(
    asio::io_context& io,
    const std::shared_ptr<Broker>& broker,
    std::uint16_t port) {

    tcp::acceptor acceptor(io, tcp::endpoint(tcp::v4(), port));
    std::atomic<std::uint64_t> next_id{1};

    std::cout << "C++20/Asio message server listening on 0.0.0.0:"
              << port << "\nWorker threads: " << WORKER_THREADS << std::endl;

    for (;;) {
        tcp::socket socket = co_await acceptor.async_accept(use_awaitable);
        socket.set_option(tcp::no_delay(true));  //dodato
        const auto id = next_id.fetch_add(1, std::memory_order_relaxed);
        auto session = std::make_shared<Session>(std::move(socket), broker, id);
        broker->add_client(id, session);
        std::cout << "Client " << id << " connected. Active clients: "
                  << broker->client_count() << '\n';
        session->start();
    }
}

int main(int argc, char* argv[]) {
    try {
        const auto port_value = (argc > 1) ? std::strtoul(argv[1], nullptr, 10) : 5555UL;
        if (port_value == 0 || port_value > 65535) {
            std::cerr << "Invalid port. Use a value between 1 and 65535.\n";
            return 1;
        }

        asio::io_context io;
        auto broker = std::make_shared<Broker>();

        asio::co_spawn(io, accept_loop(io, broker, static_cast<std::uint16_t>(port_value)),
                       asio::detached);

        std::vector<std::thread> workers;
        workers.reserve(WORKER_THREADS);
        for (std::size_t i = 0; i < WORKER_THREADS; ++i) {
            workers.emplace_back([&io] { io.run(); });
        }

        for (auto& worker : workers) {
            worker.join();
        }
    } catch (const std::exception& error) {
        std::cerr << "Server error: " << error.what() << '\n';
        return 1;
    }
    return 0;
}
