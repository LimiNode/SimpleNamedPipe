/// \file blocking_server_test.cpp
/// \brief Exercise external stop and restart while the caller owns the server loop.
#include <windows.h>
#include <atomic>
#include <chrono>
#include <future>
#include <iostream>
#include <string>
#include <thread>

namespace {
/// \brief Exit even when a regressed server keeps a worker or future blocked.
void require(bool ok, const char* message) {
    if (ok) return;
    std::cerr << "FAILED: " << message << std::endl;
    ExitProcess(1);
}
}

#ifndef SIMPLE_NAMED_PIPE_STATIC_LIB
// Observe the real IOCP lifetime in the inline implementation.
namespace audit {
std::atomic<HANDLE> port{nullptr};
std::atomic<int> closed{0};

/// \brief Detect a replacement loop acquiring a second port before cleanup.
HANDLE create(HANDLE file, HANDLE existing, ULONG_PTR key, DWORD threads) {
    HANDLE result = ::CreateIoCompletionPort(file, existing, key, threads);
    if (result && !existing) {
        require(port.exchange(result) == nullptr, "overlapping completion ports");
    }
    return result;
}

/// \brief Count successful completion port closes, not pipe handles.
BOOL close(HANDLE handle) {
    const BOOL ok = ::CloseHandle(handle);
    if (port.compare_exchange_strong(handle, nullptr)) {
        require(ok != FALSE, "completion port close failed");
        ++closed;
    }
    return ok;
}
}
#define CreateIoCompletionPort audit::create
#define CloseHandle audit::close
#endif
#include <SimpleNamedPipe/NamedPipeServer.hpp>
#ifndef SIMPLE_NAMED_PIPE_STATIC_LIB
#undef CloseHandle
#undef CreateIoCompletionPort
#endif

namespace {
/// \brief Bound each handshake independently of the outer CTest timeout.
template<class T>
T await_result(std::future<T>& result, const char* message) {
    require(result.wait_for(std::chrono::seconds(5)) == std::future_status::ready, message);
    return result.get();
}

/// \brief Stop or replace a blocking loop, then reuse the same server and name.
void exercise(bool fail_setup, bool restart) {
    std::cout << (fail_setup ? "bad" : "good") << (restart ? " restart" : " stop") << std::endl;
    const std::string name = "snp-blocking-" + std::to_string(GetCurrentProcessId());
    const SimpleNamedPipe::ServerConfig good(name, 128, 50);
    std::promise<std::thread::id> setup;
    std::promise<void> stopping, release, replacement;
    auto ready = setup.get_future();
    auto entered = stopping.get_future();
    auto gate = release.get_future();
    auto started = replacement.get_future();
    std::atomic<int> starts{0}, stops{0}, errors{0};
    SimpleNamedPipe::NamedPipeServer server;
    server.on_error = [&](const std::error_code& ec) {
        require(fail_setup && ec && ++errors == 1, "unexpected server error");
        setup.set_value(std::this_thread::get_id());
    };
    server.on_start = [&](const SimpleNamedPipe::ServerConfig&) {
        const int index = ++starts;
        if (!fail_setup && index == 1) setup.set_value(std::this_thread::get_id());
        else replacement.set_value();
    };
    server.on_stop = [&](const SimpleNamedPipe::ServerConfig&) {
        if (++stops == 1 && !fail_setup) {
            stopping.set_value();
            await_result(gate, "cleanup gate was not released");
        }
    };
    server.set_config(fail_setup ? SimpleNamedPipe::ServerConfig(std::string(300, 'x'), 128, 50) : good);
    std::thread owner([&] { server.start(false); });
    require(await_result(ready, "blocking setup") == owner.get_id(), "wrong loop owner");
    auto control = std::async(std::launch::async, [&] {
        if (restart) server.start(true);
        else server.stop();
    });
    if (!fail_setup) {
        await_result(entered, "owner did not begin shutdown");
        require(control.wait_for(std::chrono::milliseconds(50)) == std::future_status::timeout,
                "control returned while on_stop was active");
        release.set_value();
    }
    await_result(control, "external stop or restart hung");
    require(!server.is_running(), "old loop still running");
#ifndef SIMPLE_NAMED_PIPE_STATIC_LIB
    require(audit::port.load() == nullptr, "control returned before IOCP cleanup");
#endif
    owner.join();
    if (!restart) server.start(true);
    server.set_config(good);
    await_result(started, "replacement did not start");
    server.stop();
    server.stop();
    require(!server.is_running() && starts == (fail_setup ? 1 : 2) && stops == starts &&
            errors == (fail_setup ? 1 : 0), "unbalanced lifecycle");
}
}

int main() {
    exercise(true, false);
    exercise(false, false);
    exercise(true, true);
    exercise(false, true);
#ifndef SIMPLE_NAMED_PIPE_STATIC_LIB
    require(audit::port.load() == nullptr && audit::closed == 8, "leaked completion port");
    std::cout << "IOCP closes: 8" << std::endl;
#endif
    std::cout << "Blocking stop and restart passed" << std::endl;
}
