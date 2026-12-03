#include "hidi/h2client.hpp"
#include "hidi/h2server.hpp"
#include <fuzzer.hpp>

#include <iostream>
#include <ranges>

#define error_if(...)                                       \
  if ((__VA_ARGS__)) {                                      \
    std::cout << "ERROR ON LINE " << __LINE__ << std::endl; \
    std::exit(__LINE__);                                    \
  }

using namespace hidi;

// all noinlines here is workaround gcc-12 bug (miscompilation)
#define GCC_WORKAROUND [[gnu::noinline]]

constexpr inline std::string_view STREAM_REQUEST_PATH = "/bcd";
constexpr inline std::string_view REQUEST_PATH = "/abc";

const inline http_headers_t EXPECTED_HEADERS{
    hidi::http_header_t{"hash", "55555"},
    hidi::http_header_t{"ok", "yes"},
    hidi::http_header_t{"content-type", "mycontent/type"},
};

const inline http_headers_t EXPECTED_CONNECT_HEADERS{
    hidi::http_header_t{":protocol", "websocket"},
    hidi::http_header_t{"some-special-hdr", "chat, superchat"},
};

constexpr inline std::string_view EXPECTED_DATA = "hello world!";

GCC_WORKAROUND hidi::http_response answer_req(hidi::http_request req) {
  hidi::http_response rsp;
  if (req.path == REQUEST_PATH && req.method == hidi::http_method_e::GET) {
    rsp.status = 200;
    rsp.headers = EXPECTED_HEADERS;
    rsp.body.insert(rsp.body.end(), EXPECTED_DATA.begin(), EXPECTED_DATA.end());
    error_if(!req.body.empty());
  } else if (req.path == STREAM_REQUEST_PATH) {
    rsp.status = 200;
    // первым идёт content-type запроса (из HEADERS), дальше трейлеры
    error_if(req.headers.empty() || req.headers.front() != http_header_t{"content-type", "text/plain"});
    error_if(!std::ranges::equal(req.headers | std::views::drop(1), EXPECTED_HEADERS));
    error_if(std::string(req.body_strview()) != EXPECTED_DATA);
    // echo
    rsp.headers.insert_range(rsp.headers.end(), req.headers | std::views::drop(1));
    rsp.body = req.body;
  } else {
    error_if(true);
  }

  return rsp;
}

static streaming_body_t handle_connect_request(memory_queue_ptr q, request_context ctx) {
  while (!q->last_chunk_received()) {
    auto chunk = co_await q->next_chunk();
    co_yield chunk;
  }
}

struct test_server : h2server {
  using h2server::h2server;

  bool answer_before_data(const http_request& r) const noexcept override {
    return r.method == hidi::http_method_e::CONNECT;
  }

  dd::task<http_response> handle_request_stream(http_request req, memory_queue_ptr q,
                                                request_context ctx) override {
    error_if(req.headers != EXPECTED_CONNECT_HEADERS);
    error_if(!req.body.empty());
    error_if(req.path != "/ada");
    co_return ctx.stream_response(200, {{"okay", "accepted"}}, handle_connect_request(q, ctx));
  }

  dd::task<http_response> handle_request(http_request req, request_context ctx) override {
    error_if(req.method == hidi::http_method_e::CONNECT);
    http_response rsp = answer_req(std::move(req));
    co_return rsp;
  }
};

inline bool all_good = false;

GCC_WORKAROUND dd::task<hidi::http_response> make_test_request(hidi::h2client& client) {
  hidi::http_request req{
      .path = std::string(REQUEST_PATH),
      .method = hidi::http_method_e::GET,
  };
  return client.send_request(std::move(req), hidi::deadline_t::never());
}

GCC_WORKAROUND void check_response(const hidi::http_response& rsp) {
  error_if(rsp.headers != EXPECTED_HEADERS);
  error_if(!std::ranges::equal(EXPECTED_DATA, rsp.body));
}

void check_streaming_response(const hidi::http_response& rsp) {
  error_if(rsp.status != 200);
  error_if(rsp.headers != EXPECTED_HEADERS);
  error_if(rsp.body_strview() != EXPECTED_DATA);
}

hidi::streaming_body_t makebody(hidi::http_headers_t& trailers) {
  for (const char& c : EXPECTED_DATA)
    co_yield std::string_view(&c, 1);
  trailers = EXPECTED_HEADERS;
}

dd::task<hidi::http_response> make_test_stream_request(hidi::h2client& client) {
  hidi::http_request req{
      .path = std::string(STREAM_REQUEST_PATH),
      .method = hidi::http_method_e::PUT,
  };
  req.headers.set_content_type("text/plain");
  auto body = [](hidi::http_headers_t& trailers, request_context) { return makebody(trailers); };
  co_return co_await client.send_streaming_request(std::move(req), body, hidi::deadline_t::never());
}

streaming_body_t websocket_connect_test(http_response rsp, memory_queue_ptr q, request_context) {
  error_if(!rsp.body.empty());
  error_if(rsp.status != 200);
  error_if(rsp.headers != http_headers_t{{"okay", "accepted"}});

  std::string data = "hello world!";

  for (size_t i = 0; i < data.size(); ++i) {
    co_yield std::string_view(&data[i], 1);
    auto s = co_await q->next_chunk();
    error_if(s.size() != 1);
    error_if(s.front() != data[i]);
  }
}

dd::task<void> make_test_websocket_request(h2client& client) {
  http_request req;
  req.headers = EXPECTED_CONNECT_HEADERS;
  req.path = "/ada";
  req.method = hidi::http_method_e::CONNECT;
  int status = co_await client.send_connect_request(std::move(req), &websocket_connect_test);
  error_if(status != 200);  // server accepted request
}

dd::task<void> main_coro(hidi::h2client& client) {
  hidi::http_response rsp = co_await make_test_request(client);
  check_response(rsp);

  rsp = co_await make_test_stream_request(client);
  check_streaming_response(rsp);

  co_await make_test_websocket_request(client);

  all_good = true;
  std::cout << "SUCCESS" << std::endl;
}

int main() try {
  std::thread([] {
    std::this_thread::sleep_for(std::chrono::seconds(5));
    std::cout << "TEST TIMEOUT" << std::endl;
    std::exit(-1);
  }).detach();

  namespace asio = boost::asio;

  hidi::h2client client(endpoint("localhost", 8080), make_ssl_context_for_client({}));

  test_server server(HTTP2_TLS_DIR "/test_server.crt", HTTP2_TLS_DIR "/test_server.key");

  asio::ip::tcp::endpoint ipv6_endpoint(asio::ip::address_v6::loopback(), 8080);
  server.listen(hidi::server_endpoint{.addr = ipv6_endpoint, .reuse_address = true});

  main_coro(client).start_and_detach();

  fuzzing::fuzzer fuz;
  fuz.run_until([&] { return all_good; }, server.ioctx(), client.ioctx());

  return 0;
} catch (std::exception& e) {
  std::cout << "ERROR: " << e.what() << std::endl;
  return 9;
}
