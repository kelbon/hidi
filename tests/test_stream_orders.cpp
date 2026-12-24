#include "test_connection.hpp"

#include <moko3/moko3.hpp>

// Перебирает все последовательности кадров клиента длины до DEPTH в одном стриме для каждого вида
// обработчика.
//
// `next` делает один шаг и вызывает себя внутри SECTION, поэтому секции образуют дерево последовательностей,
// каждая выполняется на новом сервере. Последовательность видно в имени упавшего теста:
//   frame orders, echo::NO TLS::HEADERS::DATA::RST_STREAM
//
// В конце каждой: на законченный запрос пришёл полный ответ, сервер остановился, обработчиков не осталось

using namespace hidi;
using namespace std::chrono_literals;

// каждый следующий шаг увеличивает число вариантов в несколько раз
constexpr int DEPTH = 3;
// можно сократить если долго (handshake)
constexpr int TLS_DEPTH = 3;

struct orders_server : h2server {
  using h2server::h2server;

  // пока закрыто, обработчики /plain, /late_echo и /throw ждут
  dd::road gate;
  bool waiting = false;
  // копии живут в обработчиках и каналах ответа
  std::shared_ptr<int> alive = std::make_shared<int>();

  bool answer_before_data(const http_request& req) const noexcept override {
    return req.path != "/plain";
  }

  dd::task<void> wait_gate(std::string_view path) {
    if (path == "/plain" || path == "/late_echo" || path == "/throw") {
      waiting = true;
      (void)co_await gate.wait_open();
      waiting = false;
    }
    if (path == "/throw")
      throw std::runtime_error("handler error");
  }

  static streaming_body_t echo(memory_queue_ptr q, std::shared_ptr<int>) {
    while (!q->last_chunk_received()) {
      bytes_t data = co_await q->next_chunk();
      co_yield chunk(data, /*stable=*/false, /*end_stream=*/false);
    }
  }

  dd::task<http_response> handle_request_stream(http_request req, memory_queue_ptr q,
                                                request_context ctx) override {
    std::shared_ptr a = alive;
    co_await wait_gate(req.path);
    if (req.path == "/echo" || req.path == "/late_echo")
      co_return ctx.stream_response(200, {}, echo(std::move(q), a));
    http_response rsp{.status = 200};
    if (req.path == "/upload") {
      while (!q->last_chunk_received()) {
        bytes_t data = co_await q->next_chunk();
        rsp.body.insert(rsp.body.end(), data.begin(), data.end());
      }
    }
    co_return rsp;  // /early отвечает, не дожидаясь тела
  }

  // /plain и все запросы без тела
  dd::task<http_response> handle_request(http_request req, request_context) override {
    std::shared_ptr a = alive;
    co_await wait_gate(req.path);
    http_response rsp{.status = 200};
    rsp.body = std::move(req.body);
    co_return rsp;
  }
};

struct frames_order {
  orders_server& server;
  test_io ioctx;
  test_h2connection client;
  std::string path;

  // отправлено клиентом
  bool opened = false;
  bool ended = false;
  bool reset = false;
  // клиент отправил кадр, который в этом состоянии стрима запрещён. Что ответит сервер, здесь не проверяется
  bool violation = false;
  size_t sent = 0;
  // получено от сервера
  bool response_ended = false;
  bool response_reset = false;
  size_t received = 0;

  void on_frame(const h2test_frame& f) {
    REQUIRE(f.hdr.type != frame_e::GOAWAY);
    if (f.hdr.type == frame_e::DATA)
      received += f.data.size();
    if (f.hdr.type == frame_e::HEADERS || f.hdr.type == frame_e::DATA)
      response_ended |= bool(f.hdr.flags & flags::END_STREAM);
    // после ответа сервер может отвергать остаток запроса
    if (f.hdr.type == frame_e::RST_STREAM && !response_ended)
      response_reset = true;
  }

  // ждёт пока сервер обработает отправленное
  dd::task<void> sync() {
    if (violation)
      co_return;
    co_await client.send_ping(0);
    for (;;) {
      h2test_frame f = co_await client.receive_frame(deadline_after(5s));
      if (f.hdr.type == frame_e::PING)
        co_return;
      on_frame(f);
    }
  }

  dd::task<void> send_headers(bool end) {
    std::vector<header> request{
        {":method", "POST"}, {":path", path}, {":scheme", "http"}, {":authority", "test"}};
    std::vector<header> trailers{{"trailer", "value"}};
    // трейлеры обязаны заканчивать запрос
    violation = ended || reset || (opened && !end);
    co_await client.send_headers(1, opened ? trailers : request, end);
    opened = true;
    ended |= end;
    co_await sync();
  }

  dd::task<void> send_data(size_t size, bool end) {
    violation = !opened || ended || reset;
    h2test_frame f;
    f.hdr.type = frame_e::DATA;
    f.hdr.length = uint32_t(size);
    f.hdr.streamid = 1;
    f.hdr.flags = end ? flags::END_STREAM : flags::EMPTY_FLAGS;
    f.data.resize(size, byte_t('x'));
    co_await client.send_frame(std::move(f));
    sent += size;
    ended |= end;
    co_await sync();
  }

  dd::task<void> send_rst_stream() {
    violation = !opened;
    reset = true;
    co_await client.send_rst_stream(1, errc_e::CANCEL);
    co_await sync();
  }

  dd::task<void> send_window_update() {
    violation = !opened;
    co_await client.send_window_size_increment(1, 1);
    co_await sync();
  }

  // начальное окно меняет и окно уже открытого стрима
  dd::task<void> set_window(uint32_t size) {
    std::vector<byte_t> bytes;
    settings_frame::form(settings_t{.initial_stream_window_size = size}, std::back_inserter(bytes));
    co_await client.send_raw_frame(std::move(bytes));
    co_await sync();
  }

  dd::task<void> open_gate() {
    server.gate.open(dd::this_thread_executor);
    co_await sync();
  }

  dd::task<void> finish() {
    if (ended && !reset && !violation) {
      co_await set_window(100'000);
      co_await open_gate();
      while (!response_ended && !response_reset)
        on_frame(co_await client.receive_frame(deadline_after(5s)));
      REQUIRE_EQ(response_reset, path == "/throw");
      if (response_ended)
        REQUIRE_EQ(received, path == "/early" ? 0 : sent);
    }
    std::coroutine_handle stop = server.terminate().start_and_detach(/*stop_at_end=*/true);
    on_scope_exit {
      stop.destroy();
    };
    // terminate ждёт обработчики
    server.gate.open(dd::this_thread_executor);
    co_await wait_until([&] { return stop.done() && server.alive.use_count() == 1; }, ioctx);
    REQUIRE(server.sessions_count() == 0);
  }
};

static dd::task<void> next(frames_order& o, moko3::section_info* _section, int depth) {
  if (depth == 0 || o.violation) {
    co_await o.finish();
    co_return;
  }
  // набор секций не должен меняться после шага
  const bool waiting = o.server.waiting;

  // более короткие последовательности
  SECTION("finish") {
    co_await o.finish();
  }
  SECTION("HEADERS") {
    co_await o.send_headers(/*end=*/false);
    co_await next(o, _section, depth - 1);
  }
  SECTION("HEADERS+END_STREAM") {
    co_await o.send_headers(/*end=*/true);
    co_await next(o, _section, depth - 1);
  }
  SECTION("DATA") {
    co_await o.send_data(10, /*end=*/false);
    co_await next(o, _section, depth - 1);
  }
  SECTION("DATA+END_STREAM") {
    co_await o.send_data(10, /*end=*/true);
    co_await next(o, _section, depth - 1);
  }
  SECTION("empty DATA+END_STREAM") {
    co_await o.send_data(0, /*end=*/true);
    co_await next(o, _section, depth - 1);
  }
  SECTION("RST_STREAM") {
    co_await o.send_rst_stream();
    co_await next(o, _section, depth - 1);
  }
  SECTION("WINDOW_UPDATE") {
    co_await o.send_window_update();
    co_await next(o, _section, depth - 1);
  }
  SECTION("close window") {
    co_await o.set_window(0);
    co_await next(o, _section, depth - 1);
  }
  SECTION("open window") {
    co_await o.set_window(100'000);
    co_await next(o, _section, depth - 1);
  }
  if (waiting) {
    SECTION("handler continues") {
      co_await o.open_gate();
      co_await next(o, _section, depth - 1);
    }
  }
}

static dd::task<void> all_orders(orders_server& server, internet_address addr, test_io ioctx,
                                 std::string path, bool tls, moko3::section_info* _section) {
  server.gate.close();
  on_scope_exit {
    // тест мог упасть раньше, чем разбудил обработчик
    server.gate.open(dd::this_thread_executor);
  };
  frames_order o{server, ioctx, co_await fake_client_connection(ioctx, addr), std::move(path)};
  co_await emulate_client_connection(o.client);
  co_await next(o, _section, tls ? TLS_DEPTH : DEPTH);
}

// обработчик вызывается, когда запрос собран целиком
CUSTOM_SERVER_TEST("frame orders, plain", orders_server) {
  co_await all_orders(server, addr, ioctx, "/plain", is_tls_server, _section);
}

// обработчик читает тело по частям и отвечает в конце
CUSTOM_SERVER_TEST("frame orders, upload", orders_server) {
  co_await all_orders(server, addr, ioctx, "/upload", is_tls_server, _section);
}

// ответ стримингом, пока приходит тело
CUSTOM_SERVER_TEST("frame orders, echo", orders_server) {
  co_await all_orders(server, addr, ioctx, "/echo", is_tls_server, _section);
}

// ответ стримингом, который начинается не сразу
CUSTOM_SERVER_TEST("frame orders, late echo", orders_server) {
  co_await all_orders(server, addr, ioctx, "/late_echo", is_tls_server, _section);
}

CUSTOM_SERVER_TEST("frame orders, early response", orders_server) {
  co_await all_orders(server, addr, ioctx, "/early", is_tls_server, _section);
}

CUSTOM_SERVER_TEST("frame orders, handler exception", orders_server) {
  co_await all_orders(server, addr, ioctx, "/throw", is_tls_server, _section);
}

MOKO3_MAIN;
