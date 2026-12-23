#include "test_connection.hpp"

#include <moko3/moko3.hpp>

// Завершение запросов не обычным ответом: таймауты, сбросы стримов, разрыв соединения, ошибки обработчика

using namespace hidi;
using namespace std::chrono_literals;

static http_request make_request(h2client& client, http_method_e method, std::string path = "/") {
  http_request req;
  req.method = method;
  req.path = std::move(path);
  req.authority = client.get_remote().to_string();
  return req;
}

using request_handle_t = decltype(std::declval<h2client&>()
                                      .send_request(std::declval<http_request>(), deadline_t::never())
                                      .start_and_detach(true));

// запрос завершился исключением `E` с признаком `processed`
template <typename E>
static bool failed_with(request_handle_t h, bool processed) {
  try {
    (void)h.promise().result_or_rethrow();
  } catch (E& e) {
    return e.processed == processed;
  } catch (...) {
  }
  return false;
}

// принимает HEADERS запроса (декодер фейкового сервера должен остаться синхронизирован с клиентом)
static dd::task<void> receive_request_headers(test_h2connection& server, stream_id_t streamid) {
  for (;;) {
    h2test_frame f = co_await server.next_frame(deadline_after(5s), ping_e::RESPONSE, window_e::SKIP);
    if (f.hdr.type != frame_e::HEADERS)
      continue;
    REQUIRE(f.hdr.streamid == streamid);
    hpack::ignore_headers_block(server.get_inner_connection()->decoder, f.data);
    co_return;
  }
}

// соединение работает: следующий запрос получает ответ
static dd::task<void> next_request_works(h2client& client, test_h2connection& server, stream_id_t streamid,
                                         test_io ioctx) {
  auto h = client.send_request(make_request(client, http_method_e::GET), deadline_after(5s))
               .start_and_detach(true);
  on_scope_exit {
    h.destroy();
  };
  REQUIRE((co_await server.receive_req()).streamid == streamid);
  std::vector<header> ok{{":status", "200"}};
  co_await server.send_rsp(streamid, ok);
  co_await wait_until([&] { return h.done(); }, ioctx);
  REQUIRE(h.promise().result_or_rethrow().status == 200);
}

// Тело запроса ждёт окна, которое сервер не даёт, и дедлайн истекает. Клиент сбрасывает стрим и больше ничего
// в него не пишет, даже если окно затем вырастет
CLIENT_TEST("request deadline while body waits for window") {
  auto server = co_await fake_server_session(ioctx, {localhost()}, client);
  co_await emulate_server_connection(server);

  http_request req = make_request(client, http_method_e::PUT);
  req.body.resize(200'000);
  auto h = client.send_request(std::move(req), deadline_after(300ms)).start_and_detach(true);
  on_scope_exit {
    h.destroy();
  };
  co_await receive_request_headers(server, 1);
  size_t received = 0;
  while (received < INITIAL_WINDOW_SIZE_FOR_CONNECTION_OVERALL)
    received += (co_await server.receive_data(1)).hdr.length;
  co_await wait_until([&] { return h.done(); }, ioctx);
  REQUIRE(failed_with<timeout_exception>(h, /*processed=*/true));
  co_await server.receive_rst_stream(1, errc_e::CANCEL);

  co_await server.send_window_size_increment(0, 1 << 20);
  co_await server.send_window_size_increment(1, 1 << 20);
  // первым придёт следующий запрос, а не DATA сброшенного стрима
  co_await next_request_works(client, server, 3, ioctx);
}

// HEADERS второго запроса ждут, пока запишется тело первого, и в этот момент запрос отменяется. Сервер не
// видел этот стрим, поэтому RST_STREAM не отправляется
CLIENT_TEST("request canceled while headers wait for write") {
  h2client_options opts = client.get_options();
  opts.tcp.write_buffer_limit = 1;  // каждая следующая запись ждёт завершения предыдущей
  client.set_options(std::move(opts));
  auto server = co_await fake_server_session(ioctx, {localhost()}, client);
  co_await emulate_server_connection(server);
  co_await server.sync();

  http_request req = make_request(client, http_method_e::PUT);
  req.body.resize(200'000);
  auto h = client.send_request(std::move(req), deadline_after(10s)).start_and_detach(true);
  on_scope_exit {
    h.destroy();
  };
  client.send_request(make_request(client, http_method_e::GET), deadline_after(10s))
      .start_and_detach(true)
      .destroy();

  co_await receive_request_headers(server, 1);
  size_t received = 0;
  while (received < INITIAL_WINDOW_SIZE_FOR_CONNECTION_OVERALL)
    received += (co_await server.receive_data(1)).hdr.length;
  // первым придёт следующий запрос, а не RST_STREAM
  co_await next_request_works(client, server, 5, ioctx);
}

// Ответ пришёл не целиком, и дедлайн истекает. Клиент сбрасывает стрим, опоздавшие DATA игнорируются, а
// соединение продолжает работать
CLIENT_TEST("request deadline while response body is received") {
  auto server = co_await fake_server_session(ioctx, {localhost()}, client);
  co_await emulate_server_connection(server);

  auto h = client.send_request(make_request(client, http_method_e::GET), deadline_after(300ms))
               .start_and_detach(true);
  on_scope_exit {
    h.destroy();
  };
  REQUIRE((co_await server.receive_req()).streamid == 1);
  std::vector<header> ok{{":status", "200"}};
  co_await server.send_headers(1, ok, /*endstream=*/false);
  co_await server.send_data(1, "part", /*end_stream=*/false);
  co_await wait_until([&] { return h.done(); }, ioctx);
  REQUIRE(failed_with<timeout_exception>(h, /*processed=*/true));
  co_await server.receive_rst_stream(1, errc_e::CANCEL);

  co_await server.send_data(1, "rest", /*end_stream=*/true);
  co_await next_request_works(client, server, 3, ioctx);
}

// канал туннеля CONNECT: читает данные до EOF
static streaming_body_t read_tunnel(memory_queue_ptr q, size_t& read, bool& ended, bool& aborted) {
  for (;;) {
    bytes_t chunk = co_await q->next_chunk();
    if (chunk.empty())
      break;
    read += chunk.size();
  }
  aborted = q->aborted();
  ended = true;
}

// дедлайн CONNECT ограничивает установку туннеля, а не его жизнь
CLIENT_TEST("CONNECT deadline does not limit established tunnel") {
  auto server = co_await fake_server_session(ioctx, {localhost()}, client);
  co_await emulate_server_connection(server);

  size_t read = 0;
  bool ended = false;
  bool aborted = false;
  auto makestream = [&](http_response, memory_queue_ptr q, request_context) {
    return read_tunnel(std::move(q), read, ended, aborted);
  };
  auto h = client
               .send_connect_request(make_request(client, http_method_e::CONNECT), makestream,
                                     deadline_after(200ms))
               .start_and_detach(true);
  on_scope_exit {
    h.destroy();
  };
  co_await receive_request_headers(server, 1);
  std::vector<header> ok{{":status", "200"}};
  co_await server.send_headers(1, ok, /*endstream=*/false);
  // туннель переживает дедлайн
  co_await net.sleep(ioctx, 400ms);
  co_await server.send_data(1, "data", /*end_stream=*/true);
  co_await wait_until([&] { return ended && h.done(); }, ioctx);
  REQUIRE(!aborted);
  REQUIRE(read == 4);
  REQUIRE(h.promise().result_or_rethrow() == 200);
}

// сервер сбросил обычный запрос. Запрос завершается ошибкой, соединение продолжает работать
CLIENT_TEST("server resets request") {
  auto server = co_await fake_server_session(ioctx, {localhost()}, client);
  co_await emulate_server_connection(server);

  errc_e code = errc_e::CANCEL;
  SECTION("CANCEL") {
  }
  SECTION("REFUSED_STREAM") {
    code = errc_e::REFUSED_STREAM;
  }
  auto h = client.send_request(make_request(client, http_method_e::GET), deadline_after(5s))
               .start_and_detach(true);
  on_scope_exit {
    h.destroy();
  };
  REQUIRE((co_await server.receive_req()).streamid == 1);
  co_await server.send_rst_stream(1, code);
  co_await wait_until([&] { return h.done(); }, ioctx);
  try {
    (void)h.promise().result_or_rethrow();
    REQUIRE(false);
  } catch (stream_canceled& e) {
    REQUIRE(e.reason == code);
    // REFUSED_STREAM сервер отправляет до обработки запроса
    REQUIRE(e.processed == (code != errc_e::REFUSED_STREAM));
  }
  co_await next_request_works(client, server, 3, ioctx);
}

// GOAWAY с ошибкой: соединение закрывается, запросы на нём завершаются ошибкой
CLIENT_TEST("server GOAWAY with error") {
  auto server = co_await fake_server_session(ioctx, {localhost()}, client);
  co_await emulate_server_connection(server);

  auto h = client.send_request(make_request(client, http_method_e::GET), deadline_after(5s))
               .start_and_detach(true);
  on_scope_exit {
    h.destroy();
  };
  REQUIRE((co_await server.receive_req()).streamid == 1);
  co_await server.send_goaway(/*last_streamid=*/1, errc_e::INTERNAL_ERROR, "test");
  co_await wait_until([&] { return h.done(); }, ioctx);
  REQUIRE(failed_with<stream_canceled>(h, /*processed=*/true));
  co_await wait_until([&] { return !client.connected(); }, ioctx);
}

// сервер закрыл TCP соединение посреди запроса
CLIENT_TEST("connection closed during request") {
  auto server = co_await fake_server_session(ioctx, {localhost()}, client);
  co_await emulate_server_connection(server);

  auto h = client.send_request(make_request(client, http_method_e::GET), deadline_after(5s))
               .start_and_detach(true);
  on_scope_exit {
    h.destroy();
  };
  REQUIRE((co_await server.receive_req()).streamid == 1);
  server.close();
  co_await wait_until([&] { return h.done(); }, ioctx);
  REQUIRE(failed_with<network_exception>(h, /*processed=*/true));
  co_await wait_until([&] { return !client.connected(); }, ioctx);
}

// сервер жив по TCP, но не отвечает на PING: клиент рвёт соединение по ping_timeout, не дожидаясь дедлайна
// запроса
CLIENT_TEST("unanswered ping drops connection") {
  h2client_options opts = client.get_options();
  opts.ping_interval = 50ms;
  opts.ping_timeout = 100ms;
  client.set_options(std::move(opts));
  auto server = co_await fake_server_session(ioctx, {localhost()}, client);
  co_await emulate_server_connection(server);

  auto h = client.send_request(make_request(client, http_method_e::GET), deadline_after(30s))
               .start_and_detach(true);
  on_scope_exit {
    h.destroy();
  };
  REQUIRE((co_await server.receive_req()).streamid == 1);
  // дальше сервер ничего не читает и на PING не отвечает
  co_await wait_until([&] { return h.done(); }, ioctx);
  REQUIRE(failed_with<timeout_exception>(h, /*processed=*/true));
  REQUIRE(!client.connected());
}

// подключиться не удалось: запрос завершается ошибкой
CLIENT_TEST("request fails when server is unreachable") {
  any_acceptor a = ioctx.create_acceptor(localhost(), /*reuse_address=*/true);
  a.listen();
  client.set_remote(endpoint(a.get_local_endpoint()));
  deadline_t deadline = deadline_after(30s);
  bool refused = false;
  SECTION("connection refused") {
    // порт освобождается, подключение к нему отклоняется сразу, дедлайн не нужен
    a.close();
    refused = true;
  }
  SECTION("server does not answer") {
    // TCP соединение попадает в очередь listen, но сервер его не принимает и ничего не отвечает.
    // Установку соединения ограничивает дедлайн запроса
    deadline = deadline_after(300ms);
  }
  auto h = client.send_request(make_request(client, http_method_e::GET), deadline).start_and_detach(true);
  on_scope_exit {
    h.destroy();
  };
  co_await wait_until([&] { return h.done(); }, ioctx);
  if (refused) {
    REQUIRE(failed_with<network_exception>(h, /*processed=*/false));
    REQUIRE(!client.connected());
  } else {
    // без TLS запрос уходит в сокет сразу после preface, и сервер мог бы его прочитать.
    // С TLS рукопожатие не завершается, и запрос не отправляется
    bool tls = bool(ioctx.server_ssl);
    REQUIRE(failed_with<timeout_exception>(h, /*processed=*/!tls));
  }
}

static std::vector<header> get_headers(internet_address addr, std::string path) {
  return {
      {":method", "GET"},
      {":path", std::move(path)},
      {":scheme", "http"},
      {":authority", addr.address().to_string()},
  };
}

// клиент сбросил стрим, пока запрос ещё собирается (тело не дослано). Сервер не отвечает на это RST_STREAM и
// продолжает обслуживать соединение
SERVER_TEST("client resets stream before request is assembled") {
  auto client = co_await fake_client_connection(ioctx, addr);
  co_await emulate_client_connection(client);

  std::vector<header> post{
      {":method", "POST"},
      {":path", "/"},
      {":scheme", "http"},
      {":authority", addr.address().to_string()},
  };
  co_await client.send_headers(1, post, /*endstream=*/false);
  co_await client.sync();
  co_await client.send_rst_stream(1, errc_e::CANCEL);

  co_await client.send_req(3, post, http_body(10, byte_t('b')));
  auto rsp = co_await client.receive_rsp();
  REQUIRE(rsp.streamid == 3);
  REQUIRE(rsp.body == http_body(10, byte_t('b')));
  co_await client.sync();
}

// обработчик по пути запроса: бросает исключение или ждёт отмены запроса
struct handler_server : h2server {
  using h2server::h2server;
  bool saw_cancel = false;
  bool fail = false;
  dd::road leader_done;
  std::optional<request_context> saved;
  std::shared_ptr<int> late_echo_alive = std::make_shared<int>();

  bool answer_before_data(const http_request& req) const noexcept override {
    return req.path == "/stream" || req.path == "/echo" || req.path == "/leader" || req.path == "/follower" ||
           req.path == "/late_echo";
  }
  static streaming_body_t echo(memory_queue_ptr q, std::shared_ptr<int> = nullptr) {
    while (!q->last_chunk_received()) {
      bytes_t data = co_await q->next_chunk();
      co_yield chunk(data, /*stable=*/false, /*end_stream=*/false);
    }
  }
  dd::task<http_response> handle_request_stream(http_request req, memory_queue_ptr q,
                                                request_context ctx) override {
    if (req.path == "/echo")
      co_return ctx.stream_response(200, {}, echo(std::move(q)));
    if (req.path == "/late_echo") {
      std::shared_ptr alive = late_echo_alive;
      while (!ctx.canceled())
        co_await yield_on_ioctx(*&ioctx());
      co_return ctx.stream_response(200, {}, echo(std::move(q), std::move(alive)));
    }
    if (req.path == "/follower") {
      leader_done.close();
      (void)co_await leader_done.wait_open();
      co_return http_response{.status = 200};
    }
    while (!q->last_chunk_received())
      (void)co_await q->next_chunk();
    if (req.path == "/leader")
      leader_done.open(dd::this_thread_executor);
    co_return http_response{.status = 200};
  }
  dd::task<http_response> handle_request(http_request req, request_context ctx) override {
    if (req.path == "/runtime_error")
      throw std::runtime_error("handler failed");
    if (req.path == "/stream_error")
      throw stream_error(errc_e::ENHANCE_YOUR_CALM, ctx.streamid(), "handler refused");
    if (req.path == "/critical_error")
      throw critical_stream_error(errc_e::NO_ERROR, ctx.streamid(), "terminate session");
    if (req.path == "/save_context")
      saved = ctx;
    if (req.path == "/wait_fail") {
      while (!fail)
        co_await yield_on_ioctx(*&ioctx());
      throw std::runtime_error("handler failed");
    }
    if (req.path == "/wait_cancel") {
      // ограничено по времени, чтобы при провале теста обработчик не держал остановку сервера
      deadline_t deadline = deadline_after(5s);
      while (!ctx.canceled() && !deadline.is_reached())
        co_await yield_on_ioctx(*&ioctx());
      saw_cancel = ctx.canceled();
    }
    co_return http_response{.status = 200};
  }
};

// исключение из обработчика сбрасывает только его стрим: обычное - INTERNAL_ERROR, stream_error - своим кодом
static dd::task<void> handler_exceptions_body(handler_server&, internet_address addr, test_io ioctx) {
  auto client = co_await fake_client_connection(ioctx, addr);
  co_await emulate_client_connection(client);
  co_await client.send_req(1, get_headers(addr, "/runtime_error"));
  co_await client.receive_rst_stream(1, errc_e::INTERNAL_ERROR);
  co_await client.send_req(3, get_headers(addr, "/stream_error"));
  co_await client.receive_rst_stream(3, errc_e::ENHANCE_YOUR_CALM);
  co_await client.send_req(5, get_headers(addr, "/"));
  auto rsp = co_await client.receive_rsp();
  REQUIRE(rsp.streamid == 5);
  REQUIRE(rsp.find_hdr(":status") == "200");
}

TEST("handler exception resets its stream") {
  run_custom_server_test(_section, "handler exception resets its stream", h2server_options{},
                         &handler_exceptions_body);
}

// клиент сбросил стрим, пока сервер ждёт его данные. Сервер ничего больше не пишет в этот стрим и продолжает
// обслуживать соединение
static dd::task<void> reset_while_waiting_data_body(handler_server&, internet_address addr, test_io ioctx) {
  auto client = co_await fake_client_connection(ioctx, addr);
  co_await emulate_client_connection(client);

  // данные ждёт обработчик, ответа ещё нет
  co_await client.send_headers(1, get_headers(addr, "/stream"), /*endstream=*/false);
  co_await client.sync();
  co_await client.send_rst_stream(1, errc_e::CANCEL);
  // если сервер что-то написал в сброшенный стрим, sync завершит тест с ошибкой
  co_await client.sync();

  // данные ждёт канал, который пишет тело ответа
  co_await client.send_headers(3, get_headers(addr, "/echo"), /*endstream=*/false);
  REQUIRE((co_await client.receive_frame(deadline_after(5s))).hdr.type == frame_e::HEADERS);
  co_await client.send_rst_stream(3, errc_e::CANCEL);
  co_await client.sync();
}

TEST("client resets stream while server waits for its data") {
  run_custom_server_test(_section, "client resets stream while server waits for its data", h2server_options{},
                         &reset_while_waiting_data_body);
}

// последние данные пришли, пока канал ответа ждёт окно на отправку предыдущих. Они тоже должны быть прочитаны
static dd::task<void> last_data_while_writing_body(handler_server&, internet_address addr, test_io ioctx) {
  auto client = co_await fake_client_connection(ioctx, addr);
  co_await client.send_client_magic();
  std::vector<byte_t> settings;
  settings_frame::form(settings_t{.initial_stream_window_size = 0}, std::back_inserter(settings));
  co_await client.send_raw_frame(std::move(settings));
  (void)co_await client.receive_settings();
  co_await client.receive_settings_ack();
  co_await client.send_settings_ack();

  co_await client.send_headers(1, get_headers(addr, "/echo"), /*endstream=*/false);
  h2test_frame f = co_await client.next_frame(deadline_after(5s), ping_e::RESPONSE, window_e::SKIP);
  REQUIRE(f.hdr.type == frame_e::HEADERS);
  co_await client.send_data(1, "first", /*end_stream=*/false);
  co_await client.sync();
  co_await client.send_data(1, "second", /*end_stream=*/true);
  co_await client.sync();
  co_await client.send_window_size_increment(1, 100);

  std::string received;
  do {
    f = co_await client.receive_data(1);
    received.append(f.data.begin(), f.data.end());
  } while (!(f.hdr.flags & flags::END_STREAM));
  REQUIRE_EQ(received, "firstsecond");
}

TEST("last data received while response channel is writing") {
  run_custom_server_test(_section, "last data received while response channel is writing", h2server_options{},
                         &last_data_while_writing_body);
}

// клиент сбросил стрим до того, как обработчик вернул канал ответа. Канал не запускается и уничтожается
static dd::task<void> reset_before_streaming_response_body(handler_server& server, internet_address addr,
                                                           test_io ioctx) {
  auto client = co_await fake_client_connection(ioctx, addr);
  co_await emulate_client_connection(client);
  co_await client.send_headers(1, get_headers(addr, "/late_echo"), /*endstream=*/false);
  co_await client.sync();
  REQUIRE(server.late_echo_alive.use_count() == 2);
  co_await client.send_rst_stream(1, errc_e::CANCEL);
  co_await wait_until([&] { return server.late_echo_alive.use_count() == 1; }, ioctx);
}

TEST("client resets stream before streaming response") {
  run_custom_server_test(_section, "client resets stream before streaming response", h2server_options{},
                         &reset_before_streaming_response_body);
}

// последний кадр запроса будит обработчик, тот сразу отвечает, и стрим завершается прямо во время обработки
// этого кадра
static dd::task<void> stream_finished_by_last_frame_body(handler_server& server, internet_address addr,
                                                         test_io ioctx) {
  auto client = co_await fake_client_connection(ioctx, addr);
  co_await emulate_client_connection(client);
  for (stream_id_t id : {1, 5}) {
    // сохранённый контекст держит первый стрим, поэтому для второго создаётся новый. Затем первый занимает
    // единственное место среди переиспользуемых, и завершённый второй удаляется
    co_await client.send_req(id, get_headers(addr, "/save_context"));
    REQUIRE((co_await client.receive_rsp()).streamid == id);
    co_await client.send_headers(id + 2, get_headers(addr, "/stream"), /*endstream=*/false);
    co_await client.sync();
    server.saved.reset();
    if (id == 1)
      co_await client.send_data(id + 2, "data", /*end_stream=*/true);
    else {
      std::vector<header> hdrs{{"trailer", "value"}};
      co_await client.send_headers(id + 2, std::move(hdrs), /*endstream=*/true);
    }
    REQUIRE((co_await client.receive_rsp()).streamid == id + 2);
  }
}

TEST("stream finished while its last frame is handled") {
  run_custom_server_test(_section, "stream finished while its last frame is handled",
                         h2server_options{.max_concurrent_streams = 1}, &stream_finished_by_last_frame_body);
}

// при завершении сессии отмена одного стрима завершает обработчик другого
static dd::task<void> terminate_linked_streams_body(handler_server& server, internet_address addr,
                                                    test_io ioctx) {
  auto client = co_await fake_client_connection(ioctx, addr);
  co_await emulate_client_connection(client);
  // стримы попадают в одну корзину responses, при любом порядке обхода /follower не первый
  co_await client.send_headers(1, get_headers(addr, "/leader"), /*endstream=*/false);
  co_await client.send_headers(17, get_headers(addr, "/follower"), /*endstream=*/false);
  co_await client.send_headers(33, get_headers(addr, "/leader"), /*endstream=*/false);
  co_await client.sync();
  co_await server.terminate();
  REQUIRE(server.sessions_count() == 0);
}

TEST("terminate when streams wait for each other") {
  run_custom_server_test(_section, "terminate when streams wait for each other", h2server_options{},
                         &terminate_linked_streams_body);
}

// critical_stream_error завершает сессию вместе с остальными её стримами
static dd::task<void> critical_error_body(handler_server& server, internet_address addr, test_io ioctx) {
  auto client = co_await fake_client_connection(ioctx, addr);
  co_await emulate_client_connection(client);
  // обработчик ждёт тело запроса
  co_await client.send_headers(1, get_headers(addr, "/stream"), /*endstream=*/false);
  // запрос ещё не собран
  co_await client.send_headers(3, get_headers(addr, "/"), /*endstream=*/false);
  co_await client.sync();
  co_await client.send_req(5, get_headers(addr, "/critical_error"));
  co_await wait_until([&] { return server.sessions_count() == 0; }, ioctx);
}

TEST("critical_stream_error finishes session with active streams") {
  run_custom_server_test(_section, "critical_stream_error finishes session with active streams",
                         h2server_options{}, &critical_error_body);
}

// последний обработчик бросил исключение во время shutdown, сессия завершается сразу, а не по idle_timeout
static dd::task<void> exception_while_shutdown_body(handler_server& server, internet_address addr,
                                                    test_io ioctx) {
  auto client = co_await fake_client_connection(ioctx, addr);
  co_await emulate_client_connection(client);
  co_await client.send_req(1, get_headers(addr, "/wait_fail"));
  co_await client.sync();
  server.shutdown().start_and_detach();
  co_await client.receive_goaway(/*last_streamid=*/1, errc_e::NO_ERROR, ping_e::RESPONSE);
  server.fail = true;
  co_await client.receive_rst_stream(1, errc_e::INTERNAL_ERROR);
  co_await wait_until([&] { return server.sessions_count() == 0; }, ioctx);
}

TEST("shutdown ends after handler exception") {
  run_custom_server_test(_section, "shutdown ends after handler exception", h2server_options{},
                         &exception_while_shutdown_body);
}

// клиент закрыл соединение, пока обработчик работает: обработчик видит отмену, сессия завершается
static dd::task<void> connection_closed_while_handling_body(handler_server& server, internet_address addr,
                                                            test_io ioctx) {
  auto client = co_await fake_client_connection(ioctx, addr);
  co_await emulate_client_connection(client);
  co_await client.send_req(1, get_headers(addr, "/wait_cancel"));
  // запрос принят и обработчик запущен
  co_await client.sync();
  client.close();
  co_await wait_until([&] { return server.saw_cancel; }, ioctx);
  co_await wait_until([&] { return server.sessions_count() == 0; }, ioctx);
}

TEST("connection closed while handler runs") {
  run_custom_server_test(_section, "connection closed while handler runs", h2server_options{},
                         &connection_closed_while_handling_body);
}

REGISTER_TEST_LISTENER(moko3::gtest_listener);
MOKO3_MAIN;
