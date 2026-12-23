#include "test_connection.hpp"

#include <moko3/moko3.hpp>

using namespace hidi;

static const byte_t BODY_PART[] = {'a', 'b', 'c'};

// вторая часть тела отдаётся только после `send_second`
static streaming_body_t two_parts_body(const bool& send_second, bool& second_yielded, any_io_context_ref io) {
  co_yield std::span<const byte_t>(BODY_PART);
  co_await wait_until([&] { return send_second; }, io);
  second_yielded = true;
  co_yield std::span<const byte_t>(BODY_PART);
}

// on_header бросает исключение, пока тело запроса ещё отправляется. Клиент отменяет стрим (RST_STREAM) и
// после этого не должен отправлять по нему DATA
CLIENT_TEST("user exception in on_header stops sending request body") {
  auto server = co_await fake_server_session(ioctx, {localhost()}, client);
  co_await emulate_server_connection(server);

  bool send_second = false;
  bool second_yielded = false;
  bool user_exception = false;
  auto on_header = [](std::string_view, std::string_view) { throw std::runtime_error("user exception"); };
  auto request = [&]() -> dd::task<void> {
    http_request req;
    req.method = http_method_e::PUT;
    req.path = "/";
    req.authority = client.get_remote().to_string();
    stream_body_maker_t body = [&](headers_vector&, request_context) {
      return two_parts_body(send_second, second_yielded, ioctx);
    };
    try {
      (void)co_await client.send_streaming_request(&on_header, nullptr, std::move(req), std::move(body),
                                                   deadline_after(10s));
    } catch (std::runtime_error&) {
      user_exception = true;
    }
  };
  auto handle = request().start_and_detach(/*stop_at_end=*/true);
  on_scope_exit {
    handle.destroy();
  };

  for (;;) {
    h2test_frame f = co_await server.receive_frame(deadline_after(5s));
    if (f.hdr.type == frame_e::HEADERS)
      break;
  }
  (void)co_await server.receive_data(1);

  std::vector<header> hdrs{{":status", "200"}, {"x-header", "value"}};
  co_await server.send_headers(1, std::move(hdrs), /*endstream=*/false);
  co_await server.receive_rst_stream(1, errc_e::CANCEL);
  co_await wait_until([&] { return user_exception; }, ioctx);

  send_second = true;
  co_await wait_until([&] { return second_yielded; }, ioctx);
  // DATA по отменённому стриму завершит sync с ошибкой
  co_await server.sync();
}

static http_request make_request(h2client& client, http_method_e method = http_method_e::GET) {
  http_request req;
  req.method = method;
  req.path = "/";
  req.authority = client.get_remote().to_string();
  return req;
}

// канал CONNECT, читает данные от сервера до EOF
static streaming_body_t tunnel_reader(memory_queue_ptr q, bool& started, bool& ended, bool& aborted) {
  started = true;
  while (!q->last_chunk_received())
    (void)co_await q->next_chunk();
  aborted = q->aborted();
  ended = true;
  co_return;
}

// Запрос отменяется уничтожением его корутины на разных стадиях. Если HEADERS уже отправлены, сервер получает
// RST_STREAM и больше ничего по этому стриму, а соединение продолжает работать. Туннель CONNECT также
// отменяется сервером: канал видит оборванные данные (memory_queue::aborted)
CLIENT_TEST("request canceled by destroy") {
  h2client_options opts = client.get_options();
  // иначе запрос не ждёт установки соединения
  opts.allow_requests_before_server_settings = false;
  client.set_options(std::move(opts));
  auto server = co_await fake_server_session(ioctx, {localhost()}, client);
  server.set_max_concurrent_streams(1);

  using handle_t =
      decltype(client.send_request(make_request(client), deadline_t::never()).start_and_detach(true));
  // HEADERS запроса с телом (receive_req ожидает тело одним DATA)
  auto receive_headers = [&]() -> dd::task<void> {
    for (;;) {
      h2test_frame f = co_await server.receive_frame(deadline_after(5s));
      if (f.hdr.type != frame_e::HEADERS)
        continue;
      // декодер фейкового сервера должен остаться синхронизирован с кодировщиком клиента
      hpack::ignore_headers_block(server.get_inner_connection()->decoder, f.data);
      co_return;
    }
  };
  std::vector<header> ok{{":status", "200"}};

  SECTION("waiting for connection") {
    handle_t h = client.send_request(make_request(client), deadline_after(10s)).start_and_detach(true);
    h.destroy();
  }
  co_await emulate_server_connection(server);

  SECTION("waiting for free stream slot") {
    handle_t active = client.send_request(make_request(client), deadline_after(10s)).start_and_detach(true);
    on_scope_exit {
      active.destroy();
    };
    REQUIRE((co_await server.receive_req()).streamid == 1);
    handle_t queued = client.send_request(make_request(client), deadline_after(10s)).start_and_detach(true);
    queued.destroy();
    // для неотправленного запроса ничего не отправляется
    co_await server.sync();
    co_await server.send_rsp(1, ok);
    co_await wait_until([&] { return active.done(); }, ioctx);
    REQUIRE(active.promise().result_or_rethrow().status == 200);
  }
  SECTION("waiting for response") {
    handle_t h = client.send_request(make_request(client), deadline_after(10s)).start_and_detach(true);
    REQUIRE((co_await server.receive_req()).streamid == 1);
    h.destroy();
    co_await server.receive_rst_stream(1, errc_e::CANCEL);
  }
  SECTION("sending body") {
    http_request req = make_request(client, http_method_e::PUT);
    // больше начального окна, писатель ждёт WINDOW_UPDATE
    req.body.resize(2 * INITIAL_WINDOW_SIZE_FOR_CONNECTION_OVERALL);
    handle_t h = client.send_request(std::move(req), deadline_after(10s)).start_and_detach(true);
    co_await receive_headers();
    size_t received = 0;
    while (received < INITIAL_WINDOW_SIZE_FOR_CONNECTION_OVERALL)
      received += (co_await server.receive_data(1)).hdr.length;
    h.destroy();
    co_await server.receive_rst_stream(1, errc_e::CANCEL);
    co_await server.send_window_size_increment(1, INITIAL_WINDOW_SIZE_FOR_CONNECTION_OVERALL);
    co_await server.send_window_size_increment(0, INITIAL_WINDOW_SIZE_FOR_CONNECTION_OVERALL);
  }
  SECTION("sending streaming body") {
    bool send_second = false;
    bool second_yielded = false;
    stream_body_maker_t body = [&](headers_vector&, request_context) {
      return two_parts_body(send_second, second_yielded, ioctx);
    };
    auto h = client
                 .send_streaming_request(make_request(client, http_method_e::PUT), std::move(body),
                                         deadline_after(10s))
                 .start_and_detach(true);
    co_await receive_headers();
    (void)co_await server.receive_data(1);
    h.destroy();
    co_await server.receive_rst_stream(1, errc_e::CANCEL);
    send_second = true;
    co_await wait_until([&] { return second_yielded; }, ioctx);
  }
  SECTION("CONNECT tunnel") {
    bool started = false;
    bool ended = false;
    bool aborted = false;
    auto makestream = [&](http_response, memory_queue_ptr q, request_context) {
      return tunnel_reader(std::move(q), started, ended, aborted);
    };
    auto h = client
                 .send_connect_request(make_request(client, http_method_e::CONNECT), makestream,
                                       deadline_after(10s))
                 .start_and_detach(true);
    co_await receive_headers();
    co_await server.send_headers(1, ok, /*endstream=*/false);
    co_await wait_until([&] { return started; }, ioctx);
    h.destroy();
    co_await server.receive_rst_stream(1, errc_e::CANCEL);
    // канал не должен ждать данных вечно
    co_await wait_until([&] { return ended; }, ioctx);
    REQUIRE(aborted);
  }
  SECTION("CONNECT tunnel reset by server") {
    bool started = false;
    bool ended = false;
    bool aborted = false;
    auto makestream = [&](http_response, memory_queue_ptr q, request_context) {
      return tunnel_reader(std::move(q), started, ended, aborted);
    };
    auto h = client
                 .send_connect_request(make_request(client, http_method_e::CONNECT), makestream,
                                       deadline_after(10s))
                 .start_and_detach(true);
    on_scope_exit {
      h.destroy();
    };
    co_await receive_headers();
    co_await server.send_headers(1, ok, /*endstream=*/false);
    co_await wait_until([&] { return started; }, ioctx);
    co_await server.send_rst_stream(1, errc_e::CANCEL);
    co_await wait_until([&] { return ended && h.done(); }, ioctx);
    REQUIRE(aborted);
  }
  // по отменённому стриму больше ничего не отправляется, иначе sync завершится с ошибкой
  co_await server.sync();

  // соединение продолжает работать
  handle_t h = client.send_request(make_request(client), deadline_after(10s)).start_and_detach(true);
  on_scope_exit {
    h.destroy();
  };
  stream_id_t id = (co_await server.receive_req()).streamid;
  co_await server.send_rsp(id, ok);
  co_await wait_until([&] { return h.done(); }, ioctx);
  REQUIRE(h.promise().result_or_rethrow().status == 200);
}

// как when_any: первый завершившийся запрос отменяет второй
static dd::task<void> request_then_cancel(h2client& client, std::coroutine_handle<>& other) {
  (void)co_await client.send_request(nullptr, nullptr, make_request(client), deadline_after(10s));
  std::exchange(other, nullptr).destroy();
}

// завершение запроса будит пользователя посреди обхода всех запросов, и он отменяет следующий
CLIENT_TEST("request canceled while connection finishes requests") {
  const bool queued = GENERATE(false, true);  // запросы не отправлены, ждут MAX_CONCURRENT_STREAMS
  auto server = co_await fake_server_session(ioctx, {localhost()}, client);
  if (queued)
    server.set_max_concurrent_streams(0);
  co_await emulate_server_connection(server);
  co_await server.sync();

  std::coroutine_handle<> second;
  request_then_cancel(client, second).start_and_detach();
  second = client.send_request(make_request(client), deadline_after(10s)).start_and_detach(true);
  if (!queued)
    (void)co_await server.receive_streams(2);

  SECTION("GOAWAY") {
    co_await server.send_goaway(0, errc_e::NO_ERROR);
  }
  SECTION("connection drop") {
    server.close();
  }
  co_await wait_until([&] { return !second; }, ioctx);
}

// подключиться не удалось, первый запрос завершается ошибкой и отменяет второй, который ещё ждёт соединения
CLIENT_TEST("request canceled while waiting for connection") {
  any_acceptor a = ioctx.create_acceptor(localhost(), /*reuse_address=*/true);
  a.listen();
  client.set_remote(endpoint(a.get_local_endpoint()));
  a.close();  // подключение отклоняется

  std::coroutine_handle<> second;
  request_then_cancel(client, second).start_and_detach();
  second = client.send_request(make_request(client), deadline_after(10s)).start_and_detach(true);
  co_await wait_until([&] { return !second; }, ioctx);
}

// https://www.rfc-editor.org/rfc/rfc9113.html#section-8.5
// CONNECT содержит :method и :authority (адрес, куда серверу подключиться), без :scheme и :path
CLIENT_TEST("CONNECT request contains :authority") {
  auto server = co_await fake_server_session(ioctx, {localhost()}, client);
  co_await emulate_server_connection(server);

  http_request req = make_request(client, http_method_e::CONNECT);
  req.authority = "example.com:443";
  auto makestream = [](http_response, memory_queue_ptr, request_context) -> streaming_body_t { co_return; };
  auto h =
      client.send_connect_request(std::move(req), makestream, deadline_after(10s)).start_and_detach(true);
  on_scope_exit {
    h.destroy();
  };
  hdrs_and_data r;
  for (;;) {
    h2test_frame f = co_await server.receive_frame(deadline_after(5s));
    if (f.hdr.type != frame_e::HEADERS)
      continue;
    hpack::decode_headers_block(server.get_inner_connection()->decoder, f.data,
                                [&](std::string_view name, std::string_view value) {
                                  r.headers.push_back({std::string(name), std::string(value)});
                                });
    break;
  }
  REQUIRE(r.find_hdr(":method") == "CONNECT");
  REQUIRE(r.find_hdr(":authority") == "example.com:443");
  REQUIRE(r.find_hdr(":path").empty());
  REQUIRE(r.find_hdr(":scheme").empty());
}

// Ответ на CONNECT с END_STREAM в HEADERS означает, что туннеля нет. Отказ (например 407 от прокси)
// бросается вместе с заголовками, а не теряется за ошибкой отмены
CLIENT_TEST("CONNECT rejected without body throws connect_rejected") {
  auto server = co_await fake_server_session(ioctx, {localhost()}, client);
  co_await emulate_server_connection(server);
  auto makestream = [](http_response, memory_queue_ptr, request_context) -> streaming_body_t { co_return; };
  auto h =
      client
          .send_connect_request(make_request(client, http_method_e::CONNECT), makestream, deadline_after(10s))
          .start_and_detach(true);
  on_scope_exit {
    h.destroy();
  };
  for (;;) {
    h2test_frame f = co_await server.receive_frame(deadline_after(5s));
    if (f.hdr.type != frame_e::HEADERS)
      continue;
    hpack::ignore_headers_block(server.get_inner_connection()->decoder, f.data);
    break;
  }
  std::vector<header> rejected{{":status", "407"}, {"proxy-authenticate", "Basic"}};
  co_await server.send_headers(1, rejected, /*endstream=*/true);
  co_await wait_until([&] { return h.done(); }, ioctx);
  try {
    (void)h.promise().result_or_rethrow();
    REQUIRE(false);
  } catch (connect_rejected& e) {
    REQUIRE_EQ(e.status, 407);
    REQUIRE(e.processed);
    REQUIRE(e.headers == headers_vector{{"proxy-authenticate", "Basic"}});
  }
  // туннель не начинается, по завершённому стриму ничего не отправляется
  co_await server.sync();
}

// блок заголовков декодируется до конца, даже если on_header бросил исключение: иначе заголовки после
// исключения не попадут в таблицу HPACK декодера и она разойдётся с таблицей сервера на всё соединение
CLIENT_TEST("user exception from on_header keeps hpack decoder in sync") {
  auto server = co_await fake_server_session(ioctx, {localhost()}, client);
  co_await emulate_server_connection(server);
  // сервер кэширует оба заголовка, следующий ответ ссылается на них индексами
  std::vector<header> hdrs{{":status", "200"}, {"x-first", "1"}, {"x-second", "2"}};
  auto on_header = [](std::string_view, std::string_view) { throw std::runtime_error("user exception"); };
  auto h1 = client.send_request(&on_header, nullptr, make_request(client), deadline_after(10s))
                .start_and_detach(/*stop_at_end=*/true);
  on_scope_exit {
    h1.destroy();
  };
  stream_id_t streamid = (co_await server.receive_req()).streamid;
  co_await server.send_headers(streamid, hdrs, /*endstream=*/true);
  co_await wait_until([&] { return h1.done(); }, ioctx);
  // запрос с исключением пользователя завершается отменой
  co_await server.receive_rst_stream(streamid, errc_e::CANCEL);

  auto h2 =
      client.send_request(make_request(client), deadline_after(10s)).start_and_detach(/*stop_at_end=*/true);
  on_scope_exit {
    h2.destroy();
  };
  streamid = (co_await server.receive_req()).streamid;
  co_await server.send_headers(streamid, hdrs, /*endstream=*/true);
  co_await wait_until([&] { return h2.done(); }, ioctx);
  http_response rsp = h2.promise().result_or_rethrow();
  REQUIRE(std::ranges::find(rsp.headers, http_header{"x-first", "1"}) != rsp.headers.end());
  REQUIRE(std::ranges::find(rsp.headers, http_header{"x-second", "2"}) != rsp.headers.end());
}

// https://www.rfc-editor.org/rfc/rfc9113.html#section-8.1.1
// некорректный ответ - ошибка стрима: запрос завершается исключением, соединение продолжает работать
CLIENT_TEST("malformed response headers is stream error") {
  auto server = co_await fake_server_session(ioctx, {localhost()}, client);
  co_await emulate_server_connection(server);
  std::vector<header> hdrs{{":status", "200"}};
  SECTION("uppercase name") {
    hdrs.push_back({"X-Upper", "1"});
  }
  SECTION("pseudoheader after :status") {
    hdrs.push_back({":path", "/"});
  }
  SECTION("connection-specific header") {
    hdrs.push_back({"connection", "keep-alive"});
  }
  hdrs.push_back({"x-after", "2"});

  auto h1 =
      client.send_request(make_request(client), deadline_after(10s)).start_and_detach(/*stop_at_end=*/true);
  on_scope_exit {
    h1.destroy();
  };
  stream_id_t streamid = (co_await server.receive_req()).streamid;
  co_await server.send_headers(streamid, hdrs, /*endstream=*/true);
  co_await wait_until([&] { return h1.done(); }, ioctx);
  bool stream_error_thrown = false;
  try {
    (void)h1.promise().result_or_rethrow();
  } catch (stream_error& e) {
    stream_error_thrown = true;
    REQUIRE(e.processed);
  }
  REQUIRE(stream_error_thrown);
  co_await server.receive_rst_stream(streamid, errc_e::CANCEL);

  // соединение живо, таблица HPACK не разошлась ("x-after" закэширован после некорректного заголовка)
  auto h2 =
      client.send_request(make_request(client), deadline_after(10s)).start_and_detach(/*stop_at_end=*/true);
  on_scope_exit {
    h2.destroy();
  };
  streamid = (co_await server.receive_req()).streamid;
  std::vector<header> ok{{":status", "200"}, {"x-after", "2"}};
  co_await server.send_headers(streamid, ok, /*endstream=*/true);
  co_await wait_until([&] { return h2.done(); }, ioctx);
  http_response rsp = h2.promise().result_or_rethrow();
  REQUIRE(std::ranges::find(rsp.headers, http_header{"x-after", "2"}) != rsp.headers.end());
}

// Исключение из on_header завершает задачу запроса, как обычное исключение: задача доходит до конца при
// любом способе запуска, а клиент не считает запрос активным
CLIENT_TEST("user exception completes request task") {
  auto server = co_await fake_server_session(ioctx, {localhost()}, client);
  co_await emulate_server_connection(server);
  auto on_header = [](std::string_view, std::string_view) { throw std::runtime_error("user exception"); };
  auto request = [&] {
    return client.send_request(&on_header, nullptr, make_request(client), deadline_after(10s));
  };
  auto send_response = [&]() -> dd::task<void> {
    (void)co_await server.receive_req();
    std::vector<header> hdrs{{":status", "200"}, {"x-header", "value"}};
    co_await server.send_headers(1, std::move(hdrs), /*endstream=*/false);
  };
  auto is_user_exception = [](auto& promise) {
    try {
      (void)promise.result_or_rethrow();
    } catch (std::runtime_error&) {
      return true;
    }
    return false;
  };
  SECTION("co_await after start()") {
    bool caught = false;
    auto waiter = [&]() -> dd::task<void> {
      auto started = request().start();
      try {
        (void)co_await started;
      } catch (std::runtime_error&) {
        caught = true;
      }
    };
    auto h = waiter().start_and_detach(/*stop_at_end=*/true);
    on_scope_exit {
      h.destroy();
    };
    co_await send_response();
    co_await wait_until([&] { return caught; }, ioctx);
  }
  SECTION("start_and_detach(true)") {
    auto h = request().start_and_detach(/*stop_at_end=*/true);
    on_scope_exit {
      h.destroy();
    };
    co_await send_response();
    co_await wait_until([&] { return h.done(); }, ioctx);
    REQUIRE(is_user_exception(h.promise()));
  }
  REQUIRE(client.count_active_requests() == 0);
}

// контекст заполнен, пока запрос выполняется: статус известен в колбэках до конца стрима, трейлеры отличаются
// по end_stream_received
CLIENT_TEST("client request context") {
  auto server = co_await fake_server_session(ioctx, {localhost()}, client);
  co_await emulate_server_connection(server);

  struct seen_header {
    std::string name;
    int status;
    bool end_stream;
  };
  client_request_context ctx;
  std::vector<seen_header> headers;
  std::vector<int> data_statuses;
  std::vector<stream_id_t> streamids;
  auto on_header = [&](std::string_view name, std::string_view) {
    headers.push_back({std::string(name), ctx.status(), ctx.end_stream_received()});
    streamids.push_back(ctx.streamid());
  };
  auto on_data = [&](std::span<const byte_t>, bool) {
    data_statuses.push_back(ctx.status());
    streamids.push_back(ctx.streamid());
  };
  auto check_empty = [&] {
    REQUIRE(!ctx);
    REQUIRE(ctx.status() == 0);
    REQUIRE(ctx.streamid() == 0);
    REQUIRE(!ctx.end_stream_received());
    REQUIRE(!ctx.canceled());
    REQUIRE(ctx.owner_ioctx() == nullptr);
  };
  check_empty();

  SECTION("interim, headers, data, trailers") {
    auto h = client.send_request(ctx, &on_header, &on_data, make_request(client), deadline_after(10s))
                 .start_and_detach(/*stop_at_end=*/true);
    on_scope_exit {
      h.destroy();
    };
    stream_id_t streamid = (co_await server.receive_req()).streamid;
    // стрим создан, HEADERS ответа ещё нет
    REQUIRE(ctx);
    REQUIRE(ctx.status() == 0);
    REQUIRE(ctx.streamid() == streamid);
    REQUIRE(ctx.owner_ioctx() != nullptr);

    std::vector<header> hdrs1{{":status", "103"}, {"x-interim", "1"}};
    co_await server.send_headers(streamid, hdrs1, /*endstream=*/false);
    std::vector<header> hdrs2{{":status", "404"}, {"x-header", "1"}};
    co_await server.send_headers(streamid, hdrs2, /*endstream=*/false);
    co_await server.send_data(streamid, "abc", /*end_stream=*/false);
    std::vector<header> hdrs3{{"x-trailer", "1"}};
    co_await server.send_headers(streamid, hdrs3, /*endstream=*/true);
    co_await wait_until([&] { return h.done(); }, ioctx);

    REQUIRE(h.promise().result_or_rethrow() == 404);
    REQUIRE(headers.size() == 3);
    REQUIRE(headers[0].name == "x-interim" && headers[0].status == 103 && !headers[0].end_stream);
    REQUIRE(headers[1].name == "x-header" && headers[1].status == 404 && !headers[1].end_stream);
    REQUIRE(headers[2].name == "x-trailer" && headers[2].status == 404 && headers[2].end_stream);
    // DATA и пустой последний кусок после трейлеров
    REQUIRE(data_statuses == std::vector{404, 404});
    REQUIRE(std::ranges::all_of(streamids, [&](stream_id_t id) { return id == streamid; }));
  }
  SECTION("headers with END_STREAM are not trailers") {
    auto h = client.send_request(ctx, &on_header, &on_data, make_request(client), deadline_after(10s))
                 .start_and_detach(/*stop_at_end=*/true);
    on_scope_exit {
      h.destroy();
    };
    stream_id_t streamid = (co_await server.receive_req()).streamid;
    std::vector<header> hdrs{{":status", "204"}, {"x-header", "1"}};
    co_await server.send_headers(streamid, hdrs, /*endstream=*/true);
    co_await wait_until([&] { return h.done(); }, ioctx);

    REQUIRE(h.promise().result_or_rethrow() == 204);
    REQUIRE(headers.size() == 1);
    REQUIRE(headers[0].status == 204 && !headers[0].end_stream);
    REQUIRE(data_statuses.empty());
  }
  // после запроса контекст пуст и пригоден для следующего
  check_empty();
}

// DATA стрима `id` до END_STREAM. Трейлеров (HEADERS) не ожидается
static dd::task<std::vector<h2test_frame>> receive_data_until_end_stream(test_h2connection& server,
                                                                         stream_id_t id) {
  std::vector<h2test_frame> frames;
  for (;;) {
    h2test_frame f =
        co_await server.next_frame(deadline_after(5s), ping_e::RESPONSE, window_e::SKIP,
                                   std::source_location::current(), /*answer_window_update=*/true);
    REQUIRE(f.hdr.type == frame_e::DATA);
    REQUIRE_EQ(f.hdr.streamid, id);
    const bool end = f.hdr.flags & flags::END_STREAM;
    frames.push_back(std::move(f));
    if (end)
      co_return frames;
  }
}

static std::string concat_data(const std::vector<h2test_frame>& frames) {
  std::string s;
  for (const h2test_frame& f : frames)
    s.append(f.data.begin(), f.data.end());
  return s;
}

// последний кусок с chunk::end_stream, после него канал завершается
static streaming_body_t body_ending_with_end_stream(bool stable) {
  co_yield chunk(std::string_view("abc"), stable);
  co_yield chunk(std::string_view("def"), stable, /*end_stream=*/true);
}

// END_STREAM уходит с последним куском, без пустого DATA. Трейлеры после него не отправляются, даже если
// их заполнили
CLIENT_TEST("streaming body ends with chunk::end_stream") {
  auto server = co_await fake_server_session(ioctx, {localhost()}, client);
  co_await emulate_server_connection(server);

  // stable на буферизованном соединении - запись без копирования
  const bool stable = GENERATE(false, true);
  stream_body_maker_t body = [&](headers_vector& trailers, request_context) {
    trailers = {{"x-trailer", "value"}};
    return body_ending_with_end_stream(stable);
  };
  int status = 0;
  auto request = [&]() -> dd::task<void> {
    http_response rsp = co_await client.send_streaming_request(make_request(client, http_method_e::PUT),
                                                               std::move(body), deadline_after(5s));
    status = rsp.status;
  };
  request().start_and_detach();

  h2test_frame h = co_await server.next_frame(deadline_after(5s), ping_e::RESPONSE, window_e::SKIP);
  REQUIRE(h.hdr.type == frame_e::HEADERS);
  REQUIRE(!(h.hdr.flags & flags::END_STREAM));
  std::vector<h2test_frame> frames = co_await receive_data_until_end_stream(server, h.hdr.streamid);
  REQUIRE_EQ(concat_data(frames), "abcdef");
  for (const h2test_frame& f : frames)
    REQUIRE(!f.data.empty());
  std::vector<header> headers{{":status", "200"}};
  co_await server.send_rsp(h.hdr.streamid, headers);
  co_await wait_until([&] { return status != 0; }, ioctx);
  REQUIRE_EQ(status, 200);
  // трейлеров нет
  co_await server.sync();
}

// тело больше окна стрима отправляется кусками (не блокируя другие стримы), END_STREAM - с последним из них
CLIENT_TEST("big body ends without empty DATA") {
  auto server = co_await fake_server_session(ioctx, {localhost()}, client);
  co_await emulate_server_connection(server);

  http_request req = make_request(client, http_method_e::PUT);
  std::string expected(200'000, 'x');
  for (size_t i = 0; i < expected.size(); ++i)
    expected[i] = char('a' + i % 26);
  req.body.assign(expected.begin(), expected.end());
  int status = 0;
  auto request = [&]() -> dd::task<void> {
    http_response rsp = co_await client.send_request(std::move(req), deadline_after(5s));
    status = rsp.status;
  };
  request().start_and_detach();

  h2test_frame h = co_await server.next_frame(deadline_after(5s), ping_e::RESPONSE, window_e::SKIP);
  REQUIRE(h.hdr.type == frame_e::HEADERS);
  REQUIRE(!(h.hdr.flags & flags::END_STREAM));
  std::vector<h2test_frame> frames = co_await receive_data_until_end_stream(server, h.hdr.streamid);
  REQUIRE(concat_data(frames) == expected);
  REQUIRE(!frames.back().data.empty());
  std::vector<header> headers{{":status", "200"}};
  co_await server.send_rsp(h.hdr.streamid, headers);
  co_await wait_until([&] { return status != 0; }, ioctx);
  REQUIRE_EQ(status, 200);
  co_await server.sync();
}

TEST("reuse_for_response gives request memory") {
  http_request req;
  req.headers = {{"user-agent", "a long enough user agent string"}, {"accept", "*/*"}};
  std::string_view body = "request body";
  req.body.assign(body.begin(), body.end());
  // строка длиннее SSO: по адресу видно, что ответ пишет в память запроса
  const char* hdrs = req.headers.front().hvalue.data();
  size_t hdrs_cap = req.headers.capacity();
  const byte_t* data = req.body.data();
  size_t data_cap = req.body.capacity();

  http_response rsp = req.reuse_for_response();
  REQUIRE_EQ(rsp.status, 0);

  REQUIRE(rsp.headers.empty());
  REQUIRE_EQ(rsp.headers.capacity(), hdrs_cap);
  rsp.headers.push_back("server", "another header value");  // не длиннее строки запроса
  REQUIRE(rsp.headers.front().hvalue.data() == hdrs);
  REQUIRE(rsp.body.empty());
  REQUIRE(rsp.body.data() == data);
  REQUIRE_EQ(rsp.body.capacity(), data_cap);

  REQUIRE(req.headers.capacity() == 0);
}

REGISTER_TEST_LISTENER(moko3::gtest_listener);
MOKO3_MAIN;
