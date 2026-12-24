
#include "test_connection.hpp"

#include <moko3/moko3.hpp>

using namespace hidi;

// Клиент получает GOAWAY(NO_ERROR) пока на соединении идёт запрос. После этого на этом соединении нельзя
// открывать новые стримы: новый запрос должен дождаться завершения старого соединения и уйти в новое.
CLIENT_TEST("client does not open new streams after graceful GOAWAY") {
  any_acceptor acceptor = ioctx.create_acceptor(localhost(), /*reuse_address=*/false);
  acceptor.listen();
  // если клиент не переподключится, то accept второго соединения завершится ошибкой и тест упадёт, а не
  // зависнет
  any_timer watchdog = ioctx.create_timer(timer_precision::exact);
  watchdog.set_callback([&](bool canceled) {
    if (!canceled)
      acceptor.close();
  });
  watchdog.arm(deadline_after(5s).tp);
  on_scope_exit {
    watchdog.cancel();
  };

  client.try_connect(acceptor.get_local_endpoint(), deadline_after(5s)).start_and_detach();
  io_error_code ec;
  any_connection_t tcp1 = co_await acceptor.accept(ec);
  REQUIRE(!ec);
  co_await tcp1.handshake(ec, /*is_client=*/false);
  REQUIRE(!ec);
  test_h2connection server(new h2connection(std::move(tcp1), *&ioctx), /*client=*/false);
  co_await emulate_server_connection(server);

  auto make_request = [&](std::string path) {
    http_request req;
    req.method = http_method_e::GET;
    req.path = std::move(path);
    req.scheme = scheme_e::HTTP;
    req.authority = client.get_remote().to_string();
    return req;
  };

  // запрос A, на который сервер пока не отвечает
  auto handle_a =
      client.send_request(make_request("/a"), deadline_after(10s)).start_and_detach(/*stop_at_end=*/true);
  on_scope_exit {
    handle_a.destroy();
  };
  hdrs_and_data req_a = co_await server.receive_req();
  REQUIRE(req_a.streamid == 1);

  // graceful shutdown от сервера, A остаётся в работе
  co_await server.send_goaway(/*last_streamid=*/1, errc_e::NO_ERROR);
  co_await server.sync();

  // запрос B, нельзя отправлять в старое соединение
  auto handle_b =
      client.send_request(make_request("/b"), deadline_after(10s)).start_and_detach(/*stop_at_end=*/true);
  on_scope_exit {
    handle_b.destroy();
  };

  std::vector<header> ok{{":status", "200"}};
  co_await server.send_rsp(1, ok);
  co_await wait_until([&] { return handle_a.done(); }, ioctx);
  REQUIRE(handle_a.promise().result_or_rethrow().status == 200);

  // старое соединение завершилось, B должен прийти в новом
  any_connection_t tcp2 = co_await acceptor.accept(ec);
  REQUIRE(!ec);
  co_await tcp2.handshake(ec, /*is_client=*/false);
  REQUIRE(!ec);
  test_h2connection server2(new h2connection(std::move(tcp2), *&ioctx), /*client=*/false);
  // запрос B может прийти раньше SETTINGS ACK / WINDOW_UPDATE, порядок этих кадров не важен
  co_await server2.receive_client_magic();
  (void)co_await server2.receive_settings();
  co_await server2.send_settings();
  co_await server2.send_settings_ack();
  stream_id_t req_b_streamid = 0;
  while (req_b_streamid == 0) {
    h2test_frame f = co_await server2.receive_frame(deadline_after(5s));
    if (f.hdr.type == frame_e::HEADERS)
      req_b_streamid = f.hdr.streamid;
  }
  REQUIRE(req_b_streamid == 1);
  co_await server2.send_rsp(1, ok);
  co_await wait_until([&] { return handle_b.done(); }, ioctx);
  REQUIRE(handle_b.promise().result_or_rethrow().status == 200);
}

CLIENT_TEST("second GOAWAY cancels streams above last_streamid") {
  auto server = co_await fake_server_session(ioctx, {localhost()}, client);
  co_await emulate_server_connection(server);

  auto make_request = [&](std::string path) {
    http_request req;
    req.method = http_method_e::GET;
    req.path = std::move(path);
    req.scheme = scheme_e::HTTP;
    req.authority = client.get_remote().to_string();
    return req;
  };
  auto handle_a =
      client.send_request(make_request("/a"), deadline_after(20s)).start_and_detach(/*stop_at_end=*/true);
  auto handle_b =
      client.send_request(make_request("/b"), deadline_after(20s)).start_and_detach(/*stop_at_end=*/true);
  on_scope_exit {
    handle_a.destroy();
    handle_b.destroy();
  };
  REQUIRE((co_await server.receive_req()).streamid == 1);
  REQUIRE((co_await server.receive_req()).streamid == 3);

  co_await server.send_goaway(MAX_STREAM_ID, errc_e::NO_ERROR);
  SECTION("regular") {
    co_await server.send_goaway(/*last_streamid=*/1, errc_e::NO_ERROR);
  }
  SECTION("reserved bit in last_streamid is ignored") {
    std::vector<byte_t> bytes;
    goaway_frame::form(/*last_streamid=*/1, errc_e::NO_ERROR, "", std::back_inserter(bytes));
    bytes[FRAME_HEADER_LEN] |= 0x80;
    co_await server.send_raw_frame(std::move(bytes));
  }
  co_await server.sync();

  REQUIRE(!handle_a.done());
  REQUIRE(handle_b.done());
  // отменённый запрос завершается исключением
  bool canceled = false;
  try {
    (void)handle_b.promise().result_or_rethrow();
  } catch (stream_canceled& e) {
    canceled = true;
    // id > last_streamid: сервер не обрабатывал запрос
    REQUIRE(!e.processed);
  }
  REQUIRE(canceled);
}

// graceful_stop ждёт все начатые запросы, в том числе ещё не отправленные из-за MAX_CONCURRENT_STREAMS
CLIENT_TEST("graceful_stop waits queued requests") {
  auto server = co_await fake_server_session(ioctx, {localhost()}, client);
  server.set_max_concurrent_streams(1);
  co_await emulate_server_connection(server);

  auto make_request = [&](std::string path) {
    http_request req;
    req.method = http_method_e::GET;
    req.path = std::move(path);
    req.scheme = scheme_e::HTTP;
    req.authority = client.get_remote().to_string();
    return req;
  };
  using handle_t =
      decltype(client.send_request(make_request("/"), deadline_after(10s)).start_and_detach(true));
  std::vector<handle_t> handles;
  on_scope_exit {
    for (handle_t h : handles)
      h.destroy();
  };
  for (int i = 0; i < 3; ++i)
    handles.push_back(client.send_request(make_request("/"), deadline_after(10s)).start_and_detach(true));
  REQUIRE((co_await server.receive_req()).streamid == 1);

  auto stop = client.graceful_stop().start_and_detach(/*stop_at_end=*/true);
  on_scope_exit {
    stop.destroy();
  };
  std::vector<header> ok{{":status", "200"}};
  co_await server.send_rsp(1, ok);
  REQUIRE((co_await server.receive_req()).streamid == 3);
  co_await server.send_rsp(3, ok);
  REQUIRE((co_await server.receive_req()).streamid == 5);
  co_await server.send_rsp(5, ok);

  co_await wait_until([&] { return stop.done(); }, ioctx);
  for (handle_t h : handles) {
    REQUIRE(h.done());
    REQUIRE(h.promise().result_or_rethrow().status == 200);
  }
}

// после graceful_stop запросы отменяются и клиент не соединяется, пока не restart
CLIENT_TEST("after graceful_stop requests are canceled until restart") {
  any_acceptor acceptor = ioctx.create_acceptor(localhost(), /*reuse_address=*/false);
  acceptor.listen();
  client.set_remote(acceptor.get_local_endpoint());
  http_request req;
  req.method = http_method_e::GET;
  req.path = "/";
  req.scheme = scheme_e::HTTP;
  req.authority = client.get_remote().to_string();

  co_await client.graceful_stop();
  status_t status = co_await client.send_request(nullptr, nullptr, req, deadline_after(5s));
  REQUIRE(status == reqerr_e::CANCELED);
  REQUIRE(!client.connected() && !client.connecting());
  REQUIRE(!co_await client.try_connect(deadline_after(5s)));

  client.restart();
  auto connect = client.try_connect(deadline_after(5s)).start_and_detach(/*stop_at_end=*/true);
  on_scope_exit {
    connect.destroy();
  };
  io_error_code ec;
  any_connection_t tcp = co_await acceptor.accept(ec);
  REQUIRE(!ec);
  co_await tcp.handshake(ec, /*is_client=*/false);
  REQUIRE(!ec);
  test_h2connection server(new h2connection(std::move(tcp), *&ioctx), /*client=*/false);
  co_await emulate_server_connection(server);
  co_await wait_until([&] { return connect.done(); }, ioctx);
  REQUIRE(connect.promise().result_or_rethrow());
  co_await client.graceful_stop();
}

// одновременный graceful_stop не останавливает второй раз, а ждёт идущую остановку
CLIENT_TEST("concurrent graceful_stop waits for the running one") {
  auto server = co_await fake_server_session(ioctx, {localhost()}, client);
  co_await emulate_server_connection(server);
  http_request req;
  req.method = http_method_e::GET;
  req.path = "/";
  req.scheme = scheme_e::HTTP;
  req.authority = client.get_remote().to_string();

  // запрос держит первую остановку
  auto request = client.send_request(std::move(req), deadline_after(10s)).start_and_detach(true);
  on_scope_exit {
    request.destroy();
  };
  REQUIRE((co_await server.receive_req()).streamid == 1);
  auto first = client.graceful_stop().start_and_detach(/*stop_at_end=*/true);
  on_scope_exit {
    first.destroy();
  };
  bool second_done = false;
  bool first_done_before = false;
  auto second = [](h2client& c, bool& done, bool& first_done_before, auto& first) -> dd::task<void> {
    co_await c.graceful_stop();
    first_done_before = first.done();
    done = true;
  }(client, second_done, first_done_before, first);
  auto second_handle = second.start_and_detach(/*stop_at_end=*/true);
  on_scope_exit {
    second_handle.destroy();
  };
  co_await yield_on_ioctx(*&ioctx);
  REQUIRE(!first.done() && !second_done);

  std::vector<header> ok{{":status", "200"}};
  co_await server.send_rsp(1, ok);
  co_await wait_until([&] { return second_done; }, ioctx);
  REQUIRE(first_done_before);
}

// новых стримов на соединении не будет, а последний запрос завершился без кадра от сервера. Клиент должен
// закрыть соединение сам, не дожидаясь следующего кадра
CLIENT_TEST("client closes connection after last request is canceled") {
  auto server = co_await fake_server_session(ioctx, {localhost()}, client);
  co_await emulate_server_connection(server);

  auto make_request = [&] {
    http_request req;
    req.method = http_method_e::GET;
    req.path = "/";
    req.scheme = scheme_e::HTTP;
    req.authority = client.get_remote().to_string();
    return req;
  };

  SECTION("GOAWAY, cancel") {
    auto request = client.send_request(make_request(), deadline_after(20s)).start_and_detach(true);
    REQUIRE((co_await server.receive_req()).streamid == 1);
    co_await server.send_goaway(/*last_streamid=*/1, errc_e::NO_ERROR);
    co_await server.sync();
    request.destroy();
    co_await server.wait_connection_dropped();
  }
  SECTION("GOAWAY, timeout") {
    auto request = client.send_request(make_request(), deadline_after(300ms)).start_and_detach(true);
    on_scope_exit {
      request.destroy();
    };
    REQUIRE((co_await server.receive_req()).streamid == 1);
    co_await server.send_goaway(/*last_streamid=*/1, errc_e::NO_ERROR);
    co_await server.wait_connection_dropped();
  }
  SECTION("graceful_stop") {
    auto request = client.send_request(make_request(), deadline_after(20s)).start_and_detach(true);
    REQUIRE((co_await server.receive_req()).streamid == 1);
    auto stop = client.graceful_stop().start_and_detach(true);
    // начат во время остановки, ждёт закрытия соединения
    auto waiting = client.send_request(make_request(), deadline_after(20s)).start_and_detach(true);
    on_scope_exit {
      waiting.destroy();
      stop.destroy();
    };
    request.destroy();
    co_await server.wait_connection_dropped();
    co_await wait_until([&] { return stop.done(); }, ioctx);
  }
}

MOKO3_MAIN;
