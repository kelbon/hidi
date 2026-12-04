
#include "test_connection.hpp"
#include "fuzzing/fuzzer.hpp"

#include <moko3/moko3.hpp>

#include <boost/stacktrace.hpp>

using namespace hidi;

SERVER_TEST("server bytes limit") {
  constexpr size_t LIMIT = 1000;
  // set options before client connection
  h2server_options srvopts = server.get_options();
  srvopts.limit_requests_memory_usage_bytes = LIMIT;
  server.set_options(std::move(srvopts));
  auto client = co_await fake_client_connection(ioctx, addr);
  co_await emulate_client_connection(client);

  SECTION("regular request") {
    std::vector<header> hdrs{
        {":method", "GET"},
        {":path", "/README.md"},
        {":scheme", "http"},
        {":authority", addr.address().to_string()},
    };
    size_t sum = 0;
    for (auto& h : hdrs) {
      // name.size() not counted internally as used bytes (only for pseudoheader)
      sum += h.value.size();
    }
    auto hdrs_bytes = client.encode_headers(hdrs);

    // size == LIMIT

    co_await client.send_raw_hdr(1, hdrs_bytes, /*end_stream=*/false);
    std::string data_frame(LIMIT - sum, char(1));
    co_await client.send_data(1, data_frame, /*end_stream=*/true);
    auto rsp = co_await client.receive_rsp();
    REQUIRE(rsp.end_stream);
    REQUIRE(std::ranges::equal(rsp.body, data_frame));
    REQUIRE(rsp.headers.size() == 1 && rsp.headers[0] == header{":status", "200"});

    // size == LIMIT + 1

    hdrs_bytes = client.encode_headers(hdrs);
    co_await client.send_raw_hdr(3, hdrs_bytes, /*end_stream=*/false);
    data_frame.push_back(char(1));
    co_await client.send_data(3, data_frame, /*end_stream=*/true);
    co_await client.receive_rst_stream(3, errc_e::ENHANCE_YOUR_CALM);
  }

  SECTION("overflow in continuations") {
    std::vector<header> hdrs{
        {":method", "GET"},
        {":path", "/README.md"},
        {":scheme", "http"},
        {"big_header", std::string(LIMIT, char(1))},
        {"some_header", "some_value"},
    };

    auto hdrs_bytes = client.encode_headers(hdrs);

    co_await client.send_raw_hdr(1, hdrs_bytes, /*end_stream=*/false);
    co_await client.receive_rst_stream(1, errc_e::ENHANCE_YOUR_CALM);

    // checks that dynamic table in correct state after skipping request
    hdrs[3].value = "";
    hdrs_bytes = client.encode_headers(hdrs);

    co_await client.send_raw_hdr(3, hdrs_bytes, /*end_stream=*/true);
    auto rsp = co_await client.receive_rsp();
    REQUIRE(rsp.end_stream);
    REQUIRE(rsp.body.empty());
    REQUIRE(rsp.headers.size() == 3 && rsp.headers[0] == header{":status", "200"} &&
            rsp.headers[1] == header{"big_header", ""} &&
            rsp.headers[2] == header{"some_header", "some_value"});
  }

  SECTION("overflow in trailers") {
    std::vector<header> hdrs{
        {":method", "GET"},
        {":path", "/README.md"},
        {":scheme", "http"},
        {":authority", addr.address().to_string()},
    };

    co_await client.send_req(1, hdrs, http_body(10, byte_t(1)), /*endstream=*/false);

    std::vector<header> trailers{
        {"big_header", std::string(LIMIT, char(1))},
    };
    co_await client.send_headers(1, trailers, /*endstream=*/true);

    co_await client.receive_rst_stream(1, errc_e::ENHANCE_YOUR_CALM);
  }

  SECTION("try big header spam") {
    // cache one big header and then encode it into 1 byte many times trying to ddos server
    std::vector<header> hdrs{
        {":method", "GET"},
        {":path", "/README.md"},
        {":scheme", "http"},
        {"big_header", std::string(100, char(1))},
    };
    h2connection_ptr con = client.get_inner_connection();
    bytes_t hdrs_bytes;
    for (auto& h : hdrs)
      con->encoder.encode_header_and_cache(h.name, h.value, std::back_inserter(hdrs_bytes));
    hpack::find_result_t r = con->encoder.dyntab.find(hdrs.back().name, hdrs.back().value);
    REQUIRE(r.value_indexed && r.header_name_index != 0);
    // 50 * ("big_header".len() + 100)) > LIMIT
    for (int i = 0; i < 50; ++i)
      con->encoder.encode_header_fully_indexed(r.header_name_index, std::back_inserter(hdrs_bytes));

    co_await client.send_raw_hdr(1, hdrs_bytes);
    co_await client.receive_rst_stream(1, errc_e::ENHANCE_YOUR_CALM);
  }
}

SERVER_TEST("server sessions limit") {
  h2server_options srvopts = server.get_options();
  srvopts.limit_clients_count = 0;
  server.set_options(std::move(srvopts));
  SECTION("goaway") {
    auto client = co_await fake_client_connection(ioctx, addr);
    co_await client.send_client_magic();
    co_await client.send_settings();
    (void)co_await client.receive_settings();
    co_await client.receive_settings_ack();
    // сервер сообщает причину отказа и сразу закрывает соединение
    co_await client.receive_goaway(0, errc_e::NO_ERROR, ping_e::ERROR);
    co_await client.wait_connection_dropped(deadline_after(1s));
  }
  SECTION("drop without handshake") {
    srvopts = server.get_options();
    srvopts.drop_over_limit_silently = true;
    server.set_options(std::move(srvopts));
    any_connection_t c = co_await ioctx.create_connection_client({addr}, deadline_after(1s));
    io_error_code ec;
    co_await c.handshake(ec, /*is_client=*/true);
    // TLS handshake обрывается, а без TLS соединение закрывается, не дожидаясь клиента
    REQUIRE(is_tls_server == bool(ec));
    if (!ec) {
      test_h2connection client(new h2connection(std::move(c), ioctx.io), /*client=*/true);
      co_await client.wait_connection_dropped(deadline_after(1s));
    }
  }
}

// блок заголовков (HEADERS + CONTINUATION) учитывается в памяти сессии
SERVER_TEST("server CONTINUATION limit") {
  constexpr size_t LIMIT = 1000;
  h2server_options srvopts = server.get_options();
  srvopts.limit_requests_memory_usage_bytes = LIMIT;
  server.set_options(std::move(srvopts));
  auto client = co_await fake_client_connection(ioctx, addr);
  co_await emulate_client_connection(client);
  constexpr size_t FIRST_CHUNK = 10;
  static_assert(FIRST_CHUNK < LIMIT);
  bytes_t headers(FIRST_CHUNK, 'a');  // data makes no sense here

  // send HEADERS without END_HEADERS
  h2test_frame f;
  f.hdr.length = uint32_t(headers.size());
  f.hdr.type = frame_e::HEADERS;
  f.hdr.flags = flags::EMPTY_FLAGS;  // no END_HEADERS
  f.hdr.streamid = 1;
  f.hdr.flags |= flags::END_STREAM;
  f.data.assign(headers.begin(), headers.end());
  co_await client.send_frame(std::move(f));

  SECTION("overlimit") {
    headers.resize(LIMIT, 'a');
    co_await client.send_raw_continuation(1, headers, /*end_headers=*/true);
    // блок заголовков стрима 1 отброшен, стрим не начат
    co_await client.receive_goaway(0, errc_e::ENHANCE_YOUR_CALM, ping_e::RESPONSE);
  }
  SECTION("underlimit") {
    co_await client.send_raw_continuation(1, headers, /*end_headers=*/true);
    // invalid headers block, but request accepted and parsed
    co_await client.receive_goaway(1, errc_e::COMPRESSION_ERROR, ping_e::RESPONSE);
  }
}

// блок заголовков ответа учитывается в limit_responses_memory_usage_bytes, превышение рвёт соединение
CLIENT_TEST("client CONTINUATION limit") {
  h2client_options opts = client.get_options();
  opts.limit_responses_memory_usage_bytes = 1000;
  client.set_options(std::move(opts));
  auto server = co_await fake_server_session(ioctx, {localhost()}, client);
  co_await emulate_server_connection(server);

  http_request req;
  req.method = http_method_e::GET;
  req.path = "/abc";
  req.scheme = scheme_e::HTTP;
  req.authority = client.get_remote().to_string();
  std::coroutine_handle handle =
      client.send_request(std::move(req), deadline_after(5s)).start_and_detach(/*stop_at_end=*/true);
  on_scope_exit {
    handle.destroy();
  };
  (void)co_await server.receive_req();

  std::vector<header> hdrs{
      {":status", "200"},
      {"x-customhdr", std::string(MIN_MAX_FRAME_LEN, 'A')},
  };
  co_await server.send_raw_hdr(1, server.encode_headers(hdrs), /*end_stream=*/true, /*split=*/true);
  co_await wait_until([&] { return handle.done(); }, ioctx);
  try {
    (void)handle.promise().result_or_rethrow();
    FAIL();
  } catch (protocol_error& e) {
    REQUIRE(e.processed);
  }
}

// пустые CONTINUATION тоже занимают память сессии, иначе их поток бесконечен
SERVER_TEST("server empty CONTINUATION flood") {
  constexpr size_t LIMIT = 1000;
  h2server_options srvopts = server.get_options();
  srvopts.limit_requests_memory_usage_bytes = LIMIT;
  server.set_options(std::move(srvopts));
  auto client = co_await fake_client_connection(ioctx, addr);
  co_await emulate_client_connection(client);

  h2test_frame f;
  f.hdr.type = frame_e::HEADERS;
  f.hdr.flags = flags::END_STREAM;  // без END_HEADERS
  f.hdr.streamid = 1;
  co_await client.send_frame(std::move(f));
  // каждый кадр стоит хотя бы несколько байт, так что лимит кончается раньше
  for (size_t i = 0; i < LIMIT; ++i)
    co_await client.send_raw_continuation(1, {}, /*end_headers=*/false);
  co_await client.receive_goaway(0, errc_e::ENHANCE_YOUR_CALM, ping_e::RESPONSE);
}

// отказ по max_concurrent_streams не должен ломать таблицу декодера сервера
SERVER_TEST("refused stream keeps hpack state") {
  h2server_options srvopts = server.get_options();
  srvopts.max_concurrent_streams = 1;
  server.set_options(std::move(srvopts));
  auto client = co_await fake_client_connection(ioctx, addr);
  co_await emulate_client_connection(client);
  std::vector<header> hdrs{
      {":method", "GET"}, {":path", "/"}, {":scheme", "http"}, {":authority", addr.address().to_string()},
      {"x-cached", "1"},
  };
  // стрим 1 занимает единственный слот
  co_await client.send_headers(1, hdrs, /*end_stream=*/false);
  // стрим 3 отклоняется, но его блок добавляет "x-cached: 3" в таблицу
  hdrs.back().value = "3";
  co_await client.send_headers(3, hdrs, /*end_stream=*/true);
  co_await client.receive_rst_stream(3, errc_e::REFUSED_STREAM);

  co_await client.send_data(1, "x", /*end_stream=*/true);
  REQUIRE((co_await client.receive_rsp()).streamid == 1);
  // стрим 5 ссылается на запись из блока стрима 3
  co_await client.send_headers(5, hdrs, /*end_stream=*/true);
  auto rsp = co_await client.receive_rsp();
  REQUIRE(rsp.streamid == 5);
  REQUIRE(std::ranges::find(rsp.headers, header{"x-cached", "3"}) != rsp.headers.end());
}

// эти тесты закрыты только потому что зависят от буферов ОС
// и падают иногда на CI из-за этого. А сами тесты рабочие
#if 0

// пачка PING, на каждый из которых нужно ответить
static std::vector<byte_t> pings(size_t count) {
  std::vector<byte_t> bytes;
  bytes.reserve(count * (FRAME_HEADER_LEN + 8));
  for (size_t i = 0; i < count; ++i)
    ping_frame::form(uint64_t(i), /*request_answer=*/true, std::back_inserter(bytes));
  return bytes;
}

// Клиент шлёт PING, но не читает ответы, поэтому сервер не может их отправить.
// Сервер должен закрыть соединение, а не копить ответы в памяти
// Сначала ответы заполняют буферы ядра, их размер зависит от системы, поэтому PING отправляются пачками
SERVER_TEST("client does not read replies") {
  auto client = co_await fake_client_connection(ioctx, addr);
  co_await emulate_client_connection(client);
  REQUIRE(server.sessions_count() == 1);
  for (int i = 0; i < 20 && server.sessions_count() != 0; ++i) {
    co_await client.send_raw_frame(pings(50'000));
    co_await net.sleep(ioctx, std::chrono::milliseconds(10));
  }
  REQUIRE(server.sessions_count() == 0);
}

// то же самое для клиента
CLIENT_TEST("server does not read replies") {
  auto server = co_await fake_server_session(ioctx, {localhost()}, client);
  co_await emulate_server_connection(server);
  REQUIRE(client.connected());
  for (int i = 0; i < 20 && client.connected(); ++i) {
    co_await server.send_raw_frame(pings(50'000));
    co_await net.sleep(ioctx, std::chrono::milliseconds(10));
  }
  REQUIRE(!client.connected());
}

#endif

SERVER_TEST("big requests") {
  auto client = co_await fake_client_connection(ioctx, addr);
  co_await emulate_client_connection(client);
  fuzzing::fuzzer fuz;
  stream_id_t id = 1;
  constexpr int COUNT = 100;
  std::unordered_map<stream_id_t, size_t> expected_hashs;
  for (int i = 0; i < COUNT; ++i) {
    std::string body = fuz.rstring(fuz.rint(13, 200) * 1024 /*KB*/);
    size_t hash = std::hash<std::string_view>{}(body);
    std::vector<header> hdrs{
        {":method", "GET"},
        {":path", "/"},
        {":scheme", "http"},
        {":authority", addr.address().to_string()},
        {std::string(EXPECTED_BODY_HASH_HDR), std::format("{}", hash)},
    };
    http_body bytes(body.begin(), body.end());
    expected_hashs[id] = hash;
    client.send_req(id, std::move(hdrs), std::move(bytes)).start_and_detach();
    id += 2;
  }
  // ~10 МБ в каждую сторону: с TLS под санитайзерами это не укладывается в 5 секунд по умолчанию
  std::unordered_map rsps = co_await client.receive_streams(COUNT, deadline_after(25s));
  for (auto& [streamid, rsp] : rsps)
    REQUIRE(std::hash<std::string_view>{}(rsp.body_strview()) == expected_hashs[streamid]);
}

TEST("big hpack decode buffers are released") {
  // строки декодируются Huffman, тогда header_view владеет памятью
  auto decode = [](hpack::header_view& h, std::string_view name, std::string_view value) {
    hpack::encoder enc;
    hpack::decoder dec;
    std::vector<byte_t> bytes;
    enc.encode_header_without_indexing<true>(name, value, std::back_inserter(bytes));
    const byte_t* in = bytes.data();
    dec.decode_header(in, bytes.data() + bytes.size(), h);
    REQUIRE(h.name.str() == name && h.value.str() == value);
  };
  hpack::header_view h;
  decode(h, "small-name", "small value");
  size_t name_cap = h.name.bytes_allocated();
  size_t value_cap = h.value.bytes_allocated();
  REQUIRE(name_cap > 0 && value_cap > 0);
  release_big_hpack_buffers(h);
  // маленькие буферы остаются для переиспользования
  REQUIRE(h.name.bytes_allocated() == name_cap && h.value.bytes_allocated() == value_cap);

  // большое значение освобождается, маленькое имя остаётся
  decode(h, "small-name", std::string(MAX_HPACK_BUFFER + 1, 'v'));
  REQUIRE(h.value.bytes_allocated() > MAX_HPACK_BUFFER);
  release_big_hpack_buffers(h);
  REQUIRE(h.value.bytes_allocated() == 0);
  REQUIRE(h.name.bytes_allocated() == name_cap);

  // большое имя освобождается так же
  decode(h, std::string(MAX_HPACK_BUFFER + 1, 'n'), "v");
  release_big_hpack_buffers(h);
  REQUIRE(h.name.bytes_allocated() == 0);
}

// огромные Huffman заголовки (буферы декодирования соединения больше MAX_HPACK_BUFFER и
// освобождаются после блока) не ломают соседние запросы на том же соединении
SERVER_TEST("big huffman headers between small ones") {
  auto client = co_await fake_client_connection(ioctx, addr);
  co_await emulate_client_connection(client);
  fuzzing::fuzzer fuz;
  stream_id_t id = 1;
  for (int i = 0; i < 20; ++i) {
    // чередование больших и маленьких, иногда большие подряд
    size_t len = i % 3 == 2 ? fuz.rint(1, 100) : fuz.rint(MAX_HPACK_BUFFER, 3 * MAX_HPACK_BUFFER);
    std::string value(len, '\0');
    for (char& c : value)
      c = char(fuz.rint(int('a'), int('z')));
    std::vector<header> hdrs{
        {":method", "GET", true, true},
        {":path", "/", true, true},
        {":scheme", "http", true, true},
        {":authority", addr.address().to_string(), true, true},
        // без индексации: значение каждый раз декодируется заново
        {"x-big", value, /*indexed=*/false, /*huffman=*/true},
        {"x-small", std::format("{}", i), /*indexed=*/false, /*huffman=*/true},
    };
    auto bytes = client.encode_headers(hdrs);
    co_await client.send_raw_hdr(id, bytes, /*end_stream=*/true, /*split=*/true);
    auto rsp = co_await client.receive_rsp();
    REQUIRE(rsp.streamid == id);
    REQUIRE(rsp.find_hdr("x-big") == value);
    REQUIRE(rsp.find_hdr("x-small") == std::format("{}", i));
    id += 2;
  }
}

REGISTER_TEST_LISTENER(moko3::gtest_listener);

int main(int argc, char* argv[]) {
  auto& box = ::moko3 ::get_testbox();
  box.parse_config(argc, argv);
  return box.run_tests();
}
