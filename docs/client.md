# Клиент

`hidi::h2client` держит соединение с сервером и сам его устанавливает при запросе, если соединения ещё нет

## Интерфейс

Интерфейс [клиента](../include/hidi/h2client.hpp):

```cpp
struct h2client {
  // `remote` - куда подключаться, соединение устанавливается автоматически при первом запросе
  // если `ssl` == nullptr клиент без TLS
  // `io` - цикл событий и фабрика соединений, обычно его не нужно менять
  explicit h2client(endpoint remote = endpoint(asio::ip::address_v4::loopback()),
                    client_ssl_context_ptr ssl = nullptr, h2client_options = {},
                    any_io_context io = make_asio_io_context());

  // отправляет запрос и собирает ответ целиком
  // при ошибке бросает исключение (timeout_exception, network_exception и т.д.)
  dd::task<http_response> send_request(http_request, deadline_t);
  // то же, но после тела отправляет трейлеры
  dd::task<http_response> send_request_with_trailers(http_request, headers_vector trailers, deadline_t);
  // тело запроса отдаётся по частям из канала, канал может заполнить трейлеры
  dd::task<http_response> send_streaming_request(http_request, stream_body_maker_t, deadline_t);

  // те же запросы без сборки ответа: заголовки и куски тела передаются в колбеки по мере получения
  // возвращает статус ответа или < 0 при ошибке (reqerr_e)
  dd::task<int> send_request(on_header_fn_ptr, on_data_part_fn_ptr, http_request, deadline_t);
  // `ctx` позволяет наблюдать за запросом во время выполнения (статус, streamid, отмена)
  dd::task<int> send_request(client_request_context& ctx, on_header_fn_ptr, on_data_part_fn_ptr,
                             http_request, deadline_t);
  dd::task<int> send_streaming_request(on_header_fn_ptr, on_data_part_fn_ptr, http_request,
                                       stream_body_maker_t, deadline_t);

  // CONNECT и extended CONNECT (например websocket)
  // `makestream` вызывается с ответом сервера и очередью входящих данных,
  // данные из возвращённого канала отправляются серверу
  // при отказе без тела бросает connect_rejected со статусом и заголовками
  // Note: дедлайн ограничивает установку туннеля, а не время его жизни
  dd::task<int> send_connect_request(
      http_request,
      move_only_fn<streaming_body_t(http_response, memory_queue_ptr, request_context)> makestream,
      deadline_t = deadline_t::never());

  // подключается заранее, не дожидаясь первого запроса
  dd::task<bool> try_connect(deadline_t);
  bool connected() const;

  // дожидается завершения начатых запросов и закрывает соединение
  // новые запросы отменяются до вызова restart()
  dd::task<void> graceful_stop();
  void restart() noexcept;
  // отменяет все запросы и соединение
  void cancel_all() noexcept;

  // адрес применяется к следующему соединению
  void set_remote(endpoint) noexcept;
  const h2client_options& get_options() const noexcept;
  // новые опции применяются к будущим соединениям
  void set_options(h2client_options) noexcept;

  size_t count_active_requests() const noexcept;
  // сколько запросов сервер разрешает одновременно (SETTINGS_MAX_CONCURRENT_STREAMS)
  size_t max_count_requests_allowed() const noexcept;
  // возвращает переданный в конструкторе io
  any_io_context& ioctx();
};
```

## Примеры

```cpp
#include <print>

#include <hidi/h2client.hpp>

dd::task<void> get(hidi::h2client& client) {
  hidi::http_request req{.path = "/hello"};
  hidi::http_response rsp =
      co_await client.send_request(std::move(req), hidi::deadline_after(std::chrono::seconds(5)));
  std::println("{} {}", rsp.status, rsp.body_strview());
  client.ioctx().stop();
}

int main() {
  hidi::h2client client(hidi::endpoint(std::string("example.com"), 443),
                        hidi::make_ssl_context_for_client({}));
  get(client).start_and_detach();
  client.ioctx().run();
}
```

- `nullptr` вместо TLS контекста - клиент без TLS
- `send_request(req, deadline)` при ошибке бросает исключение. Версия с `on_header` / `on_data_part`
  получает ответ по кускам и возвращает статус, при ошибке еррор код

## Стриминг запроса

Тело запроса отдаётся по кускам из канала:

```cpp
hidi::streaming_body_t greeting() {
  co_yield std::string_view("hello, ");
  co_yield std::string_view("world");
}

dd::task<void> send(hidi::h2client& client) {
  hidi::http_request req{.path = "/greet", .method = hidi::http_method_e::POST};
  hidi::http_response rsp = co_await client.send_streaming_request(
      std::move(req), greeting(), hidi::deadline_after(std::chrono::seconds(5)));
}
```

## CONNECT

`send_connect_request` открывает туннель (CONNECT или extended CONNECT, например websocket)

```cpp
dd::task<void> tunnel(hidi::h2client& client) {
  hidi::http_request req{.path = "/chat", .method = hidi::http_method_e::CONNECT};
  req.headers = {{":protocol", "websocket"}};
  // вызовется после получения HEADERS от сервера. Будущие данные представлены очередью `q`
  // данные возвращённые через co_yield отправляются серверу
  auto makestream = [](hidi::http_response, hidi::memory_queue_ptr q,
                       hidi::request_context) -> hidi::streaming_body_t {
    co_yield std::string_view("ping");
    auto answer = co_await q->next_chunk();
  };
  int status = co_await client.send_connect_request(std::move(req), std::move(makestream));
}
```

## Опции

Опции клиента подробно описаны в [h2client_options.hpp](../include/hidi/h2client_options.hpp)
