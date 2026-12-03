# Сервер

Однопоточный сервер создаётся наследованием от `hidi::h2server`, обязателен для override только `handle_request`

Многопоточный сервер создаётся из однопоточного с помощью `hidi::h2server_mt`


## Интерфейс

Интерфейс [однопоточного сервера](../include/hidi/h2server.hpp):

```cpp
struct h2server {
  // если `ssl` == nullptr сервер без TLS
  // `io` - цикл событий и фабрика соединений, обычно его не нужно менять
  explicit h2server(server_ssl_context_ptr ssl = nullptr, h2server_options = {},
                    any_io_context io = make_asio_io_context());

  // обрабатывает запрос от клиента целиком
  // вылетевшее исключение приводит к тому что клиенту отправляется RST_STREAM
  // см. critical_stream_error/stream_error если нужно более точно контролировать ошибку/сбросить соединение
  virtual dd::task<http_response> handle_request(http_request r, request_context ctx) = 0;

  // вызывается только для запросов состоящих не только из хедеров
  // если вернёт `true`, вместо `handle_request` будет вызван `handle_request_stream`,
  virtual bool answer_before_data(const http_request& r) const noexcept;

  // вызывается только если `answer_before_data` вернул `true`
  // то же, что и `handle_request`, но получает body из memory_queue
  virtual dd::task<http_response> handle_request_stream(
      http_request r, memory_queue_ptr q, request_context ctx);

  // возвращает адрес к которому система прикрепила слушателя
  internet_address listen(server_endpoint);

  // перестаёт принимать запросы, досылает начатые ответы
  // обрывает сессии, если они не успели до таймаута
  dd::task<void> shutdown(deadline_t deadline = deadline_t::never());
  // обрывает сессии не досылая начатые ответы
  dd::task<void> terminate();

  // начинает shutdown
  void request_stop(deadline_t);

  size_t sessions_count() const noexcept;
  // возвращает переданный в конструкторе io
  any_io_context& ioctx();
  const h2server_options& get_options() const noexcept;
  // новые опции применяются к будущим сессиям
  void set_options(h2server_options);

  // обрабатывает соединения на текущем потоке, пока сервер не остановят
  void run();

  // полезно для реализации своего многопоточного сервера
  void set_accept_callback(move_only_fn<void(any_connection_t)> cb);
  void serve(any_connection_t);
};
```

## Пример

```cpp
#include <hidi/h2server.hpp>

struct my_server : hidi::h2server {
  using hidi::h2server::h2server;

  dd::task<hidi::http_response> handle_request(hidi::http_request req, hidi::request_context) override {
    hidi::http_response rsp;
    rsp.status = 200;
    rsp.headers = {{"content-type", "text/plain"}};
    std::string body = "hello from " + req.path;
    rsp.body.assign(body.begin(), body.end());
    co_return rsp;
  }
};

int main() {
  // поток на каждое ядро, my_server создаётся на каждом потоке из переданных аргументов
  hidi::h2server_mt server(std::in_place_type<my_server>,
                           hidi::make_ssl_context_for_server("server.crt", "server.key"));
  server.listen(hidi::server_endpoint{.addr = {boost::asio::ip::address_v4::any(), 443}});
  server.run();
}
```

## Стриминг ответа

Тело отдаётся по кускам из канала (`dd::channel`). Канал может заполнить трейлеры

```cpp
hidi::streaming_body_t by_parts(std::span<const hidi::byte_t> data) {
  for (auto part : data | std::views::chunk(16 * 1024))
    co_yield part;
}

dd::task<hidi::http_response> handle_request(hidi::http_request, hidi::request_context ctx) override {
  // для отправки трейлеров можно использовать streaming_body_with_trailers(by_parts(big_data), <trailer headers>)
  // если трейлеры нужно вычислять от тела, используйте другую перегрузку stream_response вместо хелпера
  co_return ctx.stream_response(200, {}, by_parts(big_data));
}
```

## Стриминг запроса и CONNECT

Нужно ли отвечать на запрос целиком или потоком определяется `answer_before_data`. Если `answer_before_data` возвращает `true`, вместо `handle_request` вызывается `handle_request_stream`, который отличается только тем что получает данные не целиком, а через `memory_queue`

Это можно использовать для поддержки CONNECT и websocket
(чтобы клиент увидел поддержку сервером websocket, используйте опцию `supports_websocket`)

```cpp
bool answer_before_data(const hidi::http_request& r) const noexcept override {
  return r.method == hidi::http_method_e::CONNECT;
}

// эхо: возвращает всё, что прислал клиент
static hidi::streaming_body_t echo(hidi::memory_queue_ptr q, hidi::request_context) {
  while (!q->last_chunk_received()) {
    auto data = co_await q->next_chunk();
    co_yield data;
  }
}

dd::task<hidi::http_response> handle_request_stream(hidi::http_request r, hidi::memory_queue_ptr q,
                                                    hidi::request_context ctx) override {
  if (r.path != "/echo")
    co_return hidi::http_response{.status = 404};
  co_return ctx.stream_response(200, /*headers*/{}, echo(q, ctx));
}
```

## Опции

Опции сервера подробно описаны в [h2server_options.hpp](../include/hidi/h2server_options.hpp)

Отдельно стоит упомянуть `h2server_options::hardened()` - готовый набор опций для защиты сервера, выходящего в открытый интернет
