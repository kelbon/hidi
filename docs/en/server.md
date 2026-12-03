# Server

A single-threaded server is created by inheriting from `hidi::h2server`, only `handle_request` must be overridden

A multithreaded server is created from a single-threaded one with `hidi::h2server_mt`


## Interface

The [single-threaded server](../../include/hidi/h2server.hpp) interface:

```cpp
struct h2server {
  // if `ssl` == nullptr the server works without TLS
  // `io` - event loop and connection factory, usually there is no need to change it
  explicit h2server(server_ssl_context_ptr ssl = nullptr, h2server_options = {},
                    any_io_context io = make_asio_io_context());

  // handles the whole request from the client
  // a thrown exception makes the client receive RST_STREAM
  // see critical_stream_error/stream_error if you need finer control over the error/connection reset
  virtual dd::task<http_response> handle_request(http_request r, request_context ctx) = 0;

  // called only for requests that consist not only of headers
  // if it returns `true`, `handle_request_stream` is called instead of `handle_request`,
  virtual bool answer_before_data(const http_request& r) const noexcept;

  // called only if `answer_before_data` returned `true`
  // the same as `handle_request`, but receives the body from memory_queue
  virtual dd::task<http_response> handle_request_stream(
      http_request r, memory_queue_ptr q, request_context ctx);

  // returns the address the system bound the listener to
  internet_address listen(server_endpoint);

  // stops accepting requests, finishes sending started responses
  // drops sessions if they did not finish before the timeout
  dd::task<void> shutdown(deadline_t deadline = deadline_t::never());
  // drops sessions without finishing started responses
  dd::task<void> terminate();

  // starts shutdown
  void request_stop(deadline_t);

  size_t sessions_count() const noexcept;
  // returns the io passed to the constructor
  any_io_context& ioctx();
  const h2server_options& get_options() const noexcept;
  // new options are applied to future sessions
  void set_options(h2server_options);

  // handles connections on the current thread until the server is stopped
  void run();

  // useful for implementing your own multithreaded server
  void set_accept_callback(move_only_fn<void(any_connection_t)> cb);
  void serve(any_connection_t);
};
```

## Example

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
  // a thread per core, my_server is created on each thread from the passed arguments
  hidi::h2server_mt server(std::in_place_type<my_server>,
                           hidi::make_ssl_context_for_server("server.crt", "server.key"));
  server.listen(hidi::server_endpoint{.addr = {boost::asio::ip::address_v4::any(), 443}});
  server.run();
}
```

## Response streaming

The body is sent in parts from a channel (`dd::channel`). The channel may fill in trailers

```cpp
hidi::streaming_body_t by_parts(std::span<const hidi::byte_t> data) {
  for (auto part : data | std::views::chunk(16 * 1024))
    co_yield part;
}

dd::task<hidi::http_response> handle_request(hidi::http_request, hidi::request_context ctx) override {
  // to send trailers use streaming_body_with_trailers(by_parts(big_data), <trailer headers>)
  // if trailers have to be computed from the body, use another stream_response overload instead of the helper
  co_return ctx.stream_response(200, {}, by_parts(big_data));
}
```

## Request streaming and CONNECT

Whether to answer a request as a whole or as a stream is determined by `answer_before_data`. If `answer_before_data` returns `true`, `handle_request_stream` is called instead of `handle_request`, which differs only in that it receives the data not as a whole, but through `memory_queue`

This can be used to support CONNECT and websocket
(for the client to see that the server supports websocket, use the `supports_websocket` option)

```cpp
bool answer_before_data(const hidi::http_request& r) const noexcept override {
  return r.method == hidi::http_method_e::CONNECT;
}

// echo: returns everything the client sent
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

## Options

Server options are described in detail in [h2server_options.hpp](../../include/hidi/h2server_options.hpp)

`h2server_options::hardened()` is worth a separate mention - a ready-made set of options for protecting a server exposed to the open internet
