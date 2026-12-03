# Client

`hidi::h2client` holds a connection to the server and establishes it by itself on a request if there is no connection yet

## Interface

The [client](../../include/hidi/h2client.hpp) interface:

```cpp
struct h2client {
  // `remote` - where to connect, the connection is established automatically on the first request
  // if `ssl` == nullptr the client works without TLS
  // `io` - event loop and connection factory, usually there is no need to change it
  explicit h2client(endpoint remote = endpoint(asio::ip::address_v4::loopback()),
                    client_ssl_context_ptr ssl = nullptr, h2client_options = {},
                    any_io_context io = make_asio_io_context());

  // sends a request and collects the whole response
  // throws an exception on error (timeout_exception, network_exception etc.)
  dd::task<http_response> send_request(http_request, deadline_t);
  // the same, but sends trailers after the body
  dd::task<http_response> send_request_with_trailers(http_request, headers_vector trailers, deadline_t);
  // the request body is sent in parts from a channel, the channel may fill in trailers
  dd::task<http_response> send_streaming_request(http_request, stream_body_maker_t, deadline_t);

  // the same requests without collecting the response: headers and body parts are passed to callbacks as they arrive
  // returns the response status or < 0 on error (reqerr_e)
  dd::task<int> send_request(on_header_fn_ptr, on_data_part_fn_ptr, http_request, deadline_t);
  // `ctx` allows observing the request while it runs (status, streamid, cancellation)
  dd::task<int> send_request(client_request_context& ctx, on_header_fn_ptr, on_data_part_fn_ptr,
                             http_request, deadline_t);
  dd::task<int> send_streaming_request(on_header_fn_ptr, on_data_part_fn_ptr, http_request,
                                       stream_body_maker_t, deadline_t);

  // CONNECT and extended CONNECT (for example websocket)
  // `makestream` is called with the server response and the queue of incoming data,
  // data from the returned channel is sent to the server
  // on a rejection without body throws connect_rejected with the status and headers
  // Note: the deadline limits the tunnel establishment, not its lifetime
  dd::task<int> send_connect_request(
      http_request,
      move_only_fn<streaming_body_t(http_response, memory_queue_ptr, request_context)> makestream,
      deadline_t = deadline_t::never());

  // connects in advance, without waiting for the first request
  dd::task<bool> try_connect(deadline_t);
  bool connected() const;

  // waits for started requests to finish and closes the connection
  // new requests are canceled until restart() is called
  dd::task<void> graceful_stop();
  void restart() noexcept;
  // cancels all requests and the connection
  void cancel_all() noexcept;

  // the address is applied to the next connection
  void set_remote(endpoint) noexcept;
  const h2client_options& get_options() const noexcept;
  // new options are applied to future connections
  void set_options(h2client_options) noexcept;

  size_t count_active_requests() const noexcept;
  // how many requests the server allows at the same time (SETTINGS_MAX_CONCURRENT_STREAMS)
  size_t max_count_requests_allowed() const noexcept;
  // returns the io passed to the constructor
  any_io_context& ioctx();
};
```

## Example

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

- `nullptr` instead of the TLS context - client without TLS
- `send_request(req, deadline)` throws an exception on error. The version with `on_header` / `on_data_part`
  receives the response in parts and returns the status, and on error - an error code

## Request streaming

The request body is sent in parts from a channel:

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

`send_connect_request` opens a tunnel (CONNECT or extended CONNECT, for example websocket)

```cpp
dd::task<void> tunnel(hidi::h2client& client) {
  hidi::http_request req{.path = "/chat", .method = hidi::http_method_e::CONNECT};
  req.headers = {{":protocol", "websocket"}};
  // called after HEADERS are received from the server. Future data is represented by the queue `q`
  // data returned through co_yield is sent to the server
  auto makestream = [](hidi::http_response, hidi::memory_queue_ptr q,
                       hidi::request_context) -> hidi::streaming_body_t {
    co_yield std::string_view("ping");
    auto answer = co_await q->next_chunk();
  };
  int status = co_await client.send_connect_request(std::move(req), std::move(makestream));
}
```

## Options

Client options are described in detail in [h2client_options.hpp](../../include/hidi/h2client_options.hpp)
