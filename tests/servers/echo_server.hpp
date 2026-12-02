#pragma once

#include "hidi/asio/awaiters.hpp"
#include "hidi/h2server.hpp"

namespace hidi {

// если echo_server видит этот хедер, то он будет отвечать только через некоторое время, указанное в value как
// миллисекунды
constexpr inline std::string_view ANSWER_AFTER_MS_SPECIAL_HDR = "x-x-answer-after-ms";
// если echo_server видит этот хедер он обрывает сессию с клиентом. Значение неважно
constexpr inline std::string_view TERMINATE_THIS_SESSION_HDR = "x-x-terminate-this-session";
// если echo_server видит этот хедер он сверяет хеш боди с тем что в значении.
// Хеш считается как std::hash<std::string_view>(body)
constexpr inline std::string_view EXPECTED_BODY_HASH_HDR = "x-x-expected-body-hash";

// TODO также проверять в тестах expected SERVER settings
// и на стороне сервера проверять что expected CLIENT settings
//
struct echo_server : h2server {
  using h2server::h2server;

  dd::task<http_response> handle_request(http_request req, request_context ctx) override {
    // TODO interim rspns, stream response smthmth
    // TODO accepting stream by parts (may be co_await next_chunk?)
    assert(req.method != http_method_e::CONNECT);
    // TODO connect
    co_await handle_special_headers(req, ctx.streamid());
    http_response rsp;
    rsp.status = 200;
    if (!req.body.content_type.empty())
      rsp.headers.push_back("content-type", req.body.content_type);
    rsp.headers.insert_range(rsp.headers.end(), req.headers);
    rsp.body = std::move(req.body.data);
    co_return rsp;
  }

 private:
  dd::task<void> handle_special_headers(const http_request& req, stream_id_t streamid) {
    for (auto& [n, v] : req.headers) {
      if (n == ANSWER_AFTER_MS_SPECIAL_HDR) {
        size_t count;
        auto res = std::from_chars(v.data(), v.data() + v.size(), count);
        if (res.ec != std::errc{} || res.ptr != v.data() + v.size())
          std::terminate();  // используется в тестах, это означает неверно написанный тест
        co_await net.sleep(*&ioctx(), std::chrono::milliseconds(count));
      } else if (n == TERMINATE_THIS_SESSION_HDR) {
        throw critical_stream_error(errc_e::NO_ERROR, streamid, "terminated due request");
      } else if (n == EXPECTED_BODY_HASH_HDR) {
        size_t expected = 0;
        auto [p, ec] = std::from_chars(v.data(), v.data() + v.size(), expected);
        if (p != v.data() + v.size() || ec != std::errc{}) {
          throw critical_stream_error(
              errc_e::PROTOCOL_ERROR, streamid,
              std::format("bad value of special header `{}`, value: `{}`", EXPECTED_BODY_HASH_HDR, v));
        }
        size_t real = std::hash<std::string_view>{}(req.body.strview());
        if (expected != real) {
          throw critical_stream_error(
              errc_e::PROTOCOL_ERROR, streamid,
              std::format("expected body hash ({}) do not equal to real ({})", expected, real));
        }
      }
    }
  }
};

}  // namespace hidi
