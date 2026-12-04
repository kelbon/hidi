// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 kelbon (github.com/kelbon)

#pragma once

#include "hidi/errors.hpp"
#include "hidi/http_body.hpp"
#include "hidi/http_headers.hpp"
#include "hidi/utils/fn_ref.hpp"
#include "hidi/utils/memory_queue.hpp"

#include <string_view>
#include <vector>
#include <format>
#include <algorithm>

#include <kelcoro/channel.hpp>

namespace hidi {

struct reqerr_e {
  enum values_e : int {
    DONE = 0,                      //
    CANCELED = -1,                 // e.g. handle.destroy() in HTTP/2
    TIMEOUT = -3,                  //
    NETWORK_ERR = -4,              //
    PROTOCOL_ERR = -5,             // http protocol error
    SERVER_CANCELED_REQUEST = -6,  // for example rst_stream received
    UNKNOWN_ERR = -7,              // something like bad alloc maybe
  };

  // used for request nodes in server implementation
  enum server_request_progress_e : int {
    // стрим без владельца (detach), сохранён в con.responses
    REQUEST_CREATED = -10,
    // запрос СОБРАН (assembled), корутина send_response создана и владеет стримом
    RESPONSE_IN_PROGRESS = -11,
  };
};

std::string_view e2str(reqerr_e::values_e e) noexcept;

struct status_t {
  int16_t code = reqerr_e::UNKNOWN_ERR;  // > 0 HTTP статус, < 0 reqerr_e
  // false - сервер точно не обрабатывал запрос, повторить безопасно
  // true - мог обработать
  bool processed = true;
  // errc_e из RST_STREAM сервера, иначе 0
  uint8_t rstcode = 0;

  status_t() = default;

  // precondition: c влезает в int16_t
  constexpr status_t(int c) noexcept : status_t(c, /*processed=*/true) {
  }
  constexpr status_t(int c, bool p) noexcept : code(int16_t(c)), processed(p), rstcode(0) {
    assert(code == c);
  }
  constexpr status_t(int c, bool p, errc_e rst) noexcept : status_t(c, p) {
    // https://www.rfc-editor.org/rfc/rfc9113.html#section-7
    rstcode = uint8_t(rst <= errc_e::HTTP_1_1_REQUIRED ? rst : errc_e::INTERNAL_ERROR);
  }

  [[nodiscard]] constexpr errc_e rst_code() const noexcept {
    return errc_e(rstcode);
  }
  [[nodiscard]] constexpr bool bad() const noexcept {
    return code < 0;
  }
  constexpr explicit operator bool() const noexcept {
    return !bad();
  }

  [[nodiscard]] constexpr bool operator==(int status) const noexcept {
    return code == status;
  }

  [[nodiscard]] std::string message() const;

  void rethrow_if_bad() const {
    if (bad()) [[unlikely]]
      throw_bad(*this);
  }

 private:
  [[noreturn]] static void throw_bad(status_t);
};

enum struct http_method_e : uint8_t {
  // написано для общей информации, библиотеке на это плевать
  // S = Safe, ничего не меняет на сервере
  // I - Idempotent повторые запросы после первого не изменяют состояние
  // C - Cacheable
  GET,      // S I C
  POST,     // - - -
  PUT,      // - I -
  DELETE,   // - I -
  PATCH,    // - - -
  OPTIONS,  // S I -
  HEAD,     // S I C
  CONNECT,  // - - -
  TRACE,    // S I -
  // https://datatracker.ietf.org/doc/rfc10008/
  QUERY,    // S I C (GET без исторического идиотизма с запретом body)
  UNKNOWN,  // may be extension or smth
};

std::string_view e2str(http_method_e e) noexcept;
// возвращает false если значение незнакомое
// выставляет UNKNOWN при незнакомом методе (т.к. кастомные методы это норма)
bool efromstr(std::string_view, http_method_e&) noexcept;

enum struct scheme_e : uint8_t {
  HTTP,
  HTTPS,
  UNKNOWN,
};

std::string_view e2str(scheme_e e) noexcept;
// возвращает false если значение незнакомое
// выставляет UNKNOWN при незнакомом значении (т.к. кастомные схемы это норма)
bool efromstr(std::string_view, scheme_e&) noexcept;

struct http_response {
  int status = 0;
  headers_vector headers;
  http_body body;

  std::string_view body_strview() const noexcept {
    return {(const char*)body.data(), body.size()};
  }
};

// client knows authority and scheme and sets it
struct http_request {
  // :authority for HTTP/2
  // empty authority will not be sent.
  // Note: its interpretation of this:
  // https://www.rfc-editor.org/rfc/rfc9113.html#section-8.3.1-2.3.2
  // (  unless there is no authority information to convey (in which case it MUST NOT generate ":authority").
  // ) this means (?) empty :authority must not be sent
  std::string authority = {};
  // must be setted to not empty string
  std::string path;
  http_method_e method = http_method_e::GET;
  // 'scheme' is for server, clients will ignore it and use their scheme instead
  scheme_e scheme = scheme_e::HTTP;
  headers_vector headers;
  http_body body = {};

  std::string_view body_strview() const noexcept {
    return {(const char*)body.data(), body.size()};
  }

  // creates response with *this headers/body reserved memory
  [[nodiscard]] http_response reuse_for_response() {
    headers.clear();
    body.clear();
    return http_response{.headers = std::move(headers), .body = std::move(body)};
  }

  // resets all, but keeps reserved memory
  void reuse() noexcept {
    headers.clear_for_reuse();
    body.clear();
    reuse_string(authority);
    reuse_string(path);
    method = http_method_e::GET;
    scheme = scheme_e::HTTP;
  }
};

namespace noexport {

template <typename R>
concept bytes_range = std::ranges::contiguous_range<R> && std::ranges::sized_range<R> &&
                      (std::same_as<std::ranges::range_value_t<R>, char> ||
                       std::same_as<std::ranges::range_value_t<R>, unsigned char> ||
                       std::same_as<std::ranges::range_value_t<R>, std::byte>);

}  // namespace noexport

struct chunk {
  std::span<const byte_t> data;
  // true если данные не удаляться пока их пишут
  bool stable = false;
  // маркер что это последнее что нужно отправить в стриме (трейлеры игнорируются)
  // после чанка с таким маркером канал обязан завершиться
  // пустой кусок с end_stream - то же, что просто конец канала
  bool end_stream = false;

  template <noexport::bytes_range R>
  chunk(R&& r, bool stable = false, bool end_stream = false) noexcept
      : data((const byte_t*)std::ranges::data(r), std::ranges::size(r)),
        stable(stable),
        end_stream(end_stream) {
  }
  template <size_t N>
  chunk(const char (&)[N], bool stable = false, bool end_stream = false) = delete;
};

using streaming_body_t = dd::channel<chunk>;

struct request_context;

// `trailers` may be settted to sent trailers section
using stream_body_maker_t = heap_move_only_fn<streaming_body_t(headers_vector& trailers, request_context)>;

// helper, mostly for implementation
// `args` will be just stored in returned object
inline stream_body_maker_t streaming_body_without_trailers(streaming_body_t streambody, auto... args) {
  return [x = std::move(streambody), ... pack = std::move(args)](
             headers_vector& /*trailers*/, request_context&&) mutable -> streaming_body_t {
    return std::move(x);
  };
}

stream_body_maker_t streaming_body_with_trailers(streaming_body_t body, headers_vector trailers);

}  // namespace hidi
