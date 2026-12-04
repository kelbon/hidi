// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 kelbon (github.com/kelbon)

#include "hidi/http_base.hpp"

#include "hidi/errors.hpp"
#include "hidi/request_context.hpp"
#include "hidi/utils/macro.hpp"

#include <strswitch/strswitch.hpp>

namespace hidi {

std::string_view e2str(reqerr_e::values_e e) noexcept {
  using enum reqerr_e::values_e;
  assert((int)e <= 0);
  switch ((int)e) {
    case DONE:
      return "done";
    case CANCELED:
      return "canceled";
    case TIMEOUT:
      return "timeout";
    case NETWORK_ERR:
      return "network_err";
    case PROTOCOL_ERR:
      return "protocol_err";
    case SERVER_CANCELED_REQUEST:
      return "server_canceled_request";
    case UNKNOWN_ERR:
      return "unknown_err";
    case reqerr_e::REQUEST_CREATED:
      return "REQUEST_CREATED";
    case reqerr_e::RESPONSE_IN_PROGRESS:
      return "RESPONSE_IN_PROGRESS";
  }
  return "UNKNOWN_BAD_STATUS";
}

std::string status_t::message() const {
  if (!bad())
    return std::format("HTTP status {}", code);
  std::string s(e2str(reqerr_e::values_e(code)));
  if (rstcode != 0)
    s += std::format(", RST_STREAM {}", e2str(errc_e(rstcode)));
  if (!processed)
    s += ", not processed";
  return s;
}

template <typename E>
static E add_processed(E&& x, const status_t& s) {
  x.processed = s.processed;
  return x;
}

void status_t::throw_bad(status_t s) {
  assert(s.bad());
  using enum reqerr_e::values_e;
  switch (s.code) {
    case DONE:
      unreachable();
    case TIMEOUT:
      throw add_processed(timeout_exception{}, s);
    case NETWORK_ERR:
      throw add_processed(network_exception(s.message()), s);
    case PROTOCOL_ERR:
      throw add_processed(protocol_error(errc_e::PROTOCOL_ERROR, s.message()), s);
    case CANCELED:
    case SERVER_CANCELED_REQUEST:
      throw add_processed(stream_canceled(s.rst_code()), s);
    case UNKNOWN_ERR:
    default:
      throw add_processed(http_exception{}, s);
  }
}

std::string_view e2str(http_method_e e) noexcept {
  using enum http_method_e;
  switch (e) {
    case GET:
      return "GET";
    case POST:
      return "POST";
    case PUT:
      return "PUT";
    case DELETE:
      return "DELETE";
    case PATCH:
      return "PATCH";
    case OPTIONS:
      return "OPTIONS";
    case HEAD:
      return "HEAD";
    case CONNECT:
      return "CONNECT";
    case TRACE:
      return "TRACE";
    case QUERY:
      return "QUERY";
    case UNKNOWN:
      return "UNKNOWN";
    default:
      unreachable();  // error
  }
}

bool efromstr(std::string_view str, http_method_e& m) noexcept {
  // https://datatracker.ietf.org/doc/html/rfc9110#name-methods
  // "The method token is case-sensitive", все токены в реестре большими буквами
  using enum http_method_e;
  m = ss::string_switch<http_method_e>(str)
          .case_("GET", GET)
          .case_("POST", POST)
          .case_("PUT", PUT)
          .case_("DELETE", DELETE)
          .case_("PATCH", PATCH)
          .case_("HEAD", HEAD)
          .case_("CONNECT", CONNECT)
          .case_("OPTIONS", OPTIONS)
          .case_("TRACE", TRACE)
          .case_("QUERY", QUERY)
          .or_default(UNKNOWN);
  return m != UNKNOWN;
}

std::string_view e2str(scheme_e e) noexcept {
  // маленькие буквы, так как в статической таблице HPACK схемы написаны маленькими http/https
  switch (e) {
    case scheme_e::HTTP:
      return "http";
    case scheme_e::HTTPS:
      return "https";
    case scheme_e::UNKNOWN:
      return "UNKNOWN";
    default:
      unreachable();  // error
  }
}

bool efromstr(std::string_view str, scheme_e& s) noexcept {
  using enum scheme_e;
  s = ss::string_switch<scheme_e>(str).case_("http", HTTP).case_("https", HTTPS).or_default(UNKNOWN);
  return s != UNKNOWN;
}

stream_body_maker_t streaming_body_with_trailers(streaming_body_t body, headers_vector trailers) {
  return [b = std::move(body), t = std::move(trailers)](headers_vector& hdrs,
                                                        request_context) mutable -> streaming_body_t {
    co_yield dd::elements_of(std::move(b));
    hdrs = std::move(t);
  };
}

}  // namespace hidi
