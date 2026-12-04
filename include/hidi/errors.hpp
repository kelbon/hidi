// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 kelbon (github.com/kelbon)

#pragma once

#include "hidi/http_headers.hpp"
#include "hidi/utils/macro.hpp"

#include <format>
#include <cassert>
#include <exception>
#include <string_view>

#include <boost/system/error_code.hpp>

#include <hpack/basic_types.hpp>

namespace hidi {

enum struct errc_e : uint32_t {
  // Note: тип uint32_t важен для парсинга в h2protocol
  NO_ERROR = 0x0,
  PROTOCOL_ERROR = 0x1,
  INTERNAL_ERROR = 0x2,
  FLOW_CONTROL_ERROR = 0x3,
  SETTINGS_TIMEOUT = 0x4,
  STREAM_CLOSED = 0x5,
  FRAME_SIZE_ERROR = 0x6,
  REFUSED_STREAM = 0x7,
  CANCEL = 0x8,
  COMPRESSION_ERROR = 0x9,
  CONNECT_ERROR = 0xa,
  ENHANCE_YOUR_CALM = 0xb,
  INADEQUATE_SECURITY = 0xc,
  HTTP_1_1_REQUIRED = 0xd,
};

using io_error_code = boost::system::error_code;

// 0 reserved for connection related
// odd for client
// even for server
// only increments during connection
// when limit reached, connection dropped
using stream_id_t = uint32_t;
constexpr inline stream_id_t MAX_STREAM_ID = (stream_id_t(1) << 31) - 1;

constexpr std::string_view e2str(errc_e e) noexcept {
  switch (e) {
    case errc_e::NO_ERROR:
      return "NO_ERROR";
    case errc_e::PROTOCOL_ERROR:
      return "PROTOCOL_ERROR";
    case errc_e::INTERNAL_ERROR:
      return "INTERNAL_ERROR";
    case errc_e::FLOW_CONTROL_ERROR:
      return "FLOW_CONTROL_ERROR";
    case errc_e::SETTINGS_TIMEOUT:
      return "SETTINGS_TIMEOUT";
    case errc_e::STREAM_CLOSED:
      return "STREAM_CLOSED";
    case errc_e::FRAME_SIZE_ERROR:
      return "FRAME_SIZE_ERROR";
    case errc_e::REFUSED_STREAM:
      return "REFUSED_STREAM";
    case errc_e::CANCEL:
      return "CANCEL";
    case errc_e::COMPRESSION_ERROR:
      return "COMPRESSION_ERROR";
    case errc_e::CONNECT_ERROR:
      return "CONNECT_ERROR";
    case errc_e::ENHANCE_YOUR_CALM:
      return "ENHANCE_YOUR_CALM";
    case errc_e::INADEQUATE_SECURITY:
      return "INADEQUATE_SECURITY";
    case errc_e::HTTP_1_1_REQUIRED:
      return "HTTP_1_1_REQUIRED";
    default:
      return "UNKNOWN";
  }
}

struct http_exception : std::exception {
  // обработан был запрос или нет. На клиенте позволяет безопасно повторить запрос
  bool processed = true;
};

// causes GOAWAY and connection close
struct protocol_error : http_exception {
  errc_e errc = errc_e::PROTOCOL_ERROR;
  std::string dbginfo;

  protocol_error() = default;
  explicit protocol_error(errc_e merrc) noexcept : errc(merrc) {
  }

  explicit protocol_error(errc_e merrc, std::string mdbginfo)
      : errc(merrc),
        dbginfo(std::format("HTTP/2 protocol error: errc: {}, dbginfo: \"{}\"", e2str(errc), mdbginfo)) {
  }

  const char* what() const noexcept override {
    return dbginfo.c_str();
  }
};

// causes RST_STREAM
struct stream_error : protocol_error {
  stream_id_t streamid;

  // precondition: streamid != 0
  stream_error(errc_e e, stream_id_t id, std::string msg) : protocol_error(e), streamid(id) {
    assert(streamid != 0);
    this->dbginfo =
        std::format("HTTP/2 stream error: errc: {}, dbginfo: \"{}\", streamid: {}", e2str(errc), msg, id);
  }
};

// when throwed from handle_request leads to GOAWAY and shutdown whole session with this client
struct critical_stream_error : stream_error {
  using stream_error::stream_error;
  using stream_error::operator=;
};

struct network_exception : http_exception {
  std::string data;

  template <typename... ARGS>
  explicit network_exception(std::format_string<ARGS...> fmt, ARGS&&... args)
      : data(std::format(fmt, std::forward<ARGS>(args)...)) {
  }
  explicit network_exception(const io_error_code& ec) : data(std::format("{}", ec.message())) {
  }
  explicit network_exception(std::string s) noexcept : data(std::move(s)) {
  }
  const char* what() const noexcept KELCORO_LIFETIMEBOUND override {
    return data.c_str();
  }
};

struct timeout_exception : http_exception {
  const char* what() const noexcept override {
    return "timeout";
  }
};

// сервер отказал в CONNECT ответом без тела (статус не 2xx), туннель не создан
struct connect_rejected : http_exception {
  int status = 0;  // статус полученный от сервера
  headers_vector headers;

  connect_rejected(int status, headers_vector headers) noexcept
      : status(status), headers(std::move(headers)) {
  }
  const char* what() const noexcept override {
    return "CONNECT rejected by server";
  }
};

// RST_STREAM
struct stream_canceled : http_exception {
  errc_e reason;

  explicit stream_canceled(errc_e r = errc_e::NO_ERROR) noexcept : reason(r) {
  }

  const char* what() const noexcept override {
    return "stream canceled";
  }
};

// внутреннее, к пользователю не вылетает
struct goaway_exception : std::exception {
  stream_id_t last_streamid;
  errc_e error_code;
  std::string debug_info;
  std::string msg;

  goaway_exception(stream_id_t last_id, errc_e ec, std::string dbg_info)
      : last_streamid(last_id), error_code(ec), debug_info(std::move(dbg_info)) {
    msg = std::format("errc: {}, debug info: \"{}\", last stream id: {}", e2str(error_code), debug_info,
                      last_streamid);
  }

  const char* what() const noexcept override {
    return msg.c_str();
  }
};

}  // namespace hidi
