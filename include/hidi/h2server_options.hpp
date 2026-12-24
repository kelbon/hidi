// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 kelbon (github.com/kelbon)

#pragma once

#include "hidi/tcp_connection_options.hpp"

#include "hidi/h2protocol.hpp"
#include "hidi/utils/deadline.hpp"
#include "hidi/utils/unique_name.hpp"

namespace hidi {

// server drops connection if client inactive this amount of time
constexpr inline duration_t SERVER_DEFAULT_IDLE_TIMEOUT = std::chrono::seconds(25);
// timeout for sending client preface
constexpr inline duration_t SERVER_DEFAULT_CONNECTION_TIMEOUT = std::chrono::seconds(5);
// how long graceful shutdown waits before dropping remaining sessions
constexpr inline duration_t SERVER_DEFAULT_SHUTDOWN_TIMEOUT = std::chrono::seconds(20);

struct h2server_options {
  uint32_t hpack_dyntab_size = 4096;
  uint32_t max_receive_frame_size = FRAME_LEN_MAX;
  // how many streams client may run concurrently, default: max possible
  uint32_t max_concurrent_streams = uint32_t(-1);
  duration_t connection_timeout = SERVER_DEFAULT_CONNECTION_TIMEOUT;
  // when drop client if it does not send anything
  duration_t idle_timeout = SERVER_DEFAULT_IDLE_TIMEOUT;
  // if false, server will not declare websocket support for clients
  bool supports_websocket = false;
  // Как много байт может быть использовано одной клиент-сервер сессией единовременно для сборки и обработки
  // запросов.
  // Не даёт клиенту забить память сервера посылкой больших запросов без отправки END_STREAM
  // Note: лимит выставляется на все запросы сессии вместе, а не на один
  size_t limit_requests_memory_usage_bytes = size_t(-1);
  // При превышении лимита новые соединения будут отброшены
  size_t limit_clients_count = size_t(-1);
  // true - соединения сверх limit_clients_count закрываются сразу, без TLS handshake и GOAWAY
  bool drop_over_limit_silently = false;
  // Сколько кадров, отправляемых в ответ на кадры клиента (PING ACK, SETTINGS ACK, RST_STREAM,
  // WINDOW_UPDATE), может одновременно ждать записи. Если клиент шлёт такие кадры, но не читает ответы, они
  // копятся в памяти
  // При превышении соединение закрывается
  uint32_t max_pending_reply_frames = uint32_t(-1);
  // SETTINGS_INITIAL_WINDOW_SIZE: сколько байт тела собеседник может прислать в стрим без подтверждения
  // Note: ограничивает скорость одного стрима величиной окно / RTT
  uint32_t stream_window_size = MAX_WINDOW_SIZE;
  // параметры TCP соединений (в том числе TLS: проверка имени хоста)
  tcp_connection_options tcp = {};
  log_context logctx = {};

  // Настройки по умолчанию почти ничего не ограничивают. Эти рассчитаны на недоверенных клиентов: каждый
  // лимит закрывает способ занять память или потоки сервера одним соединением или множеством соединений
  // Note: limit_clients_count зависит от ресурсов машины, его стоит подобрать под себя
  [[nodiscard]] static h2server_options hardened() noexcept {
    h2server_options o;
    // кадр читается в память целиком до обработки, иначе один клиент держит до 16 МБ на соединение
    o.max_receive_frame_size = MIN_MAX_FRAME_LEN;
    // RFC 9113 рекомендует не меньше 100
    o.max_concurrent_streams = 100;
    // тела и заголовки всех запросов одной сессии, которые собираются до вызова обработчика
    o.limit_requests_memory_usage_bytes = 16 * 1024 * 1024;
    o.limit_clients_count = 10'000;
    o.max_pending_reply_frames = 1000;
    o.stream_window_size = 1024 * 1024;
    return o;
  }
};

}  // namespace hidi
