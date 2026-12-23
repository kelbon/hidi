// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 kelbon (github.com/kelbon)

#include "hidi/utils/memory_queue.hpp"
#include "hidi/h2connection.hpp"
#include "hidi/h2send_frames.hpp"

namespace hidi {

memory_queue::memory_queue(h2stream& node) noexcept {
  assert(!node.on_data_part_fn);
  node.on_data_part_fn = this;
  n = &node;
  // on server side memory queue must be created after receiving HEADERS, before any DATA
  // on client side must be created only in send_connect_request, no data is sent for it
  assert(node.req.body.empty());
}

bool memory_queue::aborted() const noexcept {
  return eof && !n->end_stream_received;
}

void memory_queue::operator()(std::span<const byte_t> b, bool lastframe) {
  // Note: order: set EOF, then push,
  // so if push will wait data again it will produce empty data (EOF marker)
  if (lastframe) {
    eof = true;
  } else if (b.empty()) {
    // пустой DATA или только паддинг, читателя не будим: для него пустые данные означают EOF
    if (bytes.empty())
      return_window();
    return;
  }
  bytes.insert(bytes.end(), b.begin(), b.end());
  if (waiter)
    std::exchange(waiter, nullptr).resume();
}

// окно возвращается только пока собеседник ещё может слать данные в этот стрим
static bool may_receive_data(const h2stream& s) noexcept {
  return !s.end_stream_received && s.connection && !s.connection->is_dropped() &&
         s.responses_hook.is_linked();
}

// pre: принятые данные прочитаны или больше не нужны
void memory_queue::return_window() noexcept {
  if (!may_receive_data(*n))
    return;
  cfint_t window = n->connection->local_settings.initial_stream_window_size;
  if (n->rl_streamlevel_windowsize < window / 2)
    update_window_to_max(n, n->connection, window).start_and_detach();
}

bytes_t memory_queue::poll_data() noexcept {
  bytes_t res = std::move(bytes);
  if (!res.empty())
    return_window();
  return res;
}

memory_queue::~memory_queue() {
  n->on_data_part_fn = nullptr;
  return_window();
}

}  // namespace hidi
