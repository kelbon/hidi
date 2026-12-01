// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 kelbon (github.com/kelbon)

#pragma once

#include "hidi/utils/byte_vector.hpp"

namespace hidi {

// 9 байт перед данными тела: при отправке туда пишется заголовок DATA фрейма (FRAME_HEADER_LEN)
using http_body_bytes = byte_vector<9>;

}  // namespace hidi
