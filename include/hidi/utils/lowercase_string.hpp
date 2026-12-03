// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 kelbon (github.com/kelbon)

#pragma once

#include <algorithm>
#include <format>
#include <string>
#include <concepts>

#include "hidi/utils/memory.hpp"

namespace hidi {

template <typename T>
concept string_like = std::convertible_to<T, std::string_view>;

[[nodiscard]] constexpr bool is_lowercase(std::string_view s) noexcept {
  auto isuppercasechar = [](char c) { return c >= 'A' && c <= 'Z'; };
  return std::none_of(s.begin(), s.end(), isuppercasechar);
}

constexpr char ascii_tolower(char c) noexcept {
  return c >= 'A' && c <= 'Z' ? char(c + ('a' - 'A')) : c;
}

constexpr bool ascii_equal_ignore_case(std::string_view a, std::string_view b) noexcept {
  if (a.size() != b.size())
    return false;
  for (size_t i = 0; i < a.size(); ++i)
    if (ascii_tolower(a[i]) != ascii_tolower(b[i]))
      return false;
  return true;
}

constexpr void ascii_to_lowercase(std::string& s) noexcept {
  auto is_upper = [](char c) { return c >= 'A' && c <= 'Z'; };
  char* e = s.data() + s.size();
  for (char* it = std::find_if(s.data(), e, is_upper); it != e; ++it)
    *it += is_upper(*it) ? 'a' - 'A' : 0;
}

namespace noexport {

inline void assign_string(std::string& s, std::string&& v) {
  s = std::move(v);
}

template <typename S>
void assign_string(std::string& s, S&& v) {
  std::string_view str(v);
  s.assign(str.begin(), str.end());
}

}  // namespace noexport

struct assume_lowercase_t {
  explicit assume_lowercase_t() = default;
};

constexpr inline assume_lowercase_t assume_lowercase = assume_lowercase_t{};

struct lowercase_string {
 private:
  std::string s;

 public:
  lowercase_string() = default;

  void swap(lowercase_string& other) noexcept {
    s.swap(other.s);
  }
  friend void swap(lowercase_string& a, lowercase_string& b) noexcept {
    a.swap(b);
  }

  template <string_like S>
  explicit lowercase_string(assume_lowercase_t, S&& str) : s(std::forward<S>(str)) {
    assert(is_lowercase(s));
  }

  template <string_like S>
    requires(!std::same_as<std::remove_cvref_t<S>, lowercase_string>)
  explicit lowercase_string(S&& str) : s(std::forward<S>(str)) {
    ascii_to_lowercase(s);
  }

  template <string_like S>
    requires(!std::same_as<std::remove_cvref_t<S>, lowercase_string>)
  lowercase_string& operator=(S&& str) {
    assign(std::forward<S>(str));
    return *this;
  }

  template <string_like S>
  void assign(S&& str) {
    if constexpr (std::same_as<std::remove_cvref_t<S>, lowercase_string>) {
      s = std::forward<S>(str).s;
    } else {
      noexport::assign_string(s, std::forward<S>(str));
      ascii_to_lowercase(s);
    }
  }

  // pre: `str` уже в нижнем регистре
  template <string_like S>
  void assign_lowercase(S&& str) {
    assert(is_lowercase(std::string_view(str)));
    noexport::assign_string(s, std::forward<S>(str));
  }

  void clear() {
    s.clear();
  }
  void clear_for_reuse() noexcept {
    reuse_string(s);
  }

  [[nodiscard]] const std::string& str() const noexcept {
    return s;
  }
  operator std::string_view() const noexcept {
    return s;
  }
  [[nodiscard]] size_t size() const noexcept {
    return s.size();
  }
  [[nodiscard]] bool empty() const noexcept {
    return s.empty();
  }

  bool operator==(const lowercase_string&) const = default;
  friend bool operator==(const lowercase_string& a, std::string_view b) noexcept {
    return a.s == b;
  }
};

}  // namespace hidi

namespace std {

template <>
struct formatter<::hidi::lowercase_string> : formatter<std::string_view> {
  auto format(const ::hidi::lowercase_string& s, auto& ctx) const -> decltype(ctx.out()) {
    return formatter<std::string_view>::format(s, ctx);
  }
};

}  // namespace std
