// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 kelbon (github.com/kelbon)

#pragma once

#include "hidi/utils/memory.hpp"

#include <algorithm>
#include <cassert>
#include <cstddef>
#include <initializer_list>
#include <ranges>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>
#include <concepts>

namespace hidi {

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

template <typename T>
concept string_like = std::convertible_to<T, std::string_view>;

struct http_header_t {
  std::string hname;
  std::string hvalue;

  http_header_t() = default;

  template <string_like Name>
  explicit http_header_t(Name&& sname) : hname(std::forward<Name>(sname)) {
  }

  template <string_like Name, string_like Value>
  http_header_t(Name&& sname, Value&& svalue)
      : hname(std::forward<Name>(sname)), hvalue(std::forward<Value>(svalue)) {
  }

  std::string_view name() const noexcept {
    return hname;
  }
  std::string_view value() const noexcept {
    return hvalue;
  }

  bool operator==(const http_header_t&) const = default;

  friend void swap(http_header_t& a, http_header_t& b) noexcept {
    a.hname.swap(b.hname);
    a.hvalue.swap(b.hvalue);
  }
};

// std::vector<http_header_t>, но удалённые заголовки (clear, erase) не уничтожаются, а остаются запасом
// имена хранятся в нижнем регистре
struct header_vector {
 private:
  // h[0, n) - заголовки, h[n, h.size()) - запас
  std::vector<http_header_t> h;
  size_t n = 0;

  static void do_assign(std::string& s, std::string&& v) {
    s = std::move(v);
  }

  template <typename S>
  static void do_assign(std::string& s, S&& v) {
    std::string_view str(v);
    s.assign(str.begin(), str.end());
  }

  static void to_lowercase(std::string& s) noexcept {
    auto is_upper = [](char c) { return c >= 'A' && c <= 'Z'; };
    char* e = s.data() + s.size();
    for (char* it = std::find_if(s.data(), e, is_upper); it != e; ++it)
      *it += is_upper(*it) ? 'a' - 'A' : 0;
  }

  template <typename N, typename V>
  http_header_t& do_push_back(N&& name, V&& value) {
    if (n == h.size()) {
      http_header_t& hdr = h.emplace_back(std::forward<N>(name), std::forward<V>(value));
      ++n;
      return hdr;
    }
    http_header_t& x = h[n];
    ++n;
    do_assign(x.hname, std::forward<N>(name));
    do_assign(x.hvalue, std::forward<V>(value));
    return x;
  }

 public:
  using value_type = http_header_t;
  using iterator = std::vector<http_header_t>::iterator;
  using const_iterator = std::vector<http_header_t>::const_iterator;

  header_vector() = default;

  header_vector(std::initializer_list<http_header_t> l) : h(l), n(h.size()) {
    for (http_header_t& x : h)
      to_lowercase(x.hname);
  }

  header_vector(const header_vector& other) : h(other.begin(), other.end()), n(other.n) {
  }

  header_vector& operator=(const header_vector& other) {
    if (this == &other) [[unlikely]]
      return *this;
    clear();
    for (const http_header_t& x : other)
      push_back_lowercase(x.name(), x.value());
    return *this;
  }

  header_vector(header_vector&& other) noexcept : h(std::move(other.h)), n(std::exchange(other.n, 0)) {
  }

  header_vector& operator=(header_vector&& other) noexcept {
    header_vector(std::move(other)).swap(*this);
    return *this;
  }

  void swap(header_vector& other) noexcept {
    h.swap(other.h);
    std::swap(n, other.n);
  }

  friend void swap(header_vector& x, header_vector& y) noexcept {
    x.swap(y);
  }

  // имя приводится к нижнему регистру
  template <string_like N, string_like V>
  http_header_t& push_back(N&& name, V&& value) {
    http_header_t& x = do_push_back(std::forward<N>(name), std::forward<V>(value));
    to_lowercase(x.hname);
    return x;
  }

  // pre: `name` уже в нижнем регистре (например, проверено при разборе или взято из другого header_vector)
  template <string_like N, string_like V>
  http_header_t& push_back_lowercase(N&& name, V&& value) {
    assert(is_lowercase(std::string_view(name)));
    return do_push_back(std::forward<N>(name), std::forward<V>(value));
  }

  // имя приводится к нижнему регистру
  void push_back(http_header_t x) {
    to_lowercase(x.hname);
    if (n == h.size())
      h.push_back(std::move(x));
    else
      h[n] = std::move(x);
    ++n;
  }

  // вставляет перед `pos`, принимает любой ренж с [name, value]
  // pre: `rng` не ссылается на *this
  template <std::ranges::input_range R>
  iterator insert_range(const_iterator pos, R&& rng) {
    size_t i = pos - begin();
    size_t old_n = n;
    for (auto&& [nm, vl] : rng) {
      if constexpr (std::ranges::borrowed_range<R&&> || std::ranges::view<std::remove_cvref_t<R>>)
        push_back(nm, vl);
      else
        push_back(std::forward<decltype(nm)>(nm), std::forward<decltype(vl)>(vl));
    }
    // [pos-old_end, new...) -> [new..., pos-old_end]
    std::rotate(h.begin() + i, h.begin() + old_n, h.begin() + n);
    return h.begin() + i;
  }

  // не сохраняет порядок
  // pre: `pos` из [begin(), end())
  iterator erase(const_iterator pos) noexcept {
    size_t i = pos - begin();
    --n;
    using std::swap;
    swap(h[i], h[n]);
    return h.begin() + i;
  }

  // все заголовки уходят в запас
  void clear() noexcept {
    n = 0;
  }

  void clear_for_reuse() noexcept {
    n = 0;
    for (http_header_t& x : h) {
      reuse_string(x.hname);
      reuse_string(x.hvalue);
    }
  }

  void reserve(size_t count) {
    h.reserve(count);
  }

  [[nodiscard]] size_t size() const noexcept {
    return n;
  }
  [[nodiscard]] bool empty() const noexcept {
    return n == 0;
  }

  [[nodiscard]] size_t capacity() const noexcept {
    return h.size();
  }

  [[nodiscard]] iterator begin() noexcept {
    return h.begin();
  }
  [[nodiscard]] const_iterator begin() const noexcept {
    return h.begin();
  }
  [[nodiscard]] iterator end() noexcept {
    return h.begin() + n;
  }
  [[nodiscard]] const_iterator end() const noexcept {
    return h.begin() + n;
  }

  [[nodiscard]] http_header_t& operator[](size_t i) noexcept {
    assert(i < n);
    return h[i];
  }
  [[nodiscard]] const http_header_t& operator[](size_t i) const noexcept {
    assert(i < n);
    return h[i];
  }
  [[nodiscard]] http_header_t& front() noexcept {
    assert(n);
    return h[0];
  }
  [[nodiscard]] const http_header_t& front() const noexcept {
    assert(n);
    return h[0];
  }
  [[nodiscard]] http_header_t& back() noexcept {
    assert(n);
    return h[n - 1];
  }
  [[nodiscard]] const http_header_t& back() const noexcept {
    assert(n);
    return h[n - 1];
  }

  [[nodiscard]] iterator find(std::string_view name) noexcept {
    return std::find_if(begin(), end(),
                        [&](const http_header_t& x) { return ascii_equal_ignore_case(x.name(), name); });
  }
  [[nodiscard]] const_iterator find(std::string_view name) const noexcept {
    return const_cast<header_vector*>(this)->find(name);
  }

  template <string_like N, string_like V>
  http_header_t& add_or_replace(N&& name, V&& value) {
    std::string_view nm(name);
    iterator it = find(nm);
    if (it == end())
      return push_back(std::forward<N>(name), std::forward<V>(value));
    do_assign(it->hvalue, std::forward<V>(value));
    return *it;
  }

  template <string_like V>
  http_header_t& set_content_type(V&& value) {
    return add_or_replace("content-type", std::forward<V>(value));
  }

  // значение content-type или nullptr
  [[nodiscard]] std::string* find_content_type() noexcept {
    iterator it = find("content-type");
    return it == end() ? nullptr : &it->hvalue;
  }
  [[nodiscard]] const std::string* find_content_type() const noexcept {
    return const_cast<header_vector*>(this)->find_content_type();
  }

  bool operator==(const header_vector& other) const noexcept {
    return std::equal(begin(), end(), other.begin(), other.end());
  }
};

}  // namespace hidi
