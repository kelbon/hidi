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

#include "hidi/utils/lowercase_string.hpp"

namespace hidi {

struct http_header {
  lowercase_string hname;
  std::string hvalue;

  http_header() = default;

  template <string_like Name>
  explicit http_header(Name&& sname) : hname(std::forward<Name>(sname)) {
  }

  template <string_like Name, string_like Value>
  http_header(Name&& sname, Value&& svalue)
      : hname(std::forward<Name>(sname)), hvalue(std::forward<Value>(svalue)) {
  }

  template <string_like Name, string_like Value>
  http_header(assume_lowercase_t, Name&& sname, Value&& svalue)
      : hname(assume_lowercase, std::forward<Name>(sname)), hvalue(std::forward<Value>(svalue)) {
  }

  std::string_view name() const noexcept {
    return hname;
  }
  std::string_view value() const noexcept {
    return hvalue;
  }

  bool operator==(const http_header&) const = default;

  friend void swap(http_header& a, http_header& b) noexcept {
    a.hname.swap(b.hname);
    a.hvalue.swap(b.hvalue);
  }
};

// std::vector<http_header>, но удалённые заголовки (clear, erase) не уничтожаются, а остаются запасом
struct headers_vector {
 private:
  // h[0, n) - заголовки, h[n, h.size()) - запас
  std::vector<http_header> h;
  size_t n = 0;

  template <bool Lowercase, typename N, typename V>
  http_header& do_push_back(N&& name, V&& value) {
    if (n == h.size()) {
      http_header& hdr = [&]() -> http_header& {
        if constexpr (Lowercase)
          return h.emplace_back(assume_lowercase, std::forward<N>(name), std::forward<V>(value));
        else
          return h.emplace_back(std::forward<N>(name), std::forward<V>(value));
      }();
      ++n;
      return hdr;
    }
    http_header& x = h[n];
    ++n;
    if constexpr (Lowercase)
      x.hname.assign_lowercase(std::forward<N>(name));
    else
      x.hname.assign(std::forward<N>(name));
    noexport::assign_string(x.hvalue, std::forward<V>(value));
    return x;
  }

 public:
  using value_type = http_header;
  using iterator = std::vector<http_header>::iterator;
  using const_iterator = std::vector<http_header>::const_iterator;

  headers_vector() = default;

  headers_vector(std::initializer_list<http_header> l) : h(l), n(h.size()) {
  }

  headers_vector(const headers_vector& other) : h(other.begin(), other.end()), n(other.n) {
  }

  headers_vector& operator=(const headers_vector& other) {
    if (this == &other) [[unlikely]]
      return *this;
    clear();
    for (const http_header& x : other)
      push_back(x.hname, x.hvalue);
    return *this;
  }

  headers_vector(headers_vector&& other) noexcept : h(std::move(other.h)), n(std::exchange(other.n, 0)) {
  }

  headers_vector& operator=(headers_vector&& other) noexcept {
    headers_vector(std::move(other)).swap(*this);
    return *this;
  }

  void swap(headers_vector& other) noexcept {
    h.swap(other.h);
    std::swap(n, other.n);
  }

  friend void swap(headers_vector& x, headers_vector& y) noexcept {
    x.swap(y);
  }

  template <string_like N, string_like V>
  http_header& push_back(N&& name, V&& value) {
    http_header& x = do_push_back</*Lowercase=*/false>(std::forward<N>(name), std::forward<V>(value));
    return x;
  }

  // pre: `name` уже в нижнем регистре
  template <string_like N, string_like V>
  http_header& push_back_lowercase(N&& name, V&& value) {
    assert(is_lowercase(std::string_view(name)));
    return do_push_back</*Lowercase=*/true>(std::forward<N>(name), std::forward<V>(value));
  }

  void push_back(http_header x) {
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
    for (http_header& x : h) {
      x.hname.clear_for_reuse();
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
    return h.capacity();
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

  [[nodiscard]] http_header& operator[](size_t i) noexcept {
    assert(i < n);
    return h[i];
  }
  [[nodiscard]] const http_header& operator[](size_t i) const noexcept {
    assert(i < n);
    return h[i];
  }
  [[nodiscard]] http_header& front() noexcept {
    assert(n);
    return h[0];
  }
  [[nodiscard]] const http_header& front() const noexcept {
    assert(n);
    return h[0];
  }
  [[nodiscard]] http_header& back() noexcept {
    assert(n);
    return h[n - 1];
  }
  [[nodiscard]] const http_header& back() const noexcept {
    assert(n);
    return h[n - 1];
  }

  [[nodiscard]] iterator find(std::string_view name) noexcept {
    return std::find_if(begin(), end(),
                        [&](const http_header& x) { return ascii_equal_ignore_case(x.name(), name); });
  }
  [[nodiscard]] const_iterator find(std::string_view name) const noexcept {
    return const_cast<headers_vector*>(this)->find(name);
  }

  template <string_like N, string_like V>
  http_header& add_or_replace(N&& name, V&& value) {
    std::string_view nm(name);
    iterator it = find(nm);
    if (it == end())
      return push_back(std::forward<N>(name), std::forward<V>(value));
    noexport::assign_string(it->hvalue, std::forward<V>(value));
    return *it;
  }

  template <string_like V>
  http_header& set_content_type(V&& value) {
    return add_or_replace("content-type", std::forward<V>(value));
  }

  // значение content-type или nullptr
  [[nodiscard]] std::string* find_content_type() noexcept {
    iterator it = find("content-type");
    return it == end() ? nullptr : &it->hvalue;
  }
  [[nodiscard]] const std::string* find_content_type() const noexcept {
    return const_cast<headers_vector*>(this)->find_content_type();
  }

  bool operator==(const headers_vector& other) const noexcept {
    return std::equal(begin(), end(), other.begin(), other.end());
  }
};

}  // namespace hidi

namespace std {

template <>
struct formatter<::hidi::http_header> : formatter<std::string_view> {
  auto format(const ::hidi::http_header& hdr, auto& ctx) const -> decltype(ctx.out()) {
    return std::format_to(ctx.out(), "{}: {}", hdr.name(), hdr.value());
  }
};

}  // namespace std
