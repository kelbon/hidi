// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 kelbon (github.com/kelbon)

#pragma once

#include "hidi/utils/memory.hpp"

#include <algorithm>
#include <cassert>
#include <cstddef>
#include <cstring>
#include <initializer_list>
#include <iterator>
#include <memory>
#include <span>
#include <utility>

namespace hidi {

struct uninitialized_byte_t {
  explicit uninitialized_byte_t() = default;
};

constexpr inline uninitialized_byte_t uninitialized_byte = uninitialized_byte_t{};

struct memory_block {
  byte_t* ptr = nullptr;
  size_t capacity = 0;
};

// std::vector<byte_t>, но
// * Prefix байт до начала [Prefix][size()][незаполненная память до capacity()]
// * resize не инициализирует память
// * можно забрать память и создать вектор из куска памяти
template <size_t Prefix>
struct byte_vector {
 private:
  // если не nullptr, перед ним Prefix
  byte_t* b = nullptr;
  size_t sz = 0;
  // ёмкость для данных, без Prefix
  size_t cap = 0;

  [[nodiscard]] static byte_t* allocate(size_t n) {
    assert(n <= size_t(-1) - Prefix);  // иначе n + Prefix переполнится
    return new byte_t[n + Prefix] + Prefix;
  }

  // pre: `data` == nullptr или получено из allocate
  static void deallocate(byte_t* data) noexcept {
    if (data)
      delete[] (data - Prefix);
  }

  // переносит данные в новую память ёмкостью `newcap`
  void reallocate(size_t newcap) {
    assert(newcap >= sz);
    byte_t* nb = allocate(newcap);
    if (sz)
      std::memcpy(nb, b, sz);
    deallocate(b);
    b = nb;
    cap = newcap;
  }

 public:
  using value_type = byte_t;
  using size_type = size_t;
  using iterator = byte_t*;
  using const_iterator = const byte_t*;

  static constexpr size_t prefix_size = Prefix;

  byte_vector() = default;

  byte_vector(const byte_vector& other) : byte_vector(std::span(other)) {
  }

  byte_vector& operator=(const byte_vector& other) {
    if (this == &other) [[unlikely]]
      return *this;
    // переиспользует память
    assign(other.begin(), other.end());
    return *this;
  }

  byte_vector(byte_vector&& other) noexcept
      : b(std::exchange(other.b, nullptr)), sz(std::exchange(other.sz, 0)), cap(std::exchange(other.cap, 0)) {
  }

  byte_vector& operator=(byte_vector&& other) noexcept {
    byte_vector(std::move(other)).swap(*this);
    return *this;
  }

  void swap(byte_vector& other) noexcept {
    std::swap(b, other.b);
    std::swap(sz, other.sz);
    std::swap(cap, other.cap);
  }
  friend void swap(byte_vector& x, byte_vector& y) noexcept {
    x.swap(y);
  }

  ~byte_vector() {
    deallocate(b);
  }

  // `m` должен быть получен из take_memory или вручную сделан с помощью new
  explicit byte_vector(memory_block m) noexcept {
    if (!m.ptr)
      return;
    if (m.capacity < Prefix) [[unlikely]] {
      delete[] m.ptr;
      return;
    }
    b = m.ptr + Prefix;
    cap = m.capacity - Prefix;
  }

  template <byte_like T = const byte_t>
  explicit byte_vector(std::span<T> bytes) {
    append(bytes);
  }

  // size() == n, память не инициализирована
  byte_vector(size_t n, uninitialized_byte_t) {
    resize(n, uninitialized_byte);
  }

  // size() == n, все байты `value`
  explicit byte_vector(size_t n, byte_t value = byte_t{}) {
    resize(n, value);
  }

  byte_vector(std::initializer_list<byte_t> bytes) {
    insert(end(), bytes.begin(), bytes.end());
  }

  template <std::contiguous_iterator It>
    requires(byte_like<std::iter_value_t<It>>)
  byte_vector(It first, It last) {
    insert(end(), first, last);
  }

  // nullptr если памяти нет
  [[nodiscard]] byte_t* data() noexcept {
    return b;
  }
  [[nodiscard]] const byte_t* data() const noexcept {
    return b;
  }
  [[nodiscard]] size_t size() const noexcept {
    return sz;
  }
  [[nodiscard]] size_t capacity() const noexcept {
    return cap;
  }
  [[nodiscard]] bool empty() const noexcept {
    return sz == 0;
  }

  [[nodiscard]] byte_t* begin() noexcept {
    return b;
  }
  [[nodiscard]] const byte_t* begin() const noexcept {
    return b;
  }
  [[nodiscard]] byte_t* end() noexcept {
    return b + sz;
  }
  [[nodiscard]] const byte_t* end() const noexcept {
    return b + sz;
  }

  [[nodiscard]] byte_t& operator[](size_t i) noexcept {
    assert(i < sz);
    return b[i];
  }
  [[nodiscard]] const byte_t& operator[](size_t i) const noexcept {
    assert(i < sz);
    return b[i];
  }

  // pre: !empty()
  [[nodiscard]] byte_t& front() noexcept {
    assert(sz);
    return b[0];
  }
  [[nodiscard]] const byte_t& front() const noexcept {
    assert(sz);
    return b[0];
  }
  // pre: !empty()
  [[nodiscard]] byte_t& back() noexcept {
    assert(sz);
    return b[sz - 1];
  }
  [[nodiscard]] const byte_t& back() const noexcept {
    assert(sz);
    return b[sz - 1];
  }

  // post: capacity() >= n
  void reserve(size_t n) {
    if (n > cap)
      reallocate(n);
  }

  // не инициализирует новые байты
  // post: size() == n
  void resize(size_t n, uninitialized_byte_t) {
    if (n > cap)
      reallocate(std::max(n, cap * 2));
    sz = n;
  }

  // post: size() == n
  void resize(size_t n, byte_t value = byte_t{}) {
    size_t old = sz;
    resize(n, uninitialized_byte);
    if (n > old)
      std::fill(b + old, b + n, value);
  }

  // pre: `bytes` не указывает в память этого вектора
  template <byte_like T = const byte_t>
  void append(std::span<T> bytes) {
    insert(end(), bytes.begin(), bytes.end());
  }

  void push_back(byte_t x) {
    // копия `sz`: запись байта может алиасить поля вектора, после неё они перечитывались бы из памяти
    size_t s = sz;
    if (s == cap) [[unlikely]]
      reallocate(std::max<size_t>(1, cap * 2));
    b[s] = x;
    sz = s + 1;
  }

  // вставляет [first, last) перед `pos`, возвращает итератор на первый вставленный байт
  // pre: [first, last) не указывает в память этого вектора
  template <std::contiguous_iterator It>
    requires(byte_like<std::iter_value_t<It>>)
  iterator insert(const_iterator pos, It first, It last) {
    assert(begin() <= pos && pos <= end());
    size_t off = pos - begin();
    size_t n = last - first;
    if (n == 0) [[unlikely]]
      return begin() + off;
    auto* src = reinterpret_cast<const byte_t*>(std::to_address(first));
    assert(!b || src < b - Prefix || src >= b + cap);
    size_t old = sz;
    resize(sz + n, uninitialized_byte);
    // вставка в конец (почти всегда так) - без сдвига
    if (off != old) [[unlikely]]
      std::memmove(b + off + n, b + off, old - off);
    std::memcpy(b + off, src, n);
    return b + off;
  }

  // заменяет содержимое на [first, last)
  // pre: [first, last) не указывает в память этого вектора
  template <std::contiguous_iterator It>
    requires(byte_like<std::iter_value_t<It>>)
  void assign(It first, It last) {
    clear();
    reserve(last - first);  // чтобы не перебирать памяти больше чем надо
    insert(end(), first, last);
  }

  void assign(std::initializer_list<byte_t> bytes) {
    assign(bytes.begin(), bytes.end());
  }

  void clear() noexcept {
    sz = 0;
  }

  // Prefix байт перед данными. Пусто, если памяти нет
  [[nodiscard]] std::span<byte_t> prefix() noexcept {
    if (!b)
      return {};
    return {b - Prefix, Prefix};
  }
  [[nodiscard]] std::span<const byte_t> prefix() const noexcept {
    if (!b)
      return {};
    return {b - Prefix, Prefix};
  }

  // [Prefix][size()]: данные вместе с префиксом перед ними. Пусто, если памяти нет
  [[nodiscard]] std::span<byte_t> whole() noexcept {
    if (!b)
      return {};
    return {b - Prefix, sz + Prefix};
  }
  [[nodiscard]] std::span<const byte_t> whole() const noexcept {
    if (!b)
      return {};
    return {b - Prefix, sz + Prefix};
  }

  // отдаёт владение всей памятью
  // post: empty() && capacity() == 0
  [[nodiscard]] memory_block take_memory() && noexcept {
    memory_block m;
    if (b)
      m = memory_block{b - Prefix, cap + Prefix};
    b = nullptr;
    sz = 0;
    cap = 0;
    return m;
  }

  bool operator==(const byte_vector& other) const noexcept {
    return std::equal(begin(), end(), other.begin(), other.end());
  }
};

// байты без префикса
using bytes_t = byte_vector<0>;

}  // namespace hidi
