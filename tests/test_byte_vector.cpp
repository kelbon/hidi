
#include "hidi/utils/byte_vector.hpp"

#include <hpack/hpack.hpp>
#include <moko3/moko3.hpp>

#include <algorithm>
#include <cstddef>
#include <cstring>
#include <iterator>
#include <string>
#include <string_view>
#include <vector>

using namespace hidi;

namespace {

using bv = byte_vector<9>;

std::span<const byte_t> bytes(std::string_view s) {
  return {(const byte_t*)s.data(), s.size()};
}

bv make(std::string_view s) {
  return bv(std::span(s));
}

template <size_t P>
std::string_view str(const byte_vector<P>& v) {
  return {(const char*)v.data(), v.size()};
}

template <typename F>
void with_prefix(moko3::section_info* _section, F&& f) {
  SECTION("no prefix") {
    f.template operator()<0>();
  }
  SECTION("prefix 9") {
    f.template operator()<9>();
  }
}

}  // namespace

TEST("empty vector has no memory") {
  bv v;
  REQUIRE(v.empty());
  REQUIRE_EQ(v.size(), 0);
  REQUIRE_EQ(v.capacity(), 0);
  REQUIRE_EQ(v.data(), nullptr);
  REQUIRE_EQ(v.begin(), v.end());

  // ничего из этого не выделяет память
  v.append({});
  v.reserve(0);
  v.resize(0, uninitialized_byte);
  v.clear();
  REQUIRE(v.data() == nullptr);
  REQUIRE_EQ(v.capacity(), 0);

  bv copy = v;
  REQUIRE(copy.data() == nullptr);

  memory_block m = std::move(v).take_memory();
  REQUIRE(m.ptr == nullptr);
  REQUIRE_EQ(m.capacity, 0);
  bv w(m);
  REQUIRE(w.data() == nullptr);
  REQUIRE_EQ(w.capacity(), 0);
}

TEST("prefix is memory of the same block") {
  with_prefix(_section, [&]<size_t P>() {
    byte_vector<P> v;
    v.reserve(10);
    v.append(bytes("0123456789"));
    // запись в префикс не портит данные (выход за блок поймает ASan)
    std::memset(v.data() - P, 'x', P);
    REQUIRE_EQ(str(v), "0123456789");
  });
}

TEST("append") {
  bv v;
  v.append(bytes("ab"));
  v.append(bytes(""));
  v.append(bytes("cde"));
  REQUIRE_EQ(str(v), "abcde");
  REQUIRE_EQ(v.size(), 5);
  REQUIRE(!v.empty());
  REQUIRE(v.end() - v.begin() == 5);

  v[1] = 'X';
  REQUIRE_EQ(str(v), "aXcde");
  const bv& cv = v;
  REQUIRE_EQ(cv[4], 'e');
}

TEST("front and back") {
  bv v = make("abc");
  REQUIRE_EQ(v.front(), 'a');
  REQUIRE_EQ(v.back(), 'c');
  v.front() = 'A';
  v.back() = 'C';
  REQUIRE_EQ(str(v), "AbC");
  const bv& cv = v;
  REQUIRE(&cv.front() == v.data());
  REQUIRE(&cv.back() == v.data() + 2);
}

TEST("push_back") {
  bv v;
  v.push_back('a');
  REQUIRE_EQ(str(v), "a");
  REQUIRE_EQ(v.capacity(), 1);

  std::string_view s = "bcdef";
  std::copy(s.begin(), s.end(), std::back_inserter(v));
  REQUIRE_EQ(str(v), "abcdef");

  // ёмкость заполнена, байт из самого вектора переживает перевыделение
  v.resize(v.capacity(), uninitialized_byte);
  REQUIRE_EQ(v.size(), v.capacity());
  byte_t* p = v.data();
  v.push_back(v[0]);
  REQUIRE(v.data() != p);
  REQUIRE_EQ(v[v.size() - 1], 'a');
  REQUIRE_EQ(str(v).substr(0, 6), "abcdef");
}

TEST("insert") {
  bv v = make("abcd");
  v.reserve(100);
  byte_t* p = v.data();
  std::string_view x = "XY";

  SECTION("at end") {
    auto it = v.insert(v.end(), x.data(), x.data() + x.size());
    REQUIRE_EQ(str(v), "abcdXY");
    REQUIRE(it == v.begin() + 4);
  }
  SECTION("at begin") {
    auto it = v.insert(v.begin(), x.begin(), x.end());
    REQUIRE_EQ(str(v), "XYabcd");
    REQUIRE(it == v.begin());
  }
  SECTION("in middle") {
    auto it = v.insert(v.begin() + 1, x.begin(), x.end());
    REQUIRE_EQ(str(v), "aXYbcd");
    REQUIRE(it == v.begin() + 1);
  }
  SECTION("empty range") {
    auto it = v.insert(v.begin() + 2, x.end(), x.end());
    REQUIRE_EQ(str(v), "abcd");
    REQUIRE(it == v.begin() + 2);
  }
  // памяти хватило - без перевыделения
  REQUIRE(v.data() == p);
  REQUIRE_EQ(v.capacity(), 100);
}

TEST("insert with reallocation") {
  // вектор ровно по размеру, вставка перевыделяет
  bv v = make("abcd");
  byte_t* p = v.data();
  std::string_view x = "XY";
  size_t pos = GENERATE(size_t(0), size_t(2), size_t(4));
  auto it = v.insert(v.begin() + pos, x.begin(), x.end());
  REQUIRE(v.data() != p);
  REQUIRE_EQ(v.capacity(), 8);
  REQUIRE(it == v.begin() + pos);
  REQUIRE_EQ(str(v), std::string("abcd").insert(pos, "XY"));
}

template <typename T>
constexpr bool can_insert = requires(bv v, const T* p) { v.insert(v.end(), p, p); };
template <typename T>
constexpr bool can_append = requires(bv v, std::span<const T> s) { v.append(s); };
// signed char тоже однобайтовый, но не byte_like
static_assert(can_insert<char> && can_insert<std::byte> && !can_insert<signed char>);
static_assert(can_append<char> && can_append<std::byte> && !can_append<signed char>);

TEST("insert and append from any byte_like range") {
  bv v;
  std::vector<std::byte> a{std::byte('a'), std::byte('b')};
  v.insert(v.end(), a.begin(), a.end());
  std::span<const byte_t> c = bytes("cd");
  v.insert(v.end(), c.begin(), c.end());
  const char* e = "ef";
  v.insert(v.end(), e, e + 2);
  v.append(std::span<const char>("gh", 2));
  v.append(std::span<const std::byte>(a));
  REQUIRE_EQ(str(v), "abcdefghab");
  // в пустой вектор без данных - памяти нет
  bv w;
  w.insert(w.end(), e, e);
  REQUIRE(w.data() == nullptr);
}

// hpack пишет через back_inserter, длинные строки - через insert(end, ...). Результат как у std::vector
TEST("hpack encodes into byte_vector as into std::vector") {
  hpack::encoder e1, e2;
  std::vector<byte_t> expected;
  bv v;
  std::string longvalue(300, 'q');
  for (auto [name, value] : {std::pair<std::string_view, std::string_view>{":status", "200"},
                             {"content-type", "application/json"},
                             {"x-long", longvalue},
                             {"content-type", "application/json"}}) {
    e1.encode_auto(name, value, std::back_inserter(expected));
    e2.encode_auto(name, value, std::back_inserter(v));
  }
  REQUIRE(std::ranges::equal(v, expected));
}

// ёмкость удваивается: на 1000 байт по одному 11 перевыделений (1, 2, 4 ... 1024)
TEST("append by one byte reallocates geometrically") {
  constexpr size_t N = 1000;
  bv v;
  size_t reallocations = 0;
  for (size_t i = 0; i < N; ++i) {
    size_t cap = v.capacity();
    byte_t* p = v.data();
    byte_t x = byte_t(i);
    v.append(std::span<const byte_t>(&x, 1));
    if (v.capacity() != cap) {
      ++reallocations;
      REQUIRE_EQ(v.capacity(), std::max<size_t>(1, cap * 2));
      REQUIRE(v.data() != p);
    } else {
      REQUIRE(v.data() == p);
    }
  }
  REQUIRE_EQ(reallocations, 11);
  REQUIRE_EQ(v.size(), N);
  for (size_t i = 0; i < N; ++i)
    REQUIRE_EQ(v[i], byte_t(i));
}

TEST("growth: doubled capacity or exactly needed") {
  bv v;
  v.reserve(4);
  v.append(bytes("abcd"));
  // нужно больше удвоенной ёмкости - ровно столько, сколько нужно
  std::string z(100, 'z');
  v.append(bytes(z));
  REQUIRE_EQ(v.capacity(), 104);
  // нужно меньше удвоенной - удвоение
  v.append(bytes("!"));
  REQUIRE_EQ(v.capacity(), 208);
  REQUIRE_EQ(v.size(), 105);
  REQUIRE_EQ(str(v).substr(0, 5), "abcdz");
  REQUIRE_EQ(str(v).back(), '!');
}

TEST("reserve") {
  bv v = make("abc");
  byte_t* p = v.data();

  // не больше ёмкости - ничего
  v.reserve(0);
  v.reserve(3);
  REQUIRE(v.data() == p);
  REQUIRE_EQ(v.capacity(), 3);

  // больше - ровно столько
  v.reserve(50);
  REQUIRE_EQ(v.capacity(), 50);
  REQUIRE(v.data() != p);
  REQUIRE_EQ(str(v), "abc");
}

TEST("resize does not initialize memory") {
  bv v = make("abcdef");
  byte_t* p = v.data();

  v.resize(3, uninitialized_byte);
  REQUIRE_EQ(str(v), "abc");
  REQUIRE_EQ(v.capacity(), 6);
  // память за size() не тронута ни уменьшением, ни увеличением
  v.resize(6, uninitialized_byte);
  REQUIRE_EQ(str(v), "abcdef");
  REQUIRE(v.data() == p);

  // больше ёмкости - перенос данных, рост как у append
  v.resize(7, uninitialized_byte);
  REQUIRE_EQ(v.capacity(), 12);
  REQUIRE(v.data() != p);
  REQUIRE_EQ(str(v).substr(0, 6), "abcdef");

  bv w(5, uninitialized_byte);
  REQUIRE_EQ(w.size(), 5);
  REQUIRE_EQ(w.capacity(), 5);
}

TEST("assign") {
  SECTION("reuses memory") {
    bv v;
    v.reserve(100);
    v.append(bytes("hello"));
    byte_t* p = v.data();
    std::string s = "ab";
    v.assign(s.begin(), s.end());
    REQUIRE_EQ(str(v), "ab");
    REQUIRE(v.data() == p);
    REQUIRE_EQ(v.capacity(), 100);
  }
  SECTION("with reallocation: capacity is size") {
    bv v = make("ab");
    byte_t* p = v.data();
    std::vector<std::byte> x(5, std::byte('x'));
    v.assign(x.begin(), x.end());
    REQUIRE_EQ(str(v), "xxxxx");
    REQUIRE_EQ(v.capacity(), 5);
    REQUIRE(v.data() != p);
  }
  SECTION("empty range keeps memory") {
    bv v = make("ab");
    byte_t* p = v.data();
    const char* e = "";
    v.assign(e, e);
    REQUIRE(v.empty());
    REQUIRE(v.data() == p);
    REQUIRE_EQ(v.capacity(), 2);
  }
}

TEST("prefix and whole") {
  with_prefix(_section, [&]<size_t P>() {
    byte_vector<P> v;
    REQUIRE(v.prefix().empty());
    REQUIRE(v.whole().empty());

    v.reserve(10);
    v.append(bytes("abc"));
    std::span<byte_t> pr = v.prefix();
    REQUIRE(pr.data() == v.data() - P);
    REQUIRE_EQ(pr.size(), P);
    std::span<byte_t> w = v.whole();
    REQUIRE(w.data() == pr.data());
    REQUIRE_EQ(w.size(), P + 3);
    // как при отправке Inplace: заголовок в префикс, затем всё одним куском
    std::ranges::fill(pr, 'h');
    const byte_vector<P>& cv = v;
    REQUIRE(cv.prefix().data() == pr.data());
    REQUIRE_EQ(cv.prefix().size(), P);
    std::span<const byte_t> cw = cv.whole();
    REQUIRE_EQ(std::string_view((const char*)cw.data(), cw.size()), std::string(P, 'h') + "abc");
    REQUIRE_EQ(str(v), "abc");

    // память есть, данных нет - только префикс
    v.clear();
    REQUIRE(v.whole().data() == pr.data());
    REQUIRE_EQ(v.whole().size(), P);
    REQUIRE(v.prefix().data() == pr.data());
  });
}

TEST("resize with value") {
  bv v = make("ab");
  v.resize(5, 'z');
  REQUIRE_EQ(str(v), "abzzz");
  v.resize(7);
  REQUIRE_EQ(str(v), std::string_view("abzzz\0\0", 7));
  // уменьшение не трогает данные, значение не используется
  v.resize(1, 'q');
  REQUIRE_EQ(str(v), "a");
  // рост в пределах ёмкости тоже заполняет: старые байты за size() перезаписаны
  byte_t* p = v.data();
  v.resize(3, 'y');
  REQUIRE_EQ(str(v), "ayy");
  REQUIRE(v.data() == p);
}

TEST("construct with size") {
  bv zeros(3);
  REQUIRE_EQ(str(zeros), std::string_view("\0\0\0", 3));
  REQUIRE_EQ(zeros.capacity(), 3);
  bv x(4, 'x');
  REQUIRE_EQ(str(x), "xxxx");
  REQUIRE_EQ(x.capacity(), 4);
}

TEST("braces are bytes") {
  // как у std::vector: в фигурных скобках байты, а не размер и значение
  bv v = {'a', 'b'};
  REQUIRE_EQ(str(v), "ab");
  REQUIRE_EQ(v.capacity(), 2);
  bv one{3};
  REQUIRE_EQ(one.size(), 1);
  REQUIRE_EQ(one[0], 3);
  v.assign({'x', 'y', 'z'});
  REQUIRE_EQ(str(v), "xyz");
}

TEST("clear keeps memory") {
  bv v = make("abcdef");
  byte_t* p = v.data();
  v.clear();
  REQUIRE(v.empty());
  REQUIRE_EQ(v.capacity(), 6);
  REQUIRE(v.data() == p);
  v.append(bytes("xyz"));
  REQUIRE_EQ(str(v), "xyz");
  REQUIRE(v.data() == p);
}

TEST("copy") {
  bv src;
  src.reserve(100);
  src.append(bytes("hello"));

  SECTION("construct: capacity is size") {
    bv copy = src;
    REQUIRE_EQ(copy.capacity(), 5);
    REQUIRE(copy.data() != src.data());
    REQUIRE(copy == src);
    copy[0] = 'H';
    REQUIRE_EQ(str(src), "hello");
  }
  SECTION("assign reuses memory") {
    bv dst = make("0123456789");
    byte_t* p = dst.data();
    dst = src;
    REQUIRE_EQ(str(dst), "hello");
    REQUIRE(dst.data() == p);
    REQUIRE_EQ(dst.capacity(), 10);
  }
  SECTION("assign with reallocation: capacity is size") {
    bv dst = make("abc");
    byte_t* p = dst.data();
    dst = src;
    REQUIRE_EQ(str(dst), "hello");
    REQUIRE_EQ(dst.capacity(), 5);
    REQUIRE(dst.data() != p);
  }
  SECTION("self assign") {
    bv& same = src;
    byte_t* p = src.data();
    src = same;
    REQUIRE_EQ(str(src), "hello");
    REQUIRE_EQ(src.capacity(), 100);
    REQUIRE(src.data() == p);
  }
}

TEST("move") {
  bv src = make("hello");
  byte_t* p = src.data();

  SECTION("construct") {
    bv dst = std::move(src);
    REQUIRE(dst.data() == p);
    REQUIRE_EQ(str(dst), "hello");
    REQUIRE(src.data() == nullptr);
    REQUIRE_EQ(src.size(), 0);
    REQUIRE_EQ(src.capacity(), 0);
  }
  SECTION("assign") {
    bv dst = make("abc");
    dst = std::move(src);
    REQUIRE(dst.data() == p);
    REQUIRE_EQ(str(dst), "hello");
    REQUIRE_EQ(dst.capacity(), 5);
    REQUIRE(src.data() == nullptr);
    REQUIRE_EQ(src.capacity(), 0);
  }
  SECTION("self assign") {
    bv& same = src;
    src = std::move(same);
    REQUIRE(src.data() == p);
    REQUIRE_EQ(str(src), "hello");
  }
}

TEST("swap") {
  bv a = make("abc");
  bv b;
  b.reserve(20);
  b.append(bytes("de"));
  byte_t* pa = a.data();
  byte_t* pb = b.data();
  swap(a, b);
  REQUIRE_EQ(str(a), "de");
  REQUIRE_EQ(a.capacity(), 20);
  REQUIRE(a.data() == pb);
  REQUIRE_EQ(str(b), "abc");
  REQUIRE_EQ(b.capacity(), 3);
  REQUIRE(b.data() == pa);
}

TEST("equality compares content only") {
  bv a = make("abc");
  bv b;
  b.reserve(100);
  b.append(bytes("abc"));
  REQUIRE(a == b);
  REQUIRE(!(a == make("abd")));
  REQUIRE(!(a == make("ab")));

  bv empty;
  bv reserved;
  reserved.reserve(10);
  REQUIRE(empty == reserved);
  REQUIRE(!(empty == a));
}

TEST("take_memory gives whole block") {
  with_prefix(_section, [&]<size_t P>() {
    byte_vector<P> v;
    v.reserve(10);
    v.append(bytes("abc"));
    byte_t* p = v.data();

    memory_block m = std::move(v).take_memory();
    REQUIRE(m.ptr == p - P);
    REQUIRE_EQ(m.capacity, 10 + P);
    REQUIRE(v.data() == nullptr);
    REQUIRE_EQ(v.size(), 0);
    REQUIRE_EQ(v.capacity(), 0);
    // память больше не принадлежит вектору, освобождает её вызывающий (двойное освобождение поймает ASan)
    delete[] m.ptr;
  });
}

TEST("vector is built from memory") {
  with_prefix(_section, [&]<size_t P>() {
    memory_block m{new byte_t[10 + P], 10 + P};
    // вектор владеет памятью и освобождает её (утечку поймает ASan)
    byte_vector<P> v(m);
    REQUIRE(v.data() == m.ptr + P);
    REQUIRE_EQ(v.size(), 0);
    REQUIRE_EQ(v.capacity(), 10);
    v.append(bytes("0123456789"));
    REQUIRE_EQ(str(v), "0123456789");
    REQUIRE(v.data() == m.ptr + P);
  });
}

TEST("memory moves between prefixes") {
  byte_vector<0> a;
  a.reserve(32);
  byte_t* p = a.data();

  byte_vector<9> b(std::move(a).take_memory());
  REQUIRE(b.data() == p + 9);
  REQUIRE_EQ(b.capacity(), 23);

  byte_vector<0> back(std::move(b).take_memory());
  REQUIRE(back.data() == p);
  REQUIRE_EQ(back.capacity(), 32);
}

TEST("block not bigger than prefix") {
  byte_vector<0> small;

  SECTION("smaller is freed") {
    small.reserve(4);
    bv v(std::move(small).take_memory());
    REQUIRE(v.data() == nullptr);
    REQUIRE_EQ(v.capacity(), 0);
  }
  SECTION("equal gives zero capacity") {
    small.reserve(9);
    byte_t* p = small.data();
    bv v(std::move(small).take_memory());
    REQUIRE(v.data() == p + 9);
    REQUIRE_EQ(v.capacity(), 0);

    v.append(bytes("a"));
    REQUIRE_EQ(str(v), "a");
    REQUIRE_EQ(v.capacity(), 1);
    REQUIRE(v.data() != p + 9);
  }
}

MOKO3_MAIN;
