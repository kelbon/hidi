#include "hidi/http_headers.hpp"

#include <moko3/moko3.hpp>

#include <format>
#include <iterator>
#include <ranges>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

using namespace hidi;

// длиннее SSO: по адресу строки видно, чья у неё память
static constexpr std::string_view long_value = "a value longer than small string buffer";

TEST("push_back writes into strings of removed headers") {
  headers_vector h;
  h.push_back("user-agent", long_value);
  const char* p = h.front().hvalue.data();
  REQUIRE_EQ(h.size(), 1);

  h.clear();
  REQUIRE(h.empty());
  REQUIRE(h.begin() == h.end());

  h.push_back("content-type", "application/json");
  REQUIRE(h.front() == http_header{"content-type", "application/json"});
  REQUIRE(h.front().hvalue.data() == p);

  // запас кончился
  h.push_back("x", "y");
  REQUIRE_EQ(h.size(), 2);
}

TEST("push_back moves strings and copies the rest into spare") {
  headers_vector h;
  SECTION("no spare") {
    std::string v(long_value);
    const char* p = v.data();
    h.push_back(std::string("a"), std::move(v));
    REQUIRE(h.front().hvalue.data() == p);
  }
  SECTION("spare") {
    h.push_back("x", long_value);
    const char* spare = h.front().hvalue.data();
    h.clear();
    SECTION("moved string replaces spare") {
      std::string v(long_value);
      const char* p = v.data();
      h.push_back(std::string("a"), std::move(v));
      REQUIRE(h.front().hvalue.data() == p);
    }
    SECTION("lvalue is copied into spare") {
      std::string v(long_value);
      h.push_back("a", v);
      REQUIRE(h.front().hvalue.data() == spare);
      REQUIRE_EQ(v, long_value);
    }
  }
  REQUIRE(h == headers_vector{{"a", std::string(long_value)}});
}

TEST("names are lowercased") {
  headers_vector h{{"Content-Type", "Text/Plain"}};
  REQUIRE(h.front() == http_header{"content-type", "Text/Plain"});  // значение не трогается

  h.push_back("X-Request-ID", "ABC");
  REQUIRE(h.back() == http_header{"x-request-id", "ABC"});

  h.push_back(http_header{"Accept", "*/*"});
  REQUIRE(h.back() == http_header{"accept", "*/*"});

  std::vector<http_header> src{{"User-Agent", "X"}};
  h.insert_range(h.end(), src);
  REQUIRE(h.back() == http_header{"user-agent", "X"});

  h.push_back_lowercase("x-already-lower", "Y");
  REQUIRE(h.back() == http_header{"x-already-lower", "Y"});
}

TEST("name stays lowercase after assignment") {
  headers_vector h{{"a", "1"}};
  h.front().hname = "X-Foo";
  REQUIRE(h.front().name() == "x-foo");

  auto& [name, value] = h.front();
  name = std::string("Accept");
  value = "B";
  REQUIRE(h.front() == http_header{"accept", "B"});
  REQUIRE_EQ(std::format("{}", h.front()), "accept: B");
}

TEST("push_back of http_header") {
  headers_vector h;
  h.push_back(http_header{"a", "1"});
  h.clear();
  h.push_back(http_header{"b", "2"});
  h.push_back(http_header{"c", "3"});
  REQUIRE(h == headers_vector{{"b", "2"}, {"c", "3"}});
}

TEST("erase moves last header into the hole") {
  headers_vector h{{":protocol", "websocket"}, {"a", "1"}, {"b", "2"}, {"c", "3"}};
  auto it = h.erase(h.begin() + 1);
  REQUIRE(it->name() == "c");
  REQUIRE(h == headers_vector{{":protocol", "websocket"}, {"c", "3"}, {"b", "2"}});

  it = h.erase(h.end() - 1);
  REQUIRE(it == h.end());
  REQUIRE(h == headers_vector{{":protocol", "websocket"}, {"c", "3"}});

  // строки удалённого переиспользуются
  headers_vector g{{"x", std::string(long_value)}, {"y", "1"}};
  const char* p = g.front().hvalue.data();
  g.erase(g.begin());
  g.push_back("z", "2");
  REQUIRE(g == headers_vector{{"y", "1"}, {"z", "2"}});
  REQUIRE(g.back().hvalue.data() == p);
}

TEST("insert_range") {
  headers_vector h{{"a", "1"}, {"b", "2"}};
  h.erase(h.begin() + 1);  // запас для вставки

  std::vector<http_header> src{{"x", "1"}, {"y", "2"}};
  SECTION("position") {
    auto it = h.insert_range(h.begin(), src);
    REQUIRE(it == h.begin());
    REQUIRE(h == headers_vector{{"x", "1"}, {"y", "2"}, {"a", "1"}});

    it = h.insert_range(h.begin() + 1, std::vector<http_header>{});
    REQUIRE(it == h.begin() + 1);
    REQUIRE_EQ(h.size(), 3);

    h.insert_range(h.end(), std::vector<http_header>{{"z", "3"}});
    REQUIRE(h.back() == http_header{"z", "3"});
  }

  src = {{"x", std::string(long_value)}};
  const char* p = src.front().hvalue.data();
  SECTION("lvalue range is copied") {
    h.insert_range(h.end(), src);
    REQUIRE(h.back().hvalue.data() != p);
    REQUIRE(src.front().hvalue == long_value);
  }
  SECTION("span is borrowed, copied") {
    h.insert_range(h.end(), std::span(src));
    REQUIRE(h.back().hvalue.data() != p);
    REQUIRE(src.front().hvalue == long_value);
  }
  SECTION("rvalue container is moved from") {
    h.insert_range(h.end(), std::move(src));
    REQUIRE(h.back().hvalue.data() == p);
  }
  SECTION("rvalue elements are copied") {
    h.insert_range(h.end(),
                   std::ranges::subrange(std::move_iterator(src.begin()), std::move_iterator(src.end())));
    REQUIRE(h.back().hvalue.data() != p);  // всё равно копируем, чтобы не ошибиться
    REQUIRE(src.front().hvalue == long_value);
  }
  SECTION("temporary view is copied") {
    // filter_view не borrowed_range, но строки принадлежат src
    h.insert_range(h.end(), src | std::views::filter([](const http_header&) { return true; }));
    REQUIRE(h.back().hvalue.data() != p);
    REQUIRE(src.front().hvalue == long_value);
  }
  SECTION("reference members are copied from temporary container") {
    // контейнер временный, но строки, на которые ссылаются пары, ему не принадлежат
    std::string name = "x", value(long_value);
    h.insert_range(h.end(), std::vector<std::pair<std::string&, std::string&>>{{name, value}});
    REQUIRE(h.back() == http_header{"x", std::string(long_value)});
    REQUIRE(value == long_value);
  }
  SECTION("from another headers_vector") {
    headers_vector o{{"x", std::string(long_value)}};
    p = o.front().hvalue.data();
    h.insert_range(h.end(), o);
    REQUIRE(h.back().hvalue.data() != p);
    REQUIRE(o.front().hvalue == long_value);
    h.insert_range(h.end(), std::move(o));
    REQUIRE(h.back().hvalue.data() == p);
  }
}

TEST("insert_range of pairs") {
  headers_vector h;
  std::vector<std::pair<std::string, std::string>> src{{"X-A", "1"}, {"b", std::string(long_value)}};
  const char* p = src.back().second.data();
  h.insert_range(h.end(), src);
  REQUIRE(h == headers_vector{{"x-a", "1"}, {"b", std::string(long_value)}});
  REQUIRE(src.back().second == long_value);
  h.insert_range(h.end(), std::move(src));
  REQUIRE(h.back().hvalue.data() == p);
}

TEST("add_or_replace") {
  headers_vector h{{"accept", "*/*"}};
  SECTION("adds missing, name lowercased") {
    h.add_or_replace("Authorization", "Bearer a");
    REQUIRE(h == headers_vector{{"accept", "*/*"}, {"authorization", "Bearer a"}});
  }
  SECTION("replaces existing, name compared case-insensitively") {
    h.push_back("authorization", std::string(long_value));
    const char* p = h.back().hvalue.data();
    h.add_or_replace("AUTHORIZATION", "Bearer b");
    REQUIRE(h == headers_vector{{"accept", "*/*"}, {"authorization", "Bearer b"}});
    REQUIRE(h.back().hvalue.data() == p);  // значение записано в строку существующего хедера
  }
}

TEST("content-type") {
  headers_vector h{{"accept", "*/*"}};
  REQUIRE(h.find_content_type() == nullptr);
  REQUIRE(std::as_const(h).find_content_type() == nullptr);

  h.set_content_type("application/json");
  REQUIRE(h.find_content_type() != nullptr);
  REQUIRE_EQ(*h.find_content_type(), "application/json");

  // второй раз заменяет, а не добавляет
  h.set_content_type("text/plain");
  REQUIRE_EQ(h.size(), 2);
  REQUIRE_EQ(*std::as_const(h).find_content_type(), "text/plain");

  *h.find_content_type() = "text/html";
  REQUIRE(h == headers_vector{{"accept", "*/*"}, {"content-type", "text/html"}});
}

TEST("find") {
  headers_vector h{{"a", "1"}, {"content-type", "text/plain"}, {"a", "2"}};
  REQUIRE(h.find("a")->value() == "1");
  REQUIRE(h.find("content-type")->value() == "text/plain");
  REQUIRE(h.find("b") == h.end());
  h.clear();
  REQUIRE(h.find("a") == h.end());  // запас не ищется
}

TEST("copy without spare, move with spare") {
  headers_vector h{{"a", "1"}, {"b", "2"}};
  h.erase(h.begin());

  headers_vector c = h;
  REQUIRE(c == h);
  REQUIRE_EQ(c.capacity(), 1);

  // копирующее присваивание пишет в свой запас
  headers_vector d{{"x", std::string(long_value)}};
  const char* p = d.front().hvalue.data();
  d = h;
  REQUIRE(d == h);
  REQUIRE(d.front().hvalue.data() == p);

  headers_vector m = std::move(h);
  REQUIRE(m == c);
  REQUIRE_EQ(m.capacity(), 2);
  REQUIRE(h.empty());
  REQUIRE_EQ(h.capacity(), 0);

  h = std::move(m);
  REQUIRE(h == c);
  REQUIRE_EQ(h.capacity(), 2);
  REQUIRE(m.empty());
}

TEST("clear_for_reuse frees big strings") {
  headers_vector h;
  h.push_back("small", long_value);
  h.push_back("big", std::string(5000, 'x'));
  const char* small = h[0].hvalue.data();
  h.clear_for_reuse();
  REQUIRE(h.empty());

  h.push_back("a", long_value);
  h.push_back("b", long_value);
  REQUIRE(h[0].hvalue.data() == small);
  // запись в строку не уменьшает ёмкость, значит строка 5000 байт была освобождена
  REQUIRE(h[1].hvalue.capacity() < 5000);
}

MOKO3_MAIN;
