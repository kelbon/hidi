#include "hidi/http_headers.hpp"

#include <moko3/moko3.hpp>

#include <format>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

using namespace hidi;

// длиннее SSO: по адресу строки видно, чья у неё память
static constexpr std::string_view long_name = "x-header-name-longer-than-sso-buffer";
static constexpr std::string_view long_upper = "X-Header-Name-Longer-Than-SSO-Buffer";

TEST("lowercase_string lowercases strings") {
  lowercase_string s("Content-Type");
  REQUIRE(s == "content-type");

  s = "X-Request-ID";
  REQUIRE(s == "x-request-id");

  s.assign(std::string("ACCEPT"));
  REQUIRE(s == "accept");
  REQUIRE_EQ(std::format("{}", s), "accept");
}

TEST("lowercase_string keeps already lowercase input") {
  lowercase_string a(assume_lowercase, "x-a");
  REQUIRE(a == "x-a");

  lowercase_string b;
  b.assign_lowercase("x-b");
  REQUIRE(b == "x-b");

  b.assign(a);
  REQUIRE(b == a);
  REQUIRE(a == "x-a");
}

TEST("lowercase_string takes memory of moved std::string") {
  SECTION("constructor") {
    std::string str(long_upper);
    const char* p = str.data();
    lowercase_string s(std::move(str));
    REQUIRE(s.str().data() == p);
    REQUIRE(s == long_name);
  }
  SECTION("assignment") {
    std::string str(long_upper);
    const char* p = str.data();
    lowercase_string s;
    s = std::move(str);
    REQUIRE(s.str().data() == p);
    REQUIRE(s == long_name);
  }
  SECTION("assume_lowercase") {
    std::string str(long_name);
    const char* p = str.data();
    lowercase_string s(assume_lowercase, std::move(str));
    REQUIRE(s.str().data() == p);
  }
  SECTION("assign_lowercase") {
    std::string str(long_name);
    const char* p = str.data();
    lowercase_string s;
    s.assign_lowercase(std::move(str));
    REQUIRE(s.str().data() == p);
  }
}

TEST("lowercase_string assign from moved lowercase_string takes memory") {
  lowercase_string src(long_name);
  const char* p = src.str().data();
  lowercase_string s;
  s.assign(std::move(src));
  REQUIRE(s.str().data() == p);
  REQUIRE(s == long_name);
}

TEST("lowercase_string clear_for_reuse") {
  lowercase_string s(long_name);
  const char* p = s.str().data();
  s.clear_for_reuse();
  REQUIRE(s.empty());
  s.assign_lowercase(long_name);
  REQUIRE(s.str().data() == p);  // память осталась

  s = std::string(5000, 'a');
  s.clear_for_reuse();
  REQUIRE(s.str().capacity() < 5000);  // большая строка освобождена
}

TEST("http_header constructors") {
  http_header a("Content-Type");
  REQUIRE(a.name() == "content-type");
  REQUIRE(a.value().empty());

  http_header b("Content-Type", "Text/Plain");
  REQUIRE(b.name() == "content-type");
  REQUIRE(b.value() == "Text/Plain");  // значение не трогается

  http_header c(assume_lowercase, "x-c", "V");
  REQUIRE(c == http_header{"x-c", "V"});
}

TEST("push_back lowercases with and without spare") {
  headers_vector h;
  h.push_back(long_upper, "1");  // без запаса
  REQUIRE(h.front().name() == long_name);
  h.clear();
  h.push_back(long_upper, "2");  // в запас
  REQUIRE(h.front().name() == long_name);
  REQUIRE_EQ(h.size(), 1);
}

TEST("push_back_lowercase takes memory with and without spare") {
  headers_vector h;
  std::string name(long_name);
  const char* p = name.data();
  h.push_back_lowercase(std::move(name), "1");  // без запаса
  REQUIRE(h.front().hname.str().data() == p);
  REQUIRE(h.front() == http_header{long_name, "1"});

  h.clear();
  std::string name2(long_name);
  p = name2.data();
  h.push_back_lowercase(std::move(name2), "2");  // в запас
  REQUIRE(h.front().hname.str().data() == p);
  REQUIRE(h.front() == http_header{long_name, "2"});
}

TEST("copy assignment writes names into spare") {
  headers_vector src{{"A", "1"}, {std::string(long_upper), "2"}};
  headers_vector dst{{"x", "y"}, {std::string(long_name), "z"}};
  const char* p = dst[1].hname.str().data();
  dst = src;
  REQUIRE(dst == src);
  REQUIRE(dst == headers_vector{{"a", "1"}, {std::string(long_name), "2"}});
  REQUIRE(dst[1].hname.str().data() == p);  // записано в строку из запаса
}

TEST("insert_range of moved headers takes names memory") {
  std::vector<http_header> src;
  src.emplace_back(long_name, "1");
  const char* p = src.front().hname.str().data();

  SECTION("without spare") {
    headers_vector h;
    h.insert_range(h.end(), std::move(src));
    REQUIRE(h.front().hname.str().data() == p);
  }
  SECTION("into spare") {
    headers_vector h{{"a", "1"}};
    h.clear();
    h.insert_range(h.end(), std::move(src));
    REQUIRE(h.front().hname.str().data() == p);
  }
}

TEST("headers_vector find ignores case, names stay lowercase") {
  headers_vector h;
  h.push_back("Content-Type", "a");
  REQUIRE(h.find("CONTENT-TYPE") == h.begin());
  h.add_or_replace("CONTENT-TYPE", "b");
  REQUIRE(h == headers_vector{{"content-type", "b"}});
}

MOKO3_MAIN;
