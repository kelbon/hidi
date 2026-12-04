#include "hidi/http_base.hpp"

#include <moko3/moko3.hpp>

#include <string_view>
#include <type_traits>
#include <typeinfo>

using namespace hidi;

static_assert(std::is_trivially_copyable_v<status_t>);

TEST("status_t constructors") {
  status_t def;
  REQUIRE(def == reqerr_e::UNKNOWN_ERR);
  REQUIRE(def.processed);
  REQUIRE(def.rstcode == 0);

  status_t ok(200);
  REQUIRE(ok == 200);
  REQUIRE(ok);
  REQUIRE(!ok.bad());
  REQUIRE(ok.processed);
  REQUIRE(ok.rst_code() == errc_e::NO_ERROR);

  status_t timeout(reqerr_e::TIMEOUT, /*processed=*/false);
  REQUIRE(timeout == reqerr_e::TIMEOUT);
  REQUIRE(!timeout);
  REQUIRE(timeout.bad());
  REQUIRE(!timeout.processed);
  REQUIRE(timeout.rstcode == 0);

  status_t refused(reqerr_e::SERVER_CANCELED_REQUEST, /*processed=*/false, errc_e::REFUSED_STREAM);
  REQUIRE(refused == reqerr_e::SERVER_CANCELED_REQUEST);
  REQUIRE(!refused.processed);
  REQUIRE(refused.rst_code() == errc_e::REFUSED_STREAM);

  // неизвестный код не влезает в байт и считается INTERNAL_ERROR
  status_t unknown(reqerr_e::SERVER_CANCELED_REQUEST, /*processed=*/true, errc_e(0x107));
  REQUIRE(unknown.rst_code() == errc_e::INTERNAL_ERROR);
}

TEST("status_t message") {
  REQUIRE(status_t(404).message() == "HTTP status 404");
  REQUIRE(status_t(reqerr_e::TIMEOUT).message() == "timeout");
  REQUIRE(status_t(reqerr_e::NETWORK_ERR, /*processed=*/false).message() == "network_err, not processed");
  REQUIRE(status_t(reqerr_e::SERVER_CANCELED_REQUEST, false, errc_e::REFUSED_STREAM).message() ==
          "server_canceled_request, RST_STREAM REFUSED_STREAM, not processed");
  REQUIRE(status_t(reqerr_e::SERVER_CANCELED_REQUEST, true, errc_e::CANCEL).message() ==
          "server_canceled_request, RST_STREAM CANCEL");
}

TEST("status_t rethrow_if_bad") {
  status_t(200).rethrow_if_bad();
  status_t(204).rethrow_if_bad();

  try {
    status_t(reqerr_e::TIMEOUT, /*processed=*/false).rethrow_if_bad();
    REQUIRE(false);
  } catch (timeout_exception& e) {
    REQUIRE(!e.processed);
  }

  status_t network(reqerr_e::NETWORK_ERR);
  try {
    network.rethrow_if_bad();
    REQUIRE(false);
  } catch (network_exception& e) {
    REQUIRE(e.processed);
    REQUIRE(std::string_view(e.what()) == network.message());
  }

  try {
    status_t(reqerr_e::PROTOCOL_ERR).rethrow_if_bad();
    REQUIRE(false);
  } catch (protocol_error& e) {
    REQUIRE(e.errc == errc_e::PROTOCOL_ERROR);
    REQUIRE(e.processed);
  }

  try {
    status_t(reqerr_e::SERVER_CANCELED_REQUEST, /*processed=*/false, errc_e::REFUSED_STREAM).rethrow_if_bad();
    REQUIRE(false);
  } catch (stream_canceled& e) {
    REQUIRE(e.reason == errc_e::REFUSED_STREAM);
    REQUIRE(!e.processed);
  }

  try {
    status_t(reqerr_e::CANCELED, /*processed=*/false).rethrow_if_bad();
    REQUIRE(false);
  } catch (stream_canceled& e) {
    REQUIRE(e.reason == errc_e::NO_ERROR);
    REQUIRE(!e.processed);
  }

  try {
    status_t(reqerr_e::UNKNOWN_ERR).rethrow_if_bad();
    REQUIRE(false);
  } catch (http_exception& e) {
    REQUIRE(typeid(e) == typeid(http_exception));
    REQUIRE(e.processed);
  }
}

MOKO3_MAIN;
