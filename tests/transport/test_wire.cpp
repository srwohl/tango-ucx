// SPDX-FileCopyrightText: 2026 Copyright contributors to the tango-ucx project
// SPDX-License-Identifier: LGPL-3.0-or-later
#include <catch2/catch_test_macros.hpp>
#include <transport.h>
#include <wire.h>

#include <nlohmann/json.hpp>

#include <algorithm>
#include <cstring>
#include <functional>
#include <utility>
#include <vector>

using namespace TangoUcx;

namespace
{
using Bytes = std::vector<std::byte>;
using Round = std::function<std::optional<Bytes>(std::span<const std::byte>)>;

wire::OpenMessage golden_open()
{
    wire::OpenMessage m{};
    m.session = 7340032917504811;
    m.instance_id = 12648430;
    m.depth = 256;
    m.batch = 16;
    m.delivery = Delivery::Every;
    m.label_bytes = 8;
    std::memcpy(m.label.data(), "archiver", 8);
    m.address_bytes = 3;
    m.address[0] = std::byte{0x0a};
    m.address[1] = std::byte{0x3f};
    m.address[2] = std::byte{0xff};
    m.publisher_id = 51966;
    m.held_count = 1;
    m.held[0].name_bytes = 4;
    std::memcpy(m.held[0].name.data(), "mask", 4);
    m.held[0].revision = 3;
    return m;
}
std::string replace(std::string s, std::string_view from, std::string_view to)
{
    auto at = s.find(from);
    REQUIRE(at != s.npos);
    return s.replace(at, from.size(), to);
}
std::string without(std::string s, std::string_view key)
{
    auto at = s.find(",\"" + std::string(key) + "\":");
    REQUIRE(at != s.npos);
    return s.erase(at, s.find_first_of(",}", at + 1) - at);
}
wire::Status status_of(const std::string &doc)
{
    wire::Request r;
    return wire::parse(doc, r);
}
Bytes u64s(std::initializer_list<std::uint64_t> values)
{
    Bytes b(8 * values.size());
    auto *p = b.data();
    for(auto v : values)
        wire::put64(std::exchange(p, p + 8), v);
    return b;
}
template <std::size_t N> Bytes bytes(const std::array<std::byte, N> &a)
{
    return {a.begin(), a.end()};
}
// Only the exact length decodes, and a flipped bit is either refused or encodes back unchanged.
// Shorter than the struct is refused; longer is accepted, and the bytes beyond it are ignored.
void sweep(const Bytes &good, const Round &round)
{
    auto longer = good;
    longer.resize(good.size() + 16, std::byte{0x5a});
    for(std::size_t n = 0; n <= longer.size(); ++n)
        CHECK(round({longer.data(), n}).has_value() == (n >= good.size()));
    for(std::size_t bit = 0; bit < 8 * good.size(); ++bit)
    {
        auto flipped = good;
        flipped[bit / 8] ^= std::byte(1u << bit % 8);
        auto back = round(flipped);
        CHECK((!back || *back == flipped));
    }
}
} // namespace

TEST_CASE("control documents match their golden JSON and round-trip")
{
    auto open = wire::format(golden_open());
    CHECK(open == R"({"interface":"tango-ucx-open/0.5","require":[],"session":7340032917504811,)"
                  R"("instance_id":12648430,"publisher_id":51966,)"
                  R"("held":[{"name":"mask","revision":3}],"depth":256,"batch":16,)"
                  R"("min_interval_ns":0,"delivery":"every","gpu":false,"label":"archiver",)"
                  R"("address":"0a3fff"})");
    wire::Request r;
    REQUIRE(wire::parse(open, r) == wire::Ok);
    REQUIRE(r.open);
    CHECK(wire::format(*r.open) == open);

    auto close = wire::format(wire::CloseMessage{42});
    CHECK(close == R"({"interface":"tango-ucx-close/0.5","session":42})");
    REQUIRE(wire::parse(close, r) == wire::Ok);
    CHECK_FALSE(r.open);
    CHECK(r.close.session == 42);
    CHECK_FALSE(r.close.leave);
    auto leave = wire::format(wire::CloseMessage{42, true});
    CHECK(leave == R"({"interface":"tango-ucx-close/0.5","session":42,"leave":true})");
    REQUIRE(wire::parse(leave, r) == wire::Ok);
    CHECK(r.close.leave);

    wire::Reply accepted{wire::Ok};
    accepted.address_bytes = 2;
    accepted.address[0] = std::byte{0x7c};
    accepted.address[1] = std::byte{0x01};
    CHECK(wire::format(accepted) ==
          R"({"interface":"tango-ucx-reply/0.5","status":"ok","address":"7c01"})");
    CHECK(wire::format(wire::Reply{wire::EveryRefused}) ==
          R"({"interface":"tango-ucx-reply/0.5","status":"every-refused"})");
    wire::Reply back;
    REQUIRE(wire::parse(wire::format(accepted), back));
    CHECK(back.status == wire::Ok);
    CHECK(back.address_bytes == 2);
    CHECK(back.address[0] == std::byte{0x7c});
    for(int s = wire::Ok; s <= wire::Unsupported; ++s)
    {
        REQUIRE(wire::parse(wire::format(wire::Reply{wire::Status(s)}), back));
        CHECK(back.status == s);
    }
}

TEST_CASE("before 1.0 readers accept only their own version, and unknown keys")
{
    auto open = wire::format(golden_open());
    CHECK(status_of(replace(open, R"("gpu":false)", R"("gpu":false,"later":{"x":[1,2]})")) ==
          wire::Ok);
    for(auto other : {"open/0.3", "open/0.6", "open/1.0", "open/3.2"})
        CHECK(status_of(replace(open, "open/0.5", other)) == wire::Version);
    wire::Reply reply;
    CHECK_FALSE(wire::parse(R"({"interface":"tango-ucx-reply/0.2","status":"ok"})", reply));
    REQUIRE(wire::parse(R"({"interface":"tango-ucx-reply/0.5","status":"busy","hint":1})", reply));
    CHECK(reply.status == wire::Busy);
}

TEST_CASE("an Open that requires a feature this publisher does not know is refused as unsupported")
{
    auto open = wire::format(golden_open());
    CHECK(status_of(replace(open, R"("require":[])", R"("require":["parts"])")) ==
          wire::Unsupported);
    CHECK(status_of(replace(open, R"("require":[])", R"("require":["parts","layout"])")) ==
          wire::Unsupported);
}

TEST_CASE("malformed control documents are refused")
{
    auto open = wire::format(golden_open());
    for(auto key : {"require", "session", "instance_id", "publisher_id", "held", "depth", "batch",
                    "min_interval_ns", "delivery", "gpu", "label", "address"})
        CHECK(status_of(without(open, key)) == wire::Malformed);
    for(const auto &bad :
        {std::string("{"),
         std::string("[]"),
         std::string("null"),
         std::string(R"({"session":1})"),
         replace(open, "open/0.5", "open/0"),
         replace(open, "open/0.5", "open/x.0"),
         replace(open, R"("revision":3)", R"("revision":0)"),
         replace(open, R"("name":"mask")", R"("name":"a mask")"),
         replace(open, R"("name":"mask")", R"("name":")" + std::string(65, 'm') + "\""),
         replace(open, R"("held":[{"name":"mask","revision":3}])", R"("held":{})"),
         replace(open, R"("publisher_id":51966)", R"("publisher_id":-1)"),
         replace(open, "tango-ucx-open", "tango-ucx-other"),
         replace(open, "7340032917504811", "0"),
         replace(open, "7340032917504811", "-1"),
         replace(open, "7340032917504811", "1.5"),
         replace(open, "7340032917504811", "\"1\""),
         replace(open, R"("depth":256)", R"("depth":0)"),
         replace(open, R"("depth":256)", R"("depth":65537)"),
         replace(open, R"("batch":16)", R"("batch":257)"),
         replace(open, R"("delivery":"every")", R"("delivery":"all")"),
         replace(open, R"("gpu":false)", R"("gpu":0)"),
         replace(open, R"("require":[])", R"("require":"parts")"),
         replace(open, R"("require":[])", R"("require":[""])"),
         replace(open, R"("require":[])", R"("require":[7])"),
         replace(open, R"("require":[])", R"("require":[")" + std::string(65, 'x') + R"("])"),
         replace(open, R"("require":[])",
                 R"("require":["a","a","a","a","a","a","a","a","a",)"
                 R"("a","a","a","a","a","a","a","a"])"),
         replace(open, "archiver", std::string(65, 'x')),
         replace(open, "0a3fff", "0a3ff"),
         replace(open, "0a3fff", "0a3fzz"),
         replace(open, "0a3fff", ""),
         replace(open, "0a3fff", std::string(8194, 'a')),
         open + std::string(wire::k_max_document, ' '),
         wire::format(wire::CloseMessage{0})})
        CHECK(status_of(bad) == wire::Malformed);
    wire::Reply reply;
    CHECK_FALSE(wire::parse(R"({"interface":"tango-ucx-reply/0.5","status":"fine"})", reply));
    CHECK_FALSE(
        wire::parse(R"({"interface":"tango-ucx-reply/0.5","status":"ok","address":"7"})", reply));
    CHECK_FALSE(wire::parse(R"({"interface":"tango-ucx-open/0.5","status":"ok"})", reply));
}

TEST_CASE("the UcxStream document matches its golden JSON, carries an application text unchanged, "
          "and refuses what it cannot describe")
{
    wire::StreamMessage m{12648430, {Element::U16, {2048, 1024}, 16, "[('t','<f8')]"}, true, 8, 3,
                          51966};
    m.description.parts = {{"mask", Element::U8, {2048, 1024}, 0},
                           {"results", Element::Bytes, {}, 4096}};
    m.part_revisions = {7, 0};
    auto doc = wire::format(m);
    CHECK(doc == R"({"interface":"tango-ucx-stream/0.5","instance_id":12648430,)"
                 R"("instance_number":3,"publisher_id":51966,"element":"u16",)"
                 R"("shape":[2048,1024],"field_bytes":16,"field_dtype":"[('t','<f8')]",)"
                 R"("allow_every":true,"max_sessions":8,"parts":[)"
                 R"({"name":"mask","element":"u8","shape":[2048,1024],"revision":7},)"
                 R"({"name":"results","max_bytes":4096,"revision":0}]})");
    auto offer = transport::parse_ucx_stream(doc);
    CHECK(offer.instance_id == 12648430);
    CHECK(offer.description.element == Element::U16);
    CHECK(offer.description.shape == std::vector<std::uint64_t>{2048, 1024});
    CHECK(offer.description.field_bytes == 16);
    CHECK(offer.description.field_dtype == "[('t','<f8')]");
    CHECK((offer.limits.allow_every && offer.limits.max_sessions == 8));
    CHECK(offer.publisher_id == 51966);
    REQUIRE(offer.description.parts.size() == 2);
    CHECK((offer.description.parts[0].name == "mask" &&
           offer.description.parts[0].element == Element::U8 &&
           offer.description.parts[0].shape == std::vector<std::uint64_t>{2048, 1024}));
    CHECK((offer.description.parts[1].element == Element::Bytes &&
           offer.description.parts[1].max_bytes == 4096));
    auto status = [](const std::string &d)
    {
        wire::StreamMessage back;
        return wire::parse(d, back);
    };
    wire::StreamMessage back;
    REQUIRE(wire::parse(doc, back) == wire::Ok);
    CHECK(back.instance_number == 3);
    CHECK(back.part_revisions == std::vector<std::uint64_t>{7, 0});
    // A publisher that does not count its instances leaves the number out: 0, not refused.
    REQUIRE(wire::parse(without(doc, "instance_number"), back) == wire::Ok);
    CHECK(back.instance_number == 0);
    CHECK(status(replace(doc, R"("instance_number":3)", R"("instance_number":"3")")) ==
          wire::Malformed);
    CHECK(status(replace(doc, "0.5", "0.3")) == wire::Version);
    CHECK_THROWS(transport::parse_ucx_stream(replace(doc, "0.5", "1.0")));
    for(auto key : {"instance_id", "publisher_id", "element", "field_bytes", "field_dtype",
                    "allow_every", "max_sessions", "parts"})
        CHECK(status(without(doc, key)) == wire::Malformed);
    for(auto [from, to] : std::initializer_list<std::pair<const char *, const char *>>{
            {"u16", "u12"},
            {R"("shape":[2048,1024],)", ""},
            {"[2048,1024]", "[]"},
            {"[2048,1024]", "[2048,0]"},
            {"[2048,1024]", "[1,1,1,1,1,1,1,1,1]"},
            {"[2048,1024]", "2048"},
            {R"("field_bytes":16)", R"("field_bytes":1025)"},
            {R"("max_sessions":8)", R"("max_sessions":0)"},
            {R"("max_sessions":8)", R"("max_sessions":65)"},
            {R"("publisher_id":51966)", R"("publisher_id":0)"},
            {R"("parts":[)", R"("parts":7,"x":[)"},
            {R"("name":"results")", R"("name":"mask")"},
            {R"("name":"results")", R"("name":"")"},
            {R"("name":"results")", R"("name":"two words")"},
            {R"("max_bytes":4096)", R"("max_bytes":0)"},
            {R"("max_bytes":4096)", R"("max_bytes":4096,"shape":[4])"},
            {R"("element":"u8","shape":[2048,1024])", R"("element":"u8")"},
            {R"("element":"u8","shape":[2048,1024])", R"("element":"u8","shape":[0])"},
            {R"("element":"u8","shape":[2048,1024])", R"("element":"u7","shape":[1])"},
            {R"("revision":7)", R"("revision":"7")"},
            {"tango-ucx-stream", "tango-ucx-open"}})
        CHECK(status(replace(doc, from, to)) == wire::Malformed);
    // An application text is carried unchanged, and one it would change is refused.
    {
        const std::string text = "{\"file\":\"scan_{index:04d}.h5\",\"note\":\"caf\xc3\xa9\n\"}";
        wire::StreamMessage m{12648430, {Element::U16, {4}, 0, "", 0, text}, false, 1, 0, 51966};
        CHECK(transport::parse_ucx_stream(wire::format(m)).description.application_text == text);
        // Every byte escaped is the longest a text gets in a document.
        // With the most parts, each of the longest name and shape.
        m.description.application_text.assign(wire::k_max_text, '\x01');
        for(std::size_t i = 0; i < wire::k_max_parts; ++i)
        {
            auto name = std::to_string(i + 10) + std::string(wire::k_max_part_name - 2, '/');
            m.description.parts.push_back(
                {name, Element::F64, std::vector<std::uint64_t>(8, UINT64_MAX), 0});
            m.part_revisions.push_back(UINT64_MAX);
        }
        auto longest = wire::format(m);
        CHECK(longest.size() <= wire::k_max_document);
        CHECK(transport::parse_ucx_stream(longest).description.application_text ==
              m.description.application_text);
        m.description.parts.clear();
        m.part_revisions.clear();
        wire::StreamMessage back;
        m.description.application_text.assign(wire::k_max_text + 1, 'a');
        CHECK(wire::parse(wire::format(m), back) == wire::Malformed);
        CHECK(wire::parse(
                  replace(longest, "\"application_text\":\"", "\"application_text\":7,\"x\":\""),
                  back) == wire::Malformed);
        // A publisher without one leaves the key out, and a subscriber then reads an empty text.
        m.description.application_text.clear();
        CHECK(wire::format(m).find("application_text") == std::string::npos);
        CHECK(transport::parse_ucx_stream(wire::format(m)).description.application_text.empty());
        for(const auto &refused : {std::string(wire::k_max_text + 1, 'a'), std::string("\xff")})
            CHECK_THROWS_AS(Publisher({Element::U8, {4}, 0, "", 0, refused}),
                            std::invalid_argument);
    }
}

TEST_CASE("an opaque stream's UcxStream has a maximum and no shape, and its Open asks for a ring")
{
    wire::StreamMessage m{12648430, {Element::Bytes, {}, 8, "<u8", 9ull << 20}, true, 8, 0, 51966};
    auto doc = wire::format(m);
    CHECK(doc == R"({"interface":"tango-ucx-stream/0.5","instance_id":12648430,)"
                 R"("instance_number":0,"publisher_id":51966,"element":"bytes",)"
                 R"("max_payload_bytes":9437184,"field_bytes":8,"field_dtype":"<u8",)"
                 R"("allow_every":true,"max_sessions":8,"parts":[]})");
    auto offer = transport::parse_ucx_stream(doc);
    CHECK((offer.description.max_payload_bytes == 9ull << 20 && offer.description.shape.empty()));
    wire::StreamMessage back;
    for(auto [from, to] : std::initializer_list<std::pair<const char *, const char *>>{
            {"9437184", "0"},
            {"9437184", "2147483649"},
            {"9437184", "[9437184]"},
            {R"("field_bytes")", R"("shape":[4],"field_bytes")"}})
        CHECK(wire::parse(replace(doc, from, to), back) == wire::Malformed);
    auto open = golden_open();
    open.ring_bytes = 264241152;
    auto text = wire::format(open);
    CHECK(text.ends_with(R"("address":"0a3fff","ring_bytes":264241152})"));
    wire::Request r;
    REQUIRE(wire::parse(text, r) == wire::Ok);
    CHECK(r.open->ring_bytes == 264241152);
    CHECK(status_of(replace(text, "264241152", "0")) == wire::Malformed);
    CHECK(status_of(replace(text, "264241152", "\"1\"")) == wire::Malformed);
}

TEST_CASE("a puller's Open states its range, and its delivery is pull")
{
    auto open = golden_open();
    open.delivery = Delivery::Pull;
    open.range = 64;
    auto text = wire::format(open);
    CHECK(text.find(R"("delivery":"pull")") != text.npos);
    CHECK(text.ends_with(R"("address":"0a3fff","range":64})"));
    wire::Request r;
    REQUIRE(wire::parse(text, r) == wire::Ok);
    CHECK((r.open->range == 64 && r.open->delivery == Delivery::Pull &&
           wire::format(*r.open) == text));
    for(auto bad : {R"("range":0)", R"("range":"64")", R"("range":4294967296)"})
        CHECK(status_of(replace(text, R"("range":64)", bad)) == wire::Malformed);
    CHECK(status_of(without(text, "range")) == wire::Malformed);
    // A range that is no multiple of the batch, or more than the ring holds, parses: the
    // publisher answers it with the status `range`.
    CHECK(status_of(replace(text, R"("range":64)", R"("range":300)")) == wire::Ok);
    CHECK(wire::format(wire::Reply{wire::Range}).find(R"("status":"range")") != std::string::npos);
}

TEST_CASE("a UCX command marker names its major version")
{
    CHECK(transport::marker_major(wire::k_open_marker) == wire::k_major);
    CHECK(transport::marker_major(wire::k_close_marker) == wire::k_major);
    CHECK(transport::marker_major("tango-ucx/12 open") == 12);
    for(auto other : {"tango-ucx/3 renew", "tango-ucx/x open", "tango-ucx/3", "tango-ucx/ open",
                      "tango-ucx/300 open", "DevString", ""})
        CHECK(transport::marker_major(other) == -1);
}

TEST_CASE("data-plane structs match their golden bytes")
{
    CHECK(bytes(wire::encode(wire::SessionMessage{0x0102030405060708})) ==
          Bytes{std::byte{8}, std::byte{7}, std::byte{6}, std::byte{5}, std::byte{4}, std::byte{3},
                std::byte{2}, std::byte{1}});
    CHECK(bytes(wire::encode(wire::CreditMessage{1, 0x200, 0x300})) == u64s({1, 0x200, 0x300}));
    auto end = u64s({1, 2, 3, 0, 0});
    end[24] = std::byte{wire::Evicted};
    CHECK(bytes(wire::encode(wire::EndMessage{1, 2, 3, wire::Evicted})) == end);
    wire::EndMessage lost; // a puller's End: what the set lost, after the reason
    REQUIRE(wire::decode(u64s({1, 2, 3, wire::Closing, 7}), lost));
    CHECK((lost.reason == wire::Closing && lost.missing == 7));
    wire::EndMessage later; // a reason from a later build is kept, not refused
    REQUIRE(wire::decode(u64s({1, 2, 3, 200, 0}), later));
    CHECK(int(later.reason) == 200);
    auto stated = u64s({1, 2, 3, 0, 0});
    stated[24] = std::byte{wire::FinishedReason};
    stated[25] = std::byte(Outcome::Cancelled); // the instance's outcome, after the reason
    CHECK(bytes(wire::encode(wire::EndMessage{1, 2, 3, wire::FinishedReason, 0,
                                              std::uint8_t(Outcome::Cancelled)})) == stated);
    wire::EndMessage cancelled;
    REQUIRE(wire::decode(stated, cancelled));
    CHECK(cancelled.outcome == std::uint8_t(Outcome::Cancelled));
    CHECK(wire::Unspecified == 0);
    // One Frame layout for every stream: the position, 0 but in a packed ring, and the parts'
    // revision, before the record.
    wire::FrameMessage f{1, 2, 3, 4, 5, 6, 7};
    f.record_bytes = 8;
    std::fill_n(f.record.begin(), 8, std::byte{0x21});
    auto frame = u64s({1, 2, 3, 4, 5, 6, 7, 0x2121212121212121});
    Bytes out(64);
    REQUIRE(wire::encode_into(out, f) == 64);
    CHECK(out == frame);
    CHECK(wire::encode_into({out.data(), 63}, f) == 0);
    wire::FrameMessage back;
    REQUIRE(wire::decode(frame, 8, back));
    CHECK((back.position == 6 && back.revision == 7 && back.record[7] == std::byte{0x21}));
    CHECK_FALSE(wire::decode({frame.data(), 63}, 8, back));
    CHECK(bytes(wire::encode(wire::PartMessage{1, 2, 3, 4})) == u64s({1, 2, 3, 4}));
    CHECK(wire::Part == 4);
}

TEST_CASE("data-plane structs refuse a shorter message, ignore what follows a longer one, and "
          "re-encode every accepted bit flip")
{
    sweep(bytes(wire::encode(wire::SessionMessage{0x0102030405060708})),
          [](std::span<const std::byte> b) -> std::optional<Bytes>
          {
              wire::SessionMessage m;
              return wire::decode(b, m) ? std::optional(bytes(wire::encode(m))) : std::nullopt;
          });
    sweep(u64s({7, 9, 11}),
          [](std::span<const std::byte> b) -> std::optional<Bytes>
          {
              wire::CreditMessage m;
              return wire::decode(b, m) ? std::optional(bytes(wire::encode(m))) : std::nullopt;
          });
    sweep(bytes(wire::encode(wire::EndMessage{7, 9, 11, wire::Protocol, 5})),
          [](std::span<const std::byte> b) -> std::optional<Bytes>
          {
              wire::EndMessage m;
              if(!wire::decode(b, m))
                  return std::nullopt;
              auto out = bytes(wire::encode(m));
              std::copy_n(b.begin() + 26, 6, out.begin() + 26); // reserved: ignored when read
              return out;
          });
    sweep(u64s({1, 2, 3, 4, 5, 6, 7, 0x2121212121212121}),
          [](std::span<const std::byte> b) -> std::optional<Bytes>
          {
              wire::FrameMessage m;
              Bytes out(64);
              if(!wire::decode(b, 8, m) || wire::encode_into(out, m) != 64)
                  return std::nullopt;
              return out;
          });
    sweep(u64s({7, 1, 9, 11}),
          [](std::span<const std::byte> b) -> std::optional<Bytes>
          {
              wire::PartMessage m;
              return wire::decode(b, m) ? std::optional(bytes(wire::encode(m))) : std::nullopt;
          });
}
