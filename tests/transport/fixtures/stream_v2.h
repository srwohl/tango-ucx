// SPDX-FileCopyrightText: 2026 Copyright contributors to the tango-ucx project
// SPDX-License-Identifier: LGPL-3.0-or-later
#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

// Only what the EIGER tools need of DECTRIS Stream V2 messages: a top-level map with text keys,
// definite lengths, as DECTRIS and cbor2 write them.
namespace TangoUcx::test::stream_v2
{
inline constexpr std::uint64_t k_self_described = 55799;

struct Header
{
    std::string type;
    std::optional<std::uint64_t> series_id, image_id, number_of_images, start_ns;
};
// A key of the message's map, and its value as encoded.
struct Entry
{
    std::string key;
    std::span<const std::byte> value;
};

class Reader
{
  public:
    explicit Reader(std::span<const std::byte> bytes) : p_(bytes) {}
    Header header()
    {
        Header h;
        for(auto n = map(); n > 0; --n)
        {
            auto key = text();
            if(key == "type")
                h.type = text();
            else if(key == "series_id")
                h.series_id = unsigned_int();
            else if(key == "image_id")
                h.image_id = unsigned_int();
            else if(key == "number_of_images")
                h.number_of_images = unsigned_int();
            else if(key == "start_time")
                h.start_ns = rational().first;
            else
                skip();
        }
        return h;
    }
    std::vector<Entry> entries()
    {
        std::vector<Entry> all;
        for(auto n = map(); n > 0; --n)
        {
            auto key = text();
            auto from = at_;
            skip();
            all.push_back({std::move(key), p_.subspan(from, at_ - from)});
        }
        return all;
    }
    std::pair<std::uint64_t, std::uint64_t> rational()
    {
        auto [major, n] = head();
        if(major != 4 || n != 2)
            throw std::runtime_error("expected a rational of two integers");
        auto numerator = unsigned_int();
        return {numerator, unsigned_int()};
    }

  private:
    std::uint64_t map()
    {
        auto [major, value] = head();
        if(major == 6 && value == k_self_described)
            std::tie(major, value) = head();
        if(major != 5)
            throw std::runtime_error("not a map");
        return value;
    }
    std::pair<int, std::uint64_t> head()
    {
        auto b = std::to_integer<std::uint8_t>(byte());
        int major = b >> 5, extra = b & 31;
        if(extra < 24)
            return {major, extra};
        if(extra > 27)
            throw std::runtime_error("indefinite or reserved CBOR length");
        std::uint64_t value = 0;
        for(int n = 1 << (extra - 24); n > 0; --n)
            value = value << 8 | std::to_integer<std::uint8_t>(byte());
        return {major, value};
    }
    std::byte byte()
    {
        if(at_ >= p_.size())
            throw std::runtime_error("CBOR message ends early");
        return p_[at_++];
    }
    void advance(std::uint64_t n)
    {
        if(n > p_.size() - at_)
            throw std::runtime_error("CBOR string ends past the message");
        at_ += n;
    }
    std::string text()
    {
        auto [major, n] = head();
        if(major != 3)
            throw std::runtime_error("expected a text string");
        advance(n);
        return {reinterpret_cast<const char *>(p_.data() + at_ - n), n};
    }
    std::uint64_t unsigned_int()
    {
        auto [major, value] = head();
        if(major != 0)
            throw std::runtime_error("expected an unsigned integer");
        return value;
    }
    void skip()
    {
        auto [major, value] = head();
        switch(major)
        {
            case 2:
            case 3:
                advance(value);
                break;
            case 4:
                for(std::uint64_t i = 0; i < value; ++i)
                    skip();
                break;
            case 5:
                for(std::uint64_t i = 0; i < 2 * value; ++i)
                    skip();
                break;
            case 6:
                skip();
                break;
            default:
                break; // integers, and simple values and floats, whose bytes head() read
        }
    }
    std::span<const std::byte> p_;
    std::size_t at_ = 0;
};

// Shortest encodings, as cbor2 writes them.
class Writer
{
  public:
    explicit Writer(std::vector<std::byte> &out) : out_(out) {}
    void head(int major, std::uint64_t value)
    {
        auto lead = std::byte(major << 5);
        if(value < 24)
            return out_.push_back(lead | std::byte(value));
        int bytes = value <= 0xff ? 1 : value <= 0xffff ? 2 : value <= 0xffffffff ? 4 : 8;
        out_.push_back(lead | std::byte(bytes == 1 ? 24 : bytes == 2 ? 25 : bytes == 4 ? 26 : 27));
        for(int shift = 8 * (bytes - 1); shift >= 0; shift -= 8)
            out_.push_back(std::byte(value >> shift));
    }
    void text(std::string_view s)
    {
        head(3, s.size());
        raw(std::as_bytes(std::span(s)));
    }
    void unsigned_int(std::uint64_t v)
    {
        head(0, v);
    }
    void rational(std::uint64_t numerator, std::uint64_t denominator)
    {
        head(4, 2);
        head(0, numerator);
        head(0, denominator);
    }
    void raw(std::span<const std::byte> bytes)
    {
        out_.insert(out_.end(), bytes.begin(), bytes.end());
    }

  private:
    std::vector<std::byte> &out_;
};
} // namespace TangoUcx::test::stream_v2
