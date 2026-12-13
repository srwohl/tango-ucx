// SPDX-FileCopyrightText: 2026 Copyright contributors to the tango-ucx project
// SPDX-License-Identifier: LGPL-3.0-or-later
// Retained parts: declared in a description, written by the device, and received by each session
// before the frames that name them.
#include "fixtures/pair.h"
#include <catch2/catch_test_macros.hpp>
#include <tango-ucx/testing.h>

#include <cstring>
#include <string>
#include <vector>

using namespace TangoUcx;

namespace
{
PartDescription mask(std::vector<std::uint64_t> shape = {4, 4})
{
    return {"mask", Element::U8, std::move(shape), 0};
}
PartDescription results(std::uint64_t max_bytes = 64)
{
    return {"results", Element::Bytes, {}, max_bytes};
}
Description with_parts(std::vector<PartDescription> parts)
{
    auto description = test::small_description();
    description.parts = std::move(parts);
    return description;
}
std::vector<std::byte> bytes_of(std::size_t n, std::uint8_t value)
{
    return std::vector<std::byte>(n, std::byte{value});
}
} // namespace

TEST_CASE("a description's parts are named once each, at most 16, and each an array or bytes up to "
          "a maximum")
{
    Publisher publisher(test::small_limits());
    auto refused = [&](std::vector<PartDescription> parts)
    {
        CHECK_THROWS_AS(publisher.begin(with_parts(std::move(parts)), test::deadline()),
                        std::invalid_argument);
    };
    refused({mask(), mask()});
    refused({{"", Element::U8, {4}, 0}});
    refused({{std::string(65, 'a'), Element::U8, {4}, 0}});
    refused({{"a mask", Element::U8, {4}, 0}});
    refused({{"mask", Element::U8, {}, 0}});
    refused({{"mask", Element::U8, {4}, 16}});
    refused({{"mask", Element::U8, {4, 0}, 0}});
    refused({{"mask", Element::U8, {1, 1, 1, 1, 1, 1, 1, 1, 1}, 0}});
    std::vector<PartDescription> seventeen;
    for(int i = 0; i < 17; ++i)
        seventeen.push_back({"p" + std::to_string(i), Element::U8, {1}, 0});
    refused(seventeen);
    seventeen.pop_back();
    publisher.begin(with_parts(seventeen), test::deadline());
    publisher.begin(with_parts({{std::string(64, 'a'), Element::F32, {2, 3}, 0}, results()}),
                    test::deadline());
    CHECK(publisher.description().parts.size() == 2);
}

TEST_CASE("each part counts twice against the publisher's budget, and a description whose parts "
          "do not fit is refused")
{
    auto limits = test::small_limits();
    Publisher publisher(limits);
    CHECK_THROWS_AS(publisher.begin(with_parts({mask({limits.budget / 2})}), test::deadline()),
                    std::invalid_argument);
    publisher.begin(with_parts({mask({limits.budget / 8})}), test::deadline());
}

TEST_CASE("write_part takes all of an array part's bytes, and up to the maximum of a part of bytes")
{
    Publisher publisher(with_parts({mask(), results()}), test::small_limits());
    CHECK_THROWS_AS(publisher.write_part("mask", bytes_of(15, 1)), std::invalid_argument);
    CHECK_THROWS_AS(publisher.write_part("mask", bytes_of(17, 1)), std::invalid_argument);
    CHECK_THROWS_AS(publisher.write_part("results", bytes_of(65, 1)), std::invalid_argument);
    CHECK_THROWS_AS(publisher.write_part("other", bytes_of(1, 1)), std::invalid_argument);
    publisher.write_part("mask", bytes_of(16, 1));
    publisher.write_part("results", {});
    publisher.write_part("results", bytes_of(64, 2));
}

TEST_CASE("ucx_start refuses while a declared part was never written, and a part declared the same "
          "way outlives begin")
{
    Publisher publisher(with_parts({mask(), results()}), test::small_limits());
    publisher.write_part("mask", bytes_of(16, 1));
    CHECK_THROWS_AS(publisher.ucx_start(), std::logic_error);
    CHECK_THROWS_AS(publisher.ucx_start(0, test::deadline()), std::logic_error);
    publisher.write_part("results", bytes_of(3, 2));
    CHECK(publisher.ucx_start(0, test::deadline()));
    publisher.finish();

    // The mask is declared again the same way, and results with another maximum: only the mask
    // was written.
    publisher.begin(with_parts({results(32), mask()}), test::deadline());
    CHECK_THROWS_AS(publisher.ucx_start(), std::logic_error);
    publisher.write_part("results", bytes_of(32, 3));
    publisher.ucx_start();
    publisher.finish();

    publisher.begin(with_parts({mask({2, 8})}), test::deadline());
    CHECK_THROWS_AS(publisher.ucx_start(), std::logic_error);
    publisher.begin(test::small_description(), test::deadline());
    publisher.ucx_start();
}
