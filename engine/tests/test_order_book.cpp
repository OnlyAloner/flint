#include <gtest/gtest.h>

#include "flint/order_book.hpp"
#include "recorder.hpp"

using namespace flint;
using flint::test::Event;
using flint::test::Recorder;

namespace {

class BookTest : public ::testing::Test {
 protected:
  Recorder rec;
  OrderBook<Recorder> book{1, 1000, 64, rec};

  OrderId limit(Side s, Price p, Qty q, SessionId sess = 1, std::uint64_t tag = 0) {
    book.add(sess, tag, s, OrdType::Limit, Tif::Gtc, p, q);
    return rec.last_ack_id();
  }
};

}  // namespace

TEST_F(BookTest, RestsWithoutCrossing) {
  limit(Side::Buy, 100, 5);
  limit(Side::Sell, 101, 7);
  EXPECT_EQ(book.best_bid(), 100);
  EXPECT_EQ(book.best_ask(), 101);
  EXPECT_TRUE(rec.of(Event::Trade).empty());
  EXPECT_EQ(book.resting(), 2u);
}

TEST_F(BookTest, PriceTimePriorityAndMakerPrice) {
  const OrderId a = limit(Side::Sell, 101, 3);
  const OrderId b = limit(Side::Sell, 101, 3);
  const OrderId c = limit(Side::Sell, 100, 2);
  rec.clear();
  book.add(2, 9, Side::Buy, OrdType::Limit, Tif::Gtc, 105, 6);
  auto trades = rec.of(Event::Trade);
  ASSERT_EQ(trades.size(), 3u);
  EXPECT_EQ(trades[0].id, c);  // best price first
  EXPECT_EQ(trades[0].price, 100);
  EXPECT_EQ(trades[1].id, a);  // then time priority at 101
  EXPECT_EQ(trades[1].qty, 3u);
  EXPECT_EQ(trades[2].id, b);
  EXPECT_EQ(trades[2].qty, 1u);
  EXPECT_EQ(book.best_ask(), 101);
  EXPECT_EQ(book.level(Side::Sell, 101).total, 2u);
  EXPECT_EQ(book.best_bid(), -1);  // fully filled taker does not rest
}

TEST_F(BookTest, TakerRemainderRests) {
  limit(Side::Sell, 101, 3);
  book.add(2, 0, Side::Buy, OrdType::Limit, Tif::Gtc, 102, 10);
  EXPECT_EQ(book.best_ask(), -1);
  EXPECT_EQ(book.best_bid(), 102);
  EXPECT_EQ(book.level(Side::Buy, 102).total, 7u);
}

TEST_F(BookTest, IocCancelsRemainder) {
  limit(Side::Sell, 101, 3);
  rec.clear();
  book.add(2, 0, Side::Buy, OrdType::Limit, Tif::Ioc, 101, 10);
  auto c = rec.of(Event::Cancel);
  ASSERT_EQ(c.size(), 1u);
  EXPECT_EQ(c[0].qty, 7u);
  EXPECT_EQ(c[0].code, std::uint32_t(CancelReason::IocRemainder));
  EXPECT_EQ(book.best_bid(), -1);
  EXPECT_EQ(book.resting(), 0u);
}

TEST_F(BookTest, FokAllOrNothing) {
  limit(Side::Sell, 101, 3);
  limit(Side::Sell, 102, 3);
  rec.clear();
  book.add(2, 0, Side::Buy, OrdType::Limit, Tif::Fok, 102, 7);
  EXPECT_TRUE(rec.of(Event::Trade).empty());
  EXPECT_EQ(rec.of(Event::Cancel)[0].code, std::uint32_t(CancelReason::FokNotFillable));
  EXPECT_EQ(book.level(Side::Sell, 101).total, 3u);

  rec.clear();
  book.add(2, 0, Side::Buy, OrdType::Limit, Tif::Fok, 102, 6);
  EXPECT_EQ(rec.of(Event::Trade).size(), 2u);
  EXPECT_EQ(book.best_ask(), -1);
}

TEST_F(BookTest, MarketOrderSweepsAndNeverRests) {
  limit(Side::Buy, 99, 2);
  limit(Side::Buy, 50, 2);
  rec.clear();
  book.add(2, 0, Side::Sell, OrdType::Market, Tif::Gtc, 0, 10);
  EXPECT_EQ(rec.of(Event::Trade).size(), 2u);
  EXPECT_EQ(rec.of(Event::Cancel)[0].qty, 6u);
  EXPECT_EQ(book.best_bid(), -1);
  EXPECT_EQ(book.best_ask(), -1);
}

TEST_F(BookTest, CancelOwnOnly) {
  const OrderId id = limit(Side::Buy, 100, 5, 1);
  rec.clear();
  book.cancel(2, 0, id);
  EXPECT_EQ(rec.of(Event::Reject)[0].code, std::uint32_t(RejectReason::NotOwner));
  book.cancel(1, 0, id);
  EXPECT_EQ(rec.of(Event::Cancel).size(), 1u);
  EXPECT_EQ(book.best_bid(), -1);
  book.cancel(1, 0, id);  // already gone
  EXPECT_EQ(rec.of(Event::Reject).back().code, std::uint32_t(RejectReason::UnknownOrder));
}

TEST_F(BookTest, StaleIdAfterSlotReuseIsRejected) {
  const OrderId a = limit(Side::Buy, 100, 5);
  book.cancel(1, 0, a);
  const OrderId b = limit(Side::Buy, 100, 5);
  EXPECT_EQ(std::uint32_t(a), std::uint32_t(b));  // same slot...
  EXPECT_NE(a, b);                                // ...new generation
  rec.clear();
  book.cancel(1, 0, a);
  EXPECT_EQ(rec.of(Event::Reject)[0].code, std::uint32_t(RejectReason::UnknownOrder));
  EXPECT_NE(book.find(b), nullptr);
}

TEST_F(BookTest, ModifyDownKeepsPriority) {
  const OrderId a = limit(Side::Sell, 101, 5);
  limit(Side::Sell, 101, 5);
  rec.clear();
  book.modify(1, 0, a, 101, 2);
  EXPECT_EQ(rec.of(Event::Modify)[0].code, 1u);
  book.add(2, 0, Side::Buy, OrdType::Limit, Tif::Ioc, 101, 1);
  EXPECT_EQ(rec.of(Event::Trade)[0].id, a);
  EXPECT_EQ(book.level(Side::Sell, 101).total, 6u);
}

TEST_F(BookTest, ModifyUpLosesPriority) {
  const OrderId a = limit(Side::Sell, 101, 5);
  const OrderId b = limit(Side::Sell, 101, 5);
  book.modify(1, 0, a, 101, 6);
  rec.clear();
  book.add(2, 0, Side::Buy, OrdType::Limit, Tif::Ioc, 101, 1);
  EXPECT_EQ(rec.of(Event::Trade)[0].id, b);
}

TEST_F(BookTest, ModifyThatCrossesTrades) {
  limit(Side::Buy, 100, 4, 2);
  const OrderId s = limit(Side::Sell, 105, 10, 1);
  rec.clear();
  book.modify(1, 0, s, 99, 10);
  auto t = rec.of(Event::Trade);
  ASSERT_EQ(t.size(), 1u);
  EXPECT_EQ(t[0].price, 100);
  EXPECT_EQ(t[0].other, s);  // the modified order is the aggressor
  EXPECT_EQ(rec.of(Event::Modify)[0].qty, 6u);
  EXPECT_EQ(book.best_ask(), 99);
  EXPECT_EQ(book.best_bid(), -1);
  EXPECT_EQ(book.level(Side::Sell, 105).count, 0u);
}

TEST_F(BookTest, BestPriceRecoversAcrossGaps) {
  limit(Side::Sell, 900, 1);
  limit(Side::Sell, 101, 1);
  book.add(2, 0, Side::Buy, OrdType::Limit, Tif::Ioc, 101, 1);
  EXPECT_EQ(book.best_ask(), 900);
  limit(Side::Buy, 3, 1);
  limit(Side::Buy, 600, 1);
  book.add(2, 0, Side::Sell, OrdType::Limit, Tif::Ioc, 600, 1);
  EXPECT_EQ(book.best_bid(), 3);
}

TEST_F(BookTest, LevelUpdatesOncePerLevelPerCommand) {
  limit(Side::Sell, 101, 1);
  limit(Side::Sell, 101, 1);
  limit(Side::Sell, 102, 1);
  rec.clear();
  book.add(2, 0, Side::Buy, OrdType::Limit, Tif::Gtc, 103, 5);
  auto lv = rec.of(Event::Level);
  ASSERT_EQ(lv.size(), 3u);  // 101 gone, 102 gone, 103 bid created
  EXPECT_EQ(lv[0].price, 101);
  EXPECT_EQ(lv[0].qty, 0u);
  EXPECT_EQ(lv[1].price, 102);
  EXPECT_EQ(lv[2].price, 103);
  EXPECT_EQ(lv[2].qty, 2u);
}

TEST_F(BookTest, Validation) {
  book.add(1, 1, Side::Buy, OrdType::Limit, Tif::Gtc, 0, 1);
  book.add(1, 2, Side::Buy, OrdType::Limit, Tif::Gtc, 1000, 1);
  book.add(1, 3, Side::Buy, OrdType::Limit, Tif::Gtc, 10, 0);
  book.add(1, 4, Side::Buy, OrdType::Limit, Tif::Gtc, 10, kMaxQty + 1);
  auto r = rec.of(Event::Reject);
  ASSERT_EQ(r.size(), 4u);
  EXPECT_EQ(r[0].code, std::uint32_t(RejectReason::BadPrice));
  EXPECT_EQ(r[1].code, std::uint32_t(RejectReason::BadPrice));
  EXPECT_EQ(r[2].code, std::uint32_t(RejectReason::BadQty));
  EXPECT_EQ(r[3].code, std::uint32_t(RejectReason::BadQty));
}

TEST_F(BookTest, PoolExhaustionRejectsThenRecovers) {
  for (int i = 0; i < 64; ++i) limit(Side::Buy, 10 + i, 1);
  rec.clear();
  book.add(1, 7, Side::Buy, OrdType::Limit, Tif::Gtc, 5, 1);
  EXPECT_EQ(rec.of(Event::Reject)[0].code, std::uint32_t(RejectReason::BookFull));
  book.add(1, 8, Side::Sell, OrdType::Market, Tif::Ioc, 0, 1);  // no slot for the taker either
  EXPECT_EQ(rec.of(Event::Reject).size(), 2u);
  book.cancel(1, 0, book.level(Side::Buy, 73).head | (std::uint64_t(1) << 32));
  limit(Side::Buy, 5, 1);
  EXPECT_EQ(book.best_bid(), 72);
}

TEST_F(BookTest, CancelSessionRemovesOnlyThatSession) {
  limit(Side::Buy, 100, 1, 1);
  limit(Side::Buy, 100, 1, 2);
  limit(Side::Sell, 110, 1, 1);
  limit(Side::Sell, 120, 1, 2);
  rec.clear();
  book.cancel_session(1);
  EXPECT_EQ(rec.of(Event::Cancel).size(), 2u);
  EXPECT_EQ(book.level(Side::Buy, 100).count, 1u);
  EXPECT_EQ(book.best_ask(), 120);
}

TEST(Conflation, OneUpdatePerLevelWithFinalState) {
  Recorder a, b;
  OrderBook<Recorder> plain(1, 1000, 256, a), conflated(1, 1000, 256, b);
  conflated.set_conflate(true);
  for (auto* bk : {&plain, &conflated}) {
    for (int i = 0; i < 20; ++i) bk->add(1, 0, Side::Sell, OrdType::Limit, Tif::Gtc, 101 + i % 3, 5);
    bk->add(2, 0, Side::Buy, OrdType::Limit, Tif::Ioc, 101, 12);
  }
  EXPECT_TRUE(b.of(Event::Level).empty());  // held back until published
  EXPECT_EQ(b.of(Event::Trade).size(), a.of(Event::Trade).size());  // trades never wait
  conflated.publish_levels();
  const auto lv = b.of(Event::Level);
  ASSERT_EQ(lv.size(), 3u);  // 101, 102, 103 once each
  for (const auto& e : lv) {
    const Level& ref = plain.level(Side::Sell, e.price);
    EXPECT_EQ(e.qty, ref.total) << e.price;
    EXPECT_EQ(e.leaves, ref.count) << e.price;
  }
  EXPECT_GT(a.of(Event::Level).size(), 20u);
}
