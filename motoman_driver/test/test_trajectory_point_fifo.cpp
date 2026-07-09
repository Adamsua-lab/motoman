#include <gtest/gtest.h>
#include "motoman_driver/trajectory_point_fifo.h"

using motoman::trajectory_point_fifo::TrajectoryPointFifo;
using motoman::trajectory_point_fifo::DrainOutcome;

TEST(TrajectoryPointFifo, PushPopIsFifoOrder)
{
  TrajectoryPointFifo<int> f(4, 2);
  f.open();
  ASSERT_TRUE(f.push(10));
  ASSERT_TRUE(f.push(20));
  int v = 0;
  ASSERT_TRUE(f.pop(v)); EXPECT_EQ(10, v);
  ASSERT_TRUE(f.pop(v)); EXPECT_EQ(20, v);
  EXPECT_FALSE(f.pop(v));            // empty
}

TEST(TrajectoryPointFifo, PushRejectedAtCapacity)
{
  TrajectoryPointFifo<int> f(2, 1);
  f.open();
  EXPECT_TRUE(f.push(1));
  EXPECT_TRUE(f.push(2));
  EXPECT_TRUE(f.full());
  EXPECT_FALSE(f.push(3));           // backpressure: at capacity
  EXPECT_EQ(2u, f.size());
}

TEST(TrajectoryPointFifo, LowWaterTracksSize)
{
  TrajectoryPointFifo<int> f(4, 2);
  f.open();
  f.push(1);
  EXPECT_TRUE(f.belowLowWater());    // size 1 < low_water 2
  f.push(2);
  EXPECT_FALSE(f.belowLowWater());   // size 2 == low_water, not below
}

TEST(TrajectoryPointFifo, PushRejectedWhenNotOpen)
{
  TrajectoryPointFifo<int> f(4, 2);
  EXPECT_FALSE(f.push(1));           // never opened
  f.open();
  f.markEnd();
  EXPECT_FALSE(f.push(2));           // ended: no more appends
}

TEST(TrajectoryPointFifo, OnEmptyDistinguishesUnderrunFromComplete)
{
  TrajectoryPointFifo<int> f(4, 2);
  f.open();
  EXPECT_EQ(DrainOutcome::UNDERRUN, f.onEmpty());  // open + empty = ran dry
  f.markEnd();
  EXPECT_EQ(DrainOutcome::COMPLETE, f.onEmpty());  // end seen + empty = done
}

TEST(TrajectoryPointFifo, OpenClearsPriorContentsAndState)
{
  TrajectoryPointFifo<int> f(4, 2);
  f.open();
  f.push(1); f.push(2);
  f.markEnd();
  f.open();                          // new stream resets everything
  EXPECT_EQ(0u, f.size());
  EXPECT_EQ(DrainOutcome::UNDERRUN, f.onEmpty());
  EXPECT_TRUE(f.push(99));           // appends accepted again
}
