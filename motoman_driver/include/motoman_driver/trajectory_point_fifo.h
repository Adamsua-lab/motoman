#ifndef MOTOMAN_DRIVER_TRAJECTORY_POINT_FIFO_H
#define MOTOMAN_DRIVER_TRAJECTORY_POINT_FIFO_H

#include <cstddef>
#include <deque>

namespace motoman
{
namespace trajectory_point_fifo
{

// What an empty FIFO means to the consumer at the moment it wants a point.
enum class DrainOutcome
{
  UNDERRUN,   // stream still open: producer fell behind mid-stream -> stop arc + fault
  COMPLETE    // END received and drained: normal end of stream -> IDLE
};

// Bounded FIFO of streamed trajectory points with high/low watermarks and a
// stream lifecycle (open -> push* -> markEnd). Front is consumed by the
// streaming thread; back is appended by the trajectory callback. Pure logic:
// no ROS, socket, or threading here — the caller (streamer) owns the mutex.
template <typename PointT>
class TrajectoryPointFifo
{
public:
  TrajectoryPointFifo(std::size_t capacity, std::size_t low_water)
    : capacity_(capacity), low_water_(low_water), open_(false), ended_(false)
  {
  }

  // Begin a new stream: discard anything buffered, accept appends again.
  void open()
  {
    buf_.clear();
    open_ = true;
    ended_ = false;
  }

  // Append one point at the back. Rejects if the stream is not open (download
  // semantics / already ended) or the buffer is full (backpressure signal).
  bool push(const PointT& pt)
  {
    if (!open_ || buf_.size() >= capacity_)
      return false;
    buf_.push_back(pt);
    return true;
  }

  // Consume one point from the front. False if empty — then ask onEmpty() why.
  bool pop(PointT& out)
  {
    if (buf_.empty())
      return false;
    out = buf_.front();
    buf_.pop_front();
    return true;
  }

  // No more points will be appended; remaining points drain normally.
  void markEnd()
  {
    ended_ = true;
    open_ = false;
  }

  DrainOutcome onEmpty() const
  {
    return ended_ ? DrainOutcome::COMPLETE : DrainOutcome::UNDERRUN;
  }

  bool full() const { return buf_.size() >= capacity_; }
  bool belowLowWater() const { return buf_.size() < low_water_; }
  bool ended() const { return ended_; }
  std::size_t size() const { return buf_.size(); }

private:
  std::deque<PointT> buf_;
  std::size_t capacity_;
  std::size_t low_water_;
  bool open_;
  bool ended_;
};

}  // namespace trajectory_point_fifo
}  // namespace motoman

#endif  // MOTOMAN_DRIVER_TRAJECTORY_POINT_FIFO_H
