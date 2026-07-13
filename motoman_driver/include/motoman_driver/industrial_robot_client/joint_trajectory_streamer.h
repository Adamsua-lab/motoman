/*
 * Software License Agreement (BSD License)
 *
 * Copyright (c) 2013, Southwest Research Institute
 * All rights reserved.
 *
 * Redistribution and use in source and binary forms, with or without
 * modification, are permitted provided that the following conditions are met:
 *
 *       * Redistributions of source code must retain the above copyright
 *       notice, this list of conditions and the following disclaimer.
 *       * Redistributions in binary form must reproduce the above copyright
 *       notice, this list of conditions and the following disclaimer in the
 *       documentation and/or other materials provided with the distribution.
 *       * Neither the name of the Southwest Research Institute, nor the names
 *       of its contributors may be used to endorse or promote products derived
 *       from this software without specific prior written permission.
 *
 * THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS"
 * AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE
 * IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE
 * ARE DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT OWNER OR CONTRIBUTORS BE
 * LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR
 * CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF
 * SUBSTITUTE GOODS OR SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS
 * INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN
 * CONTRACT, STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE)
 * ARISING IN ANY WAY OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE
 * POSSIBILITY OF SUCH DAMAGE.
 */

#ifndef MOTOMAN_DRIVER_INDUSTRIAL_ROBOT_CLIENT_JOINT_TRAJECTORY_STREAMER_H
#define MOTOMAN_DRIVER_INDUSTRIAL_ROBOT_CLIENT_JOINT_TRAJECTORY_STREAMER_H

#include <boost/thread/thread.hpp>
#include "motoman_driver/industrial_robot_client/joint_trajectory_interface.h"
#include "motoman_driver/trajectory_point_fifo.h"
#include <deque>
#include <map>
#include <vector>
#include <string>

namespace industrial_robot_client
{
namespace joint_trajectory_streamer
{

using industrial_robot_client::joint_trajectory_interface::JointTrajectoryInterface;
using industrial::simple_message::SimpleMessage;
using industrial::smpl_msg_connection::SmplMsgConnection;

namespace TransferStates
{
enum TransferState
{
  IDLE = 0, STREAMING = 1  // ,STARTING, //, STOPPING
};
}
typedef TransferStates::TransferState TransferState;

// ROS-layer sentinel values carried in Header.frame_id to signal streaming
// intent while state_ == STREAMING. MotoROS rejects any negative wire-level
// `sequence` value (see docs/superpowers/spikes/2026-07-08-fs100-append-model.md,
// Step 2a), so these live purely at the ROS-message layer, never on the wire.
//   - MOTOMAN_STREAM_APPEND: append these points to the running stream.
//   - MOTOMAN_STREAM_END: append these points (if any), then close the stream.
// A non-empty trajectory received while STREAMING with neither sentinel is
// today's "splicing not yet implemented" abort (legacy senders unaffected).
//
// Producer contract for append batches (spike 2d):
//   - The producer OPENS a stream by sending the first (non-empty) batch with
//     the APPEND sentinel while the driver is IDLE: the FIFO is opened and
//     filled but NOT marked ended, so subsequent APPEND/END batches are
//     accepted. A stream opened this way and never fed will drain =>
//     UNDERRUN => stop + fault (designed failsafe, not a bug). An
//     un-sentineled trajectory while IDLE keeps today's one-shot
//     open+fill+markEnd download semantics; an END-sentineled trajectory
//     while IDLE is treated as that same one-shot path (single-batch stream).
//   - The IDLE open batch IS start-position checked (robot at standstill);
//     only mid-stream (STREAMING) append batches skip that check.
//   - time_from_start values in an APPEND/END batch are LOCAL to that batch
//     and are rebased by the session's cumulative time base. They must be
//     strictly increasing AND strictly positive (first point > 0), otherwise
//     the batch is rejected loudly: a rebased time that does not advance past
//     the last committed time would be silently no-op'd by the controller
//     (zero motion increments, worse than an explicit error).
//   - Wire-level sequence renumbering is handled internally; producers always
//     number batches locally from 0.
//   - Once an END batch has been received, further APPEND/END batches are
//     rejected until the stream drains and the state returns to IDLE.
const std::string MOTOMAN_STREAM_APPEND = "MOTOMAN_STREAM_APPEND";
const std::string MOTOMAN_STREAM_END = "MOTOMAN_STREAM_END";

// Software-watermark FIFO sizing (spike Step 3): sized against ROS-side
// producer/network jitter only. The FS100 controller itself only ever
// buffers one point ahead (BUSY-gated), so this is not a controller-depth
// number.
const std::size_t FIFO_CAPACITY = 100;
const std::size_t FIFO_LOW_WATER = 20;

/**
 * \brief Message handler that streams joint trajectories to the robot controller
 */

// * JointTrajectoryStreamer
/**
 *
 * THIS CLASS IS NOT THREAD-SAFE
 *
 */
class JointTrajectoryStreamer : public JointTrajectoryInterface
{
public:
  // since this class defines a different init(), this helps find the base-class init()
  using JointTrajectoryInterface::init;

  /**
   * \brief Default constructor
   *
   * \param min_buffer_size minimum number of points as required by robot implementation
   */
  explicit JointTrajectoryStreamer(int min_buffer_size = 1)
    : fifo_(FIFO_CAPACITY, FIFO_LOW_WATER), pending_end_(false), session_seq_count_(0),
      session_time_base_(0.0), has_in_flight_point_(false), validating_append_batch_(false),
      open_stream_request_(false), min_buffer_size_(min_buffer_size) {}

  /**
   * \brief Class initializer
   *
   * \param connection simple message connection that will be used to send commands to robot (ALREADY INITIALIZED)
   * \param joint_names list of expected joint-names.
   *   - Count and order should match data sent to robot connection.
   *   - Use blank-name to insert a placeholder joint position (typ. 0.0).
   *   - Joints in the incoming JointTrajectory stream that are NOT listed here will be ignored.
   * \param velocity_limits map of maximum velocities for each joint
   *   - leave empty to lookup from URDF
   * \return true on success, false otherwise (an invalid message type)
   */
  virtual bool init(SmplMsgConnection* connection, const std::map<int, RobotGroup> &robot_groups,
                    const std::map<std::string, double> &velocity_limits = std::map<std::string, double>());


  /**
   * \brief Class initializer
   *
   * \param connection simple message connection that will be used to send commands to robot (ALREADY INITIALIZED)
   * \param joint_names list of expected joint-names.
   *   - Count and order should match data sent to robot connection.
   *   - Use blank-name to insert a placeholder joint position (typ. 0.0).
   *   - Joints in the incoming JointTrajectory stream that are NOT listed here will be ignored.
   * \param velocity_limits map of maximum velocities for each joint
   *   - leave empty to lookup from URDF
   * \return true on success, false otherwise (an invalid message type)
   */
  virtual bool init(SmplMsgConnection* connection, const std::vector<std::string> &joint_names,
                    const std::map<std::string, double> &velocity_limits = std::map<std::string, double>());

  ~JointTrajectoryStreamer();

  virtual void jointTrajectoryCB(const trajectory_msgs::JointTrajectoryConstPtr &msg);

  virtual void jointTrajectoryCB(const motoman_msgs::DynamicJointTrajectoryConstPtr &msg);

  virtual bool trajectory_to_msgs(const trajectory_msgs::JointTrajectoryConstPtr& traj,
                                  std::vector<SimpleMessage>* msgs);

  virtual bool trajectory_to_msgs(const motoman_msgs::DynamicJointTrajectoryConstPtr& traj,
                                  std::vector<SimpleMessage>* msgs);

  virtual void streamingThread();

  bool send_to_robot(const std::vector<SimpleMessage>& messages);

protected:
  void trajectoryStop();

  // Append `points` to the running stream: prefer the FIFO directly, but fall
  // back to the unbounded overflow queue if the FIFO is full OR the overflow
  // queue already holds earlier points (to preserve order). This is what lets
  // an arbitrary-length trajectory received while IDLE still replace-then-run
  // to completion (Global Constraint / spike binding decision #6), since the
  // FIFO's own capacity is a software watermark, not a hard cap. Caller must
  // hold mutex_.
  void enqueuePointsLocked(const std::vector<SimpleMessage>& points);

  // Move points from the overflow queue into the FIFO as room frees up, and
  // finalize a deferred markEnd() once the overflow queue is fully drained.
  // Caller must hold mutex_.
  void refillFifoLocked();

  boost::thread* streaming_thread_;
  boost::mutex mutex_;
  motoman::trajectory_point_fifo::TrajectoryPointFifo<SimpleMessage> fifo_;
  std::deque<SimpleMessage> pending_overflow_;
  bool pending_end_;            // markEnd() deferred until pending_overflow_ drains
  std::size_t session_seq_count_;  // cumulative # points assigned a sequence this session
  double session_time_base_;       // cumulative time_from_start (sec) of last point assigned
  bool has_in_flight_point_;       // true while a popped point awaits SUCCESS (BUSY retry)
  bool validating_append_batch_;   // true only while converting a sentinel APPEND/END batch
                                   // (set/cleared under mutex_ around trajectory_to_msgs in the
                                   // append branch); derived is_valid skips the
                                   // start-at-current-position check when set
  bool open_stream_request_;       // set by jointTrajectoryCB (IDLE + APPEND sentinel) just
                                   // before send_to_robot; consumed there under mutex_ =>
                                   // the fill leaves the stream open (no markEnd/pending_end)
  SimpleMessage in_flight_point_;
  TransferState state_;
  ros::Time streaming_start_;
  int min_buffer_size_;
};

}  // namespace joint_trajectory_streamer
}  // namespace industrial_robot_client

#endif  // MOTOMAN_DRIVER_INDUSTRIAL_ROBOT_CLIENT_JOINT_TRAJECTORY_STREAMER_H
