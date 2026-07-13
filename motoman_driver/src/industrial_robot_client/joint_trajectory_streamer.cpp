/*
 * Software License Agreement (BSD License)
 *
 * Copyright (c) 2013, Southwest Research Institute
 * All rights reserved.
 *
 * Redistribution and use in source and binary forms, with or without
 * modification, are permitted provided that the following conditions are met:
 *
 *  * Redistributions of source code must retain the above copyright
 *  notice, this list of conditions and the following disclaimer.
 *  * Redistributions in binary form must reproduce the above copyright
 *  notice, this list of conditions and the following disclaimer in the
 *  documentation and/or other materials provided with the distribution.
 *  * Neither the name of the Southwest Research Institute, nor the names
 *  of its contributors may be used to endorse or promote products derived
 *  from this software without specific prior written permission.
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

#include "motoman_driver/industrial_robot_client/joint_trajectory_streamer.h"
#include <map>
#include <vector>
#include <string>

namespace CommTypes = industrial::simple_message::CommTypes;
namespace ReplyTypes = industrial::simple_message::ReplyTypes;

namespace industrial_robot_client
{
namespace joint_trajectory_streamer
{

bool JointTrajectoryStreamer::init(SmplMsgConnection* connection, const std::map<int, RobotGroup> &robot_groups,
                                   const std::map<std::string, double> &velocity_limits)
{
  bool rtn = true;

  ROS_INFO("JointTrajectoryStreamer: init");

  rtn &= JointTrajectoryInterface::init(connection, robot_groups, velocity_limits);

  this->mutex_.lock();
  this->state_ = TransferStates::IDLE;
  this->streaming_thread_ =
    new boost::thread(boost::bind(&JointTrajectoryStreamer::streamingThread, this));
  ROS_INFO("Unlocking mutex");
  this->mutex_.unlock();

  return rtn;
}

bool JointTrajectoryStreamer::init(SmplMsgConnection* connection, const std::vector<std::string> &joint_names,
                                   const std::map<std::string, double> &velocity_limits)
{
  bool rtn = true;

  ROS_INFO("JointTrajectoryStreamer: init");

  rtn &= JointTrajectoryInterface::init(connection, joint_names, velocity_limits);

  this->mutex_.lock();
  this->state_ = TransferStates::IDLE;
  this->streaming_thread_ =
    new boost::thread(boost::bind(&JointTrajectoryStreamer::streamingThread, this));
  ROS_INFO("Unlocking mutex");
  this->mutex_.unlock();

  return rtn;
}

JointTrajectoryStreamer::~JointTrajectoryStreamer()
{
  delete this->streaming_thread_;
}

void JointTrajectoryStreamer::jointTrajectoryCB(const motoman_msgs::DynamicJointTrajectoryConstPtr &msg)
{
  ROS_INFO("Receiving joint trajectory message");

  // read current state value (should be atomic)
  int state = this->state_;

  ROS_DEBUG("Current state is: %d", state);
  if (TransferStates::IDLE != state)
  {
    if (msg->points.empty())
    {
      ROS_INFO("Empty trajectory received, canceling current trajectory");
      this->mutex_.lock();
      trajectoryStop();
      this->mutex_.unlock();
      return;
    }

    const std::string &frame_id = msg->header.frame_id;
    if (frame_id == MOTOMAN_STREAM_APPEND || frame_id == MOTOMAN_STREAM_END)
    {
      // Lock for the whole append path: the ended/monotonicity checks, the
      // session-counter reads inside trajectory_to_msgs (create_message), the
      // enqueue, and the counter updates must be atomic w.r.t. the streaming
      // thread and other callbacks.
      this->mutex_.lock();

      // Reject once the session has already seen END: the FIFO rejects pushes
      // after markEnd(), so accepting this batch could only ever drop points
      // silently (spike 2d failure class). Counters untouched.
      if (this->pending_end_ || this->fifo_.ended())
      {
        ROS_ERROR("Rejecting appended trajectory: stream has already received END; "
                  "wait for the current stream to drain to IDLE before starting a new one");
        this->mutex_.unlock();
        return;
      }

      // Producer contract (spike 2d, see header): batch-local time_from_start
      // must be strictly increasing and strictly positive, or the rebased time
      // would not advance past the last committed time and the controller
      // would silently produce zero motion increments.
      double prev_time = 0.0;
      bool times_ok = true;
      for (size_t i = 0; i < msg->points.size(); ++i)
      {
        double t = msg->points[i].groups[0].time_from_start.toSec();
        if (t <= prev_time)
        {
          times_ok = false;
          break;
        }
        prev_time = t;
      }
      if (!times_ok)
      {
        ROS_ERROR("Rejecting appended trajectory: time_from_start values must be strictly "
                  "increasing and strictly positive within an append batch (rebased time would "
                  "not advance; controller would silently produce zero motion)");
        this->mutex_.unlock();
        return;
      }

      // append to the running stream: renumber sequence and rebase time so
      // the session's wire-level sequence/time keep increasing monotonically
      // (spike 2d) instead of restarting at 0 per incoming ROS message.
      // validating_append_batch_ tells the derived is_valid (reached via
      // trajectory_to_msgs) to skip the start-at-current-position check for
      // this batch only; cleared before any exit path branches.
      std::vector<SimpleMessage> append_msgs;
      this->validating_append_batch_ = true;
      bool append_msgs_ok = trajectory_to_msgs(msg, &append_msgs);
      this->validating_append_batch_ = false;
      if (!append_msgs_ok)
      {
        this->mutex_.unlock();
        return;
      }

      this->enqueuePointsLocked(append_msgs);
      this->session_seq_count_ += append_msgs.size();
      this->session_time_base_ += msg->points.back().groups[0].time_from_start.toSec();
      if (frame_id == MOTOMAN_STREAM_END)
      {
        if (this->pending_overflow_.empty())
          this->fifo_.markEnd();
        else
          this->pending_end_ = true;
      }
      this->mutex_.unlock();
      return;
    }

    ROS_ERROR("Trajectory splicing not yet implemented, stopping current motion.");
    this->mutex_.lock();
    trajectoryStop();
    this->mutex_.unlock();
    return;
  }

  if (msg->points.empty())
  {
    ROS_INFO("Empty trajectory received while in IDLE state, nothing is done");
    return;
  }

  // begin a new streaming session: sequence/time continue from zero
  // (cannot hold mutex_ across trajectory_to_msgs + send_to_robot here:
  // send_to_robot locks mutex_ itself, so counter writes are locked
  // individually)
  this->mutex_.lock();
  this->session_seq_count_ = 0;
  this->session_time_base_ = 0.0;
  this->mutex_.unlock();

  // calc new trajectory
  std::vector<SimpleMessage> new_traj_msgs;
  if (!trajectory_to_msgs(msg, &new_traj_msgs))
    return;

  // track session totals, in case a later append needs to continue them
  this->mutex_.lock();
  this->session_seq_count_ = new_traj_msgs.size();
  this->session_time_base_ = msg->points.back().groups[0].time_from_start.toSec();
  // Open-for-streaming: an APPEND-sentinel batch received while IDLE opens
  // the stream and keeps it open (send_to_robot consumes this flag and skips
  // markEnd), so subsequent APPEND/END batches are accepted. Un-sentineled
  // or END-sentineled IDLE trajectories keep the one-shot download semantics.
  this->open_stream_request_ = (msg->header.frame_id == MOTOMAN_STREAM_APPEND);
  this->mutex_.unlock();

  // send command messages to robot
  send_to_robot(new_traj_msgs);

  // defensive: send_to_robot consumes the flag; this also clears it if the
  // derived override failed before the base fill ran (controllerReady()).
  this->mutex_.lock();
  this->open_stream_request_ = false;
  this->mutex_.unlock();
}

void JointTrajectoryStreamer::jointTrajectoryCB(const trajectory_msgs::JointTrajectoryConstPtr &msg)
{
  ROS_INFO("Receiving joint trajectory message");

  // read current state value (should be atomic)
  int state = this->state_;

  ROS_DEBUG("Current state is: %d", state);
  if (TransferStates::IDLE != state)
  {
    if (msg->points.empty())
    {
      ROS_INFO("Empty trajectory received, canceling current trajectory");
      this->mutex_.lock();
      trajectoryStop();
      this->mutex_.unlock();
      return;
    }

    const std::string &frame_id = msg->header.frame_id;
    if (frame_id == MOTOMAN_STREAM_APPEND || frame_id == MOTOMAN_STREAM_END)
    {
      // Lock for the whole append path: the ended/monotonicity checks, the
      // session-counter reads inside trajectory_to_msgs (create_message), the
      // enqueue, and the counter updates must be atomic w.r.t. the streaming
      // thread and other callbacks.
      this->mutex_.lock();

      // Reject once the session has already seen END: the FIFO rejects pushes
      // after markEnd(), so accepting this batch could only ever drop points
      // silently (spike 2d failure class). Counters untouched.
      if (this->pending_end_ || this->fifo_.ended())
      {
        ROS_ERROR("Rejecting appended trajectory: stream has already received END; "
                  "wait for the current stream to drain to IDLE before starting a new one");
        this->mutex_.unlock();
        return;
      }

      // Producer contract (spike 2d, see header): batch-local time_from_start
      // must be strictly increasing and strictly positive, or the rebased time
      // would not advance past the last committed time and the controller
      // would silently produce zero motion increments.
      double prev_time = 0.0;
      bool times_ok = true;
      for (size_t i = 0; i < msg->points.size(); ++i)
      {
        double t = msg->points[i].time_from_start.toSec();
        if (t <= prev_time)
        {
          times_ok = false;
          break;
        }
        prev_time = t;
      }
      if (!times_ok)
      {
        ROS_ERROR("Rejecting appended trajectory: time_from_start values must be strictly "
                  "increasing and strictly positive within an append batch (rebased time would "
                  "not advance; controller would silently produce zero motion)");
        this->mutex_.unlock();
        return;
      }

      // append to the running stream: renumber sequence and rebase time so
      // the session's wire-level sequence/time keep increasing monotonically
      // (spike 2d) instead of restarting at 0 per incoming ROS message.
      // validating_append_batch_ tells the derived is_valid (reached via
      // trajectory_to_msgs) to skip the start-at-current-position check for
      // this batch only; cleared before any exit path branches.
      std::vector<SimpleMessage> append_msgs;
      this->validating_append_batch_ = true;
      bool append_msgs_ok = trajectory_to_msgs(msg, &append_msgs);
      this->validating_append_batch_ = false;
      if (!append_msgs_ok)
      {
        this->mutex_.unlock();
        return;
      }

      this->enqueuePointsLocked(append_msgs);
      this->session_seq_count_ += append_msgs.size();
      this->session_time_base_ += msg->points.back().time_from_start.toSec();
      if (frame_id == MOTOMAN_STREAM_END)
      {
        if (this->pending_overflow_.empty())
          this->fifo_.markEnd();
        else
          this->pending_end_ = true;
      }
      this->mutex_.unlock();
      return;
    }

    ROS_ERROR("Trajectory splicing not yet implemented, stopping current motion.");
    this->mutex_.lock();
    trajectoryStop();
    this->mutex_.unlock();
    return;
  }

  if (msg->points.empty())
  {
    ROS_INFO("Empty trajectory received while in IDLE state, nothing is done");
    return;
  }

  // begin a new streaming session: sequence/time continue from zero
  // (cannot hold mutex_ across trajectory_to_msgs + send_to_robot here:
  // send_to_robot locks mutex_ itself, so counter writes are locked
  // individually)
  this->mutex_.lock();
  this->session_seq_count_ = 0;
  this->session_time_base_ = 0.0;
  this->mutex_.unlock();

  // calc new trajectory
  std::vector<SimpleMessage> new_traj_msgs;
  if (!trajectory_to_msgs(msg, &new_traj_msgs))
    return;

  // track session totals, in case a later append needs to continue them
  this->mutex_.lock();
  this->session_seq_count_ = new_traj_msgs.size();
  this->session_time_base_ = msg->points.back().time_from_start.toSec();
  // Open-for-streaming: an APPEND-sentinel batch received while IDLE opens
  // the stream and keeps it open (send_to_robot consumes this flag and skips
  // markEnd), so subsequent APPEND/END batches are accepted. Un-sentineled
  // or END-sentineled IDLE trajectories keep the one-shot download semantics.
  this->open_stream_request_ = (msg->header.frame_id == MOTOMAN_STREAM_APPEND);
  this->mutex_.unlock();

  // send command messages to robot
  send_to_robot(new_traj_msgs);

  // defensive: send_to_robot consumes the flag; this also clears it if the
  // derived override failed before the base fill ran (controllerReady()).
  this->mutex_.lock();
  this->open_stream_request_ = false;
  this->mutex_.unlock();
}

bool JointTrajectoryStreamer::send_to_robot(const std::vector<SimpleMessage>& messages)
{
  ROS_INFO("Loading trajectory, setting state to streaming");
  this->mutex_.lock();
  {
    ROS_INFO("Executing trajectory of size: %d", static_cast<int>(messages.size()));
    // Fresh replace fill: open a new session and enqueue the whole trajectory.
    // A trajectory longer than the FIFO's capacity overflows into
    // pending_overflow_ (drained by the streaming thread as room frees up) so
    // that ANY length trajectory still gets the download interface's
    // replace-then-run-then-IDLE semantics, unchanged from today.
    // Consume the open-for-streaming request (set by jointTrajectoryCB for an
    // APPEND-sentinel batch received while IDLE).
    bool keep_open = this->open_stream_request_;
    this->open_stream_request_ = false;

    this->fifo_.open();
    this->pending_overflow_.clear();
    this->pending_end_ = false;
    this->has_in_flight_point_ = false;

    this->enqueuePointsLocked(messages);

    if (!keep_open)
    {
      if (this->pending_overflow_.empty())
        this->fifo_.markEnd();
      else
        this->pending_end_ = true;
    }
    // else: open-for-streaming — leave the stream open (no markEnd, no
    // pending_end_) so subsequent APPEND/END batches are accepted. An open
    // batch longer than FIFO capacity leaves pending_overflow_ to drain
    // WITHOUT pending_end_ (the stream is still open). A stream opened this
    // way and never fed drains => UNDERRUN => stop + fault (designed
    // failsafe, see producer contract in the header).

    this->state_ = TransferStates::STREAMING;
    this->streaming_start_ = ros::Time::now();
  }
  this->mutex_.unlock();

  return true;
}

void JointTrajectoryStreamer::enqueuePointsLocked(const std::vector<SimpleMessage>& points)
{
  for (size_t i = 0; i < points.size(); ++i)
  {
    // Only try the FIFO directly if nothing is already waiting in the
    // overflow queue -- otherwise a direct push here would jump this point
    // ahead of earlier still-pending points, corrupting order.
    if (this->pending_overflow_.empty() && this->fifo_.push(points[i]))
      continue;
    this->pending_overflow_.push_back(points[i]);
  }
}

void JointTrajectoryStreamer::refillFifoLocked()
{
  while (!this->pending_overflow_.empty() && !this->fifo_.full())
  {
    if (!this->fifo_.push(this->pending_overflow_.front()))
    {
      // Not full yet rejected => the stream was closed (markEnd/not open)
      // underneath still-pending points. Never drop points silently
      // (spike 2d): fault loudly and stop motion instead.
      ROS_ERROR("FIFO rejected a buffered trajectory point with %d still pending "
                "(stream closed underneath overflow queue); stopping motion",
                static_cast<int>(this->pending_overflow_.size()));
      this->pending_overflow_.clear();
      this->pending_end_ = false;
      trajectoryStop();
      return;
    }
    this->pending_overflow_.pop_front();
  }

  if (this->pending_overflow_.empty() && this->pending_end_)
  {
    this->fifo_.markEnd();
    this->pending_end_ = false;
  }
}

bool JointTrajectoryStreamer::trajectory_to_msgs(const trajectory_msgs::JointTrajectoryConstPtr& traj,
                                                 std::vector<SimpleMessage>* msgs)
{
  // use base function to transform points
  if (!JointTrajectoryInterface::trajectory_to_msgs(traj, msgs))
    return false;

  // pad trajectory as required for minimum streaming buffer size.
  // Only applies to a fresh (IDLE) replace fill: padding a live append
  // (state_ == STREAMING) would inject duplicate/frozen points mid-arc.
  if (this->state_ != TransferStates::STREAMING &&
      !msgs->empty() && (msgs->size() < (size_t)min_buffer_size_))
  {
    ROS_DEBUG("Padding trajectory: current(%d) => minimum(%d)", static_cast<int>(msgs->size()), min_buffer_size_);
    while (msgs->size() < (size_t)min_buffer_size_)
      msgs->push_back(msgs->back());
  }

  return true;
}

bool JointTrajectoryStreamer::trajectory_to_msgs(const motoman_msgs::DynamicJointTrajectoryConstPtr& traj,
                                                 std::vector<SimpleMessage>* msgs)
{
  // use base function to transform points
  if (!JointTrajectoryInterface::trajectory_to_msgs(traj, msgs))
    return false;

  // pad trajectory as required for minimum streaming buffer size.
  // Only applies to a fresh (IDLE) replace fill: padding a live append
  // (state_ == STREAMING) would inject duplicate/frozen points mid-arc.
  if (this->state_ != TransferStates::STREAMING &&
      !msgs->empty() && (msgs->size() < (size_t)min_buffer_size_))
  {
    ROS_DEBUG("Padding trajectory: current(%d) => minimum(%d)", static_cast<int>(msgs->size()), min_buffer_size_);
    while (msgs->size() < (size_t)min_buffer_size_)
      msgs->push_back(msgs->back());
  }

  return true;
}


void JointTrajectoryStreamer::streamingThread()
{
  int connectRetryCount = 1;

  ROS_INFO("Starting joint trajectory streamer thread");
  while (ros::ok())
  {
    ros::Duration(0.005).sleep();

    // automatically re-establish connection, if required
    if (connectRetryCount-- > 0)
    {
      ROS_INFO("Connecting to robot motion server");
      this->connection_->makeConnect();
      ros::Duration(0.250).sleep();  // wait for connection

      if (this->connection_->isConnected())
        connectRetryCount = 0;
      else if (connectRetryCount <= 0)
      {
        ROS_ERROR("Timeout connecting to robot controller.  Send new motion command to retry.");
        this->state_ = TransferStates::IDLE;
      }
      continue;
    }

    this->mutex_.lock();

    SimpleMessage msg, tmpMsg, reply;

    switch (this->state_)
    {
    case TransferStates::IDLE:
      ros::Duration(0.250).sleep();  //  slower loop while waiting for new trajectory
      break;

    case TransferStates::STREAMING:
      this->refillFifoLocked();

      if (!this->has_in_flight_point_)
      {
        if (!this->fifo_.pop(this->in_flight_point_))
        {
          if (this->fifo_.onEmpty() == motoman::trajectory_point_fifo::DrainOutcome::COMPLETE)
          {
            ROS_INFO("Trajectory streaming complete, setting state to IDLE");
            this->state_ = TransferStates::IDLE;
          }
          else
          {
            ROS_ERROR("Streaming underrun: point buffer emptied before END while arc active; "
                      "stopping motion");
            trajectoryStop();
          }
          break;
        }
        this->has_in_flight_point_ = true;
      }

      if (!this->connection_->isConnected())
      {
        ROS_DEBUG("Robot disconnected.  Attempting reconnect...");
        connectRetryCount = 5;
        break;
      }

      tmpMsg = this->in_flight_point_;
      msg.init(tmpMsg.getMessageType(), CommTypes::SERVICE_REQUEST,
               ReplyTypes::INVALID, tmpMsg.getData());  // set commType=REQUEST

      ROS_DEBUG("Sending joint trajectory point");
      if (this->connection_->sendAndReceiveMsg(msg, reply, false))
      {
        ROS_INFO("Point sent to controller, %d points buffered", static_cast<int>(this->fifo_.size()));
        this->has_in_flight_point_ = false;
      }
      else
        ROS_WARN("Failed sent joint point, will try again");

      break;
    default:
      ROS_ERROR("Joint trajectory streamer: unknown state");
      this->state_ = TransferStates::IDLE;
      break;
    }

    this->mutex_.unlock();
  }

  ROS_WARN("Exiting trajectory streamer thread");
}

void JointTrajectoryStreamer::trajectoryStop()
{
  JointTrajectoryInterface::trajectoryStop();

  ROS_DEBUG("Stop command sent, entering idle mode");
  this->state_ = TransferStates::IDLE;
  this->has_in_flight_point_ = false;
}

}  // namespace joint_trajectory_streamer
}  // namespace industrial_robot_client

