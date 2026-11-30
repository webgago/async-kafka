# frozen_string_literal: true

module Async
  module Kafka
    class Consumer
      module Group
        # Tunables of group membership (the Consumer facade validates and builds it). Times are in seconds.
        Settings = Data.define(:group_id, :group_instance_id, :session_timeout, :heartbeat_interval,
          :rebalance_timeout, :max_poll_interval, :assignors, :enable_auto_commit, :auto_commit_interval,
          :leave_on_close, :close_timeout, :metadata_check_interval, :protocol, :remote_assignor) do
          def static? = !group_instance_id.nil?
          def consumer_protocol? = protocol == :consumer
        end
      end
    end
  end
end
