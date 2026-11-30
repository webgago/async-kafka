# frozen_string_literal: true

module Async
  module Kafka
    # A snapshot of a consumer's group membership (Java's ConsumerGroupMetadata): what a transactional producer hands
    # the group coordinator to commit consumed offsets inside a transaction (`Producer#send_offsets_to_transaction`).
    # Get it from `Consumer#group_metadata`. `member_id` is "" and `generation_id` -1 when the consumer is not
    # in the group (yet); `group_instance_id` is nil without static membership.
    GroupMetadata = Data.define(:group_id, :generation_id, :member_id, :group_instance_id)
  end
end
