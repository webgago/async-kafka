# frozen_string_literal: true

module Async
  module Kafka
    class Admin
      # The names of the numbers an ACL travels as (Kafka's ResourceType, PatternType, AclOperation and
      # AclPermissionType). A symbol the client does not know decodes to :unknown.
      ACL_RESOURCE_TYPES = {any: 1, topic: 2, group: 3, cluster: 4, transactional_id: 5, delegation_token: 6, user: 7}.freeze
      ACL_PATTERN_TYPES = {any: 1, match: 2, literal: 3, prefixed: 4}.freeze
      ACL_OPERATIONS = {any: 1, all: 2, read: 3, write: 4, create: 5, delete: 6, alter: 7, describe: 8,
                        cluster_action: 9, describe_configs: 10, alter_configs: 11, idempotent_write: 12,
                        create_tokens: 13, describe_tokens: 14}.freeze
      ACL_PERMISSIONS = {any: 1, deny: 2, allow: 3}.freeze

      # One ACL: `principal` ("User:alice") is `permission` (:allow or :deny) to do `operation` from `host` ("*" for
      # every host) on the resources `pattern_type` (:literal, or :prefixed for every resource whose name starts with
      # `resource_name`) names. `resource_type` is :topic, :group, :cluster (named "kafka-cluster"), :transactional_id,
      # :delegation_token or :user. What `describe_acls` returns, and what `create_acls` takes.
      AclBinding = Data.define(:resource_type, :resource_name, :pattern_type, :principal, :host, :operation, :permission) do
        def initialize(resource_type:, resource_name:, principal:, operation:, permission:, pattern_type: :literal, host: "*")
          super
        end

        # The filter that matches exactly this ACL.
        def to_filter = AclFilter.new(**to_h)

        def to_s = "#{principal} #{permission} #{operation} from #{host} on #{resource_type} #{resource_name} (#{pattern_type})"
      end

      # What `describe_acls` and `delete_acls` select ACLs by: nil (or :any) in a field matches every value.
      # `pattern_type: :match` matches the literal and the prefixed ACLs that apply to `resource_name`.
      AclFilter = Data.define(:resource_type, :resource_name, :pattern_type, :principal, :host, :operation, :permission) do
        def initialize(resource_type: :any, resource_name: nil, pattern_type: :any, principal: nil, host: nil,
          operation: :any, permission: :any)
          super
        end
      end

      # The answer for one binding of `create_acls`: `error` is nil when the ACL exists now, else the exception
      # (an Errors:: class) the broker's answer maps to.
      AclResult = Data.define(:binding, :error) do
        def ok? = error.nil?
      end

      # The answer for one filter of `delete_acls`: `deleted` are the ACLs it matched and removed; `error` is nil, the
      # error of the filter, or the first error of an ACL the filter matched but could not be removed.
      AclDeletion = Data.define(:filter, :deleted, :error) do
        def ok? = error.nil?
      end
    end
  end
end
