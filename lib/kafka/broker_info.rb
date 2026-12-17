# Represents a broker in a Kafka cluster.
module Kafka
  class BrokerInfo
    attr_reader :node_id, :host, :port

    # @return [String, nil] the rack the broker is in, or nil if the broker
    #   did not report one.
    attr_reader :rack

    def initialize(node_id:, host:, port:, rack: nil)
      @node_id = node_id
      @host = host
      @port = port
      @rack = rack
    end

    def to_s
      "#{host}:#{port} (node_id=#{node_id})"
    end
  end
end
