# frozen_string_literal: true

describe Kafka::Protocol::MetadataResponse do
  it "retains the broker rack, including when it is null" do
    bytes = "\x00\x00\x00\x02" + # two brokers
      "\x00\x00\x00\x01" + # node_id
      "\x00\x09" + "localhost" + # host
      "\x00\x00\x23\x84" + # port
      "\x00\x06" + "rack-1" + # rack
      "\x00\x00\x00\x02" + # node_id
      "\x00\x0B" + ".kafka.test" + # host
      "\x00\x00\x23\x85" + # port
      "\xFF\xFF" + # null rack
      "\x00\x00\x00\x01" + # controller_id
      "\x00\x00\x00\x01" + # one topic
      "\x00\x00" + # topic_error_code
      "\x00\x09" + "greetings" + # topic_name
      "\x00" + # is_internal
      "\x00\x00\x00\x00" # no partitions
    buffer = StringIO.new(bytes)

    response = described_class.decode(Kafka::Protocol::Decoder.new(buffer))

    expect(response.brokers.map(&:node_id)).to eq([1, 2])
    expect(response.brokers.map(&:host)).to eq(["localhost", ".kafka.test"])
    expect(response.brokers.map(&:port)).to eq([9092, 9093])
    expect(response.brokers.map(&:rack)).to eq(["rack-1", nil])
    expect(response.controller_id).to eq(1)
    expect(response.topics.map(&:topic_name)).to eq(["greetings"])
    expect(buffer).to be_eof
  end
end
