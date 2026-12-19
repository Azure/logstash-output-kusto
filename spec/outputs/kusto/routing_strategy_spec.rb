# encoding: utf-8
require_relative '../../spec_helpers'
require 'tmpdir'

describe LogStash::Outputs::Kusto, 'registration-time routing strategy' do
  let(:logger) { spy('logger') }
  let(:client) { double('SDK boundary', close: nil) }
  let(:uploads) { Queue.new }
  let(:routing_methods) do
    %i[multi_receive_encoded close event_path inside_file_root? generate_filepath deleted? open close_stale_files]
  end

  before do
    @directory = Dir.mktmpdir('kusto-routing-strategy')
    @outputs = []
    factory = Java::com.microsoft.azure.kusto.ingest.IngestClientFactory
    allow(factory).to receive(:createClient).and_return(client)
    allow(factory).to receive(:createManagedStreamingIngestClient).and_return(client)
    allow(client).to receive(:ingestFromFile) do |source, properties|
      uploads << [source.getFilePath.to_s, File.binread(source.getFilePath), properties]
      nil
    end
  end

  after do
    @outputs.each(&:close)
    FileUtils.remove_entry(@directory)
  end

  def build(name, dynamic, overrides = {})
    plugin = described_class.new({
      'path' => "#{@directory}/#{name}-%{[bucket]}",
      'ingest_url' => 'https://ingest-offline.invalid',
      'app_id' => 'offline', 'app_key' => 'offline', 'app_tenant' => 'offline',
      'database' => 'db', 'table' => dynamic ? '%{[target]}' : 'orders',
      'json_mapping' => dynamic ? '%{[mapping]}' : 'static_map',
      'dynamic_event_routing' => dynamic,
      'flush_interval' => 0, 'recovery' => false, 'stale_cleanup_interval' => 60_000
    }.merge(overrides))
    plugin.instance_variable_set(:@logger, logger)
    @outputs << plugin
    plugin
  end

  def output(name, dynamic, overrides = {})
    build(name, dynamic, overrides).tap(&:register)
  end

  def close_output(plugin)
    plugin.close
    @outputs.delete(plugin)
  end

  def event(id)
    LogStash::Event.new('id' => id, 'bucket' => 'now', 'target' => 'Routed', 'mapping' => 'Map')
  end

  [
    ['static queued', false, { 'upload_concurrent_count' => 10 }, [1, 10]],
    ['default dynamic queued', true, {}, [3, 3]],
    ['single-worker dynamic queued', true, { 'upload_concurrent_count' => 1 }, [1, 1]],
    ['streaming', false, { 'ingestion_mode' => 'streaming', 'upload_concurrent_count' => 10 }, [1, 4]]
  ].each do |mode, dynamic, options, sizes|
    it "selects the background pool size for #{mode} without starting idle workers" do
      plugin = output('pool', dynamic, options.merge('streaming_temp_directory' => "#{@directory}/streaming"))
      pool = plugin.instance_variable_get(:@ingestor).instance_variable_get(:@workers_pool)
      expect([pool.min_length, pool.max_length]).to eq(sizes)
      expect(pool.length).to eq(0)
    end
  end

  [[false, true, false], [true, false, true]].each do |modes|
    it "isolates method selection and codec delivery across instances #{modes.inspect}" do
      outputs = modes.each_with_index.map { |dynamic, index| output("out#{index}", dynamic) }
      outputs.zip(modes).each_with_index do |(plugin, dynamic), index|
        routing_methods.each do |name|
          owner = plugin.method(name).owner
          dynamic ? expect(owner).not_to(eq(described_class)) : expect(owner).to(eq(described_class))
        end
        ingestor = plugin.instance_variable_get(:@ingestor)
        owner = ingestor.method(:upload_queued).owner
        dynamic ? expect(owner).not_to(eq(described_class::Ingestor)) : expect(owner).to(eq(described_class::Ingestor))
        expect(plugin.class).to eq(described_class)
        plugin.multi_receive([event(index)])
        close_output(plugin)
      end

      expect(uploads.size).to eq(modes.length)
      records = modes.length.times.map { uploads.pop }
      records.each_with_index do |(path, bytes, properties), index|
        expect(LogStash::Json.load(bytes)['id']).to eq(index)
        expect(properties.getDatabaseName).to eq('db')
        expect(properties.getTableName).to eq(modes[index] ? 'Routed' : 'orders')
        expect(path.include?('.part-')).to be(modes[index])
        expect(File.exist?(path)).to be(false)
      end
    end
  end

  it 'retains the original static event-path signature' do
    plugin = output('static', false)
    expect(plugin.method(:event_path).arity).to eq(1)
  end

  it 'keeps only receive and close public on the dynamic strategy' do
    plugin = output('dynamic', true)
    expect(plugin.public_methods).to include(:multi_receive_encoded, :close)
    expect(plugin.private_methods).to include(*(routing_methods - %i[multi_receive_encoded close]))
  end

  it 'selects dynamic helpers before startup recovery' do
    plugin = build('recover', true, 'recovery' => true)
    observed = nil
    allow(plugin).to receive(:recover_past_files).and_wrap_original do |method|
      observed = plugin.method(:generate_filepath).owner
      expect(described_class.decode_routing_target(plugin.send(:generate_filepath, event(1)))).to eq(
        database: 'db', table: 'Routed', mapping: 'Map'
      )
      method.call
    end

    plugin.register

    expect(observed).not_to be_nil
    expect(observed).not_to eq(described_class)
  end

  it 'leaves a registered streaming output on the original implementation' do
    dynamic = output('dynamic', true)
    streaming = output('streaming', false, 'ingestion_mode' => 'streaming',
                       'streaming_temp_directory' => "#{@directory}/streaming")
    routing_methods.each { |name| expect(streaming.method(name).owner).to eq(described_class) }
    expect(streaming.instance_variable_get(:@ingestor).method(:upload_queued).owner).to eq(described_class::Ingestor)
    close_output(dynamic)
    expect(streaming.method(:multi_receive_encoded).owner).to eq(described_class)
  end

  it 'uses cached static SDK properties without per-file route dispatch' do
    plugin = output('static', false)
    ingestor = plugin.instance_variable_get(:@ingestor)
    allow(ingestor).to receive(:ingestion_properties_for).and_call_original
    allow(ingestor).to receive(:decode_routing_target).and_call_original
    plugin.multi_receive([event(1), LogStash::Event.new('id' => 2, 'bucket' => 'later')])
    close_output(plugin)

    expect(uploads.size).to eq(2)
    properties = 2.times.map { uploads.pop.last }
    expect(properties.first).to equal(properties.last)
    expect(ingestor).not_to have_received(:ingestion_properties_for)
    expect(ingestor).not_to have_received(:decode_routing_target)
  end

  [
    { 'ingestion_mode' => 'streaming' },
    { 'dynamic_routing_max_open_files' => -1 },
    { 'path' => nil }
  ].each do |overrides|
    it "safely closes rejected dynamic registration #{overrides.inspect}" do
      static = output('static', false)
      plugin = build('rejected', true, overrides)
      expect(described_class::Ingestor).not_to receive(:new)

      expect { plugin.register }.to raise_error(LogStash::ConfigurationError)
      expect { 2.times { plugin.close } }.not_to raise_error
      expect(Dir.children(@directory)).to be_empty
      @outputs.delete(plugin)

      expect(static.method(:multi_receive_encoded).owner).to eq(described_class)
    end
  end

  it 'preserves dynamic cleanup after ingestion initialization fails' do
    plugin = build('failed', true)
    allow(described_class::Ingestor).to receive(:new).and_raise(LogStash::ConfigurationError, 'unavailable')

    expect { plugin.register }.to raise_error(LogStash::ConfigurationError, 'unavailable')
    expect { 2.times { plugin.close } }.not_to raise_error
    expect(plugin.instance_variable_get(:@pending_handoffs)).to eq(0)
    expect(Dir.children(@directory)).to be_empty
    @outputs.delete(plugin)
  end
end