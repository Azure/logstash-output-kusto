# encoding: utf-8
require_relative '../../spec_helpers'
require 'tmpdir'

describe LogStash::Outputs::Kusto, 'explicit dynamic routing opt-in' do
  let(:logger) { spy('logger') }
  let(:uploader) { double('offline uploader', upload_async: nil, stop: nil) }

  before do
    @directory = Dir.mktmpdir('kusto-routing-opt-in')
    @outputs = []
    allow(described_class::Ingestor).to receive(:new).and_return(uploader)
  end

  after do
    @outputs.each(&:close)
    FileUtils.remove_entry(@directory)
  end

  def build(overrides = {})
    plugin = described_class.new({
      'path' => "#{@directory}/%{[host]}/out-%{+YYYY-MM-dd-HH-mm}",
      'ingest_url' => 'https://ingest-offline.invalid',
      'app_id' => 'offline', 'app_key' => 'offline', 'app_tenant' => 'offline',
      'database' => 'db', 'table' => 'orders', 'json_mapping' => 'map',
      'flush_interval' => 0, 'recovery' => false, 'stale_cleanup_interval' => 60_000
    }.merge(overrides))
    plugin.instance_variable_set(:@logger, logger)
    plugin
  end

  def registered(overrides = {})
    build(overrides).tap do |plugin|
      plugin.register
      @outputs << plugin
    end
  end

  def expect_no_resources(plugin)
    expect(Concurrent::ThreadPoolExecutor).not_to receive(:new)
    expect(described_class::Ingestor).not_to receive(:new)
    expect(described_class::Interval).not_to receive(:start)
    expect(plugin).not_to receive(:recover_past_files)
    expect(plugin).not_to receive(:recover_streaming_files)
    expect(plugin).not_to receive(:prepare_streaming_spool_directory)
    expect(plugin).not_to receive(:acquire_streaming_spool_lock)
    expect(plugin).not_to receive(:dlq_enabled?)
  end

  [{}, { 'dynamic_event_routing' => false }].each do |flag|
    %w[queued streaming].each do |mode|
      [
        ['database', { 'database' => '%{database}' }],
        ['table', { 'table' => 'prefix_%{[table]}' }],
        ['json_mapping', { 'json_mapping' => '%{[@metadata][mapping]}' }],
        ['mapping', { 'json_mapping' => nil, 'mapping' => '%{mapping}' }],
        ['mapping', { 'json_mapping' => '', 'mapping' => '%{mapping}' }]
      ].each do |name, destination|
        it "rejects #{destination.inspect} before resources with #{mode}, flag=#{flag.inspect}" do
          plugin = build(flag.merge(destination).merge(
            'ingestion_mode' => mode, 'recovery' => true,
            'streaming_temp_directory' => "#{@directory}/streaming"
          ))
          expect_no_resources(plugin)

          expect { plugin.register }.to raise_error(
            LogStash::ConfigurationError,
            "#{name} contains a Logstash field reference. Set dynamic_event_routing => true " \
            'to enable per-event destinations with queued ingestion, or supply a literal value.'
          )
          expect(plugin.dynamic_event_routing).to be(false)
          expect(plugin.instance_variable_get(:@dynamic_routing)).to be(false)
          expect(plugin.instance_variable_defined?(:@pending_handoffs)).to be(false)
          expect(Dir.children(@directory)).to be_empty
        end
      end
    end

    it "keeps path-only references static with flag=#{flag.inspect}" do
      plugin = registered(flag)
      expect(plugin.instance_variable_get(:@dynamic_routing)).to be(false)
      expect(plugin).not_to receive(:receive_dynamic_encoded)
      expect(plugin).not_to receive(:dynamic_event_path)
      event = LogStash::Event.new('host' => 'server', '@timestamp' => '2026-11-04T01:02:00Z')

      plugin.multi_receive_encoded([[event, "static\n"]])

      path = File.join(@directory, 'server', 'out-2026-11-04-01-02.db.orders')
      expect(File.binread(path)).to eq("static\n")
      expect(plugin.instance_variable_get(:@files).keys).to eq([path])
    end

    it "ignores an unused deprecated mapping reference with flag=#{flag.inspect}" do
      plugin = registered(flag.merge('json_mapping' => 'selected', 'mapping' => '%{unused}'))
      expect(plugin.instance_variable_get(:@dynamic_routing)).to be(false)
      expect(described_class::Ingestor).to have_received(:new).with(
        anything, anything, anything, anything, anything, anything, 'db', 'orders', 'selected', false, any_args
      )
    end

    it "does not treat a literal percent sign as a reference with flag=#{flag.inspect}" do
      plugin = registered(flag.merge('database' => 'db%literal', 'table' => 'orders%literal'))
      expect(plugin.instance_variable_get(:@dynamic_routing)).to be(false)
    end
  end

  [false, true].each do |references|
    it "enables dynamic queued routing only with the flag (references=#{references})" do
      settings = { 'dynamic_event_routing' => true }
      settings['table'] = '%{[target]}' if references
      plugin = registered(settings)
      expect(plugin.instance_variable_get(:@dynamic_routing)).to be(true)
      expect(plugin).to receive(:receive_dynamic_encoded).and_call_original
      event = LogStash::Event.new('host' => 'server', 'target' => 'orders',
                                 '@timestamp' => '2026-11-04T01:02:00Z')

      plugin.multi_receive_encoded([[event, "dynamic\n"]])

      writer = plugin.instance_variable_get(:@files).values.fetch(0)
      expect(described_class.decode_routing_target(writer.path)).to eq(
        database: 'db', table: 'orders', mapping: 'map'
      )
      expect(File.binread(writer.path)).to eq("dynamic\n")
    end
  end

  it 'rejects explicitly enabled streaming routing before creating resources' do
    plugin = build('dynamic_event_routing' => true, 'ingestion_mode' => 'streaming',
                   'streaming_temp_directory' => "#{@directory}/streaming")
    expect_no_resources(plugin)
    expect { plugin.register }.to raise_error(
      LogStash::ConfigurationError, 'Dynamic event routing is only supported with ingestion_mode => queued.'
    )
    expect(Dir.children(@directory)).to be_empty
  end

  it 'allows repeated close after rejecting dynamic streaming registration' do
    plugin = build('dynamic_event_routing' => true, 'ingestion_mode' => 'streaming',
                   'streaming_temp_directory' => "#{@directory}/streaming")
    expect_no_resources(plugin)
    expect(uploader).not_to receive(:stop)

    expect { plugin.register }.to raise_error(
      LogStash::ConfigurationError, 'Dynamic event routing is only supported with ingestion_mode => queued.'
    )
    expect { 2.times { plugin.close } }.not_to raise_error
    expect(plugin.instance_variable_defined?(:@close_mutex)).to be(false)
    expect(Dir.children(@directory)).to be_empty
  end
end