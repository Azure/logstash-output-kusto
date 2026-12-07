# encoding: utf-8
require_relative '../../spec_helpers'
require 'tmpdir'
require 'timeout'

describe LogStash::Outputs::Kusto, 'static lifecycle compatibility' do
  let(:logger) { spy('logger') }
  let(:client) { double('SDK boundary', close: nil) }
  let(:received) { Queue.new }

  before do
    @directory = Dir.mktmpdir('kusto-static-lifecycle')
    @outputs, @threads, @releases = [], [], []
    allow(Java::com.microsoft.azure.kusto.ingest.IngestClientFactory).to receive(:createClient).and_return(client)
    allow(client).to receive(:ingestFromFile) do |source, properties|
      received << [source.getFilePath.to_s, File.binread(source.getFilePath), properties]
      nil
    end
  end

  after do
    @releases.each { |queue| 4.times { queue << true } }
    errors = []
    @threads.each do |thread|
      begin
        raise 'Worker did not stop' unless thread.join(10)
        thread.value
      rescue Exception => e
        errors << e
      ensure
        if thread.alive?
          thread.kill
          thread.join
        end
      end
    end
    @outputs.each do |plugin|
      begin
        plugin.close
      rescue Exception => e
        errors << e
      end
    end
    FileUtils.remove_entry(@directory)
    raise errors.first unless errors.empty?
  end

  def output(overrides = {})
    plugin = described_class.new({
      'path' => "#{@directory}/out-%{[route]}-%{+YYYY-MM-dd-HH-mm}",
      'ingest_url' => 'https://ingest-offline.invalid',
      'app_id' => 'offline', 'app_key' => 'offline', 'app_tenant' => 'offline',
      'database' => 'db', 'table' => 'orders', 'json_mapping' => 'map',
      'flush_interval' => 0, 'stale_cleanup_type' => 'interval', 'stale_cleanup_interval' => 0,
      'recovery' => false, 'upload_concurrent_count' => 1, 'upload_queue_size' => 1
    }.merge(overrides))
    plugin.instance_variable_set(:@logger, logger)
    plugin.register
    @outputs << plugin
    plugin
  end

  def close_output(plugin)
    plugin.close
    @outputs.delete(plugin)
  end

  def write(plugin, id, route = 'old')
    event = LogStash::Event.new('id' => id, 'route' => route, '@timestamp' => '2026-11-02T12:00:00Z')
    plugin.multi_receive_encoded([[event, "#{id}\n"]])
    plugin.send(:generate_filepath, event)
  end

  def worker(&block)
    Thread.new(&block).tap { |thread| thread.report_on_exception = false; @threads << thread }
  end

  def barrier
    Queue.new.tap { |queue| @releases << queue }
  end

  def await(queue)
    Timeout.timeout(10) { queue.pop }
  end

  def finish(thread)
    expect(thread.join(5)).to equal(thread)
    thread.value
  end

  %w[interval events close].each do |trigger|
    it "preserves the static filename and released submission lock boundary during #{trigger}" do
      plugin = output('stale_cleanup_type' => trigger == 'events' ? 'events' : 'interval')
      path = write(plugin, 1)
      plugin.instance_variable_get(:@files).fetch(path).active = false
      locks, sent = [], []
      allow(plugin).to receive(:kusto_send_file) do |file|
        locks << plugin.instance_variable_get(:@io_mutex).owned?
        sent << file
      end
      allow(Dir).to receive(:mktmpdir).and_call_original
      allow(File).to receive(:rename).and_call_original

      case trigger
      when 'interval' then plugin.send(:close_stale_files)
      when 'events' then plugin.multi_receive_encoded([])
      else close_output(plugin)
      end

      expect(sent).to eq([path])
      expect(locks).to eq([trigger != 'interval'])
      expect(File.binread(path)).to eq("1\n")
      expect(Dir).not_to have_received(:mktmpdir)
      expect(File).not_to have_received(:rename)
    end
  end

  it 'does not initialize dynamic limits, DLQ or handoff state for a static output' do
    plugin = output('dynamic_event_routing' => false, 'dynamic_routing_max_open_files' => -1,
                    'dynamic_routing_open_files_warning_threshold' => -1)
    expect(plugin.instance_variable_get(:@dynamic_routing)).to be(false)
    %i[@pending_handoffs @handoffs_drained @close_mutex @open_files_max @dlq_writer
       @windows_paths @normalized_file_root @file_root_prefix @path_has_field_ref].each do |variable|
      expect(plugin.instance_variable_defined?(variable)).to be(false)
    end
    allow(plugin).to receive(:with_queued_handoff).and_raise('Dynamic handoff entered by static output')
    expect(plugin).not_to receive(:receive_dynamic_encoded)
    expect(plugin).not_to receive(:dynamic_event_path)
    expect(plugin).not_to receive(:inside_dynamic_file_root?)
    path = write(plugin, 1)
    close_output(plugin)
    expect(received.pop.first).to eq(path)
  end

  it 'keeps one cached ingestion-properties object across static files' do
    plugin = output
    paths = [write(plugin, 1, 'one'), write(plugin, 2, 'two')]
    close_output(plugin)
    uploads = 2.times.map { received.pop }
    expect(uploads.map(&:first)).to contain_exactly(*paths)
    expect(uploads.map(&:last).map(&:object_id).uniq.length).to eq(1)
    expect(uploads.first.last.getDatabaseName).to eq('db')
    expect(uploads.first.last.getTableName).to eq('orders')
  end

  [true, false].each do |delete|
    it "keeps the existing deterministic path and delete policy (delete=#{delete})" do
      plugin = output('delete_temp_files' => delete)
      path = write(plugin, 1)
      close_output(plugin)
      expect(received.pop.first).to eq(path)
      expect(File.exist?(path)).to be(!delete)
      expect(Dir.children(@directory)).to eq(delete ? [] : [File.basename(path)])
    end
  end

  it 'keeps appending retained static data at the same path when recreation is disabled' do
    plugin = output('delete_temp_files' => false, 'create_if_deleted' => false)
    path = File.join(@directory, 'out-old-2026-11-02-12-00.db.orders')
    File.write(path, '')
    write(plugin, 1)
    plugin.instance_variable_get(:@files).fetch(path).active = false
    plugin.send(:close_stale_files)
    await(received)
    write(plugin, 2)
    expect(File.binread(path)).to eq("1\n2\n")
    expect(File.exist?(plugin.failure_path)).to be(false)
  end

  it 'allows unrelated writes and flushing while static interval caller-runs is blocked' do
    plugin = output
    old = write(plugin, 1)
    active = write(plugin, 2, 'active')
    plugin.instance_variable_get(:@files).fetch(old).active = false
    pool = plugin.instance_variable_get(:@ingestor).instance_variable_get(:@workers_pool)
    started, capacity = Queue.new, barrier
    pool.post { started << true; capacity.pop }
    await(started)
    pool.post { true }
    entered, release = Queue.new, barrier
    allow(client).to receive(:ingestFromFile) do |source, _properties|
      entered << [Thread.current, source.getFilePath.to_s, plugin.instance_variable_get(:@io_mutex).owned?]
      release.pop
      nil
    end
    cleaner = worker { plugin.send(:close_stale_files) }
    thread, uploaded, locked = await(entered)
    expect(thread).to equal(cleaner)
    expect(uploaded).to eq(old)
    expect(locked).to be(false)
    finish(worker { write(plugin, 3, 'active'); plugin.send(:flush_pending_files) })
    expect(File.binread(active)).to eq("2\n3\n")
    release << true
    capacity << true
    finish(cleaner)
    allow(client).to receive(:ingestFromFile).and_return(nil)
  end

  it 'recovers normal suffixed files without moving them or claiming the default fallback' do
    normal = File.join(@directory, 'old.db.orders')
    fallback = File.join(@directory, '_filepath_failures')
    File.write(normal, "normal\n")
    File.write(fallback, "ambiguous\n")
    allow(File).to receive(:rename).and_call_original
    plugin = output('recovery' => true)
    close_output(plugin)
    expect(received.size).to eq(1)
    expect(received.pop[0, 2]).to eq([normal, "normal\n"])
    expect(File.binread(fallback)).to eq("ambiguous\n")
    expect(File).not_to have_received(:rename)
  end

  it 'leaves unreleased retired directories and all their contents for manual replay' do
    directory = File.join(@directory, '.kusto-retired-deadbeefdeadbeef-preview')
    FileUtils.mkdir_p(File.join(directory, 'nested'))
    files = [File.join(directory, 'old.db.orders'), File.join(directory, 'nested', 'other.db.orders')]
    files.each { |path| File.write(path, "foreign\n") }
    plugin = output('recovery' => true)
    close_output(plugin)
    expect(received).to be_empty
    files.each { |path| expect(File.binread(path)).to eq("foreign\n") }
    expect(logger).to have_received(:warn).with(
      'Skipping retired static spool from an unreleased layout; manual replay required.', path: directory
    )
  end

  it 'selects dynamic lifecycle for explicitly enabled destination references' do
    plugin = output('table' => '%{[route]}', 'dynamic_event_routing' => true)
    expect(plugin.instance_variable_get(:@dynamic_routing)).to be(true)
    expect(plugin.instance_variable_defined?(:@pending_handoffs)).to be(true)
    expect(plugin).to receive(:receive_dynamic_encoded).and_call_original
    write(plugin, 1)
  end

  it 'prunes owned dynamic-looking files nested inside an unreleased retired directory' do
    plugin = output('table' => '%{[route]}', 'dynamic_event_routing' => true)
    directory = File.join(@directory, '.kusto-retired-0123456789abcdef-preview')
    FileUtils.mkdir_p(File.join(directory, 'nested'))
    event = LogStash::Event.new('route' => 'orders', '@timestamp' => '2026-11-02T12:00:00Z')
    basename = File.basename(plugin.send(:generate_filepath, event))
    hidden = File.join(directory, 'nested', basename)
    File.write(hidden, "1\n")
    plugin.send(:recover_past_files)
    close_output(plugin)
    expect(received).to be_empty
    expect(File.binread(hidden)).to eq("1\n")
  end

  it 'registers the static cleaner callback without dynamic handoff or a writer lock' do
    callback = nil
    timer = double('timer', stop: nil)
    allow(described_class::Interval).to receive(:start) do |_seconds, action|
      callback = action
      timer
    end
    plugin = output('stale_cleanup_interval' => 1)
    path = write(plugin, 1)
    plugin.instance_variable_get(:@files).fetch(path).active = false
    plugin.instance_variable_set(:@last_stale_cleanup_cycle, Time.now - 10)
    locks = []
    allow(plugin).to receive(:kusto_send_file) { |_file| locks << plugin.instance_variable_get(:@io_mutex).owned? }
    expect(plugin).not_to receive(:with_queued_handoff)
    callback.call
    expect(locks).to eq([false])
    expect(plugin.instance_variable_get(:@files)).to be_empty
  end

  it 'preserves static fail-fast cleanup and later shutdown submission after enqueue failure' do
    plugin = output
    first, second = write(plugin, 1, 'one'), write(plugin, 2, 'two')
    plugin.instance_variable_get(:@files).each_value { |fd| fd.active = false }
    attempts = []
    allow(plugin).to receive(:kusto_send_file) do |path|
      attempts << path
      raise Concurrent::RejectedExecutionError, 'rejected'
    end
    expect { plugin.send(:close_stale_files) }.to raise_error(Concurrent::RejectedExecutionError)
    expect(attempts).to eq([first])
    expect(plugin.instance_variable_get(:@files).keys).to eq([second])
    expect(File.binread(first)).to eq("1\n")
    allow(plugin).to receive(:kusto_send_file).and_call_original
    close_output(plugin)
    expect(received.pop.first).to eq(second)
  end

  it 'preserves shutdown continuation when one static writer cannot close' do
    plugin = output
    failed_path, good_path = write(plugin, 1, 'one'), write(plugin, 2, 'two')
    failed = plugin.instance_variable_get(:@files).fetch(failed_path)
    allow(failed).to receive(:close).and_raise(IOError, 'cannot close')
    begin
      close_output(plugin)
      expect(File.binread(failed_path)).to eq("1\n")
      expect(received.size).to eq(1)
      expect(received.pop.first).to eq(good_path)
    ensure
      allow(failed).to receive(:close).and_call_original
      failed.close unless failed.closed?
    end
  end
end