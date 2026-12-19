# encoding: utf-8
require_relative '../../spec_helpers'
require 'tmpdir'
require 'timeout'

describe LogStash::Outputs::Kusto, 'dynamic queued retirement and handoff' do
  let(:logger) { spy('logger') }
  let(:client) { double('SDK network boundary', close: nil) }
  let(:received) { Queue.new }

  before do
    @directory = Dir.mktmpdir('kusto-handoff')
    @outputs, @threads, @releases = [], [], []
    allow(Java::com.microsoft.azure.kusto.ingest.IngestClientFactory).to receive(:createClient).and_return(client)
    allow(client).to receive(:ingestFromFile) do |source, _properties|
      received << [source.getFilePath.to_s, File.binread(source.getFilePath)]
      nil
    end
  end

  after do
    @releases.each { |release| 4.times { release << true } }
    errors = []
    @threads.each do |thread|
      begin
        raise 'Test worker did not stop' unless thread.join(10)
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
      files = plugin.instance_variable_get(:@files).values
      begin
        files.each { |fd| allow(fd).to receive(:close).and_call_original }
        plugin.close
      rescue Exception => e
        errors << e
      ensure
        files.each do |fd|
          begin
            fd.close unless fd.closed?
          rescue Exception => e
            errors << e
          end
        end
      end
    end
    FileUtils.remove_entry(@directory)
    raise errors.first unless errors.empty?
  end

  def output(overrides = {})
    plugin = described_class.new({
      'path' => "#{@directory}/%{[route]}/out-%{+YYYY-MM-dd-HH-mm}",
      'ingest_url' => 'https://ingest-test.kusto.windows.net',
      'app_id' => 'test', 'app_key' => 'test', 'app_tenant' => 'test',
      'dynamic_event_routing' => true,
      'database' => 'db', 'table' => '%{[route]}', 'json_mapping' => 'map',
      'flush_interval' => 0, 'recovery' => false, 'stale_cleanup_type' => 'interval',
      'stale_cleanup_interval' => 0, 'upload_concurrent_count' => 1, 'upload_queue_size' => 1
    }.merge(overrides))
    plugin.instance_variable_set(:@logger, logger)
    plugin.register
    @outputs << plugin
    plugin
  end

  def event(id, route = 'old')
    LogStash::Event.new('id' => id, 'route' => route, '@timestamp' => '2026-10-31T01:00:00Z')
  end

  def write(plugin, id, route = 'old')
    plugin.multi_receive_encoded([[event(id, route), "#{id}\n"]])
  end

  def writer(plugin, route = 'old')
    plugin.instance_variable_get(:@files).fetch(plugin.send(:generate_filepath, event(0, route)))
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

  # A regressed implementation can strand a count after this fixture's only receiver has died.
  # Reset it only on failure, after the assertions, so teardown can close files and the real executor.
  def clear_orphaned_test_count(plugin, worker, counter)
    if worker && !worker.alive? && !plugin.instance_variable_get(counter).zero?
      plugin.instance_variable_set(counter, 0)
    end
  end

  def saturate(plugin)
    pool = plugin.instance_variable_get(:@ingestor).instance_variable_get(:@workers_pool)
    started, release = Queue.new, barrier
    pool.post { started << true; release.pop }
    await(started)
    pool.post { true }
    expect(pool.remaining_capacity).to eq(0)
    release
  end

  %w[interval events close].each do |trigger|
    it "submits dynamic retired files outside the writer lock during #{trigger}" do
      plugin = output('stale_cleanup_type' => trigger == 'events' ? 'events' : 'interval')
      write(plugin, 1)
      writer(plugin).active = false
      locks, payloads = [], []
      allow(plugin).to receive(:kusto_send_file) do |path|
        locks << plugin.instance_variable_get(:@io_mutex).owned?
        payloads << File.binread(path)
      end

      case trigger
      when 'interval' then plugin.send(:close_stale_files)
      when 'events' then plugin.multi_receive_encoded([])
      else plugin.close
      end

      expect(plugin).to have_received(:kusto_send_file).once
      expect(locks).to eq([false])
      expect(payloads).to eq(["1\n"])
    end
  end

  it 'starts two background uploads before the four-slot queue fills' do
    plugin = output('upload_concurrent_count' => 2, 'upload_queue_size' => 4)
    pool = plugin.instance_variable_get(:@ingestor).instance_variable_get(:@workers_pool)
    expected = %w[one two three four].each_with_index.map do |route, id|
      write(plugin, id, route)
      [writer(plugin, route).path, 'db', route, 'map', "#{id}\n"]
    end

    entered, release = Queue.new, Concurrent::Event.new
    allow(client).to receive(:ingestFromFile) do |source, properties|
      path = source.getFilePath.to_s
      received << [path, properties.getDatabaseName.to_s, properties.getTableName.to_s,
                   properties.getIngestionMapping&.getIngestionMappingReference.to_s, File.binread(path)]
      entered << Thread.current
      release.wait
      nil
    end

    begin
      # The first scan marks the four writers inactive; the second retires and submits them.
      submitter = worker { 2.times { plugin.send(:close_stale_files) } }
      finish(submitter)
      workers = [await(entered), await(entered)]
      expect(workers.uniq.size).to eq(2)
      expect(workers).not_to include(submitter)
      expect(pool.queue_length).to eq(2)
    ensure
      release.set
    end

    plugin.close
    expect(Array.new(received.size) { received.pop(true) }).to match_array(expected)
    expect(client).to have_received(:close).once
  end

  it 'keeps dynamic writes and flushing available during a saturated caller-runs upload' do
    plugin = output
    write(plugin, 1)
    write(plugin, 2, 'active')
    retired_writer = writer(plugin)
    retired_writer.active = false
    active_writer = writer(plugin, 'active')
    capacity = saturate(plugin)
    entered, release = Queue.new, barrier
    allow(client).to receive(:ingestFromFile) do |source, _properties|
      entered << [Thread.current, source.getFilePath.to_s, File.binread(source.getFilePath)]
      release.pop
      nil
    end
    cleaner = worker { plugin.send(:close_stale_files) }
    upload_thread, upload_path, bytes = await(entered)

    expect(upload_thread).to equal(cleaner)
    expect(bytes).to eq("1\n")
    expect(retired_writer.closed?).to be(true)
    allow(active_writer).to receive(:flush).and_call_original
    finish(worker { write(plugin, 3, 'active') })
    finish(worker { plugin.send(:flush_pending_files) })
    expect(active_writer).to have_received(:flush).at_least(:once)
    finish(worker { write(plugin, 4) })
    current_path = writer(plugin).path
    expect(current_path).not_to eq(upload_path)
    expect(File.binread(upload_path)).to eq("1\n")
    expect(File.binread(current_path)).to eq("4\n")

    release << true
    capacity << true
    finish(cleaner)
    allow(client).to receive(:ingestFromFile).and_return(nil)
    expect(File.exist?(upload_path)).to be(false)
    expect(File.binread(current_path)).to eq("4\n")
    expect(File.binread(active_writer.path)).to eq("2\n3\n")
  end

  it 'hands off earlier dynamic retirements even when a later writer cannot close' do
    plugin = output
    write(plugin, 1, 'one')
    write(plugin, 2, 'two')
    first, second = writer(plugin, 'one'), writer(plugin, 'two')
    first.active = second.active = false
    allow(second).to receive(:close).and_raise(IOError, 'close failed')
    sent = []
    allow(plugin).to receive(:kusto_send_file) { |path| sent << path }

    expect { plugin.send(:close_stale_files) }.to raise_error(IOError, 'close failed')
    expect(sent.length).to eq(1)
    expect(File.binread(sent.first)).to eq("1\n")
    expect(plugin.instance_variable_get(:@files).values).to eq([second])
    expect(second.closed?).to be(false)
    allow(second).to receive(:close).and_call_original
  end

  it 'attempts every detached dynamic file after a submission failure and preserves files for recovery' do
    plugin = output
    %w[one two three].each_with_index { |route, id| write(plugin, id, route); writer(plugin, route).active = false }
    attempts = []
    allow(plugin).to receive(:kusto_send_file) do |path|
      attempts << path
      raise Concurrent::RejectedExecutionError, 'executor unavailable' if attempts.length == 1
    end

    expect { plugin.send(:close_stale_files) }.to raise_error(Concurrent::RejectedExecutionError)

    expect(attempts.length).to eq(3)
    expect(plugin.instance_variable_get(:@files)).to be_empty
    expect(attempts.map { |path| File.binread(path) }).to eq(["0\n", "1\n", "2\n"])
    recovered = []
    allow(plugin).to receive(:kusto_send_file) { |path| recovered << path }
    plugin.send(:recover_past_files)
    expect(recovered).to contain_exactly(*attempts)
  end

  it 'preserves a foreground dynamic write error if a detached-file submission also fails' do
    plugin = output('stale_cleanup_type' => 'events', 'dynamic_routing_max_open_files' => 1)
    write(plugin, 1)
    original_path = writer(plugin).path
    writer(plugin).active = false
    allow(plugin).to receive(:open).and_raise(Errno::ENOSPC)
    allow(plugin).to receive(:kusto_send_file).and_raise(Concurrent::RejectedExecutionError, 'queue stopped')

    expect { write(plugin, 2, 'new') }.to raise_error(Errno::ENOSPC)
    expect(File.binread(original_path)).to eq("1\n")
    expect(plugin).to have_received(:kusto_send_file).with(original_path).once
  end

  it 'replays earlier rejections in order and hands off retirements when a later formatter fails' do
    plugin = output('stale_cleanup_type' => 'events', 'stale_cleanup_interval' => 60,
                    'dynamic_routing_max_open_files' => 1)
    write(plugin, 0)
    original = writer(plugin)
    original.active = false
    plugin.instance_variable_set(:@last_stale_cleanup_cycle, Time.now - 120)
    accepted, capped, invalid, broken, tail = %w[one two bad! three four].each_with_index.map { |r, i| event(i + 1, r) }
    dlq = double('DLQ')
    plugin.instance_variable_set(:@dlq_writer, dlq)
    expect(dlq).to receive(:write).with(capped, /open temporary file limit/).ordered
    expect(dlq).to receive(:write).with(invalid, /table field/).ordered
    failure = IOError.new('format failed')
    failure.set_backtrace(['formatter-origin'])
    allow(broken).to receive(:sprintf) { raise failure }
    expect(tail).not_to receive(:sprintf)

    expect do
      plugin.multi_receive_encoded([accepted, capped, invalid, broken, tail].map { |ev| [ev, "unwritten\n"] })
    end.to raise_error { |e| expect(e).to equal(failure); expect(e.backtrace).to eq(['formatter-origin']) }

    expect(plugin.instance_variable_get(:@files)).to be_empty
    plugin.close
    expect(received.size).to eq(1)
    expect(received.pop).to eq([original.path, "0\n"])
  end

  it 'propagates an earlier DLQ failure instead of a later formatting failure' do
    plugin = output
    invalid, broken = event(1, 'bad!'), event(2)
    dlq = double('DLQ')
    plugin.instance_variable_set(:@dlq_writer, dlq)
    expect(dlq).to receive(:write).with(invalid, /table field/).and_raise(IOError, 'DLQ unavailable')
    allow(broken).to receive(:sprintf).and_raise(ArgumentError, 'formatter failed')

    expect { plugin.multi_receive_encoded([[invalid, 'bad'], [broken, 'later']]) }.to raise_error(IOError, 'DLQ unavailable')
    expect(plugin.instance_variable_get(:@files)).to be_empty
  end

  [nil, IOError, Interrupt].each do |failure_class|
    it "drains an admitted formatter before close (#{failure_class || 'successful write'})" do
      plugin = output
      entered, release, closing = Queue.new, barrier, Queue.new
      cleaner = instance_double(described_class::Interval)
      allow(cleaner).to receive(:stop) { closing << true }
      plugin.instance_variable_set(:@cleaner, cleaner)
      ev = event(1)
      failure = failure_class.new('preparation interrupted') if failure_class
      allow(ev).to receive(:sprintf).and_call_original
      allow(ev).to receive(:sprintf).with('%{[route]}').and_wrap_original do |method, *args|
        entered << true
        release.pop
        raise failure if failure_class == IOError
        method.call(*args)
      end
      receiver = worker do
        begin
          plugin.multi_receive_encoded([[ev, "admitted\n"]])
          :written
        rescue IOError, Interrupt => e
          e
        end
      end
      await(entered)
      closer = worker { plugin.close }
      await(closing)
      late = event(2)
      expect(late).not_to receive(:sprintf)
      expect { plugin.multi_receive_encoded([[late, 'late']]) }.to raise_error(IOError, 'Kusto output is closing')
      expect(client).not_to have_received(:close)

      failure_class == Interrupt ? receiver.raise(failure) : release << true
      expect(finish(receiver)).to equal(failure || :written)
      finish(closer)
      expect(received.size).to eq(failure ? 0 : 1)
      expect(received.pop.last).to eq("admitted\n") unless failure
      expect(client).to have_received(:close).once
    end
  end

  it 'propagates a close timeout during the batch drain and submits the admitted write once on retry' do
    plugin = output
    pool = plugin.instance_variable_get(:@ingestor).instance_variable_get(:@workers_pool)
    formatting, waiting, release = Queue.new, Queue.new, barrier
    ev = event(1)
    allow(ev).to receive(:sprintf).and_call_original
    allow(ev).to receive(:sprintf).with('%{[route]}').and_wrap_original do |format, template|
      formatting << true
      release.pop
      format.call(template)
    end
    drained = plugin.instance_variable_get(:@batches_drained)
    allow(drained).to receive(:wait).and_wrap_original do |wait, mutex|
      waiting << true
      wait.call(mutex)
    end

    receiver = worker { plugin.multi_receive_encoded([[ev, "admitted\n"]]) }
    await(formatting)
    closer = worker do
      begin
        plugin.close
      rescue Timeout::Error => e
        e
      end
    end
    await(waiting)
    deadline = Timeout::Error.new('shutdown deadline')
    # Acquiring this mutex proves the real condition wait has released it.
    plugin.instance_variable_get(:@io_mutex).synchronize { closer.raise(deadline) }
    expect(finish(closer)).to equal(deadline)
    expect(pool.running?).to be(true)
    expect(client).not_to have_received(:close)
    expect { write(plugin, 2) }.to raise_error(IOError, 'Kusto output is closing')

    release << true
    finish(receiver)
    fd = writer(plugin)
    2.times { plugin.close }
    expect(fd.closed?).to be(true)
    expect(received.size).to eq(1)
    expect(received.pop).to eq([fd.path, "admitted\n"])
    expect(client).to have_received(:close).once
  end

  it 'balances admission when killed just after the count is incremented' do
    plugin = output
    admitted, resume = Queue.new, barrier
    mutex = plugin.instance_variable_get(:@io_mutex)
    allow(mutex).to receive(:synchronize).and_wrap_original do |lock, &section|
      lock.call(&section).tap do
        if Thread.current[:check_admission]
          Thread.current[:check_admission] = false
          admitted << true
          resume.pop
        end
      end
    end
    receiver = worker do
      Thread.current[:check_admission] = true
      write(plugin, 7)
    end
    await(admitted)
    expect(plugin.instance_variable_get(:@active_batches)).to eq(1)
    receiver.kill
    resume << true
    finish(receiver)
    expect(plugin.instance_variable_get(:@active_batches)).to eq(0)
    plugin.close
    expect(received).to be_empty
    expect(client).to have_received(:close).once
  ensure
    clear_orphaned_test_count(plugin, receiver, :@active_batches)
  end

  it 'releases the batch when a worker is killed while reacquiring the writer mutex after a write' do
    plugin = output
    mutex = plugin.instance_variable_get(:@io_mutex)
    files = plugin.instance_variable_get(:@files)
    written, resume, reacquiring = Queue.new, barrier, Queue.new
    allow(mutex).to receive(:synchronize).and_wrap_original do |lock, &section|
      if Thread.current[:check_release] && !files.empty?
        Thread.current[:check_release] = false
        written << true
        resume.pop
        reacquiring << true
      end
      lock.call(&section)
    end
    receiver = worker do
      Thread.current[:check_release] = true
      write(plugin, 7)
    end
    await(written)
    fd = writer(plugin)
    mutex.synchronize do
      resume << true
      await(reacquiring)
      receiver.kill
      receiver.join(0.1) # Keep the genuine release mutex contended during cancellation.
    end
    finish(receiver)
    expect(plugin.instance_variable_get(:@active_batches)).to eq(0)
    plugin.close
    expect(received.size).to eq(1)
    expect(received.pop).to eq([fd.path, "7\n"])
    expect(client).to have_received(:close).once
  ensure
    clear_orphaned_test_count(plugin, receiver, :@active_batches)
  end

  %i[format write].each do |stage|
    it "keeps dynamic #{stage} interruptible by Thread#kill" do
      plugin = output
      write(plugin, 0)
      fd, ev = writer(plugin), event(1)
      target, operation = stage == :format ? [ev, :sprintf] : [fd, :write]
      entered, release = Queue.new, barrier
      allow(target).to receive(operation).and_wrap_original do |method, *args|
        entered << true
        release.pop
        method.call(*args)
      end
      receiver = worker { plugin.multi_receive_encoded([[ev, "unwritten\n"]]) }
      await(entered)
      finish(receiver.kill) # Must exit without unblocking the formatter or file write.
      plugin.close
      expect(received.size).to eq(1)
      expect(received.pop).to eq([fd.path, "0\n"])
    end
  end

  it 'waits for detached dynamic caller-runs work before shutting down the executor' do
    plugin = output('stale_cleanup_type' => 'events')
    write(plugin, 1)
    writer(plugin).active = false
    capacity = saturate(plugin)
    entered, release = Queue.new, barrier
    allow(client).to receive(:ingestFromFile) do |_source, _properties|
      entered << true
      release.pop
      nil
    end
    receiver = worker { plugin.multi_receive_encoded([]) }
    await(entered)
    ingestor = plugin.instance_variable_get(:@ingestor)
    allow(ingestor).to receive(:stop).and_call_original
    closer = worker { plugin.close }

    expect(closer.join(0.1)).to be_nil
    expect(ingestor).not_to have_received(:stop)
    finish(worker { plugin.send(:flush_pending_files) })
    release << true
    capacity << true
    finish(receiver)
    finish(closer)
    expect(ingestor).to have_received(:stop).once
    expect(client).to have_received(:close).once
  end

  it 'does not resubmit a retained dynamic file when close is called twice' do
    plugin = output('delete_temp_files' => false)
    write(plugin, 1)

    plugin.close
    plugin.close

    expect(received.size).to eq(1)
    expect(File.binread(received.pop.first)).to eq("1\n")
    expect(client).to have_received(:close).once
  end

  it 'logs a failed shutdown submission, retaining its closed file without stopping the remaining handoffs' do
    plugin = output
    write(plugin, 1, 'one')
    write(plugin, 2, 'two')
    first, second = writer(plugin, 'one'), writer(plugin, 'two')
    failure = Concurrent::RejectedExecutionError.new('rejected')
    allow(plugin).to receive(:kusto_send_file).and_call_original
    allow(plugin).to receive(:kusto_send_file).with(first.path).and_raise(failure)

    2.times { plugin.close }

    expect(logger).to have_received(:error).with(
      'Exception submitting closed files; retained for recovery.', exception: failure
    )
    expect(first.closed?).to be(true)
    expect(File.binread(first.path)).to eq("1\n")
    expect(received.size).to eq(1)
    expect(received.pop).to eq([second.path, "2\n"])
    expect(client).to have_received(:close).once
  end

  it 'allows unrelated dynamic writes while a caller-runs upload is retrying a failed SDK call' do
    plugin = output
    write(plugin, 1)
    write(plugin, 2, 'active')
    writer(plugin).active = false
    capacity = saturate(plugin)
    retrying, release = Queue.new, barrier
    ingestor = plugin.instance_variable_get(:@ingestor)
    attempts = 0
    allow(client).to receive(:ingestFromFile) do |_source, _properties|
      attempts += 1
      raise IOError, 'temporary upload failure' if attempts == 1
      nil
    end
    allow(ingestor).to receive(:sleep).with(described_class::Ingestor::RETRY_DELAY_SECONDS) do
      retrying << true
      release.pop
    end
    cleaner = worker { plugin.send(:close_stale_files) }
    await(retrying)

    finish(worker { write(plugin, 3, 'active'); plugin.send(:flush_pending_files) })
    expect(File.binread(writer(plugin, 'active').path)).to eq("2\n3\n")
    release << true
    capacity << true
    finish(cleaner)
    expect(attempts).to eq(2)
  end

  it 'still retires later dynamic writers when the first writer cannot close' do
    plugin = output
    write(plugin, 1, 'one')
    write(plugin, 2, 'two')
    first, second = writer(plugin, 'one'), writer(plugin, 'two')
    first.active = second.active = false
    allow(first).to receive(:close).and_raise(IOError, 'close failed')
    paths = []
    allow(plugin).to receive(:kusto_send_file) { |path| paths << path }

    expect { plugin.send(:close_stale_files) }.to raise_error(IOError, 'close failed')
    expect(paths.length).to eq(1)
    expect(File.binread(paths.first)).to eq("2\n")
    expect(plugin.instance_variable_get(:@files).values).to eq([first])
    allow(first).to receive(:close).and_call_original
  end

  it 'releases all dynamic pending-handoff ownership on interruption without deleting unsent files' do
    plugin = output
    %w[one two].each_with_index { |route, id| write(plugin, id, route); writer(plugin, route).active = false }
    paths = plugin.instance_variable_get(:@files).values.map(&:path)
    allow(plugin).to receive(:kusto_send_file).and_raise(Interrupt, 'cancelled')

    expect { plugin.send(:close_stale_files) }.to raise_error(Interrupt, 'cancelled')
    expect(plugin.instance_variable_get(:@pending_handoffs)).to eq(0)
    expect(paths.map { |path| File.binread(path) }).to eq(["0\n", "1\n"])
    allow(plugin).to receive(:kusto_send_file).and_call_original
    finish(worker { plugin.close })
  end

  %i[kill interrupt].each do |cancel|
    it "releases a submitted handoff when #{cancel} arrives while reacquiring the mutex" do
      plugin = output('stale_cleanup_type' => 'events')
      write(plugin, 1)
      retired = writer(plugin)
      retired.active = false
      mutex = plugin.instance_variable_get(:@io_mutex)
      posted, resume, reacquiring = Queue.new, barrier, Queue.new
      allow(plugin).to receive(:kusto_send_file).and_wrap_original do |post, path|
        post.call(path).tap do
          Thread.current[:releasing_handoff] = true
          posted << true
          resume.pop
        end
      end
      allow(mutex).to receive(:synchronize).and_wrap_original do |lock, &section|
        if Thread.current[:releasing_handoff]
          Thread.current[:releasing_handoff] = false
          reacquiring << true
        end
        lock.call(&section)
      end
      receiver = worker do
        begin
          plugin.multi_receive_encoded([])
        rescue Interrupt
          :interrupted
        end
      end
      await(posted)
      expect(await(received)).to eq([retired.path, "1\n"])
      mutex.synchronize do
        resume << true
        await(reacquiring)
        cancel == :kill ? receiver.kill : receiver.raise(Interrupt, 'cancel handoff')
        receiver.join(0.1) # Keep the real mutex contended as the interrupt arrives.
      end
      outcome = finish(receiver)
      expect(outcome).to eq(:interrupted) if cancel == :interrupt
      expect(plugin.instance_variable_get(:@pending_handoffs)).to eq(0)
      finish(worker { plugin.close })
      expect(client).to have_received(:close).once
      expect(received).to be_empty
    ensure
      clear_orphaned_test_count(plugin, receiver, :@pending_handoffs)
    end
  end

  it 'registers a detached generation and its pending count together even when killed' do
    plugin = output('delete_temp_files' => false)
    write(plugin, 1)
    fd = writer(plugin)
    fd.active = false
    appended, resume = Queue.new, barrier
    allow(plugin).to receive(:retire_file_locked).and_wrap_original do |retire, path, writer, retired|
      allow(retired).to receive(:<<).and_wrap_original do |append, physical_path|
        append.call(physical_path).tap { appended << true; resume.pop }
      end
      retire.call(path, writer, retired)
    end
    cleaner = worker { plugin.send(:close_stale_files) }
    await(appended)
    cleaner.kill
    resume << true
    finish(cleaner)

    expect(plugin.instance_variable_get(:@pending_handoffs)).to eq(0)
    expect(plugin.instance_variable_get(:@files)).to be_empty
    expect(fd.closed?).to be(true)
    expect(File.binread(fd.path)).to eq("1\n")
    finish(worker { plugin.close })
  ensure
    clear_orphaned_test_count(plugin, cleaner, :@pending_handoffs)
  end

  it 'allows a caller-runs upload to be killed without blocking close or deleting its recoverable file' do
    plugin = output
    write(plugin, 1)
    fd = writer(plugin)
    fd.active = false
    capacity = saturate(plugin)
    entered, resume = Queue.new, barrier
    allow(client).to receive(:ingestFromFile) do |source, _props|
      entered << [Thread.current, source.getFilePath.to_s]
      resume.pop
    end
    cleaner = worker { plugin.send(:close_stale_files) }
    expect(await(entered)).to eq([cleaner, fd.path])
    finish(cleaner.kill) # Do not release the SDK call to make the shutdown pass.
    capacity << true

    expect(plugin.instance_variable_get(:@pending_handoffs)).to eq(0)
    expect(File.binread(fd.path)).to eq("1\n")
    finish(worker { plugin.close })
    expect(client).to have_received(:close).once
  end

  it 'does not swallow a dynamic handoff error while the caller is already rescuing another error' do
    plugin = output
    write(plugin, 1)
    writer(plugin).active = false
    allow(plugin).to receive(:kusto_send_file).and_raise(Concurrent::RejectedExecutionError, 'rejected')

    begin
      raise 'unrelated caller error'
    rescue RuntimeError
      expect { plugin.send(:close_stale_files) }.to raise_error(Concurrent::RejectedExecutionError, 'rejected')
    end
  end

  it 'keeps the dynamic interval callback usable after a failed handoff' do
    plugin = output
    write(plugin, 1)
    writer(plugin).active = false
    failure = Concurrent::RejectedExecutionError.new('rejected')
    allow(plugin).to receive(:kusto_send_file).and_raise(failure)

    expect { plugin.send(:interval_cleanup) }.not_to raise_error
    expect(logger).to have_received(:error).with(
      'Interval cleanup failed; files retained for recovery.', exception: failure
    )
    allow(plugin).to receive(:kusto_send_file).and_call_original
    write(plugin, 2, 'later')
    writer(plugin, 'later').active = false
    plugin.send(:interval_cleanup)
    plugin.close
    expect(received.size).to eq(1)
    expect(received.pop.last).to eq("2\n")
  end

  it 'does not let concurrent dynamic close calls duplicate uploads or close the client twice' do
    plugin = output('delete_temp_files' => false)
    write(plugin, 1)
    first, second = worker { plugin.close }, worker { plugin.close }

    finish(first)
    finish(second)

    expect(received.size).to eq(1)
    expect(client).to have_received(:close).once
    expect { write(plugin, 2) }.to raise_error(IOError, 'Kusto output is closing')
  end

  it 'keeps the real dynamic interval thread alive after an enqueue error' do
    ingestor = double('rejecting uploader', stop: nil)
    attempts = Queue.new
    allow(described_class::Ingestor).to receive(:new).and_return(ingestor)
    allow(ingestor).to receive(:upload_async) do |path, _delete|
      attempts << path
      raise Concurrent::RejectedExecutionError, 'rejected'
    end
    plugin = output('stale_cleanup_interval' => 0.02)
    write(plugin, 1)
    first = await(attempts)
    write(plugin, 2, 'later')
    second = await(attempts)

    expect(first).not_to eq(second)
    expect(File.binread(first)).to eq("1\n")
    expect(File.binread(second)).to eq("2\n")
    expect(plugin.instance_variable_get(:@cleaner).alive?).to be(true)
  end

  it 'retains a dynamic writer that cannot close during shutdown while submitting the others' do
    plugin = output
    write(plugin, 1, 'one')
    write(plugin, 2, 'two')
    failed = writer(plugin, 'one')
    allow(failed).to receive(:close).and_raise(IOError, 'cannot close')

    plugin.close

    expect(File.binread(failed.path)).to eq("1\n")
    expect(plugin.instance_variable_get(:@files).values).to eq([failed])
    expect(received.size).to eq(1)
    expect(received.pop.last).to eq("2\n")
    allow(failed).to receive(:close).and_call_original
    failed.close
  end

  it 'uses unique dynamic generations without duplicating retained bytes in the same time bucket' do
    plugin = output('delete_temp_files' => false)
    3.times do |id|
      write(plugin, id)
      writer(plugin).active = false
      plugin.send(:close_stale_files)
    end
    plugin.close

    expect(received.size).to eq(3)
    uploads = 3.times.map { received.pop }
    expect(uploads.map(&:first).uniq.length).to eq(3)
    expect(uploads.map(&:last)).to contain_exactly("0\n", "1\n", "2\n")
    uploads.each { |path, data| expect(File.binread(path)).to eq(data) }
  end
end