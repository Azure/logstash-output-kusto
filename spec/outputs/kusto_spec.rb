# encoding: utf-8
require 'logstash/outputs/kusto'
require 'logstash/codecs/plain'
require 'logstash/event'
require 'tmpdir'
require 'fileutils'

describe LogStash::Outputs::Kusto do

  let(:options) { { "path" => "./kusto_tst/%{+YYYY-MM-dd-HH-mm}",
    "ingest_url" => "https://ingest-sdkse2etest.eastus.kusto.windows.net/",
    "app_id" => "myid",
    "app_key" => "mykey",
    "app_tenant" => "mytenant",
    "database" => "mydatabase",
    "table" => "mytable",
    "json_mapping" => "mymapping",
    "proxy_host" => "localhost",
    "proxy_port" => 3128,
    "proxy_protocol" => "https"
  } }

  describe '#register' do
    it 'defaults ingestion mode to queued' do
      kusto = described_class.new(options)

      expect(kusto.ingestion_mode).to eq('queued')
    end

    it 'requires the explicit streaming mode name' do
      expect do
        described_class.new(options.merge('ingestion_mode' => 'managed_streaming'))
      end.to raise_error(LogStash::ConfigurationError)
    end

    it 'doesnt allow the path to start with a dynamic string' do
      kusto = described_class.new(options.merge( {'path' => '/%{name}'} ))
      expect { kusto.register }.to raise_error(LogStash::ConfigurationError)
      kusto.close
    end

    it 'path must include a dynamic string to allow file rotation' do
      kusto = described_class.new(options.merge( {'path' => '/{name}'} ))
      expect { kusto.register }.to raise_error(LogStash::ConfigurationError)
      kusto.close
    end


    dynamic_name_array = ['/a%{name}/', '/a %{name}/', '/a- %{name}/', '/a- %{name}']

    context 'doesnt allow the root directory to have some dynamic part' do
      dynamic_name_array.each do |test_path|
         it "with path: #{test_path}" do
           kusto = described_class.new(options.merge( {'path' => test_path} ))
           expect { kusto.register }.to raise_error(LogStash::ConfigurationError)
           kusto.close
         end
       end
    end

    it 'allow to have dynamic part after the file root' do
      Dir.mktmpdir('kusto-dynamic-root') do |directory|
        kusto = described_class.new(options.merge({'path' => "#{directory}/%{name}"}))
        expect { kusto.register }.not_to raise_error
        kusto.close
      end
    end

    it 'requires path for queued ingestion' do
      queued_options = options.reject { |key, _| key == 'path' }
      kusto = described_class.new(queued_options)

      expect { kusto.register }.to raise_error(LogStash::ConfigurationError, /path/)
    end

    it 'does not require path for streaming ingestion' do
      Dir.mktmpdir('kusto-streaming') do |directory|
        streaming_options = options
          .reject { |key, _| key == 'path' }
          .merge(
            'ingestion_mode' => 'streaming',
            'streaming_temp_directory' => directory
          )
        ingestor = instance_double(LogStash::Outputs::Kusto::Ingestor, stop: nil)
        allow(LogStash::Outputs::Kusto::Ingestor).to receive(:new).and_return(ingestor)
        kusto = described_class.new(streaming_options)

        expect { kusto.register }.not_to raise_error
        kusto.close
      end
    end

    it 'uses a private destination spool below path.data by default' do
      Dir.mktmpdir('kusto-path-data') do |path_data|
        allow(LogStash::SETTINGS).to receive(:get).and_call_original
        allow(LogStash::SETTINGS).to receive(:get).with('path.data').and_return(path_data)
        ingestor = instance_double(LogStash::Outputs::Kusto::Ingestor, stop: nil)
        allow(LogStash::Outputs::Kusto::Ingestor).to receive(:new).and_return(ingestor)
        kusto = described_class.new(
          options.reject { |key, _| key == 'path' }.merge(
            'ingestion_mode' => 'streaming'
          )
        )

        kusto.register

        spool = kusto.instance_variable_get(:@streaming_temp_directory)
        expect(spool).to start_with(File.realpath(path_data))
        expect(File.stat(spool).mode & 0o777).to eq(0o700)
        kusto.close
      end
    end

    it 'rejects unsafe streaming file and directory modes' do
      {
        'dir_mode' => 0o777,
        'file_mode' => 0o666
      }.each do |setting, mode|
        Dir.mktmpdir('kusto-unsafe-mode') do |directory|
          kusto = described_class.new(options.merge(
            'ingestion_mode' => 'streaming',
            'streaming_temp_directory' => directory,
            setting => mode
          ))

          expect { kusto.register }.to raise_error(LogStash::ConfigurationError, /must not allow/)
        end
      end
    end

    it 'rejects a symlink as the streaming spool directory' do
      skip 'Windows symlink creation requires elevated privileges' if Gem.win_platform?

      Dir.mktmpdir('kusto-streaming-symlink') do |directory|
        target = File.join(directory, 'target')
        link = File.join(directory, 'link')
        Dir.mkdir(target)
        File.symlink(target, link)
        kusto = described_class.new(options.merge(
          'ingestion_mode' => 'streaming',
          'streaming_temp_directory' => link
        ))

        expect { kusto.register }.to raise_error(LogStash::ConfigurationError, /must not be a symlink/)
      end
    end

    it 'rejects a spool below a non-sticky world-writable parent' do
      skip 'POSIX permission validation is not available on Windows' if Gem.win_platform?

      Dir.mktmpdir('kusto-streaming-parent') do |directory|
        unsafe_parent = File.join(directory, 'unsafe')
        Dir.mkdir(unsafe_parent, 0o777)
        File.chmod(0o777, unsafe_parent)
        spool = File.join(unsafe_parent, 'spool')
        kusto = described_class.new(options.merge(
          'ingestion_mode' => 'streaming',
          'streaming_temp_directory' => spool
        ))

        expect { kusto.register }.to raise_error(
          LogStash::ConfigurationError,
          /writable by untrusted users/
        )
      end
    end

    it 'skips unsupported directory fsync on Windows' do
      output = described_class.allocate
      allow(Gem).to receive(:win_platform?).and_return(true)
      expect(File).not_to receive(:open)

      expect { output.send(:fsync_directory, 'C:/spool') }.not_to raise_error
    end

    it 'recovers streaming spool files after restart' do
      Dir.mktmpdir('kusto-streaming-recovery') do |directory|
        batch_directory = File.join(directory, 'batch-existing.ready')
        FileUtils.mkdir_p(batch_directory)
        recovered_file = File.join(
          batch_directory,
          'stream-000000-2a11f3ee-9dd7-42ae-99bc-89046a8b8d65.json'
        )
        File.write(recovered_file, "{\"id\":1}\n")
        ingestor = instance_double(
          LogStash::Outputs::Kusto::Ingestor,
          upload_async: nil,
          stop: nil
        )
        allow(LogStash::Outputs::Kusto::Ingestor).to receive(:new).and_return(ingestor)
        kusto = described_class.new(options.merge(
          'ingestion_mode' => 'streaming',
          'streaming_temp_directory' => directory
        ))

        expect(ingestor).to receive(:upload_async).with(File.realpath(recovered_file), true)
        kusto.register
        kusto.close
      end
    end

    it 'discards incomplete streaming batches during recovery' do
      Dir.mktmpdir('kusto-streaming-recovery') do |directory|
        incomplete_directory = File.join(directory, '.batch-incomplete.tmp')
        FileUtils.mkdir_p(incomplete_directory)
        File.write(File.join(incomplete_directory, 'stream-000000.json'), "{\"id\":1}\n")
        ingestor = instance_double(
          LogStash::Outputs::Kusto::Ingestor,
          upload_async: nil,
          stop: nil
        )
        allow(LogStash::Outputs::Kusto::Ingestor).to receive(:new).and_return(ingestor)
        kusto = described_class.new(options.merge(
          'ingestion_mode' => 'streaming',
          'streaming_temp_directory' => directory
        ))

        kusto.register

        expect(ingestor).not_to have_received(:upload_async)
        expect(File.exist?(incomplete_directory)).to be(false)
        kusto.close
      end
    end

    it 'prevents multiple outputs from sharing one streaming spool' do
      Dir.mktmpdir('kusto-streaming-lock') do |directory|
        ingestor = instance_double(LogStash::Outputs::Kusto::Ingestor, stop: nil)
        allow(LogStash::Outputs::Kusto::Ingestor).to receive(:new).and_return(ingestor)
        first = described_class.new(options.merge(
          'ingestion_mode' => 'streaming',
          'streaming_temp_directory' => directory
        ))
        second = described_class.new(options.merge(
          'ingestion_mode' => 'streaming',
          'streaming_temp_directory' => directory
        ))

        first.register
        expect { second.register }.to raise_error(LogStash::ConfigurationError, /already in use/)
        first.close
      end
    end

    it 'rejects unsafe files during streaming recovery' do
      skip 'Windows symlink creation requires elevated privileges' if Gem.win_platform?

      Dir.mktmpdir('kusto-streaming-recovery') do |directory|
        batch_directory = File.join(directory, 'batch-existing.ready')
        FileUtils.mkdir_p(batch_directory)
        outside_file = File.join(directory, 'outside.json')
        File.write(outside_file, "{\"id\":\"forged\"}\n")
        recovered_file = File.join(
          batch_directory,
          'stream-000000-2a11f3ee-9dd7-42ae-99bc-89046a8b8d65.json'
        )
        File.symlink(outside_file, recovered_file)
        ingestor = instance_double(LogStash::Outputs::Kusto::Ingestor, stop: nil)
        allow(LogStash::Outputs::Kusto::Ingestor).to receive(:new).and_return(ingestor)
        kusto = described_class.new(options.merge(
          'ingestion_mode' => 'streaming',
          'streaming_temp_directory' => directory
        ))

        expect { kusto.register }.to raise_error(LogStash::ConfigurationError, /unsafe spool file/)
      end
    end

    it 'skips symlinks when recovering queued files' do
      skip 'Windows symlink creation requires elevated privileges' if Gem.win_platform?

      Dir.mktmpdir('kusto-queued-recovery') do |directory|
        directory = File.realpath(directory)
        regular_file = File.join(directory, '2024.mydatabase.mytable')
        File.write(regular_file, "{\"id\":1}\n")
        outside_file = File.join(directory, 'outside.json')
        File.write(outside_file, "{\"id\":\"forged\"}\n")
        File.symlink(outside_file, File.join(directory, 'link.mydatabase.mytable'))
        ingestor = instance_double(LogStash::Outputs::Kusto::Ingestor, upload_async: nil, stop: nil)
        allow(LogStash::Outputs::Kusto::Ingestor).to receive(:new).and_return(ingestor)
        kusto = described_class.new(options.merge('path' => "#{directory}/%{+YYYY}"))

        kusto.register

        expect(ingestor).to have_received(:upload_async).once
        expect(ingestor).to have_received(:upload_async).with(regular_file, true)
        kusto.close
      end
    end

    context 'with a queued spool directory' do
      before { skip 'POSIX ownership checks are skipped on Windows' if Gem.win_platform? }

      let(:ingestor) { instance_double(LogStash::Outputs::Kusto::Ingestor, upload_async: nil, stop: nil) }

      before { allow(LogStash::Outputs::Kusto::Ingestor).to receive(:new).and_return(ingestor) }

      it 'skips untrusted subdirectories when recovering queued files' do
        Dir.mktmpdir('kusto-queued-recovery') do |directory|
          directory = File.realpath(directory)
          trusted = File.join(directory, '2024.mydatabase.mytable')
          File.write(trusted, "{\"id\":1}\n")
          shared = File.join(directory, 'shared')
          Dir.mkdir(shared)
          File.chmod(0o777, shared)
          File.write(File.join(shared, '2024.mydatabase.mytable'), "{\"id\":\"forged\"}\n")
          kusto = described_class.new(options.merge('path' => "#{directory}/%{+YYYY}"))

          kusto.register

          expect(ingestor).to have_received(:upload_async).once
          expect(ingestor).to have_received(:upload_async).with(trusted, true)
          kusto.close
        end
      end

      it 'writes events for an untrusted existing subdirectory to the failure file' do
        Dir.mktmpdir('kusto-queued-writer') do |directory|
          directory = File.realpath(directory)
          shared = File.join(directory, 'shared')
          Dir.mkdir(shared)
          File.chmod(0o777, shared)
          kusto = described_class.new(options.merge('path' => "#{directory}/%{type}/%{+YYYY}", 'recovery' => false))
          kusto.register

          kusto.multi_receive_encoded([[LogStash::Event.new('type' => 'shared'), "{\"id\":1}\n"]])
          kusto.multi_receive_encoded([[LogStash::Event.new('type' => 'private'), "{\"id\":2}\n"]])
          kusto.close

          expect(Dir.children(shared)).to be_empty
          expect(File.read(File.join(directory, '_filepath_failures'))).to eq("{\"id\":1}\n")
          expect(Dir.children(File.join(directory, 'private')).length).to eq(1)
        end
      end

      it 'does not follow a pre-planted symlink at a queued output file' do
        Dir.mktmpdir('kusto-queued-writer') do |directory|
          Dir.mktmpdir('kusto-queued-outside') do |outside|
            directory = File.realpath(directory)
            outside_file = File.join(outside, 'secret')
            File.write(outside_file, "secret\n")
            File.symlink(outside_file, File.join(directory, 'events.mydatabase.mytable'))
            kusto = described_class.new(options.merge('path' => "#{directory}/%{type}", 'recovery' => false))
            kusto.register

            kusto.multi_receive_encoded([[LogStash::Event.new('type' => 'events'), "{\"id\":1}\n"]])
            kusto.close

            expect(File.read(outside_file)).to eq("secret\n")
            expect(File.read(File.join(directory, '_filepath_failures'))).to eq("{\"id\":1}\n")
          end
        end
      end

      it 'writes events to the failure file when a directory exists at the output path' do
        Dir.mktmpdir('kusto-queued-writer') do |directory|
          directory = File.realpath(directory)
          Dir.mkdir(File.join(directory, 'events.mydatabase.mytable'), 0o700)
          kusto = described_class.new(options.merge('path' => "#{directory}/%{type}", 'recovery' => false))
          kusto.register

          kusto.multi_receive_encoded([[LogStash::Event.new('type' => 'events'), "{\"id\":1}\n"]])
          kusto.close

          expect(File.read(File.join(directory, '_filepath_failures'))).to eq("{\"id\":1}\n")
        end
      end

      it 'propagates other errors when opening a queued output file' do
        Dir.mktmpdir('kusto-queued-writer') do |directory|
          directory = File.realpath(directory)
          kusto = described_class.new(options.merge('path' => "#{directory}/%{type}", 'recovery' => false))
          kusto.register
          path = File.join(directory, 'events.mydatabase.mytable')
          allow(File).to receive(:new).and_call_original
          allow(File).to receive(:new).with(path, any_args).and_raise(Errno::ENOSPC)

          expect do
            kusto.multi_receive_encoded([[LogStash::Event.new('type' => 'events'), "{\"id\":1}\n"]])
          end.to raise_error(Errno::ENOSPC)
          expect(File.exist?(File.join(directory, '_filepath_failures'))).to be(false)
          kusto.close
        end
      end

      it 'drops events when the failure file is a symlink' do
        Dir.mktmpdir('kusto-queued-writer') do |directory|
          Dir.mktmpdir('kusto-queued-outside') do |outside|
            directory = File.realpath(directory)
            outside_file = File.join(outside, 'secret')
            File.write(outside_file, "secret\n")
            File.symlink(outside_file, File.join(directory, 'events.mydatabase.mytable'))
            File.symlink(outside_file, File.join(directory, '_filepath_failures'))
            kusto = described_class.new(options.merge('path' => "#{directory}/%{type}", 'recovery' => false))
            kusto.register
            logger = kusto.instance_variable_get(:@logger)
            allow(logger).to receive(:error)

            kusto.multi_receive_encoded([[LogStash::Event.new('type' => 'events'), "{\"id\":1}\n"]])
            kusto.close

            expect(File.read(outside_file)).to eq("secret\n")
            expect(logger).to have_received(:error)
              .with('Dropping events because the failure file cannot be opened safely.', anything)
          end
        end
      end

      it 'uses the canonical spool root after verifying a trusted symlink' do
        Dir.mktmpdir('kusto-queued-canonical') do |directory|
          directory = File.realpath(directory)
          target = File.join(directory, 'target')
          Dir.mkdir(target, 0o700)
          File.symlink(target, File.join(directory, 'link'))
          kusto = described_class.new(options.merge('path' => "#{directory}/link/%{+YYYY}"))

          kusto.register

          expect(LogStash::Outputs::Kusto::Ingestor).to have_received(:new).with(*Array.new(21, anything), target)
          expect(kusto.instance_variable_get(:@path)).to start_with("#{target}/")
          kusto.close
        end
      end

      it 'refuses a symlink owned by another user in a root-owned sticky parent' do
        Dir.mktmpdir('kusto-queued-sticky') do |directory|
          directory = File.realpath(directory)
          File.chmod(0o1777, directory)
          target = File.join(directory, 'target')
          Dir.mkdir(target, 0o700)
          link = File.join(directory, 'link')
          File.symlink(target, link)
          root_owned_sticky = double('stat', directory?: true, symlink?: false, uid: 0, mode: File.lstat(directory).mode)
          foreign_link = double('stat', directory?: false, symlink?: true, uid: Process.euid + 1, mode: 0o120777)
          allow(File).to receive(:lstat).and_call_original
          allow(File).to receive(:lstat).with(directory).and_return(root_owned_sticky)
          allow(File).to receive(:lstat).with(link).and_return(foreign_link)
          kusto = described_class.new(options.merge('path' => "#{link}/%{+YYYY}"))

          expect { kusto.register }.to raise_error(
            LogStash::ConfigurationError, /not trusted: #{Regexp.escape(link)} is a symbolic link owned by uid/
          )
        end
      end

      it 'validates the physical chain when a symlink target contains ..' do
        Dir.mktmpdir('kusto-queued-dotdot') do |outer|
          outer = File.realpath(outer)
          directory = File.join(outer, 'd')
          Dir.mkdir(directory, 0o700)
          Dir.mkdir(File.join(outer, 'evil'), 0o700)
          Dir.mkdir(File.join(directory, 'evil'))
          File.chmod(0o777, File.join(directory, 'evil'))
          FileUtils.mkdir_p(File.join(directory, 'deep', 'inner'), mode: 0o700)
          File.symlink(File.join(directory, 'deep', 'inner'), File.join(directory, 'l1'))
          # Physically l1/../.. is directory, so l2 points at directory/evil; lexically it would be outer/evil.
          File.symlink('l1/../../evil', File.join(directory, 'l2'))
          kusto = described_class.new(options.merge('path' => "#{directory}/l2/spool/%{+YYYY}"))

          expect { kusto.register }.to raise_error(
            LogStash::ConfigurationError,
            /not trusted: #{Regexp.escape(File.join(directory, 'evil'))} is writable by group or other users/
          )
        end
      end

      it 'refuses to start with a world-writable spool root' do
        Dir.mktmpdir('kusto-queued-unsafe') do |directory|
          directory = File.realpath(directory)
          File.chmod(0o777, directory)
          File.write(File.join(directory, '2024.mydatabase.mytable'), "{\"id\":1}\n")
          kusto = described_class.new(options.merge('path' => "#{directory}/%{+YYYY}"))

          expect { kusto.register }.to raise_error(
            LogStash::ConfigurationError, /not trusted: #{Regexp.escape(directory)} is writable by group or other users/
          )
          expect(ingestor).not_to have_received(:upload_async)
        end
      end

      it 'accepts a root-owned sticky ancestor and creates a private spool root' do
        Dir.mktmpdir('kusto-queued-sticky') do |directory|
          directory = File.realpath(directory)
          File.chmod(0o1777, directory)
          sticky = File.lstat(directory)
          root_owned_sticky = double('stat', directory?: true, symlink?: false, uid: 0, mode: sticky.mode)
          allow(File).to receive(:lstat).and_call_original
          allow(File).to receive(:lstat).with(directory).and_return(root_owned_sticky)
          spool = File.join(directory, 'spool')
          kusto = described_class.new(options.merge('path' => "#{spool}/%{+YYYY}"))

          kusto.register
          kusto.send(:queued_writer, File.join(spool, '2024', 'events.mydatabase.mytable'))
          kusto.send(:kusto_send_file, File.join(spool, '2024', 'events.mydatabase.mytable'))

          expect(File.stat(File.join(spool, '2024')).mode & 0o777).to eq(0o750)
          expect(ingestor).to have_received(:upload_async)
          kusto.close
        end
      end

      it 'refuses a sticky ancestor that is not owned by root' do
        Dir.mktmpdir('kusto-queued-sticky') do |directory|
          directory = File.realpath(directory)
          File.chmod(0o1777, directory)
          spool = File.join(directory, 'spool')
          Dir.mkdir(spool, 0o700)
          # Pin a non-root owner so the example also holds when the specs run as root.
          owner = Process.euid.zero? ? 1 : Process.euid
          non_root_sticky = double('stat', directory?: true, symlink?: false, uid: owner, mode: File.lstat(directory).mode)
          allow(File).to receive(:lstat).and_call_original
          allow(File).to receive(:lstat).with(directory).and_return(non_root_sticky)
          kusto = described_class.new(options.merge('path' => "#{spool}/%{+YYYY}"))

          expect { kusto.register }.to raise_error(
            LogStash::ConfigurationError, /not trusted: #{Regexp.escape(directory)} is (writable|owned by uid)/
          )
        end
      end

      it 'drops group and world write bits from file_mode for new queued files' do
        Dir.mktmpdir('kusto-queued-writer') do |directory|
          directory = File.realpath(directory)
          kusto = described_class.new(options.merge('path' => "#{directory}/%{type}", 'recovery' => false,
                                                    'file_mode' => 0o666))
          kusto.register
          previous_umask = File.umask(0)
          begin
            kusto.multi_receive_encoded([[LogStash::Event.new('type' => 'events'), "{\"id\":1}\n"]])
          ensure
            File.umask(previous_umask)
          end
          kusto.close

          expect(File.stat(File.join(directory, 'events.mydatabase.mytable')).mode & 0o022).to eq(0)
        end
      end

      it 'writes events to the failure file when an existing output file is group-writable' do
        Dir.mktmpdir('kusto-queued-writer') do |directory|
          directory = File.realpath(directory)
          path = File.join(directory, 'events.mydatabase.mytable')
          File.write(path, '')
          File.chmod(0o664, path)
          kusto = described_class.new(options.merge('path' => "#{directory}/%{type}", 'recovery' => false))
          kusto.register

          kusto.multi_receive_encoded([[LogStash::Event.new('type' => 'events'), "{\"id\":1}\n"]])
          kusto.close

          expect(File.read(path)).to eq('')
          expect(File.read(File.join(directory, '_filepath_failures'))).to eq("{\"id\":1}\n")
        end
      end

      it 'writes events to the failure file when a foreign-owned output file cannot be opened' do
        Dir.mktmpdir('kusto-queued-writer') do |directory|
          directory = File.realpath(directory)
          path = File.join(directory, 'events.mydatabase.mytable')
          kusto = described_class.new(options.merge('path' => "#{directory}/%{type}", 'recovery' => false))
          kusto.register
          foreign = double('stat', file?: true, nlink: 1, uid: Process.euid + 1, mode: 0o100644)
          allow(File).to receive(:new).and_call_original
          allow(File).to receive(:new).with(path, any_args).and_raise(Errno::EACCES)
          allow(File).to receive(:lstat).and_call_original
          allow(File).to receive(:lstat).with(path).and_return(foreign)

          kusto.multi_receive_encoded([[LogStash::Event.new('type' => 'events'), "{\"id\":1}\n"]])
          kusto.close

          expect(File.read(File.join(directory, '_filepath_failures'))).to eq("{\"id\":1}\n")
        end
      end

      it 'drops events when the failure file is in an untrusted subdirectory' do
        Dir.mktmpdir('kusto-queued-writer') do |directory|
          Dir.mktmpdir('kusto-queued-outside') do |outside|
            directory = File.realpath(directory)
            File.symlink(outside, File.join(directory, 'failures'))
            File.symlink(File.join(outside, 'x'), File.join(directory, 'events.mydatabase.mytable'))
            kusto = described_class.new(options.merge('path' => "#{directory}/%{type}", 'recovery' => false,
                                                      'filename_failure' => 'failures/events'))
            kusto.register
            logger = kusto.instance_variable_get(:@logger)
            allow(logger).to receive(:error)

            kusto.multi_receive_encoded([[LogStash::Event.new('type' => 'events'), "{\"id\":1}\n"]])
            kusto.close

            expect(Dir.children(outside)).to be_empty
            expect(logger).to have_received(:error)
              .with('Dropping events because the failure file cannot be opened safely.', anything)
          end
        end
      end

      it 'revalidates the directory of a cached output file before recreating it' do
        Dir.mktmpdir('kusto-queued-writer') do |directory|
          directory = File.realpath(directory)
          kusto = described_class.new(options.merge('path' => "#{directory}/%{type}/events", 'recovery' => false))
          kusto.register
          kusto.multi_receive_encoded([[LogStash::Event.new('type' => 'shared'), "{\"id\":1}\n"]])
          shared = File.join(directory, 'shared')
          File.delete(File.join(shared, 'events.mydatabase.mytable'))
          File.chmod(0o777, shared)

          kusto.multi_receive_encoded([[LogStash::Event.new('type' => 'shared'), "{\"id\":2}\n"]])
          kusto.close

          expect(Dir.children(shared)).to be_empty
          expect(File.read(File.join(directory, '_filepath_failures'))).to eq("{\"id\":2}\n")
        end
      end

      it 'refuses a trusted symlink inside a directory that other users can write to' do
        Dir.mktmpdir('kusto-queued-link-parent') do |directory|
          directory = File.realpath(directory)
          target = File.join(directory, 'target')
          Dir.mkdir(target, 0o700)
          shared = File.join(directory, 'shared')
          Dir.mkdir(shared)
          File.chmod(0o777, shared)
          File.symlink(target, File.join(shared, 'link'))
          kusto = described_class.new(options.merge('path' => "#{shared}/link/%{+YYYY}"))

          expect { kusto.register }.to raise_error(
            LogStash::ConfigurationError, /not trusted: #{Regexp.escape(shared)} is writable by group or other users/
          )
        end
      end

      it 'refuses a spool root that resolves to the filesystem root' do
        Dir.mktmpdir('kusto-queued-root') do |directory|
          directory = File.realpath(directory)
          File.symlink('/', File.join(directory, 'link'))
          kusto = described_class.new(options.merge('path' => "#{directory}/link/%{+YYYY}"))

          expect { kusto.register }.to raise_error(LogStash::ConfigurationError, %r{not trusted: / is the filesystem root})
        end
      end

      it 'writes events to the failure file when a cached output file becomes group-writable' do
        Dir.mktmpdir('kusto-queued-writer') do |directory|
          directory = File.realpath(directory)
          path = File.join(directory, 'events.mydatabase.mytable')
          kusto = described_class.new(options.merge('path' => "#{directory}/%{type}", 'recovery' => false))
          kusto.register
          kusto.multi_receive_encoded([[LogStash::Event.new('type' => 'events'), "{\"id\":1}\n"]])
          File.chmod(0o666, path)

          kusto.multi_receive_encoded([[LogStash::Event.new('type' => 'events'), "{\"id\":2}\n"]])
          kusto.close

          expect(File.read(path)).to eq("{\"id\":1}\n")
          expect(File.read(File.join(directory, '_filepath_failures'))).to eq("{\"id\":2}\n")
        end
      end

      context 'when the Windows spool cannot be verified' do
        it 'refuses to start on Windows unless allow_unverified_spool is set' do
          Dir.mktmpdir('kusto-queued-windows') do |directory|
            allow(Gem).to receive(:win_platform?).and_return(true)
            kusto = described_class.new(options.merge('path' => "#{File.realpath(directory)}/%{+YYYY}"))

            expect { kusto.register }.to raise_error(LogStash::ConfigurationError, /allow_unverified_spool => true/)
            expect(LogStash::Outputs::Kusto::Ingestor).not_to have_received(:new)
          end
        end

        it 'starts with a warning on Windows when allow_unverified_spool is set' do
          Dir.mktmpdir('kusto-queued-windows') do |directory|
            allow(Gem).to receive(:win_platform?).and_return(true)
            kusto = described_class.new(options.merge('path' => "#{File.realpath(directory)}/%{+YYYY}",
                                                      'allow_unverified_spool' => true))
            logger = kusto.instance_variable_get(:@logger)
            allow(logger).to receive(:warn)

            kusto.register

            expect(logger).to have_received(:warn).with(/not performed on Windows/, anything)
            kusto.close
          end
        end

        it 'ignores allow_unverified_spool on other platforms' do
          Dir.mktmpdir('kusto-queued-windows') do |directory|
            directory = File.realpath(directory)
            File.chmod(0o777, directory)
            allow(Gem).to receive(:win_platform?).and_return(false)
            kusto = described_class.new(options.merge('path' => "#{directory}/%{+YYYY}", 'allow_unverified_spool' => true))

            expect { kusto.register }.to raise_error(LogStash::ConfigurationError, /is writable by group or other users/)
          end
        end
      end

      it 'does not create directories through an untrusted path when registration fails' do
        Dir.mktmpdir('kusto-queued-create') do |directory|
          Dir.mktmpdir('kusto-queued-outside') do |outside|
            directory = File.realpath(directory)
            shared = File.join(directory, 'shared')
            Dir.mkdir(shared)
            File.chmod(0o777, shared)
            File.symlink(File.realpath(outside), File.join(shared, 'link'))
            kusto = described_class.new(options.merge('path' => "#{shared}/link/new/spool/%{+YYYY}"))

            expect { kusto.register }.to raise_error(LogStash::ConfigurationError, /is writable by group or other users/)
            expect(Dir.children(outside)).to be_empty
          end
        end
      end

      it 'warns when events go to a deleted, still-open file because create_if_deleted is false' do
        Dir.mktmpdir('kusto-queued-writer') do |directory|
          directory = File.realpath(directory)
          kusto = described_class.new(options.merge('path' => "#{directory}/%{type}", 'recovery' => false,
                                                    'create_if_deleted' => false))
          kusto.register
          logger = kusto.instance_variable_get(:@logger)
          allow(logger).to receive(:warn)
          kusto.multi_receive_encoded([[LogStash::Event.new('type' => 'events'), "{\"id\":1}\n"]])
          File.delete(File.join(directory, '_filepath_failures'))

          kusto.multi_receive_encoded([[LogStash::Event.new('type' => 'events'), "{\"id\":2}\n"]])
          kusto.close

          expect(logger).to have_received(:warn).with(/deleted file because create_if_deleted is false/, anything).once
        end
      end

      it 'does not follow a symlink planted at a removed spool root' do
        Dir.mktmpdir('kusto-queued-writer') do |directory|
          Dir.mktmpdir('kusto-queued-outside') do |outside|
            directory = File.realpath(directory)
            root = File.join(directory, 'spool')
            kusto = described_class.new(options.merge('path' => "#{root}/%{type}/events", 'recovery' => false))
            kusto.register
            logger = kusto.instance_variable_get(:@logger)
            allow(logger).to receive(:error)
            Dir.rmdir(root)
            File.symlink(outside, root)
            # The root is missing when first checked and the symlink appears before it is used.
            lookups = 0
            allow(File).to receive(:lstat).and_call_original
            allow(File).to receive(:lstat).with(root).and_wrap_original do |original, *args|
              (lookups += 1) == 1 ? raise(Errno::ENOENT) : original.call(*args)
            end

            kusto.multi_receive_encoded([[LogStash::Event.new('type' => 'a'), "{\"id\":1}\n"]])
            kusto.close

            expect(Dir.children(outside)).to be_empty
            expect(logger).to have_received(:error)
              .with('Dropping events because the failure file cannot be opened safely.', anything)
          end
        end
      end

      it 'keeps symlink checks below the spool root on Windows' do
        Dir.mktmpdir('kusto-queued-windows') do |directory|
          Dir.mktmpdir('kusto-queued-outside') do |outside|
            directory = File.realpath(directory)
            File.symlink(outside, File.join(directory, 'linked'))
            allow(Gem).to receive(:win_platform?).and_return(true)
            kusto = described_class.new(options.merge('path' => "#{directory}/%{type}/events", 'recovery' => false,
                                                      'allow_unverified_spool' => true))
            kusto.register

            kusto.multi_receive_encoded([[LogStash::Event.new('type' => 'linked'), "{\"id\":1}\n"]])
            kusto.close

            expect(Dir.children(outside)).to be_empty
            expect(File.read(File.join(directory, '_filepath_failures'))).to eq("{\"id\":1}\n")
          end
        end
      end

      it 'does not recreate a removed spool root when its parent has become untrusted' do
        Dir.mktmpdir('kusto-queued-writer') do |directory|
          directory = File.realpath(directory)
          parent = File.join(directory, 'parent')
          Dir.mkdir(parent, 0o700)
          root = File.join(parent, 'spool')
          kusto = described_class.new(options.merge('path' => "#{root}/%{type}/events", 'recovery' => false))
          kusto.register
          logger = kusto.instance_variable_get(:@logger)
          allow(logger).to receive(:error)
          Dir.rmdir(root)
          File.chmod(0o777, parent)

          kusto.multi_receive_encoded([[LogStash::Event.new('type' => 'a'), "{\"id\":1}\n"]])
          kusto.close

          expect(File.exist?(root)).to be(false)
          expect(logger).to have_received(:error)
            .with('Dropping events because the failure file cannot be opened safely.', anything)
        end
      end

      it 'refuses writes when the parent of an existing spool root becomes untrusted' do
        Dir.mktmpdir('kusto-queued-writer') do |directory|
          directory = File.realpath(directory)
          parent = File.join(directory, 'parent')
          Dir.mkdir(parent, 0o700)
          root = File.join(parent, 'spool')
          kusto = described_class.new(options.merge('path' => "#{root}/%{type}/events", 'recovery' => false))
          kusto.register
          logger = kusto.instance_variable_get(:@logger)
          allow(logger).to receive(:error)
          File.chmod(0o777, parent)

          kusto.multi_receive_encoded([[LogStash::Event.new('type' => 'a'), "{\"id\":1}\n"]])
          kusto.close

          expect(Dir.children(root)).to be_empty
          expect(logger).to have_received(:error)
            .with('Dropping events because the failure file cannot be opened safely.', anything)
        end
      end

      it 'checks every backslash-separated component on Windows' do
        Dir.mktmpdir('kusto-queued-windows') do |directory|
          Dir.mktmpdir('kusto-queued-outside') do |outside|
            directory = File.realpath(directory)
            File.symlink(outside, File.join(directory, 'linked'))
            allow(Gem).to receive(:win_platform?).and_return(true)
            kusto = described_class.new(options.merge('path' => "#{directory}/%{type}/events", 'recovery' => false,
                                                      'allow_unverified_spool' => true))
            kusto.register

            kusto.multi_receive_encoded([
              [LogStash::Event.new('type' => 'linked\\sub'), "{\"id\":1}\n"],
              [LogStash::Event.new('type' => 'a\\..\\b'), "{\"id\":2}\n"]
            ])
            kusto.close

            expect(Dir.children(outside)).to be_empty
            expect(Dir.children(directory)).to contain_exactly('linked', '_filepath_failures')
            expect(File.read(File.join(directory, '_filepath_failures')).lines)
              .to contain_exactly("{\"id\":1}\n", "{\"id\":2}\n")
          end
        end
      end

      it 'uses the canonical root reached by the verified traversal' do
        Dir.mktmpdir('kusto-queued-canonical') do |directory|
          directory = File.realpath(directory)
          target = File.join(directory, 'target')
          Dir.mkdir(target, 0o700)
          File.symlink(target, File.join(directory, 'link'))
          allow(File).to receive(:realpath).and_call_original
          allow(File).to receive(:realpath).with(File.join(directory, 'link')).and_return(File.join(directory, 'elsewhere'))
          kusto = described_class.new(options.merge('path' => "#{directory}/link/%{+YYYY}"))

          kusto.register

          expect(kusto.instance_variable_get(:@path)).to start_with("#{target}/")
          kusto.close
        end
      end
    end

    it 'rejects a non-positive streaming request size' do
      kusto = described_class.new(options.merge(
        'ingestion_mode' => 'streaming',
        'streaming_max_request_bytes' => 0
      ))

      expect { kusto.register }.to raise_error(LogStash::ConfigurationError, /streaming_max_request_bytes/)
    end

    {
      'streaming_max_retry_attempts' => -1,
      'streaming_retry_backoff_seconds' => 0,
      'streaming_concurrent_requests' => 0
    }.each do |setting, value|
      it "rejects invalid #{setting}" do
        kusto = described_class.new(options.merge(
          'ingestion_mode' => 'streaming',
          setting => value
        ))

        expect { kusto.register }.to raise_error(LogStash::ConfigurationError, /#{setting}/)
      end
    end

  end

  describe '#multi_receive_encoded with streaming' do
    let(:streaming_temp_directory) { Dir.mktmpdir('kusto-streaming-spec') }
    let(:streaming_options) do
      options.reject { |key, _| key == 'path' }.merge(
        'ingestion_mode' => 'streaming',
        'streaming_max_request_bytes' => 10,
        'streaming_temp_directory' => streaming_temp_directory,
        'delete_temp_files' => false
      )
    end
    let(:ingestor) do
      instance_double(LogStash::Outputs::Kusto::Ingestor, upload_async: nil, stop: nil)
    end
    let(:kusto) { described_class.new(streaming_options) }

    before do
      @uploads = []
      @uploads_mutex = Mutex.new
      allow(ingestor).to receive(:upload_async) do |path, delete_on_success|
        @uploads_mutex.synchronize do
          @uploads << {
            path: path,
            payload: File.binread(path),
            delete_on_success: delete_on_success
          }
        end
      end
      allow(LogStash::Outputs::Kusto::Ingestor).to receive(:new).and_return(ingestor)
      kusto.register
    end

    after do
      kusto.close
      FileUtils.rm_rf(streaming_temp_directory)
    end

    it 'writes byte-bounded spool files and enqueues them in order' do
      events_and_encoded = [
        [LogStash::Event.new('id' => 1), "123456\n"],
        [LogStash::Event.new('id' => 2), "789\n"],
        [LogStash::Event.new('id' => 3), "abcde\n"]
      ]

      kusto.multi_receive_encoded(events_and_encoded)

      expect(@uploads.map { |upload| upload[:payload] })
        .to eq(["123456\n", "789\nabcde\n"])
      expect(@uploads).to all(include(delete_on_success: false))
      expect(@uploads.map { |upload| File.basename(File.dirname(upload[:path])) }.uniq.length).to eq(1)
      expect(File.basename(File.dirname(@uploads.first[:path]))).to match(/\Abatch-.*\.ready\z/)
      expect(Dir.glob(File.join(streaming_temp_directory, '.batch-*.tmp'))).to be_empty
      expect(File.stat(File.dirname(@uploads.first[:path])).mode & 0o777).to eq(0o700)
      expect(File.stat(@uploads.first[:path]).mode & 0o777).to eq(0o600)
    end

    it 'writes a single event larger than the threshold intact' do
      oversized = "#{'x' * 20}\n"

      kusto.multi_receive_encoded([[LogStash::Event.new('id' => 1), oversized]])

      expect(@uploads.map { |upload| upload[:payload] }).to eq([oversized])
    end

    it 'does not call Kusto for an empty Logstash batch' do
      kusto.multi_receive_encoded([])

      expect(@uploads).to be_empty
    end

    it 'uses encoded byte size when creating requests' do
      multibyte = "\u20ac\u20ac\n"

      kusto.multi_receive_encoded([
        [LogStash::Event.new('id' => 1), multibyte],
        [LogStash::Event.new('id' => 2), "1234\n"]
      ])

      expect(@uploads.map { |upload| upload[:payload].bytes })
        .to eq([multibyte.bytes, "1234\n".bytes])
    end

    it 'creates every spool file before starting ingestion' do
      events_and_encoded = [
        [LogStash::Event.new('id' => 1), "123456\n"],
        [LogStash::Event.new('id' => 2), "789\n"],
        [LogStash::Event.new('id' => 3), "abcde\n"]
      ]
      observed_file_count = nil
      allow(ingestor).to receive(:upload_async) do |path, _delete_on_success|
        observed_file_count ||= Dir.glob(
          File.join(streaming_temp_directory, 'batch-*.ready', '*.json')
        ).length
        @uploads << { path: path, payload: File.binread(path) }
      end

      kusto.multi_receive_encoded(events_and_encoded)

      expect(observed_file_count).to eq(2)
    end

    it 'cleans the entire uncommitted batch when a spool write fails' do
      allow(kusto).to receive(:write_streaming_file).and_call_original
      allow(kusto).to receive(:write_streaming_file).with(anything, ["abcde\n"])
        .and_raise(Errno::ENOSPC)

      expect do
        kusto.multi_receive_encoded([
          [LogStash::Event.new('id' => 1), "123456\n"],
          [LogStash::Event.new('id' => 2), "abcde\n"]
        ])
      end.to raise_error(Errno::ENOSPC)

      expect(@uploads).to be_empty
      expect(Dir.glob(File.join(streaming_temp_directory, '.batch-*.tmp'))).to be_empty
      expect(Dir.glob(File.join(streaming_temp_directory, 'batch-*.ready'))).to be_empty
    end

    it 'preserves a committed batch when a post-rename operation fails' do
      spool_directory = kusto.instance_variable_get(:@streaming_temp_directory)
      allow(kusto).to receive(:fsync_directory).and_call_original
      allow(kusto).to receive(:fsync_directory).with(spool_directory)
        .and_raise(Errno::EIO)

      expect do
        kusto.multi_receive_encoded([
          [LogStash::Event.new('id' => 1), "durable\n"]
        ])
      end.to raise_error(Errno::EIO)

      expect(@uploads).to be_empty
      expect(Dir.glob(File.join(streaming_temp_directory, '.batch-*.tmp'))).to be_empty
      committed_files = Dir.glob(
        File.join(streaming_temp_directory, 'batch-*.ready', 'stream-*.json')
      )
      expect(committed_files.length).to eq(1)
      expect(File.binread(committed_files.first)).to eq("durable\n")
    end

    it 'creates collision-free atomic batches from concurrent Logstash workers' do
      threads = 8.times.map do |index|
        Thread.new do
          kusto.multi_receive_encoded([
            [LogStash::Event.new('id' => index), "#{index}-payload\n"]
          ])
        end
      end
      threads.each(&:join)

      paths = @uploads.map { |upload| upload[:path] }
      expect(paths.uniq.length).to eq(8)
      expect(paths.map { |path| File.dirname(path) }.uniq.length).to eq(8)
      expect(Dir.glob(File.join(streaming_temp_directory, '.batch-*.tmp'))).to be_empty
    end
  end

end
