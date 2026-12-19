# encoding: utf-8

class LogStash::Outputs::Kusto
  # Installed on opted-in instances before recovery or worker startup.
  module DynamicRouting
    def multi_receive_encoded(events_and_encoded)
      receive_dynamic_encoded(events_and_encoded)
    end

    def close
      close_dynamic
    end

    private

    def event_path(event, reasons = nil)
      path = generate_filepath(event)
      dynamic_event_path(event, reasons, path, dynamic_path_rejection(path))
    end

    def inside_file_root?(log_path)
      inside_dynamic_file_root?(log_path)
    end

    def encoded_routing_literal(value)
      self.class.encode_routing_segment(value).freeze unless value_dynamic?(value)
    end

    def generate_filepath(event)
      prefix = event.sprintf(@path)
      database = @encoded_database_literal || self.class.encode_routing_segment(event.sprintf(@routing_database))
      table = @encoded_table_literal || self.class.encode_routing_segment(event.sprintf(@routing_table))
      mapping = @encoded_mapping_literal || encode_event_mapping(event)
      "#{prefix}#{@routing_owner_tag}#{ROUTING_MARKER}#{database}~#{table}~#{mapping}"
    end

    def encode_event_mapping(event)
      resolved_mapping = event.sprintf(@routing_mapping)
      # A present value can equal its template; only a missing/null field is absent.
      if resolved_mapping == @routing_mapping &&
         self.class.unresolved_optional_mapping?(@routing_mapping) &&
         event.get(@routing_mapping[2...-1]).nil?
        resolved_mapping = ''
      end
      self.class.encode_routing_segment(resolved_mapping)
    end

    def deleted?(path)
      path = @files[path].path if cached?(path)
      !File.exist?(path)
    end

    def open(path)
      if cached?(path) && (@files[path].closed? || deleted?(path))
        # Do not leak an externally deleted descriptor or reuse a closed one.
        @files[path].close unless @files[path].closed?
        @files.delete(path)
      end
      return @files[path] if !deleted?(path) && cached?(path)

      if deleted?(path)
        if @create_if_deleted
          @logger.debug('Required file does not exist, creating it.', path: path)
          @files.delete(path)
        else
          return @files[path] if cached?(path)
        end
      end

      @logger.info('Opening file', path: path)

      dir = File.dirname(path)
      if !Dir.exist?(dir)
        @logger.info('Creating directory', directory: dir)
        if @dir_mode != -1
          FileUtils.mkdir_p(dir, mode: @dir_mode)
        else
          FileUtils.mkdir_p(dir)
        end
      end

      @files[path] = open_dynamic_file(path)
    end

    def close_stale_files
      with_queued_handoff { |retired| close_stale_files_locked(retired) unless @closing }
    end
  end

  class DynamicIOWriter < ::IOWriter
    attr_reader :path

    def initialize(io, path)
      super(io)
      @path = path
    end
  end
end