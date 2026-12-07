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
      dynamic_event_path(event, reasons)
    end

    def inside_file_root?(log_path)
      inside_dynamic_file_root?(log_path)
    end

    def generate_filepath(event)
      # Resolve the user path (for time-based rotation) and each routing target
      # separately, then percent-encode each target so the file name is safe and
      # the marker decodes unambiguously. Normalize an absent optional mapping
      # BEFORE grouping, cap accounting and filename-budget validation. Other
      # unresolved/invalid values survive for classify_routing_target to reject.
      prefix = event.sprintf(@path)
      database = self.class.encode_routing_segment(event.sprintf(@routing_database))
      table = self.class.encode_routing_segment(event.sprintf(@routing_table))
      resolved_mapping = @routing_mapping.nil? ? '' : event.sprintf(@routing_mapping)
      # A present value can equal its template; only a missing/null field is absent.
      if resolved_mapping == @routing_mapping &&
         self.class.unresolved_optional_mapping?(@routing_mapping) &&
         event.get(@routing_mapping[2...-1]).nil?
        resolved_mapping = ''
      end
      mapping = self.class.encode_routing_segment(resolved_mapping)
      # @routing_owner_tag (before the marker) stamps the file as ours for recovery;
      # the marker and its encoded segments stay contiguous so decoding is unchanged.
      "#{prefix}#{@routing_owner_tag}#{ROUTING_MARKER}#{database}~#{table}~#{mapping}"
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