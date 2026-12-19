# encoding: utf-8

require 'logstash/outputs/base'
require 'logstash/namespace'
require 'logstash/errors'
require 'digest'

require 'logstash/outputs/kusto/ingestor'
require 'logstash/outputs/kusto/interval'
require 'logstash/outputs/kusto/streaming_chunker'

##
# This plugin sends messages to Azure Kusto in batches.
#
class LogStash::Outputs::Kusto < LogStash::Outputs::Base
  config_name 'kusto'
  concurrency :shared

  # Possessive matching avoids backtracking within a field reference.
  FIELD_REF = /%\{[^}]++\}/

  # Marker appended to the temp file name (after the user-provided path) to
  # carry the per-event routing target when dynamic routing is active. Each of
  # the three target segments (database, table, mapping) is percent-encoded
  # (see encode_routing_segment), so neither the marker nor the `~` separators
  # can ever appear inside a segment and decoding is always unambiguous.
  ROUTING_MARKER = '.kusto~'

  # Recovery owner tag, placed before ROUTING_MARKER to keep routing segments
  # contiguous. Its stable configuration identity is defined by routing_owner_id.
  ROUTING_OWNER_MARKER = '.kustoid-'

  # Encode uppercase too: ADX table/mapping names are case-sensitive, whereas
  # local filesystems may not be. For example, Orders -> %4Frders, orders -> orders.
  # The remaining literal characters and canonical escapes stay distinct even
  # when filenames are compared case-insensitively.
  ROUTING_SEGMENT_UNSAFE = /[^a-z0-9_-]/n

  # Legacy writers left uppercase ASCII literal; dots were always encoded.
  ROUTING_ENCODED_SEGMENT_PATTERN = /\A(?:[A-Za-z0-9_-]|%[0-9A-Fa-f]{2})*\z/n

  # Each newly opened dynamic writer gets an exclusive physical generation.
  # The deterministic route remains the cache key, never an upload pathname.
  ROUTING_GENERATION_MARKER = '.part-'
  ROUTING_GENERATION_BYTES = ROUTING_GENERATION_MARKER.bytesize + 32

  # Acceptable resolved database / table / mapping value (after decoding). This
  # follows Azure Data Explorer entity-naming: letters and digits (including
  # non-ASCII), spaces, dots, dashes and underscores. Values outside this set
  # (e.g. containing path separators) are treated as unroutable.
  ROUTING_VALUE_PATTERN = /\A[[:alnum:] ._-]+\z/

  # Human-readable description of ROUTING_VALUE_PATTERN for user-facing messages.
  ROUTING_VALUE_DESCRIPTION = 'letters, digits, spaces, dots, dashes and underscores'

  # Maximum length (in characters) of a resolved database / table / mapping
  # value. Azure Data Explorer entity names are limited to 1-1024 characters, so
  # an overlong value is rejected up front (at register time for static literals,
  # or as unroutable at decode time) instead of failing later on the ADX side.
  ROUTING_VALUE_MAX_LENGTH = 1024

  # Conservative basename byte budget for common filesystems. Includes the
  # generation token added on open. Storage errors on filesystems with stricter
  # limits still propagate; they must not acknowledge unwritten events.
  ROUTING_ENCODED_BASENAME_MAX_BYTES = 255

  # Percent-encodes a resolved routing value so it can be embedded as one segment
  # of the routing marker in a temp file name. Operates on bytes, so any value
  # (including non-ASCII and otherwise unsafe characters) round-trips exactly
  # through decode_routing_segment.
  def self.encode_routing_segment(value)
    return '' if value.nil?
    value.to_s.b.gsub(ROUTING_SEGMENT_UNSAFE) { |byte| format('%%%02X', byte.ord) }
  end

  # Reverses encode_routing_segment. Each `%XX` is decoded back to the raw byte
  # it represents (reconstructing the original byte sequence), then the result is
  # interpreted as UTF-8. Returns the decoded UTF-8 string, or nil if the bytes
  # do not form valid UTF-8 (a corrupt or foreign file name).
  def self.decode_routing_segment(value)
    return '' if value.nil? || value.empty?
    decoded = value.to_s.b.gsub(/%([0-9A-Fa-f]{2})/n) { [Regexp.last_match(1).hex].pack('C') }
    decoded.force_encoding('UTF-8')
    decoded.valid_encoding? ? decoded : nil
  end

  # Recognize exact references in configured templates and legacy filenames.
  # Interpret the same UTF-8 bytes as the decoder, without mutating the input.
  # Invalid or overlong references must remain visible to routing validation.
  def self.unresolved_optional_mapping?(value)
    utf8 = value.dup.force_encoding('UTF-8')
    utf8.valid_encoding? && utf8.length <= ROUTING_VALUE_MAX_LENGTH &&
      utf8.match?(/\A%\{[^}]++\}\z/)
  end

  # Shared writer/ingestor decoder. Returns { database:, table:, mapping: } or
  # nil for an invalid target. Empty mappings and legacy exact unresolved
  # references mean no mapping; malformed nonempty mappings invalidate the route.
  def self.decode_routing_target(path)
    target, _reason, _category = classify_routing_target(path, allow_legacy_mapping: true)
    target
  end

  # Returns [target, nil, nil] or [nil, reason, category]. The writer uses the
  # reason for DLQ entries and the stable category for per-batch warnings; the
  # ingestor's decoder also accepts unresolved mapping suffixes in legacy files.
  def self.classify_routing_target(path, allow_legacy_mapping: false)
    return [nil, 'generated file name carried no routing marker', 'no routing marker'] if path.nil?

    path = File.basename(path)
    marker_index = path.rindex(ROUTING_MARKER)
    return [nil, 'generated file name carried no routing marker', 'no routing marker'] if marker_index.nil?

    encoded = path[(marker_index + ROUTING_MARKER.length)..-1]
    segments = encoded.split('~', -1)
    unless segments.length == 3
      return [nil, 'routing suffix must contain database, table and an explicit mapping segment',
              'invalid routing suffix']
    end
    database_enc, table_enc, mapping_enc = segments
    # Preserve the legacy exact-reference mapping form, but never backup tails
    # or incomplete percent escapes. New writers always encode every segment.
    valid_mapping = mapping_enc.b.match?(ROUTING_ENCODED_SEGMENT_PATTERN) ||
                    (allow_legacy_mapping && unresolved_optional_mapping?(mapping_enc))
    unless database_enc.b.match?(ROUTING_ENCODED_SEGMENT_PATTERN) &&
           table_enc.b.match?(ROUTING_ENCODED_SEGMENT_PATTERN) && valid_mapping
      return [nil, 'routing suffix contains an invalid encoded segment', 'invalid routing suffix']
    end

    database = decode_routing_segment(database_enc)
    if unresolved_or_invalid_routing_value?(database)
      return [nil, "database field is missing, unresolved, or invalid (allowed: #{ROUTING_VALUE_DESCRIPTION}; " \
                   "1-#{ROUTING_VALUE_MAX_LENGTH} characters)", 'missing or invalid database']
    end

    table = decode_routing_segment(table_enc)
    if unresolved_or_invalid_routing_value?(table)
      return [nil, "table field is missing, unresolved, or invalid (allowed: #{ROUTING_VALUE_DESCRIPTION}; " \
                   "1-#{ROUTING_VALUE_MAX_LENGTH} characters)", 'missing or invalid table']
    end

    mapping = decode_routing_segment(mapping_enc)
    if mapping.nil?
      return [nil, 'json_mapping contains invalid UTF-8', 'invalid json_mapping']
    elsif mapping.empty?
      # Absent mapping -> route without a mapping.
      mapping = nil
    elsif mapping.length > ROUTING_VALUE_MAX_LENGTH || mapping.strip.empty?
      return [nil, 'json_mapping is blank or too long', 'invalid json_mapping']
    elsif mapping =~ FIELD_REF
      # New writes normalize absent fields before encoding. Only persisted
      # legacy files may use an exact reference to represent no mapping.
      if unresolved_optional_mapping?(mapping)
        unless allow_legacy_mapping
          return [nil, 'json_mapping contains an unresolved field reference', 'invalid json_mapping']
        end
        mapping = nil
      else
        return [nil, 'json_mapping resolved to a composite value that still contains an unresolved field reference',
                'invalid json_mapping']
      end
    elsif mapping !~ ROUTING_VALUE_PATTERN
      return [nil, "json_mapping is invalid or too long (allowed: #{ROUTING_VALUE_DESCRIPTION}; " \
                   "1-#{ROUTING_VALUE_MAX_LENGTH} characters)", 'invalid json_mapping']
    end

    [{ database: database, table: table, mapping: mapping }, nil, nil]
  end

  # True when a decoded database/table value is missing, empty, an unresolved
  # field reference (the event lacked the field), longer than
  # ROUTING_VALUE_MAX_LENGTH, or outside ROUTING_VALUE_PATTERN.
  def self.unresolved_or_invalid_routing_value?(value)
    return true if value.nil? || value.strip.empty?
    return true if value.length > ROUTING_VALUE_MAX_LENGTH
    return true if value =~ FIELD_REF
    value !~ ROUTING_VALUE_PATTERN
  end

  attr_reader :failure_path

  # The path to the file to write. Event fields can be used here,
  # like `/var/log/logstash/%{host}/%{application}`
  # One may also utilize the path option for date-based log
  # rotation via the joda time format. This will use the event
  # timestamp.
  # E.g.: `path => "./test-%{+YYYY-MM-dd}.txt"` to create
  # `./test-2013-05-29.txt`
  #
  # If you use an absolute path you cannot start with a dynamic string.
  # E.g: `/%{myfield}/`, `/test-%{myfield}/` are not valid paths
  config :path, validate: :string, required: false

  # Queued-mode flush cadence in seconds; 0 flushes after each file's writes
  # within a received batch. Buffered writes may be lost on abrupt failure.
  config :flush_interval, validate: :number, default: 2

  # Static queued fallback file under the path root. Dynamic routing uses the
  # DLQ/drop policy instead of this file.
  config :filename_failure, validate: :string, default: '_filepath_failures'

  # If the configured file is deleted, but an event is handled by the plugin,
  # the plugin will recreate the file. Default => true
  config :create_if_deleted, validate: :boolean, default: true

  # Dir access mode to use. Note that due to the bug in jruby system umask
  # is ignored on linux: https://github.com/jruby/jruby/issues/3426
  # Setting it to -1 uses default OS value.
  # Example: `"dir_mode" => 0750`
  config :dir_mode, validate: :number, default: -1

  # File access mode to use. Note that due to the bug in jruby system umask
  # is ignored on linux: https://github.com/jruby/jruby/issues/3426
  # Setting it to -1 uses default OS value.
  # Example: `"file_mode" => 0640`
  config :file_mode, validate: :number, default: -1

  # Minimum seconds between queued stale-file checks. A check closes inactive
  # writers and marks the rest inactive; writes reactivate them.
  config :stale_cleanup_interval, validate: :number, default: 10
  # 'events' checks during receive; 'interval' schedules checks when the interval is positive.
  config :stale_cleanup_type, validate: %w[events interval], default: 'events'

  # Should the plugin recover from failure?
  #
  # If `true`, the plugin will look for temp files from past runs within the
  # path (before any dynamic pattern is added) and try to process them
  #
  # If `false`, the plugin will disregard temp files found
  config :recovery, validate: :boolean, default: true

  
  # The Kusto endpoint for ingestion related communication. You can see it on the Azure Portal.
  config :ingest_url, validate: :string, required: true

  # The following are the credentials used to connect to the Kusto service
  # application id 
  config :app_id, validate: :string, required: false
  # application key (secret)
  config :app_key, validate: :password, required: false
  # aad tenant id
  config :app_tenant, validate: :string, default: nil
  # managed identity id
  config :managed_identity, validate: :string, default: nil
  # CLI credentials for dev-test
  config :cli_auth, validate: :boolean, default: false
  # The following are the data settings that impact where events are written to
  # Database name. May contain Logstash field references (e.g. `%{[@metadata][db]}`)
  # to route each event to a different database. A resolved value may contain
  # letters, digits, spaces, dots, dashes and underscores.
  config :database, validate: :string, required: true
  # Target table name. May contain Logstash field references (e.g. `%{table}`)
  # to route each event to a different table, subject to the same value
  # restrictions as `database`.
  config :table, validate: :string, required: true
  # Name of a JSON ingestion mapping already defined on the target table. This is
  # the mapping's reference/name, NOT the mapping JSON itself. Optional: when it
  # is omitted, columns are resolved by the attribute names in the incoming event
  # JSON. May also contain Logstash field references for dynamic routing.
  config :json_mapping, validate: :string, default: nil

  # Mapping name - deprecated, use json_mapping
  config :mapping, validate: :string, deprecated: true


  # Determines if local files used for temporary storage will be deleted
  # after upload is successful
  config :delete_temp_files, validate: :boolean, default: true

  # Explicitly enable dynamic queued routing. Destination field references require
  # this flag; references in `path` alone remain supported in static mode.
  config :dynamic_event_routing, validate: :boolean, default: false

  # Logs a warning when dynamic routing is holding at least this many temporary
  # files open at once, as an early signal of high routing cardinality (each
  # distinct time-window x database x table x mapping keeps its own open file and
  # produces its own small ingestion calls). The warning is emitted once until the
  # count drops back below the threshold. Only applies in dynamic mode; set to 0
  # to disable.
  config :dynamic_routing_open_files_warning_threshold, validate: :number, default: 100

  # Dynamic writer cap (0 disables it). New routes over the cap follow the
  # unroutable-event policy while the original event is still available for DLQ.
  # Leave headroom below the process FD limit for other plugins. Stale cleanup
  # reclaims inactive writers; flushing alone does not close them.
  config :dynamic_routing_max_open_files, validate: :number, default: 0

  # Distinguishes otherwise identical recovery owners (see routing_owner_id).
  # The auto-generated plugin id is unsuitable because it changes on restart.
  config :recovery_owner_id, validate: :string, default: nil

  # Specify how many files can be uploaded concurrently
  config :upload_concurrent_count, validate: :number, default: 3

  # Maximum queued uploads before caller-runs backpressure executes an upload
  # on the submitting thread (a pipeline worker or cleanup thread).
  config :upload_queue_size, validate: :number, default: 30

  # Queued ingestion is optimized for throughput. Streaming ingestion is
  # optimized for low latency and automatically falls back to queued ingestion.
  config :ingestion_mode, validate: %w[queued streaming], default: 'queued'

  # Target maximum encoded bytes per streaming request. An oversized event is
  # sent intact rather than split.
  config :streaming_max_request_bytes, validate: :number, default: 1_048_576

  # Additional retries for transient errors that escape the streaming client.
  config :streaming_max_retry_attempts, validate: :number, default: 2

  # Initial retry delay. Subsequent streaming retries use exponential backoff.
  config :streaming_retry_backoff_seconds, validate: :number, default: 1

  # Limit concurrent requests issued by shared Logstash pipeline workers.
  config :streaming_concurrent_requests, validate: :number, default: 4

  # Local durable spool for streaming requests. A stable default is
  # derived from the Kusto destination so files can be recovered after restart.
  config :streaming_temp_directory, validate: :string, required: false

  # Host of the proxy , is an optional field. Can connect directly
  config :proxy_host, validate: :string, required: false

  # Port where the proxy runs , defaults to 80. Usually a value like 3128
  config :proxy_port, validate: :number, required: false , default: 80

  # Proxy server protocol, one of `http` or `https`. Defaults to `http`.
  config :proxy_protocol, validate: :string, required: false , default: 'http'

  default :codec, 'json_lines'

  def register
    require 'fileutils' # For mkdir_p

    @files = {}
    @io_mutex = Mutex.new

    mapping_setting = 'json_mapping'
    final_mapping = json_mapping
    if final_mapping.nil? || final_mapping.empty?
      final_mapping = mapping
      mapping_setting = 'mapping'
    end

    @dynamic_routing = dynamic_event_routing
    extend DynamicRouting if @dynamic_routing
    unless @dynamic_routing
      { 'database' => database, 'table' => table, mapping_setting => final_mapping }.each do |name, value|
        next unless value_dynamic?(value)

        raise LogStash::ConfigurationError,
              "#{name} contains a Logstash field reference. Set dynamic_event_routing => true " \
              'to enable per-event destinations with queued ingestion, or supply a literal value.'
      end
    end

    if ingestion_mode == 'streaming' && @dynamic_routing
      raise LogStash::ConfigurationError,
            'Dynamic event routing is only supported with ingestion_mode => queued.'
    end

    # Fail fast on statically-broken dynamic configs: a non-field-reference
    # database/table is the routing target for every event, so an empty or
    # invalid literal would make every event unroutable at runtime. database and
    # table are required; json_mapping is optional but, when given as a literal,
    # must still be a valid value.
    if @dynamic_routing
      @handoffs_drained = ConditionVariable.new
      @pending_handoffs = 0
      @batches_drained = ConditionVariable.new
      @active_batches = 0
      @close_mutex = Mutex.new
      @closing = false
      @closed = false
      validate_routing_limit('dynamic_routing_max_open_files', dynamic_routing_max_open_files)
      validate_routing_limit('dynamic_routing_open_files_warning_threshold', dynamic_routing_open_files_warning_threshold)
      validate_dynamic_literal('database', database)
      validate_dynamic_literal('table', table)
      validate_dynamic_literal('json_mapping', final_mapping, optional: true)
    end

    if ingestion_mode == 'queued'
      raise LogStash::ConfigurationError, 'path is required for queued ingestion.' if path.nil? || path.empty?

      # The temp file name carries the routing target so the ingestor knows where
      # to send each file. In static mode the (constant) database/table are simply
      # appended as before. In dynamic mode `@path` holds only the user path
      # (resolved per event for time-based rotation). Keep destination templates
      # verbatim for recovery identity and pre-encode validated literals once.
      if @dynamic_routing
        @routing_database = database
        @routing_table = table
        @routing_mapping = final_mapping
        @encoded_database_literal = encoded_routing_literal(database)
        @encoded_table_literal = encoded_routing_literal(table)
        @encoded_mapping_literal = encoded_routing_literal(final_mapping)
        @path = File.expand_path(path)
        # Recovery matches this stable configuration identity in the filename.
        @routing_owner_tag = "#{ROUTING_OWNER_MARKER}#{routing_owner_id(final_mapping)}"
        validate_dynamic_filename_budget
      else
        @path = File.expand_path("#{path}.#{database}.#{table}")
      end

      validate_path

      @file_root = if path_with_field_ref?
                     extract_file_root
                   else
                     File.dirname(path)
                   end
      @failure_path = File.join(@file_root, @filename_failure)
      if @dynamic_routing
        @windows_paths = Gem.win_platform?
        @normalized_file_root = File.expand_path(@file_root)
        @normalized_file_root = @normalized_file_root.tr('\\', '/') if @windows_paths
        @normalized_file_root.freeze
        @file_root_prefix = "#{@normalized_file_root}/".freeze
      end
    else
      validate_streaming_config
      @streaming_chunker = StreamingChunker.new(streaming_max_request_bytes.to_i)
      require 'digest'
      destination_id = Digest::SHA256.hexdigest(
        [ingest_url, database, table, final_mapping].join("\0")
      )[0, 20]
      @streaming_temp_directory = File.expand_path(
        streaming_temp_directory ||
        File.join(
          LogStash::SETTINGS.get('path.data'),
          'plugins',
          'logstash-output-kusto',
          destination_id
        )
      )
      @streaming_dir_mode = @dir_mode == -1 ? 0o700 : @dir_mode.to_i
      @streaming_file_mode = @file_mode == -1 ? 0o600 : @file_mode.to_i
      validate_streaming_modes
      prepare_streaming_spool_directory
      acquire_streaming_spool_lock
      @streaming_metric = metric.namespace(:streaming)
      %i[
        requests
        events
        bytes
        streamed
        queued_fallback
        pending
        final_non_success
        oversized_events
        failures
        retry_cycles
      ].each { |counter| @streaming_metric.increment(counter, 0) }
    end

    # Cache a real DLQ writer; handle_unroutable_event defines the fallback policy.
    if @dynamic_routing
      @dlq_writer = dlq_enabled? ? execution_context.dlq_writer : nil
      if @dlq_writer
        @logger.info('Dynamic event routing is enabled. Events that cannot be routed will be sent to the dead letter queue.')
      else
        @logger.warn('Dynamic event routing is enabled but the Logstash dead letter queue is disabled. Events that cannot be routed (e.g. a missing or invalid database/table field) will be DROPPED. Enable the dead letter queue (dead_letter_queue.enable: true in logstash.yml) to capture them.')
      end
    end

    begin
      executor = Concurrent::ThreadPoolExecutor.new(
        min_threads: (@dynamic_routing && ingestion_mode == 'queued') ? upload_concurrent_count : 1,
        max_threads: ingestion_mode == 'queued' ? upload_concurrent_count : streaming_concurrent_requests,
        max_queue: upload_queue_size,
        fallback_policy: :caller_runs
      )

      @ingestor = Ingestor.new(
        ingest_url,
        app_id,
        app_key,
        app_tenant,
        managed_identity,
        cli_auth,
        database,
        table,
        final_mapping,
        @dynamic_routing,
        delete_temp_files,
        proxy_host,
        proxy_port,
        proxy_protocol,
        @logger,
        executor,
        ingestion_mode,
        streaming_max_retry_attempts.to_i,
        streaming_retry_backoff_seconds.to_f,
        nil,
        nil,
        ingestion_mode == 'streaming' ? @streaming_metric : nil
      )

      if recovery
        ingestion_mode == 'queued' ? recover_past_files : recover_streaming_files
      end

      @last_stale_cleanup_cycle = Time.now

      if @dynamic_routing
        @open_files_warning_threshold = dynamic_routing_open_files_warning_threshold
        @open_files_warning_active = false
        @open_files_max = dynamic_routing_max_open_files.to_i
      end

      @flush_interval = @flush_interval.to_i
      if ingestion_mode == 'queued' && @flush_interval > 0
        @flusher = Interval.start(@flush_interval, -> { flush_pending_files })
      end

      if ingestion_mode == 'queued' && (@stale_cleanup_type == 'interval') && (@stale_cleanup_interval > 0)
        callback = @dynamic_routing ? -> { interval_cleanup } : -> { close_stale_files }
        @cleaner = Interval.start(stale_cleanup_interval, callback)
      end
    rescue
      release_streaming_spool_lock
      raise
    end
  end

  private
  def validate_streaming_config
    if streaming_max_request_bytes.to_i <= 0
      raise LogStash::ConfigurationError,
            'streaming_max_request_bytes must be greater than zero.'
    end

    if streaming_max_retry_attempts.to_i < 0
      raise LogStash::ConfigurationError,
            'streaming_max_retry_attempts must be zero or greater.'
    end

    if streaming_retry_backoff_seconds.to_f <= 0
      raise LogStash::ConfigurationError,
            'streaming_retry_backoff_seconds must be greater than zero.'
    end

    if streaming_concurrent_requests.to_i <= 0
      raise LogStash::ConfigurationError,
            'streaming_concurrent_requests must be greater than zero.'
    end
  end

  private
  def validate_streaming_modes
    if (@streaming_dir_mode & 0o022).positive?
      raise LogStash::ConfigurationError,
            'dir_mode must not allow group or world writes for streaming.'
    end

    return unless (@streaming_file_mode & 0o022).positive?

    raise LogStash::ConfigurationError,
          'file_mode must not allow group or world writes for streaming.'
  end

  private
  def prepare_streaming_spool_directory
    if File.symlink?(@streaming_temp_directory)
      raise LogStash::ConfigurationError,
            "Streaming spool directory must not be a symlink: #{@streaming_temp_directory}"
    end

    FileUtils.mkdir_p(@streaming_temp_directory, mode: @streaming_dir_mode)
    File.chmod(@streaming_dir_mode, @streaming_temp_directory)
    @streaming_temp_directory = File.realpath(@streaming_temp_directory)
    validate_streaming_spool_directory
    validate_streaming_spool_parents unless Gem.win_platform?
  end

  private
  def validate_streaming_spool_directory
    stat = File.lstat(@streaming_temp_directory)
    unless stat.directory? && !stat.symlink?
      raise LogStash::ConfigurationError,
            "Streaming spool path is not a directory: #{@streaming_temp_directory}"
    end

    return if Gem.win_platform? || stat.uid == Process.uid

    raise LogStash::ConfigurationError,
          "Streaming spool directory is not owned by the Logstash user: #{@streaming_temp_directory}"
  end

  private
  def validate_streaming_spool_parents
    current = File.dirname(@streaming_temp_directory)
    loop do
      stat = File.lstat(current)
      mode = stat.mode & 0o7777
      owned_by_trusted_user = stat.uid == Process.uid || stat.uid.zero?
      sticky_shared_directory = stat.sticky? && (mode & 0o002).positive?

      unless owned_by_trusted_user || ((mode & 0o200).zero? && (mode & 0o022).zero?)
        raise LogStash::ConfigurationError,
              "Streaming spool parent is owned by an untrusted user: #{current}"
      end
      if (mode & 0o022).positive? && !sticky_shared_directory
        raise LogStash::ConfigurationError,
              "Streaming spool parent is writable by untrusted users: #{current}"
      end

      parent = File.dirname(current)
      break if parent == current

      current = parent
    end
  end

  private

  # True when the value contains a Logstash field reference (e.g. `%{field}`).
  def value_dynamic?(value)
    !value.nil? && value =~ FIELD_REF ? true : false
  end

  # Recovery identity is stable for endpoint, path, destination templates and
  # recovery_owner_id. Identical configurations share files even if credentials
  # or pipeline conditions differ; use distinct owner ids or path roots to
  # isolate them. The filename-safe digest is an identity tag, not a process lock.
  def routing_owner_id(final_mapping)
    identity = [ingest_url, path, database, table, (final_mapping || ''), (recovery_owner_id || '')].join("\u0000")
    Digest::SHA256.hexdigest(identity)[0, 16]
  end

  # Validates a static (non-field-reference) database/table/mapping value used in
  # dynamic mode. Such literals are the routing target for every event, so an
  # invalid value would make every event unroutable at runtime. Required values
  # (database/table) must be non-empty; an optional value (json_mapping) may be
  # empty/nil (routed without a mapping). Field references are validated per
  # event at write time, so they are skipped here.
  def validate_dynamic_literal(name, value, optional: false)
    return if value_dynamic?(value)
    return if optional && (value.nil? || value.empty?)

    if value.nil? || value.strip.empty?
      raise LogStash::ConfigurationError, "#{name} must not be empty or whitespace when dynamic routing is enabled."
    end

    unless value =~ ROUTING_VALUE_PATTERN
      message = "#{name} static value '#{value}' must contain only #{ROUTING_VALUE_DESCRIPTION} " \
                'when dynamic routing is enabled.'
      @logger.error(message)
      raise LogStash::ConfigurationError, message
    end

    if value.length > ROUTING_VALUE_MAX_LENGTH
      message = "#{name} static value is #{value.length} characters; it must be " \
                "#{ROUTING_VALUE_MAX_LENGTH} characters or fewer when dynamic routing is enabled."
      @logger.error(message)
      raise LogStash::ConfigurationError, message
    end
  end

  def validate_routing_limit(name, value)
    return if value.finite? && value >= 0 && value == value.to_i

    raise LogStash::ConfigurationError, "#{name} must be 0 (disabled) or a positive finite integer."
  end

  # Lower bound only: do not guess the length of templates or the resolved path.
  # Full per-event validation still includes every encoded value and the basename.
  def validate_dynamic_filename_budget
    literal_bytes = [@encoded_database_literal, @encoded_table_literal, @encoded_mapping_literal].compact.sum(&:bytesize)
    minimum_bytes = @routing_owner_tag.bytesize + ROUTING_MARKER.bytesize + 2 +
                    ROUTING_GENERATION_BYTES + literal_bytes
    return if minimum_bytes <= ROUTING_ENCODED_BASENAME_MAX_BYTES

    raise LogStash::ConfigurationError,
          "Dynamic routing filename requires at least #{minimum_bytes} bytes from literal routing values and " \
          "fixed overhead, over the #{ROUTING_ENCODED_BASENAME_MAX_BYTES}-byte filesystem limit " \
          '(shorten database/table/json_mapping literals).'
  end

  # True when Logstash's native dead-letter queue is enabled for this pipeline.
  # When the DLQ is disabled Logstash hands plugins a "dummy" no-op writer. This
  # is defensive (rescues and treats the DLQ as disabled) because the internal
  # writer classes vary by Logstash version and may not be loadable here.
  def dlq_enabled?
    return false unless respond_to?(:execution_context) && execution_context.respond_to?(:dlq_writer)

    writer = execution_context.dlq_writer
    return false if writer.nil?

    # Dummy writers may be wrapped. Neither form persists events, so treating
    # either as enabled would suppress the drop warning without providing a DLQ.
    return false if dummy_dlq_writer?(writer)
    return false if writer.respond_to?(:inner_writer) && dummy_dlq_writer?(writer.inner_writer)

    true
  rescue StandardError => e
    @logger.debug('Could not determine DLQ availability; treating DLQ as disabled.', exception: e.class, message: e.message)
    false
  end

  # Detects Logstash's no-op dead-letter-queue writer across versions. Uses a
  # class-name match rather than `is_a?` because the concrete constant differs
  # between Logstash releases and may not be loadable from a third-party plugin.
  private
  def dummy_dlq_writer?(writer)
    return true if writer.nil?
    writer.class.name.to_s.include?('DummyDeadLetterQueueWriter')
  end

  def validate_path
    if (root_directory =~ FIELD_REF) != nil
      @logger.error('The starting part of the path should not be dynamic.', path: @path)
      raise LogStash::ConfigurationError.new('The starting part of the path should not be dynamic.')
    end

    if !path_with_field_ref?
      @logger.error('Path should include some time related fields to allow for file rotation.', path: @path)
      raise LogStash::ConfigurationError.new('Path should include some time related fields to allow for file rotation.')
    end
  end

  private 
  def root_directory
    parts = @path.split(File::SEPARATOR).reject(&:empty?)
    if Gem.win_platform?
      # First part is the drive letter
      parts[1]
    else
      parts.first
    end
  end

  public
  def multi_receive_encoded(events_and_encoded)
    if ingestion_mode == 'streaming'
      streaming_files = write_streaming_chunks(
        @streaming_chunker.chunks(events_and_encoded.map(&:last))
      )
      streaming_files.each do |file|
        @ingestor.upload_async(file[:path], delete_temp_files)
      end
      return
    end

    encoded_by_path = Hash.new { |h, k| h[k] = [] }

    events_and_encoded.each do |event, encoded|
      file_output_path = event_path(event)
      encoded_by_path[file_output_path] << encoded
    end

    @io_mutex.synchronize do
      encoded_by_path.each do |path, chunks|
        fd = open(path)
        # append to the file
        chunks.each { |chunk| fd.write(chunk) }
        fd.flush unless @flusher && @flusher.alive?
      end

      close_stale_files if @stale_cleanup_type == 'events'
    end
  end

  private
  def receive_dynamic_encoded(events_and_encoded)
    with_admitted_dynamic_batch do |retired|
      prepared, preparation_error = prepare_dynamic_batch(events_and_encoded)
      @io_mutex.synchronize { write_dynamic_batch(prepared, preparation_error, retired) }
    end
  end

  private
  def prepare_dynamic_batch(events_and_encoded)
    prepared = []
    events_and_encoded.each do |event, encoded|
      path = generate_filepath(event)
      prepared << [event, encoded, path, dynamic_path_rejection(path)]
    end
    [prepared, nil]
  rescue StandardError => e
    # Apply earlier rejections before raising this error, without writing a partial plan.
    [prepared, e]
  end

  # Caller holds the writer lock. Capacity and deletion decisions use current state, in event order.
  private
  def write_dynamic_batch(prepared, preparation_error, retired)
    encoded_by_path = Hash.new { |h, k| h[k] = [] }
    unroutable_reasons = Hash.new(0)
    if @open_files_max > 0
      close_stale_files_locked(retired) if @stale_cleanup_type == 'events'
      planned_open = {}
      @files.each_key { |path| planned_open[path] = true }
    end

    prepared.each do |event, encoded, path, rejection|
      next unless dynamic_event_path(event, unroutable_reasons, path, rejection)

      if planned_open && !planned_open.key?(path)
        if planned_open.size >= @open_files_max
          handle_unroutable_event(event, "open temporary file limit (#{@open_files_max}) reached; routing to a new database/table/mapping target would exceed it (raise dynamic_routing_max_open_files, reduce routing cardinality, or shorten stale_cleanup_interval)")
          unroutable_reasons['open file limit reached'] += 1
          next
        end
        planned_open[path] = true
      end
      encoded_by_path[path] << encoded
    end
    raise preparation_error if preparation_error

    log_unroutable_summary(unroutable_reasons)
    encoded_by_path.each do |path, chunks|
      fd = open(path)
      chunks.each { |chunk| fd.write(chunk) }
      fd.flush unless @flusher && @flusher.alive?
    end
    close_stale_files_locked(retired) if @stale_cleanup_type == 'events'
    warn_if_too_many_open_files
  end

  # Emits a single aggregated warning per batch summarising how many events could
  # not be routed and a breakdown by category (instead of one log line per
  # event), to keep the logs usable under high volume while still pointing at the
  # field(s) to fix even when the dead letter queue is disabled.
  def log_unroutable_summary(reasons)
    total = reasons.values.inject(0, :+)
    return if total.zero?

    breakdown = reasons.sort_by { |_category, count| -count }
                       .map { |category, count| "#{count} #{category}" }
                       .join(', ')
    if @dlq_writer
      @logger.warn("#{total} event(s) in this batch could not be routed to a Kusto target and were sent to the dead letter queue (#{breakdown}).")
    else
      @logger.warn("#{total} event(s) in this batch could not be routed to a Kusto target and were DROPPED because the dead letter queue is disabled (#{breakdown}). Enable the Logstash dead letter queue to capture them.")
    end
  end
  private :log_unroutable_summary

  public
  def close
    # Static queued and streaming lifecycle retain the released ordering.
    @flusher.stop unless @flusher.nil?
    @cleaner.stop unless @cleaner.nil?
    if ingestion_mode == 'queued'
      @io_mutex.synchronize do
        @logger.debug('Close: closing files')
        @files.each do |path, fd|
          begin
            fd.close
            @logger.debug("Closed file #{path}", fd: fd)
            kusto_send_file(path)
          rescue Exception => e
            @logger.error('Exception while flushing and closing files.', exception: e)
          end
        end
      end
    end
    begin
      @ingestor.stop unless @ingestor.nil?
    ensure
      release_streaming_spool_lock
    end
  end

  private
  def close_dynamic
    return if @close_mutex.nil? # Registration can reject the mode before lifecycle initialization.

    @close_mutex.synchronize do
      return if @closed

      @io_mutex.synchronize { @closing = true }
      @flusher.stop unless @flusher.nil?
      @cleaner.stop unless @cleaner.nil?
      if ingestion_mode == 'queued'
        drain_and_retire_dynamic_writers
        # A receiver may already have detached files and be executing caller-runs.
        @io_mutex.synchronize { @handoffs_drained.wait(@io_mutex) while @pending_handoffs > 0 }
      end

      begin
        @ingestor.stop unless @ingestor.nil?
        @closed = true
      ensure
        release_streaming_spool_lock
      end
    end
  end

  private
  def drain_and_retire_dynamic_writers
    with_queued_handoff(shutdown: true) do |retired|
      @batches_drained.wait(@io_mutex) until @active_batches.zero?
      @files.to_a.each do |path, fd|
        begin
          retire_file_locked(path, fd, retired)
        rescue StandardError => e
          @logger.error('Exception while flushing and closing files.', exception: e)
        end
      end
    end
  end

  private
  def inside_file_root?(log_path)
    target_file = File.expand_path(log_path)
    return target_file.start_with?("#{@file_root}/")
  end

  private
  def inside_dynamic_file_root?(log_path)
    # Backslashes are separators on Windows, but literal filename characters on
    # POSIX. Reinterpreting them on POSIX could admit a sibling directory.
    target_file = File.expand_path(log_path)
    target_file = target_file.tr('\\', '/') if @windows_paths
    target_file == @normalized_file_root || target_file.start_with?(@file_root_prefix)
  end

  private
  def event_path(event)
    file_output_path = generate_filepath(event)
    if path_with_field_ref? && !inside_file_root?(file_output_path)
      @logger.warn('The event tried to write outside the files root, writing the event to the failure file', event: event, filename: @failure_path)
      file_output_path = @failure_path
    elsif !@create_if_deleted && deleted?(file_output_path)
      file_output_path = @failure_path
    end
    @logger.debug('Writing event to tmp file.', filename: file_output_path)

    file_output_path
  end

  private
  def dynamic_path_rejection(path)
    if path_with_field_ref? && !inside_file_root?(path)
      return ['tried to write outside the files root', 'outside files root']
    end

    unroutable_reason(path)
  end

  private
  def dynamic_event_path(event, reasons, path, rejection)
    if rejection
      reason, category = rejection
      return record_unroutable(event, reason, category, reasons)
    elsif !@create_if_deleted && cached?(path) && deleted?(path)
      # Dynamic fallback files cannot carry a routing target; use DLQ / drop.
      return record_unroutable(event, 'temporary file was deleted and create_if_deleted is false', 'temp file deleted', reasons)
    end
    @logger.debug('Writing event to tmp file.', filename: path)

    path
  end

  # Apply the unroutable-event policy, tally its category, and return no spool path.
  private
  def record_unroutable(event, reason, category, reasons)
    handle_unroutable_event(event, reason)
    reasons[category] += 1 if reasons
    nil
  end

  # Unroutable events go to the native DLQ when available; otherwise they are
  # dropped with startup and per-batch warnings. No fallback spool file is written.
  private
  def handle_unroutable_event(event, reason)
    if @dlq_writer
      @dlq_writer.write(event, "Event could not be routed to Kusto: #{reason}.")
      @logger.debug('Routed unroutable event to the dead letter queue.', event: event, reason: reason)
    else
      @logger.debug('Dropped unroutable event (dead letter queue disabled).', event: event, reason: reason)
    end
    nil
  end

  # Returns nil when the path is a valid routing target, otherwise a two-element
  # [reason, category] array describing why it is not: a missing/invalid database
  # or table, an unresolved/invalid json_mapping, or an encoded file name over the
  # filesystem limit. `reason` is the specific message used in the dead-letter
  # entry; `category` is a short stable label aggregated into the per-batch
  # warning, so high-volume environments can triage which field to fix instead of
  # seeing one generic "invalid routing target" bucket.
  private
  def unroutable_reason(file_output_path)
    _target, reason, category = self.class.classify_routing_target(file_output_path)
    return [reason, category] if reason

    # Reserve the fixed-size physical generation token before accepting an
    # event; it must not cause an otherwise accepted name to overflow on open.
    basename = File.basename(file_output_path)
    physical_bytes = basename.bytesize + ROUTING_GENERATION_BYTES
    if physical_bytes > ROUTING_ENCODED_BASENAME_MAX_BYTES
      reason = "encoded routing file name including its generation token is #{physical_bytes} bytes, " \
               "over the #{ROUTING_ENCODED_BASENAME_MAX_BYTES}-byte filesystem limit " \
               '(shorten database/table/json_mapping or the path prefix)'
      return [reason, 'filename over filesystem limit']
    end

    nil
  end

  private
  def generate_filepath(event)
    event.sprintf(@path)
  end

  private
  def path_with_field_ref?
    path =~ FIELD_REF
  end

  private
  def extract_file_root
    parts = File.expand_path(path).split(File::SEPARATOR)
    parts.take_while { |part| part !~ FIELD_REF }.join(File::SEPARATOR)
  end

  # Flush buffers under the writer lock without closing files or initiating upload.
  private
  def flush_pending_files
    @io_mutex.synchronize do
      @logger.debug('Starting flush cycle')

      @files.each do |path, fd|
        @logger.debug('Flushing file', path: path, fd: fd)
        fd.flush
      end
    end
  rescue Exception => e
    # squash exceptions caught while flushing after logging them
    @logger.error('Exception flushing files', exception: e.message, backtrace: e.backtrace)
  end

  # Logs a warning (once, until the count recovers) when dynamic routing is
  # holding many temp files open at the same time — an early signal of high
  # routing cardinality (many open file descriptors and many small ingestion
  # calls). Controlled by dynamic_routing_open_files_warning_threshold; a value of
  # 0 (or static mode) disables it.
  private
  def warn_if_too_many_open_files
    return if @open_files_warning_threshold.nil? || @open_files_warning_threshold <= 0

    open_count = @files.size
    if open_count >= @open_files_warning_threshold
      unless @open_files_warning_active
        @open_files_warning_active = true
        @logger.warn("Dynamic routing currently has #{open_count} temporary files open (threshold #{@open_files_warning_threshold}). Reduce routing cardinality or shorten stale_cleanup_interval to reclaim inactive files; flush_interval does not close files.", open_files: open_count, threshold: @open_files_warning_threshold)
      end
    else
      @open_files_warning_active = false
    end
  end

  # Event cleanup runs under the receive lock; interval cleanup does not acquire
  # it, as in the released static lifecycle. Deterministic paths remain mutable.
  private
  def close_stale_files
    now = Time.now
    return unless now - @last_stale_cleanup_cycle >= @stale_cleanup_interval

    @logger.debug('Starting stale files cleanup cycle', files: @files)
    inactive_files = @files.select { |path, fd| not fd.active }
    @logger.debug("#{inactive_files.count} stale files found", inactive_files: inactive_files)
    inactive_files.each do |path, fd|
      @logger.info("Closing file #{path}")
      fd.close
      @files.delete(path)

      kusto_send_file(path)
    end
    # mark all files as inactive, a call to write will mark them as active again
    @files.each { |path, fd| fd.active = false }
    @last_stale_cleanup_cycle = now
  end

  private
  def interval_cleanup
    close_stale_files
  rescue StandardError => e
    @logger.error('Interval cleanup failed; files retained for recovery.', exception: e)
  end

  private
  def with_admitted_dynamic_batch
    with_retired_files do |retired|
      @io_mutex.synchronize do
        raise IOError, 'Kusto output is closing' if @closing
        @active_batches += 1
      end
      begin
        Thread.handle_interrupt(Object => :immediate) { yield retired }
      ensure
        @io_mutex.synchronize do
          @active_batches -= 1
          @batches_drained.broadcast if @closing && @active_batches.zero?
        end
      end
    end
  end

  private
  def with_queued_handoff(shutdown: false)
    with_retired_files(shutdown: shutdown) do |retired|
      Thread.handle_interrupt(Object => :immediate) { @io_mutex.synchronize { yield retired } }
    end
  end

  # Mask Thread#kill as well as exceptions across ownership transitions. Callers unmask
  # their waits and I/O; submission runs outside the writer mutex and can run inline.
  private
  def with_retired_files(shutdown: false)
    retired = []
    completed = false
    Thread.handle_interrupt(Object => :never) do
      begin
        result = yield retired
        completed = true
        result
      ensure
        begin
          submit_retired_files(retired)
        rescue StandardError => e
          raise if completed && !shutdown
          message = shutdown ? 'Exception submitting closed files; retained for recovery.' :
                               'Upload handoff also failed; files retained for recovery.'
          @logger.error(message, exception: e)
        end
      end
    end
  end

  private
  def submit_retired_files(retired)
    return if retired.empty?

    failures = []
    begin
      Thread.handle_interrupt(Object => :immediate) do
        retired.each do |path|
          begin
            kusto_send_file(path)
          rescue StandardError => e
            @logger.error('Failed to submit retired file; retained for recovery.', path: path, exception: e)
            failures << e
          end
        end
      end
    ensure
      # Even an interrupt must release ownership of the remaining recoverable files.
      @io_mutex.synchronize do
        @pending_handoffs -= retired.length
        @handoffs_drained.broadcast if @pending_handoffs.zero?
      end
    end
    raise failures.first unless failures.empty?
  end

  # Close and detach under the writer lock before another event can reuse the key.
  private
  def retire_file_locked(path, fd, retired)
    Thread.handle_interrupt(Object => :never) do
      Thread.handle_interrupt(Object => :immediate) { fd.close }
      @files.delete(path)
      retired << fd.path
      @pending_handoffs += 1
    end
  end

  # Caller holds @io_mutex. Upload handoff is deferred until the lock is released.
  private
  def close_stale_files_locked(retired)
    now = Time.now
    return unless now - @last_stale_cleanup_cycle >= @stale_cleanup_interval

    @logger.debug('Starting stale files cleanup cycle', files: @files)
    inactive_files = @files.select { |path, fd| not fd.active }
    @logger.debug("#{inactive_files.count} stale files found", inactive_files: inactive_files)
    failures = []
    inactive_files.each do |path, fd|
      @logger.info("Closing file #{path}")
      begin
        retire_file_locked(path, fd, retired)
      rescue StandardError => e
        failures << e
      ensure
        if @open_files_warning_active && @files.size < @open_files_warning_threshold
          @open_files_warning_active = false
        end
      end
    end
    # mark all files as inactive, a call to write will mark them as active again
    @files.each { |path, fd| fd.active = false }
    @last_stale_cleanup_cycle = now
    raise failures.first unless failures.empty?
  end

  private
  def cached?(path)
    @files.include?(path) && !@files[path].nil?
  end

  private
  def deleted?(path)
    !File.exist?(path)
  end

  private
  def open(path)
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

    # work around a bug opening fifos (bug JRUBY-6280)
    stat = begin
             File.stat(path)
           rescue
             nil
           end
    fd =  if stat && stat.ftype == 'fifo' && LogStash::Environment.jruby?
            java.io.FileWriter.new(java.io.File.new(path))
          elsif @file_mode != -1
            File.new(path, 'a+', @file_mode)
          else
            File.new(path, 'a+')
          end
    @files[path] = IOWriter.new(fd)
  end

  private
  def open_dynamic_file(logical_path)
    require 'securerandom'

    suffix_start = logical_path.rindex("#{@routing_owner_tag}#{ROUTING_MARKER}")
    prefix = logical_path[0...suffix_start]
    suffix = logical_path[suffix_start..-1]
    attempts = 0
    begin
      physical_path = "#{prefix}#{ROUTING_GENERATION_MARKER}#{SecureRandom.hex(16)}#{suffix}"
      flags = File::WRONLY | File::CREAT | File::EXCL
      mode = @file_mode == -1 ? 0o666 : @file_mode.to_i
      io = File.new(physical_path, flags, mode)
    rescue Errno::EEXIST
      attempts += 1
      retry if attempts < 5
      raise
    end
    DynamicIOWriter.new(io, physical_path)
  end

  private
  def kusto_send_file(file_path)
    @ingestor.upload_async(file_path, delete_temp_files)
  end

  private
  def recover_past_files
    require 'find'

    new_path = recovery_scan_dir

    begin
      return unless Dir.exist?(new_path)
      paths = Find.find(new_path)
      @logger.info("Going to recover old files in path #{new_path}")

      # In dynamic mode the database/table are not known up-front, so recover any
      # leftover temp file stamped with this output's owner tag (see register). In
      # static mode keep matching the exact `.database.table` suffix as before;
      # database/table are Regexp.escaped so values with metacharacters (e.g. dots)
      # match literally. Restrict to regular files so a directory whose name
      # happens to match is never sent to ingest.
      suffix = /\.#{Regexp.escape(database)}\.#{Regexp.escape(table)}\z/ unless @dynamic_routing
      old_files = paths.select do |p|
        if File.directory?(p) && File.basename(p).match?(/\A\.kusto-retired-[0-9a-f]{16}-/)
          @logger.warn('Skipping retired static spool from an unreleased layout; manual replay required.', path: p)
          Find.prune
        end
        next false unless File.file?(p)
        next p =~ suffix unless @dynamic_routing
        next false if File.symlink?(p) || !dynamic_temp_file_owned_by_this_output?(p)
        next true unless self.class.decode_routing_target(p).nil?

        @logger.warn('Ignoring invalid dynamic routing file; retained for manual recovery.', path: p)
        false
      end
      @logger.info("Found #{old_files.length} old file(s), sending them now...")

      old_files.each do |file|
        kusto_send_file(file)
      end
    rescue Errno::ENOENT => e
      @logger.warn('No such file or directory', exception: e.class, message: e.message, path: new_path, backtrace: e.backtrace)
    end
  end

  private
  def write_streaming_chunks(chunks)
    require 'securerandom'

    return [] if chunks.empty?

    batch_id = SecureRandom.uuid
    temporary_directory = File.join(@streaming_temp_directory, ".batch-#{batch_id}.tmp")
    ready_directory = File.join(@streaming_temp_directory, "batch-#{batch_id}.ready")
    files = []
    committed = false
    Dir.mkdir(temporary_directory, @streaming_dir_mode)

    chunks.each_with_index do |chunk, index|
      source_id = SecureRandom.uuid
      path = File.join(
        temporary_directory,
        format('stream-%06d-%s.json', index, source_id)
      )
      bytes = chunk.sum(&:bytesize)
      write_streaming_file(path, chunk)
      files << { path: path, bytes: bytes, events: chunk.length }
    end
    fsync_directory(temporary_directory)
    File.rename(temporary_directory, ready_directory)
    committed = true
    fsync_directory(@streaming_temp_directory)
    files.each do |file|
      file[:path] = File.join(ready_directory, File.basename(file[:path]))
    end

    files.each do |file|
      @streaming_metric.increment(:requests)
      @streaming_metric.increment(:events, file[:events])
      @streaming_metric.increment(:bytes, file[:bytes])
      @streaming_metric.increment(:oversized_events) if
        file[:events] == 1 && file[:bytes] > streaming_max_request_bytes.to_i
    end
    files
  rescue
    FileUtils.rm_rf(temporary_directory) if temporary_directory
    FileUtils.rm_rf(ready_directory) if ready_directory && !committed
    @streaming_metric.increment(:failures)
    raise
  end

  private
  def write_streaming_file(path, encoded_events)
    flags = File::WRONLY | File::CREAT | File::EXCL
    flags |= File::NOFOLLOW if defined?(File::NOFOLLOW)
    file = File.new(path, flags, @streaming_file_mode)
    begin
      encoded_events.each { |encoded| file.write(encoded) }
      file.flush
      file.fsync
    ensure
      file.close
    end
  end

  private
  def recover_streaming_files
    Dir.glob(File.join(@streaming_temp_directory, '.batch-*.tmp')).each do |directory|
      @logger.warn('Discarding incomplete streaming spool batch.', path: directory)
      FileUtils.rm_rf(directory)
    end

    Dir.glob(File.join(@streaming_temp_directory, 'batch-*.ready', 'stream-*.json')).sort.each do |file|
      validate_recovered_streaming_file(file)
      @logger.info('Recovering streaming spool file.', path: file)
      @ingestor.upload_async(file, delete_temp_files)
    end
  end

  private
  def validate_recovered_streaming_file(file)
    batch_directory = File.dirname(file)
    batch_stat = File.lstat(batch_directory)
    file_stat = File.lstat(file)
    safe_batch = batch_stat.directory? && !batch_stat.symlink? &&
                 safe_streaming_spool_stat?(batch_stat)
    safe_file = file_stat.file? && !file_stat.symlink? &&
                safe_streaming_spool_stat?(file_stat)
    return if safe_batch && safe_file

    raise LogStash::ConfigurationError,
          "Streaming recovery rejected an unsafe spool file: #{file}"
  end

  private
  def safe_streaming_spool_stat?(stat)
    owner_is_safe = Gem.win_platform? || stat.uid == Process.uid
    owner_is_safe && (stat.mode & 0o022).zero?
  end

  private
  def fsync_directory(directory)
    return if Gem.win_platform?

    File.open(directory, File::RDONLY) { |file| file.fsync }
  rescue SystemCallError => e
    unsupported_errors = [Errno::EINVAL::Errno]
    unsupported_errors << Errno::EISDIR::Errno if defined?(Errno::EISDIR)
    unsupported_errors << Errno::ENOTSUP::Errno if defined?(Errno::ENOTSUP)
    raise unless unsupported_errors.include?(e.errno)

    @logger.debug('Directory fsync is not supported on this platform.', path: directory)
  end

  private
  def acquire_streaming_spool_lock
    lock_path = File.join(@streaming_temp_directory, '.lock')
    if File.symlink?(lock_path)
      raise LogStash::ConfigurationError,
            "Streaming spool lock must not be a symlink: #{lock_path}"
    end

    flags = File::RDWR | File::CREAT
    flags |= File::NOFOLLOW if defined?(File::NOFOLLOW)
    lock_file = File.open(lock_path, flags, @streaming_file_mode)
    File.chmod(@streaming_file_mode, lock_path)
    unless lock_file.flock(File::LOCK_EX | File::LOCK_NB)
      lock_file.close
      raise LogStash::ConfigurationError,
            "Streaming spool directory is already in use: #{@streaming_temp_directory}"
    end

    @streaming_lock_file = lock_file
  end

  private
  def release_streaming_spool_lock
    return if @streaming_lock_file.nil?

    @streaming_lock_file.flock(File::LOCK_UN)
    @streaming_lock_file.close
    @streaming_lock_file = nil
  end

  # Scan the fixed directory prefix before the first '%' in the expanded path.
  # Take both the index and slice from @path so relative paths stay consistent.
  private
  def recovery_scan_dir
    # Normalise separators (length-preserving) before locating the last directory
    # boundary, so a backslash-style path (possible on some Windows/JRuby setups)
    # is handled too. @path is sliced with the same index because tr does not
    # change the string length.
    normalized = Gem.win_platform? ? @path.tr('\\', '/') : @path
    path_last_char = normalized.length - 1
    pattern_start = normalized.index('%') || path_last_char
    last_folder_before_pattern = normalized.rindex('/', pattern_start) || path_last_char
    @path[0..last_folder_before_pattern]
  end

  # True when the *basename* of `path` is a dynamic temp file written by THIS
  # output. Checks only the filename (not parent directories) for the owner-tag +
  # marker pattern, so a directory name containing the pattern is not confused
  # with ownership. Requiring the exact tag + marker shape (not merely the tag)
  # means a stray file with the tag in its name is never queued for ingest — and
  # so never deleted by the ingestor as an invalid routing file.
  private
  def dynamic_temp_file_owned_by_this_output?(path)
    basename = File.basename(path)
    marker_index = basename.rindex(ROUTING_MARKER)
    return false if marker_index.nil?

    basename[0...marker_index].end_with?(@routing_owner_tag)
  end
end

# wrapper class
class IOWriter
  def initialize(io)
    @io = io
  end

  def write(*args)
    @io.write(*args)
    @active = true
  end

  def flush
    @io.flush
  end

  def method_missing(method_name, *args, &block)
    if @io.respond_to?(method_name)

      @io.send(method_name, *args, &block)
    else
      super
    end
  end
  attr_accessor :active
end

require 'logstash/outputs/kusto/dynamic_routing'
