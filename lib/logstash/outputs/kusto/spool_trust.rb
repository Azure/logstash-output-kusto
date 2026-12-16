# encoding: utf-8

require 'logstash/outputs/base'

class LogStash::Outputs::Kusto < LogStash::Outputs::Base
  ##
  # Checks that queued spool directories cannot be modified by other local users.
  # Trusted owners are root and the Logstash user; trusted directories are not group- or world-writable.
  #
  module SpoolTrust
    MAX_SYMLINKS = 40

    module_function

    def enforced?
      !Gem.win_platform?
    end

    # Resolves path the way the operating system does (".." after a symlink goes to the link target's
    # parent) and requires every symbolic link on the way to be owned by root or the Logstash user.
    # Returns [canonical_path, problem]; the canonical path is the one this traversal reached, so callers
    # do not resolve the configured path a second time.
    def resolve(path)
      return [File.realpath(path), nil] unless enforced?

      pending = path.split(File::SEPARATOR).reject(&:empty?)
      current = File::SEPARATOR
      links = 0
      until pending.empty?
        component = pending.shift
        next if component == '.'

        if component == '..'
          current = File.dirname(current)
          next
        end

        candidate = File.join(current, component)
        stat = File.lstat(candidate)
        unless stat.symlink?
          current = candidate
          next
        end

        return [nil, "#{candidate} is a symbolic link owned by uid #{stat.uid}"] unless trusted_owner?(stat)
        return [nil, "#{path} has too many levels of symbolic links"] if (links += 1) > MAX_SYMLINKS

        target = File.readlink(candidate)
        current = File::SEPARATOR if target.start_with?(File::SEPARATOR)
        pending = target.split(File::SEPARATOR).reject(&:empty?) + pending
      end
      [current, nil]
    rescue SystemCallError => e
      [nil, "#{path} cannot be inspected: #{e.message}"]
    end

    # Verifies a canonical path (from File.realpath) and all of its ancestors.
    # Root-owned sticky directories (such as /tmp) are allowed as ancestors.
    def chain_problem(canonical_path)
      return nil unless enforced?

      components = canonical_path.split(File::SEPARATOR).reject(&:empty?)
      current = File::SEPARATOR
      [nil, *components].each_with_index do |component, index|
        current = File.join(current, component) unless component.nil?
        stat = File.lstat(current)
        return "#{current} is a symbolic link" if stat.symlink?

        problem = directory_problem(current, stat, index < components.length)
        return problem if problem
      end
      nil
    rescue SystemCallError => e
      "#{canonical_path} cannot be inspected: #{e.message}"
    end

    # Verifies every directory from a canonical, already trusted root down to directory.
    # Symlinks and sticky shared directories are not allowed below the root.
    def below_root_problem(root, directory, allow_missing: false)
      return "#{directory} is outside #{root}" unless directory == root || directory.start_with?("#{root}/")
      return nil unless enforced?

      components = directory[root.length..-1].split(File::SEPARATOR).reject(&:empty?)
      return "#{directory} is not a canonical path" if components.any? { |c| c == '.' || c == '..' }

      current = root
      [nil, *components].each do |component|
        current = File.join(current, component) unless component.nil?
        stat = begin
                 File.lstat(current)
               rescue Errno::ENOENT
                 return nil if allow_missing

                 raise
               end
        return "#{current} is a symbolic link" if stat.symlink?

        problem = directory_problem(current, stat, false)
        return problem if problem
      end
      nil
    rescue SystemCallError => e
      "#{directory} cannot be inspected: #{e.message}"
    end

    def directory_problem(directory, stat, ancestor)
      return "#{directory} is not a directory" unless stat.directory?
      return nil if ancestor && stat.uid.zero? && (stat.mode & 0o1000).positive?
      return "#{directory} is owned by uid #{stat.uid}, not by the Logstash user or root" unless trusted_owner?(stat)
      return "#{directory} is writable by group or other users" if (stat.mode & 0o022).positive?

      nil
    end

    def trusted_owner?(stat)
      stat.uid.zero? || stat.uid == Process.euid
    end
  end
end
