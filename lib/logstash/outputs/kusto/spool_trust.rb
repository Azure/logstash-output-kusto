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
    # Each directory is verified before its entries are used, so no other user can replace a link
    # between lstat and readlink (root-owned sticky directories such as /tmp are allowed). With
    # create_mode, missing directories are created one at a time inside the verified parent and must
    # then be real directories owned by the Logstash user. Returns [canonical_path, problem]; the
    # canonical path is the one this traversal reached, so callers do not resolve the path again.
    def resolve(path, create_mode: nil)
      unless enforced?
        FileUtils.mkdir_p(path, mode: create_mode) unless create_mode.nil?
        return [File.realpath(path), nil]
      end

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

        current_stat = File.lstat(current)
        return [nil, "#{current} is a symbolic link"] if current_stat.symlink?

        problem = directory_problem(current, current_stat, true)
        return [nil, problem] if problem

        candidate = File.join(current, component)
        stat = begin
                 File.lstat(candidate)
               rescue Errno::ENOENT
                 raise if create_mode.nil?

                 create_directory(candidate, create_mode)
               end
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

    def create_directory(directory, mode)
      begin
        Dir.mkdir(directory, mode)
      rescue Errno::EEXIST
        nil
      end
      stat = File.lstat(directory)
      return stat if stat.symlink? || (stat.directory? && (!enforced? || stat.uid == Process.euid))

      raise Errno::EEXIST, "#{directory} is not a directory owned by the Logstash user"
    end

    # Verifies a canonical path (from File.realpath) and all of its ancestors.
    # Root-owned sticky directories (such as /tmp) are allowed as ancestors; with ancestor: true the
    # last component is checked as an ancestor too.
    def chain_problem(canonical_path, ancestor: false)
      return nil unless enforced?

      components = canonical_path.split(File::SEPARATOR).reject(&:empty?)
      current = File::SEPARATOR
      [nil, *components].each_with_index do |component, index|
        current = File.join(current, component) unless component.nil?
        stat = File.lstat(current)
        return "#{current} is a symbolic link" if stat.symlink?

        problem = directory_problem(current, stat, ancestor || index < components.length)
        return problem if problem
      end
      nil
    rescue SystemCallError => e
      "#{canonical_path} cannot be inspected: #{e.message}"
    end

    # Verifies the root's ancestors (registration rules) and every directory from the root (included)
    # down to directory.
    # Symlinks and sticky shared directories are not allowed. With create_mode, missing directories,
    # including a removed root, are created one at a time inside the verified parent. Path and symlink
    # checks also apply on Windows, where only the ownership and mode checks are skipped.
    # On Windows, backslashes are treated as separators (see normalize) so every component is checked.
    def below_root_problem(root, directory, create_mode: nil)
      directory = normalize(directory)
      return "#{directory} is outside #{root}" unless directory == root || directory.start_with?("#{root}/")

      components = directory[root.length..-1].split(File::SEPARATOR).reject(&:empty?)
      return "#{directory} is not a canonical path" if components.any? { |c| c == '.' || c == '..' }

      # The ancestors are rechecked on every call, with the registration rules, so a parent that becomes
      # writable by another user after startup stops writes, uploads and deletes. No-op on Windows.
      problem = chain_problem(File.dirname(root), ancestor: true)
      return problem if problem

      current = root
      [nil, *components].each do |component|
        current = File.join(current, component) unless component.nil?
        stat = begin
                 File.lstat(current)
               rescue Errno::ENOENT
                 raise if create_mode.nil?

                 create_directory(current, create_mode)
               end
        return "#{current} is a symbolic link" if stat.symlink?
        return "#{current} is not a directory" unless stat.directory?
        next unless enforced?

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

    # Problems that make a queued file unsafe to append to or ingest, from an fstat or lstat result.
    def file_problem(stat)
      return 'not a regular file' unless stat.file?
      return 'file has multiple hard links' unless stat.nlink == 1
      return nil unless enforced?
      return "file is owned by uid #{stat.uid}, not by the Logstash user" unless stat.uid == Process.euid
      return 'file is writable by group or other users' if (stat.mode & 0o022).positive?

      nil
    end

    # Windows also accepts backslashes as separators; converting them to "/" keeps "." and ".."
    # components intact for the canonical-path check and exposes every directory to the walk.
    def normalize(path)
      enforced? ? path : path.tr('\\', '/')
    end

    # Windows has no O_NOFOLLOW, so a symlink at the file itself is rejected before it is opened.
    def windows_symlink?(path)
      !enforced? && File.symlink?(path)
    end

    def trusted_owner?(stat)
      stat.uid.zero? || stat.uid == Process.euid
    end
  end
end
