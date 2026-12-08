# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

# frozen_string_literal: true

tracked_files_or_glob = lambda do |dir, excluded_entries|
  git_files = begin
    IO.popen(["git", "-C", dir, "ls-files", "-z"], err: File::NULL, &:read).split("\x0")
  rescue Errno::ENOENT
    []
  end

  if git_files.empty?
    (Dir.children(dir) - excluded_entries).flat_map do |entry|
      entry_path = File.join(dir, entry)
      next entry unless File.directory?(entry_path)
      next [] if File.symlink?(entry_path)

      Dir.glob("**/*", File::FNM_DOTMATCH, base: entry_path).filter_map do |path|
        File.join(entry, path) unless File.directory?(File.join(entry_path, path))
      end
    end
  else
    git_files.reject { |path| excluded_entries.include?(path.split("/", 2).first) }
  end
end

Gem::Specification.new do |spec|
  spec.name = "opendal"
  # RubyGems integrates and expects `cargo`.
  # Read more about
  # [Gem::Ext::CargoBuilder](https://github.com/rubygems/rubygems/blob/v3.5.23/lib/rubygems/ext/cargo_builder.rb)
  #
  # OpenDAL relies on "version" in `Cargo.toml` for the release process. You can read this gem spec with:
  # `bundle exec ruby -e 'puts Gem::Specification.load("opendal.gemspec")'`
  cargo_toml = File.read(File.join(__dir__, "Cargo.toml"))
  spec.version = cargo_toml.match(/^\s*version\s*=\s*"([^"]+)"/)[1]
  spec.authors = ["OpenDAL Contributors"]
  spec.email = ["dev@opendal.apache.org"]

  spec.summary = "OpenDAL Ruby Binding"
  spec.homepage = "https://opendal.apache.org/"
  spec.license = "Apache-2.0"

  spec.metadata = {
    "bug_tracker_uri" => "https://github.com/apache/opendal/issues",
    "changelog_uri" => "https://github.com/apache/opendal/releases",
    "documentation_uri" => "https://opendal.apache.org/docs/ruby/",
    "homepage_uri" => spec.homepage,
    "source_code_uri" => "https://github.com/apache/opendal",
    "rubygems_mfa_required" => "true"
  }

  # Specify which files should be added to a source release gem when we release OpenDAL Ruby gem.
  # Release archives and the staged core workspace have no Git index.
  spec.files = Dir.chdir(__dir__) do
    files = tracked_files_or_glob.call(__dir__, %w[.bundle .git core gems pkg target tmp vendor]).reject do |path|
      path.end_with?(*%w[.log .tmp .bak]) ||
        (path.end_with?(".lock") && path != "Cargo.lock") ||
        path.match?(%r{\Alib/(?:opendal_ruby/\d+\.\d+/)?opendal_ruby\.(?:so|bundle)\z})
    end
    files |= ["Cargo.lock"] if File.file?("Cargo.lock")

    if Dir.exist?("core")
      files += tracked_files_or_glob.call(File.expand_path("core"), ["target"]).map { |path| "core/#{path}" }
    end
    files
  end

  spec.require_paths = ["lib"]
  spec.extensions = ["./Cargo.toml"]

  # Exclude non-Ruby files from RDoc to prevent parsing errors
  spec.rdoc_options = ["--exclude", "Cargo\\..*", "--exclude", "core/", "--exclude", "\\.rs$"]

  spec.requirements = ["Rust >= 1.95"]
  # use a Ruby version which:
  # - supports Rubygems with the ability of compilation of Rust gem
  # - not end of life
  spec.required_ruby_version = ">= 3.3"

  # intentionally skipping rb_sys gem because newer Rubygems will be present
end
