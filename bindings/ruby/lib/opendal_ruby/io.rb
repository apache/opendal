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

require "English"

module OpenDal
  class IO
    # Reads all remaining lines from the stream into an array.
    #
    # Accepts the same arguments as {#gets}. Updates {#lineno} and `$.` on completed
    # records without modifying `$_`.
    #
    # @param chomp [Boolean] strip the trailing record separator when true
    # @raise [ArgumentError] when `limit` is `0`
    # @return [Array<String>]
    def readlines(*args, chomp: false)
      sep, limit = parse_gets_args(args)
      raise ArgumentError, "invalid limit: 0 for readlines" if limit == 0

      results = []
      chomp_flag = chomp ? true : false
      while (line = _read_record(sep, limit, chomp_flag))
        results << line
      end
      results
    end

    # Yields each line from the stream, or returns an `Enumerator` when no block is given.
    #
    # Accepts the same arguments as {#gets}. Updates {#lineno} and `$.` on completed
    # records without modifying `$_`.
    #
    # @param chomp [Boolean] strip the trailing record separator when true
    # @raise [ArgumentError] when `limit` is `0`
    # @return [OpenDal::IO, Enumerator]
    def each_line(*args, chomp: false)
      return enum_for(:each_line, *args, chomp: chomp) unless block_given?

      sep, limit = parse_gets_args(args)
      raise ArgumentError, "invalid limit: 0 for each_line" if limit == 0

      chomp_flag = chomp ? true : false
      while (line = _read_record(sep, limit, chomp_flag))
        yield line
      end
      self
    end

    alias_method :each, :each_line

    # Yields each 8-bit byte (`Integer`) from the stream, or returns an `Enumerator`.
    # @return [OpenDal::IO, Enumerator]
    def each_byte
      return enum_for(:each_byte) unless block_given?

      while (byte = getbyte)
        yield byte
      end
      self
    end

    # Yields each character (`String`) from the stream, or returns an `Enumerator`.
    # @return [OpenDal::IO, Enumerator]
    def each_char
      return enum_for(:each_char) unless block_given?

      while (char = getc)
        yield char
      end
      self
    end

    # Yields each integer codepoint from the stream, or returns an `Enumerator`.
    # @return [OpenDal::IO, Enumerator]
    def each_codepoint
      return enum_for(:each_codepoint) unless block_given?

      while (char = getc)
        yield char.ord
      end
      self
    end

    # Writes `obj` (converted via `#to_s` if needed) to the stream and returns `self`.
    # @param obj [Object]
    # @return [OpenDal::IO]
    def <<(obj)
      write(obj)
      self
    end

    # Writes a single character (if `obj` is a `String`) or low byte (if `obj` is numeric)
    # and returns `obj`.
    # @param obj [String, Integer]
    # @return [String, Integer]
    def putc(obj)
      if obj.is_a?(String)
        write(obj[0]) unless obj.empty?
      elsif obj.is_a?(Integer)
        write((obj & 0xff).chr(Encoding::ASCII_8BIT))
      elsif obj.respond_to?(:to_int)
        write((obj.to_int & 0xff).chr(Encoding::ASCII_8BIT))
      else
        raise TypeError, "no implicit conversion of #{obj.class} into Integer"
      end
      obj
    end

    # Writes each object to the stream, adding a newline after any entry that does not
    # already end with one. Arrays are written recursively.
    # @return [nil]
    def puts(*objects)
      if objects.empty?
        write("\n")
        return nil
      end

      seen = {}
      objects.each { |obj| puts_object(obj, seen) }
      nil
    end

    # Formats `args` using `Kernel.sprintf` and writes the result to the stream.
    # @param format_string [String]
    # @return [nil]
    def printf(format_string, *args)
      write(Kernel.sprintf(format_string, *args))
      nil
    end

    # Sets the file position to `new_position`.
    # @param new_position [Integer]
    def pos=(new_position)
      seek(new_position, ::IO::SEEK_SET)
    end

    alias_method :pos, :tell
    alias_method :eof?, :eof
    alias_method :size, :length
    alias_method :tty?, :isatty

    # Returns `self`.
    # @return [OpenDal::IO]
    def to_io
      self
    end

    # Returns a human-readable description of this stream.
    # @return [String]
    def inspect
      status = closed? ? " (closed)" : ""
      "#<#{self.class.name}:#{path}#{status}>"
    end

    private

    def parse_gets_args(args)
      case args.length
      when 0
        [$INPUT_RECORD_SEPARATOR, nil]
      when 1
        arg = args[0]
        if arg.nil?
          [nil, nil]
        elsif arg.is_a?(Integer)
          [$INPUT_RECORD_SEPARATOR, arg]
        elsif arg.is_a?(String)
          [arg, nil]
        elsif arg.respond_to?(:to_str)
          [arg.to_str, nil]
        elsif arg.respond_to?(:to_int)
          [$INPUT_RECORD_SEPARATOR, arg.to_int]
        else
          raise TypeError, "no implicit conversion of #{arg.class} into String"
        end
      when 2
        sep_arg, limit_arg = args
        sep = if sep_arg.nil?
          nil
        elsif sep_arg.is_a?(String)
          sep_arg
        elsif sep_arg.respond_to?(:to_str)
          sep_arg.to_str
        else
          raise TypeError, "no implicit conversion of #{sep_arg.class} into String"
        end

        limit = if limit_arg.nil?
          nil
        elsif limit_arg.is_a?(Integer)
          limit_arg
        elsif limit_arg.respond_to?(:to_int)
          limit_arg.to_int
        else
          raise TypeError, "no implicit conversion of #{limit_arg.class} into Integer"
        end

        [sep, limit]
      else
        raise ArgumentError, "wrong number of arguments (given #{args.length}, expected 0..2)"
      end
    end

    def puts_object(obj, seen)
      if obj.nil?
        write("\n")
      elsif obj.is_a?(String)
        write(obj) unless obj.empty?
        write("\n") unless obj.end_with?("\n")
      elsif obj.is_a?(Array) || obj.respond_to?(:to_ary)
        ary = obj.is_a?(Array) ? obj : obj.to_ary
        if seen[ary.object_id]
          write("[...]\n")
        else
          seen[ary.object_id] = true
          begin
            ary.each { |item| puts_object(item, seen) }
          ensure
            seen.delete(ary.object_id)
          end
        end
      else
        str = obj.to_s
        write(str) unless str.empty?
        write("\n") unless str.end_with?("\n")
      end
    end
  end
end
