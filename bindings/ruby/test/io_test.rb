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

require "delegate"
require "test_helper"
require "tmpdir"

class IOTest < ActiveSupport::TestCase
  setup do
    @root = Dir.mktmpdir
    File.write(
      "#{@root}/sample",
      <<~EOF
        Sample data for testing
        A line after title
      EOF
    )
    @op = OpenDal::Operator.new("fs", {"root" => @root})
    @io_read = @op.open("sample", "r")
    @io_write = @op.open("sample_write", "w")
  end

  teardown do
    @io_read.close
    @io_write.close
    FileUtils.remove_entry(@root) if File.exist?(@root)
  end

  test "#binmode enables binary mode" do
    assert_not @io_read.binmode?
    assert_nil @io_read.binmode
    assert @io_read.binmode?
  end

  test "#close closes the stream" do
    assert_not @io_read.closed?
    assert_nil @io_read.close
    assert @io_read.closed?
    assert @io_read.closed_read?
  end

  test "#close_write leaves a reader open until #close_read" do
    assert_not @io_read.closed_read?
    assert @io_read.closed_write?
    assert_nil @io_read.close_write
    assert_not @io_read.closed_read?
    assert_equal "Sample", @io_read.read(6)

    assert_nil @io_read.close_read
    assert @io_read.closed_read?
    assert @io_read.closed?
  end

  test "#close_read leaves a writer open until #close_write commits its data" do
    assert @io_write.closed_read?
    assert_nil @io_write.close_read
    assert_not @io_write.closed_write?
    @io_write.write("written")

    assert_nil @io_write.close_write
    assert @io_write.closed_write?
    assert @io_write.closed?
    assert_equal "written", File.read("#{@root}/sample_write")
  end

  test "#read reads" do
    result = @io_read.read

    assert_equal "Sample data for testing\nA line after title\n", result
    assert_equal Encoding.default_external, result.encoding
  end

  test "#read reads with nil" do
    result = @io_read.read(nil)

    assert_equal "Sample data for testing\nA line after title\n", result
  end

  test "#read reads with size" do
    result = @io_read.read(6)

    assert_equal "Sample", result
  end

  test "#read with a huge size returns remaining bytes without over-allocating" do
    result = @io_read.read(2**62)

    assert_equal "Sample data for testing\nA line after title\n", result
    assert_nil @io_read.read(2**62)
  end

  test "#read raises ArgumentError with -1" do
    err = assert_raise(ArgumentError) { @io_read.read(-1) }

    assert_equal "negative length -1 given", err.message
  end

  test "#read with zero size returns an empty string without moving the stream" do
    buffer = +"héllo"

    assert_equal "", @io_read.read(0)
    result = @io_read.read(0, buffer)
    assert_equal "", result
    assert_same buffer, result
    assert_equal Encoding::UTF_8, result.encoding
    assert_equal Encoding::UTF_8, buffer.encoding
    assert_equal 0, @io_read.pos
    assert_equal "Sample", @io_read.read(6)

    @io_read.read
    assert @io_read.eof?

    buffer = +"héllo"
    result = @io_read.read(0, buffer)
    assert_equal "", result
    assert_same buffer, result
    assert_equal Encoding::UTF_8, result.encoding
    assert_equal 43, @io_read.pos
  end

  test "#read with zero size raises on a closed stream" do
    @io_read.close

    assert_raise(RuntimeError) { @io_read.read(0) }
  end

  test "#read with zero size raises on a write-only stream" do
    assert_raise(RuntimeError) { @io_write.read(0) }
  end

  test "#read reads to a buffer" do
    buffer = +"hi " # unfreezes string literal
    result = @io_read.read(6, buffer)

    assert_equal "Sample", result
    assert_equal "hi Sample", buffer
  end

  test "#read with a buffer clears the buffer at EOF" do
    @io_read.read

    buffer = +"stale"
    result = @io_read.read(10, buffer)

    assert_nil result
    assert_equal "", buffer
  end

  test "#read with a frozen buffer raises FrozenError without poisoning the stream" do
    frozen = "frozen"

    assert_raise(FrozenError) { @io_read.read(6, frozen) }
    assert_equal 0, @io_read.tell
    assert_raise(FrozenError) { @io_read.read(nil, frozen) }
    assert_equal 0, @io_read.tell
    assert_raise(FrozenError) { @io_read.read(0, frozen) }
    assert_equal 0, @io_read.tell

    assert_equal "Sample", @io_read.read(6)
    assert_nothing_raised { @io_read.close }
  end

  test "#write writes" do
    @io_write.write("This is a sentence.")
    @io_write.close
    assert_equal "This is a sentence.", File.read("#{@root}/sample_write")
  end

  test "#write and #read round-trip binary data" do
    payload = "\xff\xfe\x00\x01".b

    written = @io_write.write(payload)
    @io_write.close
    assert_equal payload.bytesize, written

    reader = @op.open("sample_write", "rb")
    data = reader.read
    reader.close
    assert_equal payload, data
    assert_equal Encoding::ASCII_8BIT, data.encoding

    dst = @op.open("sample_write_copy", "wb")
    dst.write(data)
    dst.close
    assert_equal payload, @op.read("sample_write_copy")
  end

  test "open in append mode appends to existing file" do
    @op.write("log", "previous")

    io = @op.open("log", "a")
    io.write("new")
    io.close

    assert_equal "previousnew", @op.read("log")
  end

  test "open in append mode accepts integer flags" do
    @op.write("log", "previous")

    io = @op.open("log", File::WRONLY | File::APPEND)
    io.write("new")
    io.close

    assert_equal "previousnew", @op.read("log")
  end

  test "open in append mode creates missing file" do
    io = @op.open("created", "a")
    io.write("data")
    io.close

    assert_equal "data", @op.read("created")
  end

  test "open in append mode raises Unsupported without append capability" do
    op = OpenDal::Operator.new("memory", {})
    assert_not op.capability.write_can_append

    op.write("log", "previous")

    err = assert_raise(RuntimeError) { op.open("log", "a") }
    assert_match(/Unsupported/, err.message)
    assert_equal "previous", op.read("log")
  end

  test "open in exclusive mode fails when file exists" do
    @op.write("log", "previous")

    err = assert_raise(RuntimeError) do
      io = @op.open("log", "wx")
      io.write("new")
      io.close
    end

    assert_match(/ConditionNotMatch/, err.message)
    assert_equal "previous", @op.read("log")
  end

  test "open in exclusive mode creates missing file" do
    io = @op.open("created", "wx")
    io.write("data")
    io.close

    assert_equal "data", @op.read("created")
  end

  test "open in read-write mode raises ArgumentError" do
    assert_raise(ArgumentError) { @op.open("sample", "r+") }
    assert_raise(ArgumentError) { @op.open("sample", "w+") }
    assert_raise(ArgumentError) { @op.open("sample", "a+") }
  end

  test "open in append mode is not supported for reading" do
    @op.write("log", "previous")

    io = @op.open("log", "a")
    err = assert_raise(RuntimeError) { io.read }
    io.close

    assert_match(/write-only/, err.message)
  end

  test "#readline reads a line" do
    line = @io_read.readline

    assert_equal "Sample data for testing\n", line
    assert_equal Encoding.default_external, line.encoding
  end

  test "#readline reads binary lines and raises EOFError at EOF" do
    File.binwrite("#{@root}/binary_lines", "ab\xff\xfe\ncd\n".b)
    io = @op.open("binary_lines", "rb")

    line = io.readline
    assert_equal "ab\xff\xfe\n".b, line
    assert_equal Encoding::ASCII_8BIT, line.encoding
    assert_equal "cd\n".b, io.readline
    assert_raise(EOFError) { io.readline }
    io.close
  end

  test "#readlines reads all lines" do
    lines = @io_read.readlines

    assert_equal ["Sample data for testing\n", "A line after title\n"], lines
    assert_equal Encoding.default_external, lines.first.encoding
  end

  test "#tell returns position" do
    assert_equal 0, @io_read.tell
  end

  test "#seek raises on underflow and overflow" do
    i64_min = -(1 << 63)
    i64_max = (1 << 63) - 1

    err = assert_raise(RuntimeError) { @io_read.seek(i64_min, IO::SEEK_CUR) }
    assert_match(/before start/, err.message)
    assert_equal 0, @io_read.tell

    @io_read.seek(5, IO::SEEK_SET)
    err = assert_raise(RuntimeError) { @io_read.seek(i64_min, IO::SEEK_END) }
    assert_match(/before start/, err.message)
    assert_equal 5, @io_read.tell

    err = assert_raise(RuntimeError) { @io_read.seek(i64_max, IO::SEEK_END) }
    assert_match(/overflow/i, err.message)
    assert_equal 5, @io_read.tell

    @io_read.seek(2**62, IO::SEEK_SET)
    assert_equal 2**62, @io_read.tell
    err = assert_raise(RuntimeError) { @io_read.seek(2**62, IO::SEEK_CUR) }
    assert_match(/overflow/i, err.message)
    assert_equal 2**62, @io_read.tell
  end

  test "#pos= moves position" do
    @io_read.pos = 5

    assert_equal 5, @io_read.pos
  end

  test "#rewind moves position to start" do
    @io_read.pos = 5
    @io_read.rewind

    assert_equal 0, @io_read.pos
  end

  test "#eof returns" do
    assert_not @io_read.eof
  end

  test "#eof? returns" do
    @io_read.read
    assert @io_read.eof?
  end

  test "#eof? preserves the stream position" do
    @io_read.read(1)

    assert_not @io_read.eof?
    assert_equal 1, @io_read.pos
    assert_equal "ample data for testing\nA line after title\n", @io_read.read
    assert @io_read.eof?
  end

  test "#eof? returns true when positioned past EOF" do
    @io_read.seek(100, IO::SEEK_SET)

    assert @io_read.eof?
    assert_equal 100, @io_read.pos
  end

  test "#length returns" do
    assert_equal 43, @io_read.length
  end

  test "#length restores stream position" do
    @io_read.seek(5, IO::SEEK_SET)

    assert_equal 43, @io_read.length
    assert_equal 5, @io_read.pos
  end

  test "#size returns" do
    assert_equal 43, @io_read.size
  end

  test "#path, #to_io, #isatty, #tty?, and #inspect" do
    assert_equal "sample", @io_read.path
    assert_same @io_read, @io_read.to_io
    assert_not @io_read.isatty
    assert_not @io_read.tty?
    assert_equal "#<OpenDal::IO:sample>", @io_read.inspect

    @io_read.close
    assert_equal "#<OpenDal::IO:sample (closed)>", @io_read.inspect
    assert_raise(IOError) { @io_read.isatty }
    assert_raise(IOError) { @io_read.tty? }
  end

  test "#flush and #sync / #sync=" do
    assert_same @io_read, @io_read.flush
    assert_not @io_read.sync
    assert_equal true, (@io_read.sync = true)
    assert @io_read.sync
    assert_equal false, (@io_read.sync = false)
    assert_not @io_read.sync

    @io_write.sync = true
    assert @io_write.sync
    @io_write.write("flushed")
    assert_same @io_write, @io_write.flush
    @io_write.close
    assert_equal "flushed", File.read("#{@root}/sample_write")

    @io_read.close
    assert_raise(IOError) { @io_read.flush }
    assert_raise(IOError) { @io_read.sync }
    assert_raise(IOError) { @io_read.sync = true }
  end

  test "#seek supports default whence and Symbol whence" do
    assert_equal 0, @io_read.seek(7)
    assert_equal 7, @io_read.pos
    assert_equal "data", @io_read.read(4)

    assert_equal 0, @io_read.seek(1, :CUR)
    assert_equal "for", @io_read.read(3)

    assert_equal 0, @io_read.seek(-6, :END)
    assert_equal "title\n", @io_read.read

    assert_equal 0, @io_read.seek(0, :SET)
    assert_equal "Sample", @io_read.read(6)

    assert_raise(ArgumentError) { @io_read.seek(0, :INVALID) }
  end

  test "#lineno tracks lines and resets on #rewind" do
    assert_equal 0, @io_read.lineno
    assert_equal "Sample data for testing\n", @io_read.gets
    assert_equal 1, @io_read.lineno
    assert_equal "A line after title\n", @io_read.readline
    assert_equal 2, @io_read.lineno

    assert_nil @io_read.gets
    assert_equal 2, @io_read.lineno

    assert_equal 42, (@io_read.lineno = 42)
    assert_equal 42, @io_read.lineno

    assert_equal 0, @io_read.rewind
    assert_equal 0, @io_read.lineno

    assert_raise(IOError) { @io_write.lineno }
    assert_raise(IOError) { @io_write.lineno = 1 }
    @io_read.close
    assert_raise(IOError) { @io_read.lineno }
    assert_raise(IOError) { @io_read.lineno = 1 }
  end

  test "#gets and #readline use $/ and update the caller's last line and line number" do
    separator, number = $/, $.
    $/ = " "
    $. = 42

    assert_equal "", @io_read.gets(0)
    assert_equal "", $_
    assert_equal 42, $.
    assert_equal "Sam", @io_read.gets(3)
    assert_equal "Sam", $_
    assert_equal 42, $.
    line = @io_read.readline(chomp: true)
    assert_equal "ple", line
    assert_same line, $_
    assert_equal 1, $.
    assert_equal "data ", @io_read.gets(20)
    assert_equal 2, $.
    assert_equal "for testing\n", @io_read.gets("\n")
    assert_equal "A line after title\n", @io_read.gets(nil)
    assert_raise(EOFError) { @io_read.readline }
    assert_nil $_
    assert_equal 4, $.
    $_ = "previous"
    assert_nil @io_read.gets
    assert_nil $_
    assert_equal 4, $.
  ensure
    $/, $. = separator, number
  end

  test "#readlines and #each_line use $/ and update $. without changing $_" do
    separator, number = $/, $.
    $_ = "previous"
    $/ = " testing\n"
    assert_equal ["Sample data for", "A line after title\n"], @io_read.readlines(100, chomp: true)
    assert_equal 2, $.
    assert_empty @io_read.readlines
    assert_equal "previous", $_

    @io_read.rewind
    lines = @io_read.each_line
    $/ = nil
    assert_equal [File.read("#{@root}/sample")], lines.to_a
    assert_equal 1, $.
    assert_equal "previous", $_
    assert_same @io_read, @io_read.each_line { flunk "unexpected record at EOF" }

    @io_read.rewind
    $/ = " testing\n"
    records = []
    @io_read.each_line do |line|
      records << [line, $., $_]
      $/ = " "
    end
    assert_equal [["Sample data for testing\n", 1, "previous"], ["A line after title\n", 2, "previous"]], records
  ensure
    $/, $. = separator, number
  end

  test "binary reads reject incompatible record separators before consuming input" do
    separator, number = $/, $.
    $/ = "é"
    File.binwrite("#{@root}/records", "aéb")
    @op.open("records", "rb") do |io|
      assert_raise(ArgumentError) { io.gets }
      assert_raise(ArgumentError) { io.gets(0) }
      assert_raise(ArgumentError) { io.readlines("é") }
      assert_equal 0, io.lineno
      assert_equal "aé".b, io.gets("é".b)
    end
  ensure
    $/, $. = separator, number
  end

  test "paragraph mode only chomps a complete paragraph separator" do
    separator, number = $/, $.
    $/ = ""
    File.binwrite("#{@root}/paragraphs", "one\n\ntwo\n")
    @op.open("paragraphs", "rb") do |io|
      assert_equal ["one", "two\n"], io.readlines(chomp: true)
      io.rewind
      assert_equal "one\n", io.gets(4, chomp: true)
      assert_equal 0, io.lineno
    end
  ensure
    $/, $. = separator, number
  end

  test "#gets and #readline support separator, limit, paragraph mode, and chomp" do
    File.binwrite("#{@root}/records", "alpha\r\nbeta\rgamma\n\n\ndelta,epsilon")
    @op.open("records", "r") do |io|
      assert_equal "alpha", io.gets(chomp: true)
      assert_equal "beta\rgamma", io.readline(chomp: true)
      assert_equal "\n", io.gets
      assert_equal "\n", io.gets
      assert_equal "delta", io.gets(",", chomp: true)
      assert_equal "eps", io.gets(nil, 3)
      assert_equal "ilon", io.gets(nil)
      assert_nil io.gets
      assert_raise(EOFError) { io.readline }
    end

    @op.open("records", "r") do |io|
      assert_equal "alpha\r\nbeta\rgamma\n\n", io.gets("")
      assert_equal "delta,epsilon", io.gets("")
      assert_nil io.gets("")
    end

    @op.open("records", "r") do |io|
      assert_equal "alpha\r\nbeta\rgamma", io.gets("", chomp: true)
      assert_equal "delta,epsilon", io.gets("", chomp: true)
    end

    @op.open("sample", "r") do |io|
      assert_equal "", io.gets(0)
      assert_equal 0, io.lineno
      assert_equal "Sam", io.gets(3)
      assert_equal 0, io.lineno
      assert_equal "ple data for testing\n", io.gets(-1)
      assert_equal 1, io.lineno
    end

    # lineno only increments on completed records (delimiter matched or EOF reached before limit)
    File.binwrite("#{@root}/lineno_cases", "abcdef\n")
    @op.open("lineno_cases", "rb") do |io|
      assert_equal "abc", io.gets(3)
      assert_equal 0, io.lineno
      assert_equal "def", io.gets(3)
      assert_equal 0, io.lineno
      assert_equal "\n", io.gets(3)
      assert_equal 1, io.lineno
    end

    File.binwrite("#{@root}/lineno_no_nl", "abcdef")
    @op.open("lineno_no_nl", "rb") do |io|
      assert_equal "abc", io.gets(3)
      assert_equal 0, io.lineno
      assert_equal "def", io.gets(3)
      assert_equal 0, io.lineno
      assert_nil io.gets(3)
      assert_equal 0, io.lineno

      io.rewind
      assert_equal "abcdef", io.gets(10)
      assert_equal 1, io.lineno
    end
  end

  def with_default_encodings(external, internal = nil)
    old_ext = Encoding.default_external
    old_int = Encoding.default_internal
    Encoding.default_external = external if old_ext != external
    Encoding.default_internal = internal if old_int != internal
    yield
  ensure
    Encoding.default_external = old_ext if Encoding.default_external != old_ext
    Encoding.default_internal = old_int if Encoding.default_internal != old_int
  end

  test "#gets respects multi-byte UTF-8 character boundaries with limit" do
    File.binwrite("#{@root}/utf8_limit", "abcé\n".encode("UTF-8"))
    with_default_encodings(Encoding::UTF_8) do
      @op.open("utf8_limit", "r") do |io|
        assert_equal "abc", io.gets(3)
        io.rewind
        # Byte 4 falls inside the 2-byte UTF-8 character "é", so Ruby completes it.
        res = io.gets(4)
        assert_equal "abcé", res
        assert_equal Encoding::UTF_8, res.encoding
      end
    end
  end

  test "#gets supports to_str, to_int, and Float argument coercion" do
    File.binwrite("#{@root}/coerce", "alpha,beta\ngamma\n")

    to_str_obj = Object.new
    def to_str_obj.to_str
      ","
    end

    to_int_obj = Object.new
    def to_int_obj.to_int
      3
    end

    fallback_to_int = Object.new
    def fallback_to_int.to_str
      nil
    end

    def fallback_to_int.to_int
      4
    end

    @op.open("coerce", "r") do |io|
      assert_equal "alpha,", io.gets(to_str_obj)
      assert_equal "bet", io.gets(to_int_obj)
      assert_equal "a\n", io.gets(fallback_to_int)
      assert_equal "ga", io.gets(2.9)
      assert_equal "mm", io.gets("\n", 2.9)
      assert_raise(TypeError) { io.gets(Object.new) }
      assert_raise(TypeError) { io.gets(Object.new, 2) }
      assert_raise(TypeError) { io.gets("\n", Object.new) }
    end
  end

  test "#readlines supports separator, limit, chomp, and rejects zero limit" do
    File.binwrite("#{@root}/lines", "one\r\ntwo\nfive5")
    @op.open("lines", "r") do |io|
      assert_equal ["one", "two", "five5"], io.readlines(chomp: true)
      io.rewind
      assert_equal ["one\r", "\n", "two\n", "five", "5"], io.readlines(4)
      io.rewind
      assert_raise(ArgumentError) { io.readlines(0) }
    end
  end

  test "#getbyte and #readbyte read bytes and handle EOF" do
    assert_equal "S".ord, @io_read.getbyte
    assert_equal "a".ord, @io_read.readbyte

    @io_read.read
    assert_nil @io_read.getbyte
    assert_raise(EOFError) { @io_read.readbyte }

    assert_raise(IOError) { @io_write.getbyte }
    assert_raise(IOError) { @io_write.readbyte }
  end

  test "#getc and #readchar read characters in binary and UTF-8 modes" do
    File.binwrite("#{@root}/chars", "🦀éa".encode("UTF-8"))

    with_default_encodings(Encoding::UTF_8) do
      @op.open("chars", "r") do |io|
        ch1 = io.getc
        assert_equal "🦀", ch1
        assert_equal Encoding::UTF_8, ch1.encoding
        assert_equal "é", io.readchar
        assert_equal "a", io.getc
        assert_nil io.getc
        assert_raise(EOFError) { io.readchar }
      end
    end

    @op.open("chars", "rb") do |io|
      b1 = io.getc
      assert_equal "\xF0".b, b1
      assert_equal Encoding::ASCII_8BIT, b1.encoding
    end
  end

  test "#readpartial reads available chunks, replaces outbuf, and raises EOFError" do
    buf = +"stale"
    res = @io_read.readpartial(6, buf)
    assert_same buf, res
    assert_equal "Sample", res
    assert_equal "Sample", buf

    assert_equal "", @io_read.readpartial(0)
    empty_res = @io_read.readpartial(0, buf)
    assert_same buf, empty_res
    assert_equal "", buf

    # Huge maxlen returns remaining data without over-allocating.
    remaining = @io_read.readpartial(2**62)
    assert_equal " data for testing\nA line after title\n", remaining

    buf = +"stale"
    assert_raise(EOFError) { @io_read.readpartial(10, buf) }
    assert_equal "", buf

    assert_raise(ArgumentError) { @io_read.readpartial(-1) }
    assert_raise(FrozenError) { @io_read.readpartial(4, "frozen") }
    assert_raise(IOError) { @io_write.readpartial(4) }
  end

  test "#pread reads at offset without moving stream position" do
    @io_read.seek(3)
    assert_equal "data", @io_read.pread(4, 7)
    assert_equal 3, @io_read.pos

    buf = +"stale"
    res = @io_read.pread(6, 0, buf)
    assert_same buf, res
    assert_equal "Sample", res
    assert_equal 3, @io_read.pos

    assert_equal "", @io_read.pread(0, 0)
    assert_equal 3, @io_read.pos

    buf = +"stale"
    assert_raise(EOFError) { @io_read.pread(5, 1000, buf) }
    assert_equal "", buf
    assert_equal 3, @io_read.pos

    assert_raise(ArgumentError) { @io_read.pread(-1, 0) }
    assert_raise(Errno::EINVAL) { @io_read.pread(4, -1) }
    assert_raise(FrozenError) { @io_read.pread(4, 0, "frozen") }
    assert_raise(IOError) { @io_write.pread(4, 0) }
  end

  test "#ungetbyte and #ungetc push back bytes LIFO and interact with positioning" do
    assert_equal "Sa", @io_read.read(2)
    assert_nil @io_read.ungetbyte("AB")
    assert_nil @io_read.ungetbyte("CD")
    assert_nil @io_read.ungetbyte(nil)
    assert_equal(-2, @io_read.pos)
    assert_not @io_read.eof?
    assert_equal 43, @io_read.length

    assert_equal "CDABmp", @io_read.read(6)
    assert_equal 4, @io_read.pos

    # Relative SEEK_CUR after pushback matches Ruby File#seek (discards pushback and seeks from underlying offset).
    File.binwrite("#{@root}/seek_pushback", "abcdef")
    @op.open("seek_pushback", "rb") do |io|
      assert_equal "ab", io.read(2)
      io.ungetbyte("ABCD")
      assert_equal(-2, io.pos)
      assert_equal 0, io.seek(2, IO::SEEK_CUR)
      assert_equal 4, io.pos
      assert_equal "ef", io.read
    end

    @io_read.read
    assert @io_read.eof?
    @io_read.ungetbyte(65)
    assert_not @io_read.eof?
    assert_equal 65, @io_read.getbyte
    assert @io_read.eof?

    # Seeking clears pushback buffer.
    @io_read.ungetbyte("ZZ")
    @io_read.seek(0)
    assert_equal "Sample", @io_read.read(6)

    File.binwrite("#{@root}/ungetc_utf8", "x".encode("UTF-8"))
    with_default_encodings(Encoding::UTF_8) do
      @op.open("ungetc_utf8", "r") do |io|
        assert_nil io.ungetc("é")
        assert_nil io.ungetc(0x1F980)
        assert_nil io.ungetc(nil)
        assert_equal "🦀", io.getc
        assert_equal "é", io.getc
        assert_equal "x", io.getc
        assert_nil io.getc
      end
    end
  end

  test "#each, #each_line, #each_byte, #each_char, #each_codepoint, and Enumerable" do
    assert_kind_of Enumerable, @io_read

    lines = []
    ret = @io_read.each_line(chomp: true) { |l| lines << l }
    assert_same @io_read, ret
    assert_equal ["Sample data for testing", "A line after title"], lines

    @io_read.rewind
    assert_equal ["SAMPLE DATA FOR TESTING", "A LINE AFTER TITLE"], @io_read.map { |l| l.chomp.upcase }

    @io_read.rewind
    assert_equal ["A line after title\n"], @io_read.select { |l| l.include?("title") }

    @io_read.rewind
    assert_raise(ArgumentError) { @io_read.each_line(0).to_a }

    File.binwrite("#{@root}/iter_utf8", "Aé🦀".encode("UTF-8"))
    with_default_encodings(Encoding::UTF_8) do
      @op.open("iter_utf8", "r") do |io|
        assert_equal "Aé🦀".bytes, io.each_byte.to_a
        io.rewind
        assert_equal ["A", "é", "🦀"], io.each_char.to_a
        io.rewind
        assert_equal [65, 233, 129408], io.each_codepoint.to_a
      end

      File.binwrite("#{@root}/bad_utf8", "\xFF".b)
      @op.open("bad_utf8", "r") do |io|
        assert_raise(ArgumentError) { io.each_codepoint.to_a }
      end
    end
  end

  test "#write supports zero and multiple arguments including custom #to_s objects" do
    custom = Object.new
    def custom.to_s
      "!"
    end

    assert_equal 0, @io_write.write
    assert_equal 6, @io_write.write("a", 12, :bc, custom)
    @io_write.close

    assert_equal "a12bc!", File.read("#{@root}/sample_write")
  end

  test "#print uses the caller's last line and output separators" do
    field, record = [$,, $\]
    $_ = "last"
    assert_nil @io_write.print("one", 2)
    $, = "|"
    $\ = "!"
    assert_nil @io_write.print
    assert_nil @io_write.print("a", nil, 3)
    custom = Object.new
    def custom.to_s
      $, = "+"
      $\ = "?"
      "value"
    end
    assert_nil @io_write.print(custom, "item")
    @io_write.close
    assert_equal "one2last!a||3!value+item?", File.read("#{@root}/sample_write")
    assert_raise(IOError) { @io_write.print("closed") }
    assert_raise(IOError) { @io_read.print("read-only") }
  ensure
    $,, $\ = field, record
  end

  test "#<<, #putc, #puts, and #printf write formatted output" do
    res = (@io_write << "hi" << " " << 7)
    assert_same @io_write, res
    assert_equal "éx", @io_write.putc("éx")
    assert_equal 65, @io_write.putc(65)
    assert_equal 66.9, @io_write.putc(66.9)
    assert_equal "", @io_write.putc("")
    assert_raise(TypeError) { @io_write.putc(:bad) }
    assert_nil @io_write.puts
    assert_nil @io_write.puts(nil)
    cyclic = ["x"]
    cyclic << cyclic
    assert_nil @io_write.puts(["a", "b\n", cyclic], "")
    assert_nil @io_write.printf("=%03d", 5)
    @io_write.close

    assert_equal "hi 7éAB\n\na\nb\nx\n[...]\n\n=005".b, File.binread("#{@root}/sample_write")
  end

  %w[memory fs].each do |service|
    test "#open rejects coerced encoding modes before writing on #{service}" do
      op = (service == "fs") ? @op : OpenDal::Operator.new("memory", {})
      op.write("existing", "old")
      with_default_encodings(Encoding::UTF_8) do
        mode = SimpleDelegator.new("w:UTF-8")
        assert_raise(ArgumentError) { op.open("existing", mode) { flunk "unexpected writer" } }
        assert_equal "old", op.read("existing")
        assert_raise(ArgumentError) { op.open("existing", mode: mode) { flunk "unexpected writer" } }
        assert_equal "old", op.read("existing")

        text = +"w:UTF-8"
        mutable_mode = Object.new
        mutable_mode.define_singleton_method(:to_str) { text }
        flags = Object.new
        flags.define_singleton_method(:to_int) do
          text.clear
          0
        end
        assert_raise(ArgumentError) do
          op.open("existing", mode: mutable_mode, flags: flags) { flunk "unexpected writer" }
        end
        assert_equal "old", op.read("existing")
      end
    end

    test "#open tries to_int only on the original mode on #{service}" do
      op = (service == "fs") ? @op : OpenDal::Operator.new("memory", {})
      op.write("existing", "old")
      text = Class.new(String) do
        def to_int = File::WRONLY | File::TRUNC
      end.new("r")
      mode = Object.new
      mode.define_singleton_method(:to_str) { text }

      op.open("existing", mode) { |io| assert_equal "old", io.read }
      assert_equal "old", op.read("existing")
      op.open("existing", text) { |io| io.write("new") }
      assert_equal "new", op.read("existing")
    end
  end

  test "#open uses the same coerced mode for validation and opening" do
    mode = Object.new
    modes = ["wb", "w:UTF-8"]
    mode.define_singleton_method(:to_str) { modes.shift }
    @op.open("out", mode: mode) { |io| assert io.binmode? }
    assert_equal ["w:UTF-8"], modes
  end

  test "default and binary modes report Ruby IO encodings and reject explicit encodings or conversion options" do
    assert_equal Encoding.default_external, @io_read.external_encoding
    assert_nil @io_read.internal_encoding
    assert_nil @io_write.external_encoding
    assert_nil @io_write.internal_encoding

    @op.open("wb_test", "wb") do |io|
      assert io.binmode?
      assert_equal Encoding::ASCII_8BIT, io.external_encoding
      assert_nil io.internal_encoding
      io.write("raw\xff".b)
    end
    assert_equal "raw\xff".b, File.binread("#{@root}/wb_test")

    @op.open("wb_test", "rb") do |io|
      assert io.binmode?
      assert_equal Encoding::ASCII_8BIT, io.external_encoding
      assert_nil io.internal_encoding
      data = io.read
      assert_equal "raw\xff".b, data
      assert_equal Encoding::ASCII_8BIT, data.encoding
    end

    @op.open("sample", "r") do |io|
      io.binmode
      assert_equal Encoding::ASCII_8BIT, io.external_encoding
      assert_nil io.internal_encoding
      assert_equal Encoding::ASCII_8BIT, io.read.encoding
    end

    # Text-mode readers track Encoding.default_external when no internal encoding is set.
    File.binwrite("#{@root}/default_enc", "abc\xE9\n".b)
    with_default_encodings(Encoding::UTF_8) do
      @op.open("default_enc", "r") do |io|
        assert_equal Encoding::UTF_8, io.external_encoding
        Encoding.default_external = Encoding::ISO_8859_1
        assert_equal Encoding::ISO_8859_1, io.external_encoding
        data = io.read
        assert_equal Encoding::ISO_8859_1, data.encoding
      end
    end

    # Implicit transcoding via Encoding.default_internal is rejected when it differs from
    # Encoding.default_external, while matching default_external == default_internal succeeds.
    with_default_encodings(Encoding::ISO_8859_1, Encoding::UTF_8) do
      assert_raise(ArgumentError) { @op.open("default_enc", "r") }
    end
    with_default_encodings(Encoding::UTF_8, Encoding::UTF_8) do
      @op.open("sample", "r") do |io|
        assert_equal Encoding::UTF_8, io.external_encoding
        assert_nil io.internal_encoding
        assert_equal Encoding::UTF_8, io.read.encoding
      end
    end

    # Explicit :ENCODING modes and encoding/conversion kwargs are clearly rejected.
    [
      ["sample", "r:UTF-8"],
      ["sample", "r:ISO-8859-1:UTF-8"],
      ["sample", "r:BOM|UTF-8"],
      ["sample", "rb:ASCII-8BIT"],
      ["sample", "r:-"],
      ["out_utf16", "w:UTF-16"],
      ["out_utf16", "wb:UTF-16LE"]
    ].each do |path, mode|
      assert_raise(ArgumentError, "expected ArgumentError for mode #{mode.inspect}") do
        @op.open(path, mode)
      end
    end

    assert_raise(ArgumentError) { @op.open("sample", nil, mode: "r:UTF-8") }
    assert_raise(ArgumentError) { @op.open("sample", "r", external_encoding: "UTF-8") }
    assert_raise(ArgumentError) { @op.open("sample", "r", internal_encoding: "UTF-8") }
    assert_raise(ArgumentError) { @op.open("sample", "r", encoding: "UTF-8") }
    assert_raise(ArgumentError) { @op.open("sample", "r", universal_newline: true) }
    assert_raise(ArgumentError) { @op.open("out_nl", "w", crlf_newline: true) }
    assert_raise(ArgumentError) { @op.open("out_nl", "w", cr_newline: true) }
    assert_raise(ArgumentError) { @op.open("out_nl", "w", newline: :crlf) }
    assert_raise(ArgumentError) { @op.open("out_xml", "w", xml: :attr) }
    assert_raise(ArgumentError) { @op.open("sample", "r", invalid: :replace) }
    assert_raise(ArgumentError) { @op.open("out_undef", "w", undef: :replace) }
  end

  test "#getc and #each_char preserve bytes following invalid UTF-8 prefixes" do
    with_default_encodings(Encoding::UTF_8) do
      [
        "a\xC3b\n".b,
        "a\xE2\x82b\n".b,
        "a\xF0\x9F\x98b\n".b,
        "\xC3\xC3\xA9".b,
        "\xE2\x82".b
      ].each_with_index do |payload, idx|
        name = "invalid_utf8_#{idx}"
        full_path = "#{@root}/#{name}"
        File.binwrite(full_path, payload)

        expected = File.open(full_path, "r") { |f| f.each_char.map(&:bytes) }
        actual = @op.open(name, "r") { |io| io.each_char.map(&:bytes) }
        assert_equal expected, actual, "payload=#{payload.bytes.inspect}"
      end
    end
  end

  test "seeded differential check against Ruby File on fs backend" do
    seed = 2026
    rnd = Random.new(seed)
    alphabet = [97, 98, 99, 10, 13, 0, 195, 169, 226, 130, 255]
    rel_path = "diff_sample"
    full_path = File.join(@root, rel_path)
    seek_discards_pushback = Gem::Version.new(RUBY_VERSION) >= Gem::Version.new("3.4")

    with_default_encodings(Encoding::UTF_8) do
      100.times do |i|
        data = Array.new(rnd.rand(0..32)) { alphabet.sample(random: rnd) }.pack("C*")
        # Round-trip arbitrary byte streams across random write chunk boundaries.
        @op.open(rel_path, "wb") do |io|
          idx = 0
          while idx < data.bytesize
            chunk_len = rnd.rand(1..7)
            io.write(data.byteslice(idx, chunk_len))
            idx += chunk_len
          end
        end
        assert_equal data, File.binread(full_path), "seed=#{seed} case=#{i} write round-trip"

        check = lambda do |label, mode, &action|
          expected = File.open(full_path, mode, &action)
          actual = @op.open(rel_path, mode, &action)
          assert_equal expected, actual, "seed=#{seed} case=#{i} op=#{label} data=#{data.bytes.inspect}"
        end

        check.call(:each_char_utf8, "r") { |io| io.each_char.map(&:bytes) }

        limit = rnd.rand(1..6)
        check.call(:readlines_limit, "rb") { |io| [io.readlines(limit), io.lineno] }
        check.call(:readlines_chomp, "rb") { |io| [io.readlines(chomp: true), io.lineno] }
        check.call(:paragraph_mode, "rb") { |io| [io.readlines(""), io.lineno] }
        check.call(:readpartial_loop, "rb") do |io|
          out = "".b
          out << io.readpartial(limit) until io.eof?
          out
        end

        next if data.empty?

        offset = rnd.rand(0...data.bytesize)
        check.call(:pread_and_pos, "rb") do |io|
          io.read(limit)
          [io.pread(limit, offset), io.tell, io.eof?, io.read]
        end

        push = Array.new(rnd.rand(1..4)) { [65, 66, 67, 10].sample(random: rnd) }.pack("C*")
        read_len = rnd.rand(0..data.bytesize)
        check.call(:pushback_read, "rb") do |io|
          io.read(read_len)
          io.ungetbyte(push)
          io.read
        end
        check.call(:pushback_pos, "rb") do |io|
          io.read(read_len)
          io.ungetbyte(push)
          io.pos
        end

        # Ruby 3.3's File#seek could retain ungetbyte pushback bytes on both SEEK_SET
        # (when seeking to the current underlying offset) and SEEK_CUR (fixed in Ruby 3.4+).
        if seek_discards_pushback
          seek_target = rnd.rand(0..data.bytesize)
          check.call(:pushback_pos_and_seek_set, "rb") do |io|
            io.read(read_len)
            io.ungetbyte(push)
            pos_after_unget = io.pos
            io.seek(seek_target, IO::SEEK_SET)
            [pos_after_unget, io.pos, io.read]
          end

          seek_delta = rnd.rand(1..data.bytesize)
          check.call(:pushback_pos_and_seek_cur, "rb") do |io|
            io.read(read_len)
            io.ungetbyte(push)
            pos_after_unget = io.pos
            io.seek(seek_delta, IO::SEEK_CUR)
            [pos_after_unget, io.pos, io.read]
          end
        end
      end
    end
  end
end
