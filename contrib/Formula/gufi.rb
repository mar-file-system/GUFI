# This file is part of GUFI, which is part of MarFS, which is released
# under the BSD license.
#
#
# Copyright (c) 2017, Los Alamos National Security (LANS), LLC
# All rights reserved.
#
# Redistribution and use in source and binary forms, with or without modification,
# are permitted provided that the following conditions are met:
#
# 1. Redistributions of source code must retain the above copyright notice, this
# list of conditions and the following disclaimer.
#
# 2. Redistributions in binary form must reproduce the above copyright notice,
# this list of conditions and the following disclaimer in the documentation and/or
# other materials provided with the distribution.
#
# 3. Neither the name of the copyright holder nor the names of its contributors
# may be used to endorse or promote products derived from this software without
# specific prior written permission.
#
# THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND
# ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED
# WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE DISCLAIMED.
# IN NO EVENT SHALL THE COPYRIGHT HOLDER OR CONTRIBUTORS BE LIABLE FOR ANY DIRECT,
# INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING,
# BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE,
# DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF
# LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE
# OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE OF THIS SOFTWARE, EVEN IF
# ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
#
#
# From Los Alamos National Security, LLC:
# LA-CC-15-039
#
# Copyright (c) 2017, Los Alamos National Security, LLC All rights reserved.
# Copyright 2017. Los Alamos National Security, LLC. This software was produced
# under U.S. Government contract DE-AC52-06NA25396 for Los Alamos National
# Laboratory (LANL), which is operated by Los Alamos National Security, LLC for
# the U.S. Department of Energy. The U.S. Government has rights to use,
# reproduce, and distribute this software.  NEITHER THE GOVERNMENT NOR LOS
# ALAMOS NATIONAL SECURITY, LLC MAKES ANY WARRANTY, EXPRESS OR IMPLIED, OR
# ASSUMES ANY LIABILITY FOR THE USE OF THIS SOFTWARE.  If software is
# modified to produce derivative works, such modified software should be
# clearly marked, so as not to confuse it with the version available from
# LANL.
#
# THIS SOFTWARE IS PROVIDED BY LOS ALAMOS NATIONAL SECURITY, LLC AND CONTRIBUTORS
# "AS IS" AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO,
# THE IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE
# ARE DISCLAIMED. IN NO EVENT SHALL LOS ALAMOS NATIONAL SECURITY, LLC OR
# CONTRIBUTORS BE LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL,
# EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT
# OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS
# INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN
# CONTRACT, STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING
# IN ANY WAY OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY
# OF SUCH DAMAGE.



class Gufi < Formula
  desc "General-purpose filesystem metadata indexing and querying tools"
  homepage "https://github.com/mar-file-system/GUFI"
  license all_of: ["BSD-3-Clause", "LANL"]
  head "https://github.com/mar-file-system/GUFI.git", branch: "main"

  option "with-bash-completion", "Include the bash completion script"
  option "with-latex", "Build the LaTeX documentation"
  option "with-presidio", "Build the presidio plugin"
  option "without-ai", "Disable AI support"
  option "without-jemalloc", "Do not build and link jemalloc"
  option "without-qptpool-swap", "Disable QueuePerThreadPool swapping"

  depends_on "autoconf" => :build
  depends_on "automake" => :build
  depends_on "bash" => :build
  depends_on "cmake" => :build
  depends_on "gpatch" => :build
  depends_on "llvm" => :build
  depends_on "make" => :build
  depends_on "pkg-config" => :build

  depends_on "bash-completion@2" if build.with? "bash-completion"
  depends_on "curl" => :build if build.with? "presidio"
  depends_on "libomp" if build.with? "ai"

  depends_on "cjson"
  depends_on "coreutils"
  depends_on "diffutils"
  depends_on "findutils"
  depends_on "flock"
  depends_on "gnu-sed"
  depends_on "grep"
  depends_on "pcre2"
  depends_on "python@3"
  depends_on "sqlite"
  depends_on "zlib"

  def install
    ENV["CC"] = "#{Formula["llvm"].opt_bin}/clang"
    ENV["CXX"] = "#{Formula["llvm"].opt_bin}/clang++"

    # dependencies can always build in parallel
    dep_build_threads = [Etc.nprocessors - 1, 1].max

    python = Formula["python@3"]
    odie "GUFI requires Python 3.9 or newer" if python.version < "3.9"

    # GUFI cannot build in parallel if latex docs are enabled
    build_threads = [Etc.nprocessors - 1, 1].max

    ENV.prepend_path "PATH", "/Library/Tex/texbin"
    if build.with?("latex")
      if !which("pdflatex")
        odie "BasicTeX with pdflatex is required for LaTeX documentation; " \
             "the BasicTeX cask cannot be installed automatically by a formula"
      end
      build_threads = 1
    end

    %w[
      autoconf
      automake
      bash
      cmake
      gpatch
      llvm
      make
      pkg-config

      coreutils
      diffutils
      findutils
      flock
      gnu-sed
      grep
      python@3
      sqlite
    ].each do |formula|
      path = if OS.mac? && %w[coreutils findutils gnu-sed gpatch grep make].include?(formula)
        Formula[formula].opt_libexec / "gnubin"
      else
        Formula[formula].opt_bin
      end
      ENV.prepend_path "PATH", path
    end

    args = std_cmake_args + [
      "-DBASH_COMPLETION=#{build.without?("bash-completion") ? "OFF" : "ON"}",
      "-DCONFIG=#{prefix}/etc/config",
      "-DDEP_AI=#{build.without?("ai") ? "OFF" : "ON"}",
      "-DDEP_BUILD_THREADS=#{dep_build_threads}",
      "-DDEP_INSTALL_PREFIX=#{prefix}/deps",
      "-DDEP_USE_JEMALLOC=#{build.without?("jemalloc") ? "OFF" : "ON"}",
      "-DLATEX_BUILD=#{build.with?("latex") ? "ON" : "OFF"}",
      "-DPRESIDIO_PLUGIN=#{build.without?("presidio") ? "OFF" : "ON"}",
      "-DQPTPOOL_SWAP=#{build.without?("qptpool-swap") ? "OFF" : "ON"}",
    ]

    if OS.mac?
      args += [
        "-DCMAKE_OSX_SYSROOT=macosx",
      ]
    end

    # configure, build, and install
    system "cmake", "-S", ".", "-B", "build", *args
    system "cmake", "--build", "build", "--parallel", build_threads
    system "cmake", "--install", "build"

    # move shared libraries into lib
    lib.install Dir["#{prefix}/deps/*/lib/lib*"]
    lib.install Dir["#{prefix}/deps/sqlite-lembed/lib/lembed0.*"]
    lib.install Dir["#{prefix}/deps/sqlite-vec/lib/vec0.*"]
    rm_rf prefix/"deps"

    # Python modules must be importable by scripts in bin
    bin.install Dir["#{prefix}/lib/gufi_common.py", "#{prefix}/lib/gufi_config.py"]

    # config file installed as config.example, copy to expected name
    cp prefix/"etc/config.example", prefix/"etc/config"
  end

  test do
    assert_match version.to_s, shell_output("#{bin}/gufi_query --version")
    assert_match version.to_s, shell_output("#{bin}/gufi_stat_bin --version")
    assert_match version.to_s, shell_output("#{bin}/gufi_find --version")

    source = testpath / "source"
    index = testpath / "index"
    source.mkpath
    (source / "file").write "file\n"
    system bin / "gufi_dir2index", source, index

    assert_equal "1\n", pipe_output(
      "#{Formula["sqlite"].opt_bin}/sqlite3 :memory:",
      <<~SQL,
        .load #{lib}/gufi_vt
        CREATE VIRTUAL TABLE temp.gufi USING gufi_vt(index='#{index}', E='SELECT name FROM pentries;');
        SELECT count(*) FROM gufi;
      SQL
    )
  end
end
