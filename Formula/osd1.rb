class Osd1 < Formula
  desc "One SQLite database file behind an HTTP API"
  homepage "https://github.com/SpringWinter-Research/OSD1"
  url "https://github.com/SpringWinter-Research/OSD1/archive/refs/tags/2026-11-30.tar.gz"
  sha256 "4e617fb652d067079880bab98ce3157375e0c296d3a84ce2fe265e54bd38a7f1"
  license "MIT"

  depends_on "rust" => :build

  def install
    # The published release is simple mode. Raft stays off.
    system "cargo", "install", *std_cargo_args(path: "crates/osd1-server"), "--no-default-features"
  end

  def caveats
    <<~EOS
      This formula builds simple mode, the same as the 2026-11-30 release.
      A set Raft variable makes the process exit.
      Plain `osd1` listens on 127.0.0.1:8080. `osd1 new` prints one URL.
    EOS
  end

  test do
    assert_predicate bin/"osd1", :executable?
    shell_output("#{bin}/osd1 health", 1)
  end
end
