# OSD1

OSD1 is one SQLite database file behind an HTTP API. You send native SQL. The request shape matches the Cloudflare D1 client.

Simple mode is the default. One process owns one database file. Raft mode is optional. The process chooses the mode only at startup. Raft mode copies each committed write to other processes.

[Documentation](https://springwinter-research.github.io/OSD1/) · [Image](https://gallery.ecr.aws/c5l0h3s1/osd1) · [License: MIT](LICENSE)

## Quick start

**1. Start the server**

```bash
docker pull public.ecr.aws/c5l0h3s1/osd1:latest

docker run --rm -p 8080:8080 \
  -e OSD1_API_TOKEN=dev-token \
  -v osd1-data:/data \
  public.ecr.aws/c5l0h3s1/osd1:latest
```

The tags `latest` and `2026-11-30` include `linux/arm64` and `linux/amd64`. This image is simple mode. A set Raft variable makes the process exit. The tag `2026-11-26` is the earlier image. The database file is `/data/osd1.db`. To build from this repo, run `docker compose -f deploy/compose.yml up -d --build`. The Helm chart is `deploy/helm/osd1`. Install steps are on the [operations](docs/operations.md) page.

The `2026-11-30` release has two static Linux binaries. Both omit Raft. `osd1-linux-arm64` is for arm64. `osd1-linux-amd64` is for x86-64.

```bash
curl -fsSL https://raw.githubusercontent.com/SpringWinter-Research/OSD1/main/scripts/install.sh | sh
```

Debian and Ubuntu. The same script packs that binary and installs it with `apt-get`. `sudo apt-get remove osd1` removes the package.

```bash
curl -fsSL https://raw.githubusercontent.com/SpringWinter-Research/OSD1/main/scripts/install.sh | sh -s -- apt
```

macOS and Linux with Homebrew. This compiles the simple-mode binary from the `2026-11-30` tag.

```bash
brew tap springwinter-research/osd1 https://github.com/SpringWinter-Research/OSD1
brew trust springwinter-research/osd1
brew install osd1
```

The release files are also available directly.

```bash
curl -fsSL -o osd1 https://github.com/SpringWinter-Research/OSD1/releases/download/2026-11-30/osd1-linux-arm64
chmod +x osd1
./osd1 new
```

`osd1 new` prints one line on stdout, `http://127.0.0.1:<port>/`, and stays in the foreground. Call `/health` and `/query` on that URL. When `OSD1_DB_PATH` is unset, the file is `./data/<16 hex characters>/osd1.db` and the directory mode is `0700`. When `OSD1_HTTP_ADDR` is unset, the process binds `127.0.0.1:0`. A second `osd1 new` gets another port and another directory. Set either variable to keep that value. The URL is still printed. Plain `osd1` listens on `127.0.0.1:8080`, opens `./data/osd1.db`, and prints no URL. There is no token unless you set `OSD1_API_TOKEN`.

**2. Check that the server is up**

The checks below use port 8080. That is the Docker port and the plain `osd1` port. For `osd1 new`, use the URL the process printed.

```bash
curl -sS http://127.0.0.1:8080/health
```

```json
{"ok":true,"ready":true}
```

Open [http://127.0.0.1:8080/](http://127.0.0.1:8080/) for the table explorer. Sign in with the same bearer token. Leave the token blank when the server has no token. With a root token or an admin token, the Tokens tab creates more tokens. A `read` token can query. A `write` token can also change rows. An `admin` token can change the schema and manage tokens. The secret is shown once.

**3. Run a query**

```bash
curl -sS -H "Authorization: Bearer dev-token" -H "content-type: application/json" \
  -d '{"sql":"SELECT 1 AS n"}' \
  http://127.0.0.1:8080/accounts/a/d1/database/b/query
```

`/query` returns one JSON object for each row. `/raw` returns column names and array rows. `POST /mcp` runs the same SQL for a Model Context Protocol client. Health does not use the token.

From source:

```bash
cargo run -p osd1-server
```

That build includes Raft. `OSD1_DB_PATH` defaults to `./data/osd1.db`. `OSD1_HTTP_ADDR` defaults to `127.0.0.1:8080`. The published binary and the image omit Raft:

```bash
cargo build --release -p osd1-server --no-default-features
```

A Raft variable then makes the process exit before it opens a database. Stderr says `this binary does not include Raft`. `cargo test --workspace` keeps the Raft feature. The page cache is 256 KiB. A client `PRAGMA cache_size` is denied. Details are on the [operations](docs/operations.md) page.

The manual has the status codes, the configuration, raft startup, and the recorded rates: [OSD1 documentation](https://springwinter-research.github.io/OSD1/). The same pages are in `docs/`.

## License

[MIT](LICENSE)
