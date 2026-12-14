#include "prp/replay/replay_app.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <functional>
#include <limits>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include <boost/asio/bind_executor.hpp>
#include <boost/asio/executor_work_guard.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/signal_set.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/strand.hpp>

#include <google/protobuf/dynamic_message.h>
#include <google/protobuf/struct.pb.h>
#include <google/protobuf/util/json_util.h>

#include "prp/lib.h"
#include "prp/net/client.h"
#include "prp/net/framer.h"
#include "prp/proto/schema.h"
#include "prp/util/log.h"

namespace prp {
namespace {

namespace asio = boost::asio;
using ErrorCode = boost::system::error_code;

constexpr size_t kTotalHighWater = 64ull * 1024 * 1024;
constexpr size_t kStreamQueueLimit = 256ull * 1024 * 1024;
constexpr auto kBackpressureRetry = std::chrono::milliseconds(5);
constexpr unsigned kMaxReconnects = 10;
constexpr int64_t kProgressIntervalNs = 100'000'000;      // in-place refresh: at most every 100 ms
constexpr int64_t kProgressLineIntervalNs = 1'000'000'000;  // line output: at most every 1 s
constexpr int64_t kLargeGapWarnNs = 10'000'000'000;        // warn about waits >= 10 s

bool selected_direction(const Options& options, Direction dir) {
  switch (options.replay_direction) {
    case ReplayDirection::In: return dir == Direction::In;
    case ReplayDirection::Out: return dir == Direction::Out;
    case ReplayDirection::Both: return true;
  }
  return false;
}

std::string format_delay(int64_t ns) {
  int64_t seconds = ns / 1'000'000'000;
  if (seconds < 0) seconds = 0;
  const int64_t hours = seconds / 3600;
  seconds %= 3600;
  const int64_t minutes = seconds / 60;
  seconds %= 60;
  char buf[64];
  if (hours > 0) {
    std::snprintf(buf, sizeof(buf), "%lldh %lldm %llds", static_cast<long long>(hours),
                  static_cast<long long>(minutes), static_cast<long long>(seconds));
  } else if (minutes > 0) {
    std::snprintf(buf, sizeof(buf), "%lldm %llds", static_cast<long long>(minutes),
                  static_cast<long long>(seconds));
  } else {
    std::snprintf(buf, sizeof(buf), "%llds", static_cast<long long>(seconds));
  }
  return buf;
}

// Only well-formed capture-NNNNNN.pcr names take part in the continuity check.
bool capture_chunk_index(const fs::path& path, uint32_t& index) {
  const std::string name = path.filename().string();
  if (name.rfind("capture-", 0) != 0 || path.extension() != ".pcr") return false;
  if (name.size() <= 12) return false;  // "capture-" + ".pcr"
  const std::string digits = name.substr(8, name.size() - 12);
  if (digits.empty() || digits.size() > 6) return false;
  uint32_t value = 0;
  for (char c : digits) {
    if (c < '0' || c > '9') return false;
    value = value * 10 + static_cast<uint32_t>(c - '0');
  }
  index = value;
  return true;
}

std::string direction_name(ReplayDirection dir) {
  switch (dir) {
    case ReplayDirection::In: return "in";
    case ReplayDirection::Out: return "out";
    case ReplayDirection::Both: return "both";
  }
  return "unknown";
}

int64_t scaled_delay_ns(int64_t gap_ns, const Options& options) {
  if (gap_ns <= 0 || options.replay_speed <= 0.0) return 0;
  const double scaled = static_cast<double>(gap_ns) / options.replay_speed;
  double capped = scaled;
  if (options.max_gap.count() > 0) {
    const double cap = static_cast<double>(options.max_gap.count()) * 1'000'000.0;
    if (capped > cap) capped = cap;
  }
  const double kMax = static_cast<double>(std::numeric_limits<int64_t>::max() / 2);
  if (!std::isfinite(capped) || capped >= kMax) return static_cast<int64_t>(kMax);
  if (capped <= 0.0) return 0;
  return static_cast<int64_t>(capped);
}

struct InitMessageSpec {
  std::string type_name;
  bool has_type_id = false;
  uint32_t type_id = 0;
  std::string message_json;
};

bool parse_init_message_json(const std::string& json, const std::string& type_override,
                             InitMessageSpec& out, std::string& err) {
  google::protobuf::Value root;
  const auto status = google::protobuf::util::JsonStringToMessage(json, &root);
  if (!status.ok()) {
    err = std::string(status.message());
    return false;
  }
  if (root.kind_case() != google::protobuf::Value::kStructValue) {
    err = "initial message JSON must be an object";
    return false;
  }
  const auto& fields = root.struct_value().fields();

  const auto type_it = fields.find("type");
  if (type_it != fields.end()) {
    if (type_it->second.kind_case() != google::protobuf::Value::kStringValue) {
      err = "initial message field 'type' must be a string";
      return false;
    }
    out.type_name = type_it->second.string_value();
  }
  if (!type_override.empty()) out.type_name = type_override;

  const auto type_id_it = fields.find("type_id");
  if (type_id_it != fields.end()) {
    if (type_id_it->second.kind_case() != google::protobuf::Value::kNumberValue) {
      err = "initial message field 'type_id' must be a number";
      return false;
    }
    const double v = type_id_it->second.number_value();
    if (!std::isfinite(v) || v < 0 || v > 0xFFFFFFFFull || std::floor(v) != v) {
      err = "initial message field 'type_id' must be an unsigned 32-bit integer";
      return false;
    }
    out.type_id = static_cast<uint32_t>(v);
    out.has_type_id = true;
  }

  const auto msg_it = fields.find("message");
  const bool envelope =
      msg_it != fields.end() && msg_it->second.kind_case() == google::protobuf::Value::kStructValue;
  if (envelope) {
    std::string body;
    const auto body_status = google::protobuf::util::MessageToJsonString(msg_it->second, &body);
    if (!body_status.ok()) {
      err = "could not encode initial message body: " + std::string(body_status.message());
      return false;
    }
    out.message_json = std::move(body);
  } else if (!type_override.empty()) {
    // Body-only mode: the whole JSON object is the message body.
    out.message_json = json;
  } else if (msg_it != fields.end()) {
    err = "initial message field 'message' must be a JSON object";
    return false;
  } else {
    err = "initial message JSON needs a 'message' object (envelope) or --init-type with a message body";
    return false;
  }

  if (out.type_name.empty()) {
    err = "initial message type is missing (set 'type' in the JSON envelope or pass --init-type)";
    return false;
  }
  return true;
}

bool build_init_message_bytes(const Options& options, const Schema& schema,
                              rec::Framing framing,
                              std::vector<uint8_t>& out, std::string& err) {
  if (framing == rec::Framing::Raw) {
    err = "--init-content/--init-content-file is not supported for raw framing";
    return false;
  }

  std::string content = options.init_content;
  if (options.init_content_is_file) {
    if (!read_file(options.init_content, content, err)) {
      err = "cannot read --init-content-file '" + options.init_content + "': " + err;
      return false;
    }
  }

  InitMessageSpec spec;
  if (!parse_init_message_json(content, options.init_type, spec, err)) {
    err = "invalid --init-content: " + err;
    return false;
  }
  if (!spec.has_type_id && options.init_type_id_set) {
    spec.type_id = options.init_type_id;
    spec.has_type_id = true;
  }

  const google::protobuf::Descriptor* descriptor = schema.find_message(spec.type_name);
  if (!descriptor && !options.proto_package.empty()) {
    descriptor = schema.find_message(options.proto_package + "." + spec.type_name);
  }
  if (!descriptor) {
    err = "init message type '" + spec.type_name + "' not found in schema";
    return false;
  }

  google::protobuf::DynamicMessageFactory factory(schema.pool());
  std::unique_ptr<google::protobuf::Message> message(factory.GetPrototype(descriptor)->New());
  if (!json_to_message(spec.message_json, *message, false, err)) {
    err = "invalid --init-content: " + err;
    return false;
  }

  std::string serialized;
  if (!message->SerializeToString(&serialized)) {
    err = "could not serialize initial message";
    return false;
  }

  std::string framed;
  if (framing == rec::Framing::VarintLength) {
    framed = frame_message(serialized);
  } else if (framing == rec::Framing::TypedLengthLE) {
    if (!spec.has_type_id) {
      err = "initial message for typed-length-le framing requires 'type_id' in the JSON envelope";
      return false;
    }
    framed = frame_typed_message(spec.type_id, serialized);
  } else {
    err = "unsupported framing for initial message";
    return false;
  }

  out.assign(framed.begin(), framed.end());
  log_printf(LogLevel::Info,
             "prepared initial replay message type=%s bytes=%zu framing=%s",
             std::string(descriptor->full_name()).c_str(), out.size(), rec::framing_name(framing));
  return true;
}

class ReplayRunner {
 public:
  using Strand = asio::strand<asio::io_context::executor_type>;
  using FinishCallback = std::function<void()>;

  ReplayRunner(const Options& options, asio::io_context& io, FinishCallback finish)
      : options_(options),
        strand_(asio::make_strand(io)),
        timer_(strand_),
        watchdog_(strand_),
        finish_(std::move(finish)) {}

  ReplayRunner(const ReplayRunner&) = delete;
  ReplayRunner& operator=(const ReplayRunner&) = delete;

  Strand& strand() { return strand_; }
  const std::string& failure() const { return failure_; }
  int exit_code() const { return exit_code_; }

  void start() {
    asio::post(strand_, [this] { prepare(); });
  }

  void request_stop(int signal_number) {
    if (completed_) return;
    log_printf(LogLevel::Info, "received signal %d, aborting replay", signal_number);
    for (auto& client : live_clients_) client->abort();
    live_clients_.clear();
    stream_clients_.clear();
    complete(0, "interrupted");
  }

 private:
  struct StreamMeta {
    std::string peer;
    std::string type_name;
  };

  void prepare() {
    if (completed_) return;
    started_ns_ = now_monotonic_ns();
    configure_progress();

    if (!options_.proto_file.empty()) {
      if (!schema_.load(options_.proto_file, options_.proto_paths, failure_)) {
        complete(2, "schema error: " + failure_);
        return;
      }
      schema_loaded_ = true;
    }

    std::string err;
    if (!options_.input_file.empty()) {
      files_.push_back(options_.input_file);
    } else if (!list_capture_files(options_.input_dir, files_, err)) {
      complete(2, err);
      return;
    }
    if (files_.empty()) {
      complete(2, options_.input_dir.string() + " contains no capture-*.pcr files");
      return;
    }

    log_printf(LogLevel::Info, "replaying %zu capture chunk(s) to %s:%u (speed=%s, direction=%s)",
               files_.size(), options_.target_host.c_str(),
               static_cast<unsigned>(options_.target_port),
               options_.replay_speed == 0.0 ? "max" : std::to_string(options_.replay_speed).c_str(),
               direction_name(options_.replay_direction).c_str());

    if (!open_next_file()) return;
    if (options_.init_message_enabled) {
      std::string init_err;
      if (!build_init_message_bytes(options_, schema_, session_framing_, init_bytes_, init_err)) {
        complete(2, init_err);
        return;
      }
    }
    load_next_record();
  }

  // Resolves --progress into the effective display mode. The default (Auto)
  // keeps the in-place line on a terminal, but switches to complete log lines
  // otherwise: Docker Compose and other log pipelines split output on '\n'
  // only, so bare '\r' updates would stay invisible until a file finishes.
  void configure_progress() {
    switch (options_.progress) {
      case ProgressMode::Off:
        progress_enabled_ = false;
        break;
      case ProgressMode::Line:
        progress_enabled_ = true;
        inline_progress_ = false;
        break;
      case ProgressMode::Inline:
        progress_enabled_ = true;
        inline_progress_ = true;
        break;
      case ProgressMode::Auto:
        progress_enabled_ = true;
        inline_progress_ = progress_stderr_is_tty();
        break;
    }
  }

  std::string progress_prefix() const {
    if (files_.size() <= 1) return {};
    return "[" + std::to_string(file_index_ + 1) + "/" + std::to_string(files_.size()) + "] ";
  }

  // Refreshes the progress display for the current capture file.
  // `force` bypasses the throttle (used for the first and last update).
  void update_progress(bool force = false) {
    if (!progress_enabled_ || !reader_.is_open()) return;
    const uint64_t size = reader_.file_size();
    unsigned percent = 100;
    if (size > 0) {
      const uint64_t consumed = std::min(reader_.bytes_consumed(), size);
      percent = static_cast<unsigned>(consumed * 100 / size);
      if (percent > 100) percent = 100;
    }
    const int64_t now = now_monotonic_ns();
    if (!force) {
      if (static_cast<int>(percent) == last_progress_percent_) return;
      const int64_t interval = inline_progress_ ? kProgressIntervalNs : kProgressLineIntervalNs;
      if (now - last_progress_ns_ < interval) return;
    }
    last_progress_percent_ = static_cast<int>(percent);
    last_progress_ns_ = now;
    char tail[16];
    std::snprintf(tail, sizeof(tail), "%3u%%", percent);
    set_progress_line(progress_prefix() + reader_.path().string() + " " + tail, inline_progress_);
  }

  void begin_progress() {
    last_progress_percent_ = -1;
    last_progress_ns_ = 0;
    update_progress(true);
  }

  void finish_progress() {
    if (reader_.is_open()) update_progress(true);
    clear_progress_line();
  }

  bool open_next_file() {
    while (file_index_ < files_.size()) {
      const fs::path& path = files_[file_index_];
      std::string err;
      if (!reader_.open(path, err)) {
        if (options_.strict) {
          complete(1, err);
          return false;
        }
        log_printf(LogLevel::Warn, "skipping unreadable capture %s: %s", path.string().c_str(),
                   err.c_str());
        ++file_index_;
        continue;
      }

      // Missing chunks turn into a long recorded pause at replay time. Make
      // that visible instead of silently waiting (or reconnecting) later.
      uint32_t chunk_index = 0;
      if (capture_chunk_index(path, chunk_index)) {
        if (have_chunk_index_ && chunk_index > last_chunk_index_ + 1) {
          log_printf(LogLevel::Warn,
                     "capture chunks %u..%u are missing before %s; the recorded gap will be "
                     "replayed as a pause",
                     last_chunk_index_ + 1, chunk_index - 1, path.string().c_str());
        }
        last_chunk_index_ = chunk_index;
        have_chunk_index_ = true;
      }

      const rec::FileHeader& header = reader_.header();
      if (!have_session_) {
        session_uuid_ = header.session_uuid;
        session_framing_ = header.framing;
        have_session_ = true;
        if (!validate_schema(header, path)) return false;
      } else {
        if (header.session_uuid != session_uuid_) {
          const std::string message = "capture " + path.string() +
                                      " belongs to a different session (uuid mismatch)";
          if (options_.strict) {
            complete(1, message);
            return false;
          }
          log_printf(LogLevel::Warn, "%s", message.c_str());
        }
        if (header.framing != session_framing_) {
          log_printf(LogLevel::Warn, "capture %s uses framing=%s while the session started with %s",
                     path.string().c_str(), rec::framing_name(header.framing),
                     rec::framing_name(session_framing_));
        }
        if (!validate_schema(header, path)) return false;
      }

      log_printf(LogLevel::Debug, "opened capture %s (%llu record(s) so far)",
                 path.string().c_str(), static_cast<unsigned long long>(records_read_));
      begin_progress();
      file_has_trailer_ = false;
      ++valid_files_;
      return true;
    }

    if (valid_files_ == 0) {
      complete(1, "no readable capture files found");
      return false;
    }
    begin_finish();
    return false;
  }

  bool validate_schema(const rec::FileHeader& header, const fs::path& path) {
    if (!schema_loaded_) return true;
    if (header.proto_sha256 == schema_.digest()) return true;
    const std::string message =
        "capture " + path.string() + " was recorded with a different schema (capture " +
        Sha256::hex(header.proto_sha256) + ", --proto " + Sha256::hex(schema_.digest()) + ")";
    if (options_.strict) {
      complete(1, message);
      return false;
    }
    if (!schema_mismatch_warned_) {
      log_printf(LogLevel::Warn, "%s", message.c_str());
      schema_mismatch_warned_ = true;
    }
    return true;
  }

  void load_next_record() {
    if (completed_ || finishing_) return;
    if (!reader_.is_open() && !open_next_file()) return;

    while (!completed_) {
      CaptureRecord record;
      std::string detail;
      const ReadStatus status = reader_.next(record, detail);
      if (status == ReadStatus::Record) {
        ++records_read_;
        update_progress();
        if (record.type == rec::RecordType::Trailer) file_has_trailer_ = true;
        current_ = std::move(record);
        have_current_ = true;
        compute_schedule();
        schedule_current();
        return;
      }
      if (status == ReadStatus::Eof) {
        finish_progress();
        const std::string path = reader_.path().string();
        if (!file_has_trailer_) {
          const std::string message =
              path + ": capture has no trailer (interrupted recording)";
          if (options_.strict) {
            reader_.close();
            complete(1, message);
            return;
          }
          log_printf(LogLevel::Warn, "%s (replaying the valid prefix)", message.c_str());
          ++damaged_files_;
        }
        reader_.close();
        ++file_index_;
        if (!open_next_file()) return;
        continue;
      }

      finish_progress();
      const std::string message =
          reader_.path().string() + ": damaged capture at record " +
          std::to_string(reader_.records_read()) + ": " + detail;
      reader_.close();
      if (options_.strict) {
        complete(1, message);
        return;
      }
      log_printf(LogLevel::Warn, "%s (replaying the valid prefix)", message.c_str());
      ++damaged_files_;
      ++file_index_;
      if (!open_next_file()) return;
    }
  }

  void compute_schedule() {
    const int64_t now = now_monotonic_ns();
    if (!have_timeline_) {
      have_timeline_ = true;
      timeline_ns_ = now;
      // A record without a wall-clock timestamp must not become the baseline.
      last_ts_ns_ = current_.ts_ns > 0 ? current_.ts_ns : 0;
      return;
    }
    if (current_.ts_ns <= 0) return;  // no timestamp, no pacing
    if (last_ts_ns_ <= 0) {
      last_ts_ns_ = current_.ts_ns;  // establish the baseline late
      return;
    }
    int64_t gap = current_.ts_ns - last_ts_ns_;
    last_ts_ns_ = current_.ts_ns;
    if (gap < 0) gap = 0;
    const int64_t delay = scaled_delay_ns(gap, options_);
    if (delay >= kLargeGapWarnNs && (!large_gap_warned_ || delay > warned_gap_ns_ * 2)) {
      large_gap_warned_ = true;
      warned_gap_ns_ = delay;
      log_printf(LogLevel::Warn,
                 "large recorded gap of %s before %s at speed=%s; the target may close an idle "
                 "connection -- consider --max-gap",
                 format_delay(delay).c_str(), reader_.path().string().c_str(),
                 std::to_string(options_.replay_speed).c_str());
    }
    timeline_ns_ += delay;
  }

  bool backpressured() const {
    size_t total = 0;
    for (const auto& client : live_clients_) total += client->queued_bytes();
    if (total >= kTotalHighWater) return true;
    if (current_.type == rec::RecordType::Data && selected_direction(options_, current_.dir)) {
      const auto it = stream_clients_.find(current_.stream_id);
      if (it != stream_clients_.end() &&
          it->second->queued_bytes() + current_.data.size() >= kStreamQueueLimit) {
        return true;
      }
    }
    return false;
  }

  void schedule_current() {
    if (completed_ || !have_current_) return;
    if (backpressured()) {
      // Do not read ahead while the network cannot keep up. Resync the
      // timeline afterwards so the backlog is not replayed as a burst.
      timeline_ns_ = std::max(timeline_ns_, now_monotonic_ns());
      arm_timer(kBackpressureRetry, [this] { schedule_current(); });
      return;
    }

    const int64_t now = now_monotonic_ns();
    if (timeline_ns_ > now) {
      arm_timer(std::chrono::nanoseconds(timeline_ns_ - now), [this] { dispatch_current(); });
    } else {
      asio::post(strand_, [this] { dispatch_current(); });
    }
  }

  template <typename Rep, typename Period, typename Handler>
  void arm_timer(std::chrono::duration<Rep, Period> delay, Handler handler) {
    timer_.expires_after(delay);
    timer_.async_wait(asio::bind_executor(strand_, [handler = std::move(handler)](const ErrorCode& ec) {
      if (!ec) handler();
    }));
  }

  void dispatch_current() {
    if (completed_ || !have_current_) return;
    const int64_t now = now_monotonic_ns();

    switch (current_.type) {
      case rec::RecordType::StreamOpen: {
        StreamMeta& meta = streams_[current_.stream_id];
        if (meta.peer.empty()) meta.peer = current_.peer;
        if (meta.type_name.empty()) meta.type_name = current_.type_name;
        // A fresh StreamOpen (for example at the start of a new chunk) means
        // the old connection must not be reused. Drop stale entries here so
        // the next Data record creates a new client deterministically.
        const auto it = stream_clients_.find(current_.stream_id);
        if (it != stream_clients_.end() && (it->second->closed() || it->second->closing())) {
          stream_clients_.erase(it);
        }
        break;
      }
      case rec::RecordType::Data: {
        if (selected_direction(options_, current_.dir)) {
          const uint32_t id = current_.stream_id;
          auto it = stream_clients_.find(id);
          std::shared_ptr<ClientConnection> client;
          if (it != stream_clients_.end() && !it->second->closed() && !it->second->closing()) {
            client = it->second;
          } else {
            client = make_client(id);
            stream_clients_[id] = client;
          }
          const size_t size = current_.data.size();
          ++data_records_;
          bytes_replayed_ += size;
          client->write(std::move(current_.data));
        } else {
          ++skipped_data_;
        }
        break;
      }
      case rec::RecordType::StreamClose: {
        const auto it = stream_clients_.find(current_.stream_id);
        if (it != stream_clients_.end()) it->second->close_after_flush();
        break;
      }
      case rec::RecordType::Marker:
      case rec::RecordType::Trailer:
        break;
    }

    // If we fell behind (backpressure, slow disk, timer jitter), start the
    // next gap from now instead of accumulating a growing burst.
    if (now > timeline_ns_) timeline_ns_ = now;
    have_current_ = false;
    current_ = CaptureRecord{};
    load_next_record();
  }

  std::shared_ptr<ClientConnection> make_client(uint32_t stream_id) {
    ClientConfig config;
    config.host = options_.target_host;
    config.port = options_.target_port;
    config.connect_timeout = options_.connect_timeout;
    config.retry_interval = options_.retry_interval;
    config.connect_retries = options_.connect_retries;
    config.max_queue_bytes = kStreamQueueLimit;
    config.close_timeout = options_.finish_timeout;

    auto client = std::make_shared<ClientConnection>(strand_, config);
    live_clients_.insert(client);
    ++streams_created_;

    std::weak_ptr<ClientConnection> weak = client;
    client->set_ready_callback([this, stream_id] {
      if (completed_) return;
      ++stream_connects_;
      log_printf(LogLevel::Debug, "stream %u connected", stream_id);
    });
    client->set_closed_callback([this, stream_id, weak] {
      auto locked = weak.lock();
      if (!locked) return;
      live_clients_.erase(locked);
      const auto it = stream_clients_.find(stream_id);
      if (it != stream_clients_.end() && it->second == locked) stream_clients_.erase(it);
      if (finishing_ && live_clients_.empty()) complete_success();
    });
    client->set_error_callback(
        [this, stream_id, weak](const std::string& message) { on_client_error(stream_id, weak, message); });
    // Drain whatever the target sends back. Without this, a request/response
    // protocol fills the socket buffers and the target drops the connection;
    // a peer close would also stay invisible until the next write.
    client->set_data_callback([this, stream_id](std::vector<uint8_t> bytes) {
      if (completed_) return;
      bytes_received_ += bytes.size();
      log_printf(LogLevel::Debug, "stream %u: discarded %zu response byte(s) from target",
                 stream_id, bytes.size());
    });
    client->start();
    client->start_reading();
    if (!init_bytes_.empty()) {
      client->write(std::vector<uint8_t>(init_bytes_));
      log_printf(LogLevel::Debug, "stream %u: queued initial replay message (%zu bytes)", stream_id,
                 init_bytes_.size());
    }
    return client;
  }

  void on_client_error(uint32_t stream_id, const std::weak_ptr<ClientConnection>& weak,
                       const std::string& message) {
    if (completed_) return;
    auto client = weak.lock();
    if (!client) return;

    const auto it = stream_clients_.find(stream_id);
    const bool current = it != stream_clients_.end() && it->second == client;
    if (!current) {
      // A retired connection failed after its stream was already closed by
      // the recording. It must not abort a healthy replay; just release it.
      log_printf(LogLevel::Warn, "stream %u connection error after it finished: %s", stream_id,
                 message.c_str());
      client->abort();
      return;
    }

    const unsigned reconnects = reconnect_counts_[stream_id];
    if (options_.reconnect && client->connects() > 0 && reconnects < kMaxReconnects) {
      if (client->queued_bytes() == 0 && !client->closing()) {
        // Nothing to resume: a long idle gap may make the target close the
        // connection repeatedly. Drop it and open a fresh one with the next
        // Data record instead of burning through the reconnect budget.
        log_printf(LogLevel::Info,
                   "stream %u target connection closed while idle; the next record will open a "
                   "new connection",
                   stream_id);
        client->abort();
        return;
      }
      reconnect_counts_[stream_id] = reconnects + 1;
      log_printf(LogLevel::Warn, "stream %u lost connection (%s), reconnecting (%u/%u)", stream_id,
                 message.c_str(), reconnects + 1, kMaxReconnects);
      client->restart();
      return;
    }
    fail("stream " + std::to_string(stream_id) + ": " + message);
  }

  void begin_finish() {
    if (completed_ || finishing_) return;
    finishing_ = true;
    if (live_clients_.empty()) {
      complete_success();
      return;
    }
    for (auto& client : live_clients_) client->close_after_flush();
    // Each client owns the same timeout for its FIN/EOF drain. Give it a small
    // margin so a normal close wins over the global watchdog.
    watchdog_.expires_after(options_.finish_timeout + std::chrono::seconds(1));
    watchdog_.async_wait(asio::bind_executor(strand_, [this](const ErrorCode& ec) {
      if (ec || completed_) return;
      fail("timed out waiting for pending writes to drain");
    }));
  }

  void complete_success() {
    if (completed_) return;
    const int64_t elapsed = now_monotonic_ns() - started_ns_;
    log_printf(LogLevel::Info,
               "replay finished: %llu records, %llu data records, %s sent, %s received, "
               "%llu stream(s), %llu connection(s), %llu skipped, %llu damaged file(s), %.3fs",
               static_cast<unsigned long long>(records_read_),
               static_cast<unsigned long long>(data_records_),
               format_bytes(bytes_replayed_).c_str(), format_bytes(bytes_received_).c_str(),
               static_cast<unsigned long long>(streams_created_),
               static_cast<unsigned long long>(stream_connects_),
               static_cast<unsigned long long>(skipped_data_),
               static_cast<unsigned long long>(damaged_files_), static_cast<double>(elapsed) / 1e9);
    complete(0, {});
  }

  void fail(std::string message) {
    if (completed_) return;
    failure_ = std::move(message);
    complete(1, failure_);
  }

  void complete(int code, std::string failure) {
    if (completed_) return;
    clear_progress_line();
    completed_ = true;
    exit_code_ = code;
    if (!failure.empty() && failure_.empty()) failure_ = std::move(failure);
    timer_.cancel();
    watchdog_.cancel();
    for (auto& client : live_clients_) client->abort();
    live_clients_.clear();
    stream_clients_.clear();
    if (finish_) finish_();
  }

  const Options& options_;
  Strand strand_;
  asio::steady_timer timer_;
  asio::steady_timer watchdog_;
  FinishCallback finish_;

  Schema schema_;
  bool schema_loaded_ = false;
  bool schema_mismatch_warned_ = false;

  std::vector<fs::path> files_;
  size_t file_index_ = 0;
  size_t valid_files_ = 0;
  CaptureReader reader_;
  bool file_has_trailer_ = false;
  bool have_chunk_index_ = false;
  uint32_t last_chunk_index_ = 0;
  bool large_gap_warned_ = false;
  int64_t warned_gap_ns_ = 0;
  bool have_session_ = false;
  std::array<uint8_t, 16> session_uuid_{};
  rec::Framing session_framing_ = rec::Framing::VarintLength;

  bool have_current_ = false;
  CaptureRecord current_;
  bool have_timeline_ = false;
  int64_t last_ts_ns_ = 0;
  int64_t timeline_ns_ = 0;

  int last_progress_percent_ = -1;
  int64_t last_progress_ns_ = 0;
  bool progress_enabled_ = true;
  bool inline_progress_ = true;

  std::map<uint32_t, StreamMeta> streams_;
  std::map<uint32_t, std::shared_ptr<ClientConnection>> stream_clients_;
  std::set<std::shared_ptr<ClientConnection>> live_clients_;
  std::map<uint32_t, unsigned> reconnect_counts_;
  std::vector<uint8_t> init_bytes_;

  bool finishing_ = false;
  bool completed_ = false;
  int exit_code_ = 0;
  std::string failure_;
  int64_t started_ns_ = 0;

  uint64_t records_read_ = 0;
  uint64_t data_records_ = 0;
  uint64_t skipped_data_ = 0;
  uint64_t bytes_replayed_ = 0;
  uint64_t bytes_received_ = 0;
  uint64_t stream_connects_ = 0;
  uint64_t streams_created_ = 0;
  uint64_t damaged_files_ = 0;
};

}  // namespace

int run_replay(const Options& options, std::string& err) {
  asio::io_context io;
  auto work = asio::make_work_guard(io);
  bool finished = false;
  auto runner = std::make_shared<ReplayRunner>(options, io, [&work, &io, &finished] {
    finished = true;
    work.reset();
    io.stop();
  });

  asio::signal_set signals(io, SIGINT, SIGTERM);
  signals.async_wait(asio::bind_executor(runner->strand(), [runner](const ErrorCode& ec, int signal_number) {
    if (!ec) runner->request_stop(signal_number);
  }));

  runner->start();
  std::vector<std::thread> io_threads;
  for (unsigned i = 1; i < options.io_threads; ++i) {
    io_threads.emplace_back([&io] { io.run(); });
  }
  io.run();
  for (auto& thread : io_threads) thread.join();

  if (!finished) {
    err = "replay loop terminated unexpectedly";
    return 1;
  }
  err = runner->failure();
  return runner->exit_code();
}

}  // namespace prp
