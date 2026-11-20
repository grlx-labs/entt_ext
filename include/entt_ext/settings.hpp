#pragma once

#include <entt_ext/ecs_fwd.hpp>
// The snapshot functions persistent_data_model's load/save/merge dispatch to
// are defined here (ecs.hpp only declares them), so every user of this header
// needs it visible at the point they instantiate save/load/merge. Including
// it here makes this header self-contained instead of leaving a link error
// for consumers that include it directly.
#include <entt_ext/ecs_persistence.hpp>

#include <spdlog/spdlog.h>

// #include <cereal/archives/json.hpp>
// #include <cereal/archives/msgpack.hpp>
#include <cereal/archives/portable_binary.hpp>

#include <cereal/cereal.hpp>
#include <cereal/types/string.hpp>

#include <boost/asio/awaitable.hpp>

#include <filesystem>
#include <fstream>
#include <functional>
#include <stdexcept>
#include <string>
#include <system_error>

namespace entt_ext {
struct settings_header {

  std::uint32_t version     = 0;
  std::string   app_version = "0.0.0";

  template <typename ArchiveT>
  void serialize(ArchiveT& ar, std::uint32_t const class_version) {
    if (class_version > 0) {
      ar(CEREAL_NVP(version));
      ar(CEREAL_NVP(app_version));
    }
  }
};
} // namespace entt_ext

CEREAL_CLASS_VERSION(entt_ext::settings_header, 1);

namespace entt_ext {
namespace asio = boost::asio;

template <typename... ComponentsT>
struct persistent_data_model {

  template <typename ArchiveT>
  static asio::awaitable<void> load(ArchiveT& archive, entt_ext::ecs& ecs) {
    co_await ecs.load_snapshot<ArchiveT, ComponentsT...>(archive);
  }

  template <typename ArchiveT>
  static asio::awaitable<void> save(ArchiveT& archive, entt_ext::ecs const& ecs) {
    co_await ecs.save_snapshot<ArchiveT, ComponentsT...>(archive);
  }

  template <typename ArchiveT>
  static asio::awaitable<bool> merge(ArchiveT& archive, entt_ext::ecs& ecs) {
    co_return co_await ecs.merge_snapshot<ArchiveT, ComponentsT...>(archive);
  }
};

template <int base_version, typename... SettingsT>
struct settings_collection {

  constexpr static int latest_version = sizeof...(SettingsT) + base_version - 1;

  // Map a snapshot's stored version onto the model table index, bounds-checked.
  // header.version is read raw from disk; a corrupt field or a file written by a
  // newer build (then opened by an older one) would otherwise index the function
  // table out of range — an out-of-bounds read of a function pointer that is
  // then called (UB), which the std::exception catch around load/merge would NOT
  // intercept. Throwing here routes such files through that catch (e.g. the
  // .bak-rename fallback) instead.
  static int model_index(int version) {
    int const idx = version - base_version;
    if (idx < 0 || idx >= static_cast<int>(sizeof...(SettingsT))) {
      throw std::runtime_error("settings_collection: snapshot version " + std::to_string(version)
                               + " out of range [" + std::to_string(base_version) + ", "
                               + std::to_string(latest_version) + "]");
    }
    return idx;
  }

  template <typename ArchiveT>
  static asio::awaitable<void> load(int version, ArchiveT& archive, entt_ext::ecs& ecs) {

    using fptr = asio::awaitable<void> (*)(ArchiveT&, entt_ext::ecs&);

    static constexpr fptr table[] = {SettingsT::load...};
    co_await table[model_index(version)](archive, ecs);

    co_return;
  }

  template <typename ArchiveT>
  static asio::awaitable<void> save(int version, ArchiveT& archive, entt_ext::ecs const& ecs) {

    using fptr = asio::awaitable<void> (*)(ArchiveT&, entt_ext::ecs const&);

    static constexpr fptr table[] = {SettingsT::save...};
    co_await table[model_index(version)](archive, ecs);

    co_return;
  }

  template <typename ArchiveT>
  static asio::awaitable<bool> merge(int version, ArchiveT& archive, entt_ext::ecs& ecs) {

    using fptr = asio::awaitable<bool> (*)(ArchiveT&, entt_ext::ecs&);

    static constexpr fptr table[] = {SettingsT::merge...};

    co_return co_await table[model_index(version)](archive, ecs);
  }
};

// using InputArchiveType  = cereal::MsgpackInputArchive;
// using OutputArchiveType = cereal::MsgpackOutputArchive;
// using InputArchiveType  = cereal::MsgpackInputArchive;
// using OutputArchiveType = cereal::MsgpackOutputArchive;
using InputArchiveType  = cereal::PortableBinaryInputArchive;
using OutputArchiveType = cereal::PortableBinaryOutputArchive;

// A file that fails to deserialize (truncated, corrupted, unreadable version)
// gets moved aside instead of left in place, because the caller falls back to
// an empty/default registry and — for apps with autosave — will write that
// default state back over `filename` shortly after. Without this rename, the
// corrupt file's contents (and any forensic value they had) are gone the
// moment that autosave lands, with no trace anything went wrong beyond a log
// line. `filename + ".corrupt"` is a fixed name (not timestamped) since this
// is a single most-recent-failure artifact, not a rotating history.
inline void preserve_corrupt_file(std::string const& filename, std::exception const& ex) {
  std::string const corrupt_filename = filename + ".corrupt";
  spdlog::error("Failed to load settings '{}': {} — preserving as '{}'", filename, ex.what(),
                corrupt_filename);
  std::error_code ec;
  std::filesystem::rename(filename, corrupt_filename, ec);
  if (ec) {
    spdlog::error("Failed to preserve corrupt settings file '{}' as '{}': {}",
                  filename, corrupt_filename, ec.message());
  }
}

// A known-good backup of a settings file, kept one step behind the live file.
// It is written after every successful load and save, so it always holds the
// most recent snapshot that actually deserialized. On the next boot, when the
// live file fails to deserialize (a crash mid-write, a power loss, a
// corrupted block), the caller restores this backup and retries before ever
// handing back an empty registry — which is what otherwise forces the user to
// re-enter every setting (e.g. every API endpoint) by hand. The fixed name
// (no timestamp) mirrors .corrupt: this is a single most-recent known-good
// artifact, not a rotating history.
inline std::string last_good_path(std::string const& filename) { return filename + ".last_good"; }

// Copy `filename` over its .last_good backup. The live file was just read or
// written successfully, so it is the new known-good snapshot. Written via a
// temp file + rename so a crash mid-copy cannot leave a half-written backup
// that a later boot would restore over a genuinely corrupt live file. A
// failure here only costs the backup (the live file is already safe); it is
// logged, not thrown.
inline void promote_to_last_good(std::string const& filename) {
  std::string const dest = last_good_path(filename);
  std::string const tmp  = dest + ".tmp";
  std::error_code ec;
  std::filesystem::copy_file(
      filename, tmp, std::filesystem::copy_options::overwrite_existing, ec);
  if (ec) {
    spdlog::warn("Failed to write last good backup '{}': {}", dest, ec.message());
    return;
  }
  std::filesystem::rename(tmp, dest, ec);
  if (ec) {
    spdlog::warn("Failed to move last good backup into place '{}': {}", dest, ec.message());
  }
}

// If a .last_good backup exists, copy it back over the (corrupt) live file so
// the caller can re-read it. Returns true when a backup was restored and the
// read should be retried; false when there is nothing to restore, so the
// caller falls through to the plain start-fresh path.
inline bool restore_from_last_good(std::string const& filename) {
  std::string const src = last_good_path(filename);
  if (!std::filesystem::exists(src)) {
    return false;
  }
  std::error_code ec;
  std::filesystem::copy_file(
      src, filename, std::filesystem::copy_options::overwrite_existing, ec);
  if (ec) {
    spdlog::warn("Failed to restore settings from last good backup '{}': {}", src, ec.message());
    return false;
  }
  spdlog::info("Restored settings '{}' from its last good backup", filename);
  return true;
}

// Writes to a temp file in the same directory, then rename()s it over the
// destination. rename() is atomic on POSIX, so a crash mid-write leaves the
// old (still-valid) file untouched instead of a truncated/corrupt one — the
// prior direct-write-in-place version could zero out the settings file if the
// process died between opening it and finishing the write.
template <typename SettingsCollectionT>
asio::awaitable<bool> save(std::string const& filename, entt_ext::ecs const& ecs) {

  std::string const tmp_filename = filename + ".tmp";

  {
    std::ofstream ofs(tmp_filename, std::ios::binary | std::ios::trunc);
    if (!ofs) {
      throw std::runtime_error("Failed to open '" + tmp_filename + "' for writing");
    }
    OutputArchiveType archive(ofs);
    settings_header   header{.version = SettingsCollectionT::latest_version};
    archive(header);

    co_await SettingsCollectionT::save(header.version, archive, ecs);
  } // archive/ofs destroyed here — flushed and closed before the rename below

  std::error_code ec;
  std::filesystem::rename(tmp_filename, filename, ec);
  if (ec) {
    throw std::runtime_error("Failed to rename '" + tmp_filename + "' to '" + filename
                             + "': " + ec.message());
  }

  // The live file is now a known-good snapshot — promote it so the next boot
  // can recover from it if this one later gets corrupted.
  promote_to_last_good(filename);

  co_return true;
}

// Serialize the snapshot into a caller-provided stream instead of a file. The
// registry read still hops to the main thread internally (save_snapshot posts
// there), but with an in-memory stream the only main-thread cost is the cereal
// serialize — no blocking disk I/O. The caller can then write the buffer off the
// main thread. The archive is a local, so it is flushed when this coroutine's
// frame is destroyed (i.e. by the time the co_await on it completes).
template <typename SettingsCollectionT>
asio::awaitable<void> save_to_stream(std::ostream& os, entt_ext::ecs const& ecs) {
  OutputArchiveType archive(os);
  settings_header   header{.version = SettingsCollectionT::latest_version};
  archive(header);
  co_await SettingsCollectionT::save(header.version, archive, ecs);
}

// The outcome of a single settings read: the file deserialized, the backup
// had to be restored to make it so, or neither could be read.
enum class read_result {
  loaded,    // the live file deserialized
  recovered, // the live file was corrupt; the .last_good backup was restored
             // and then deserialized
  failed     // neither the live file nor any backup could be read
};

// Read a settings file once, promoting it to the .last_good backup on success.
// Throws on any failure (undecodable file, unknown version).
template <typename ReadFn>
asio::awaitable<void> read_settings_file(std::string const& filename, entt_ext::ecs& ecs, ReadFn read) {
  std::ifstream    ifs(filename, std::ios::binary);
  InputArchiveType archive(ifs);
  settings_header  header;
  archive(header);
  co_await read(header.version, archive, ecs);
  promote_to_last_good(filename);
  co_return;
}

// A read plus the .last_good recovery: if the live file fails, preserve it as
// .corrupt, restore the backup over it and try once more. Every co_await lives
// in this helper's try blocks; the catch blocks only do sync I/O and logging.
// That matters because GCC rejects co_await inside a catch block of a
// coroutine returning a non-void awaitable (the "await expressions are not
// permitted in handlers" error), so the recovery cannot be inlined into the
// catch of load() or merge() themselves.
template <typename ReadFn>
asio::awaitable<read_result> read_with_recovery(std::string const& filename, entt_ext::ecs& ecs, ReadFn read) {
  try {
    co_await read_settings_file(filename, ecs, read);
    co_return read_result::loaded;
  } catch (std::exception const& ex) {
    preserve_corrupt_file(filename, ex);
    if (!restore_from_last_good(filename)) {
      co_return read_result::failed;
    }
  }
  try {
    co_await read_settings_file(filename, ecs, read);
    co_return read_result::recovered;
  } catch (std::exception const& ex) {
    // The backup was corrupt too. The original is already preserved in
    // .corrupt; log and report the failure.
    spdlog::error("Last good backup for settings '{}' also failed to load: {} — starting fresh", filename,
                  ex.what());
    co_return read_result::failed;
  }
}

template <typename SettingsCollectionT>
asio::awaitable<entt_ext::ecs> load(std::string const& filename) {

  using load_fn = asio::awaitable<void> (*)(int, InputArchiveType&, entt_ext::ecs&);

  entt_ext::ecs ecs;
  if (!std::filesystem::exists(filename)) {
    co_return ecs;
  }
  co_await read_with_recovery(filename, ecs, static_cast<load_fn>(&SettingsCollectionT::load));
  co_return ecs;
}

template <typename SettingsCollectionT>
asio::awaitable<bool> merge(std::string const& filename, entt_ext::ecs& ecs) {

  using merge_fn = asio::awaitable<bool> (*)(int, InputArchiveType&, entt_ext::ecs&);

  if (!std::filesystem::exists(filename)) {
    co_return false;
  }
  co_return co_await read_with_recovery(filename, ecs, static_cast<merge_fn>(&SettingsCollectionT::merge)) !=
            read_result::failed;
}
} // namespace entt_ext