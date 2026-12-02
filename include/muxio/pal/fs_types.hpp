#pragma once

#include <cstdint>

namespace muxio::pal {

/// Platform-neutral file open flags. `muxio::fs::OpenOptions` aliases this
/// type, so callers keep the same designated-initializer syntax.
struct FileOptions {
    bool read = true;
    bool write = false;
    bool create = false;
    bool truncate = false;
    bool append = false;
    bool create_new = false;
};

/// Platform-neutral result of a metadata query. `muxio::fs::Metadata` aliases
/// this type.
struct FileMetadata {
    std::uint64_t size = 0;
    bool is_file = false;
    bool is_directory = false;
    bool is_symlink = false;
};

} // namespace muxio::pal
