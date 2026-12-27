#pragma once

#include <fcntl.h>
#include <sys/stat.h>

#include <chrono>
#include <ctime>
#include <filesystem>

namespace epochflow::testing {

// Sets the file's modification time `age` into the past. False if it is gone.
inline bool AgeFile(const std::filesystem::path& path,
                    std::chrono::seconds age = std::chrono::hours{1}) {
  timespec times[2] = {{0, UTIME_OMIT}, {std::time(nullptr) - age.count(), 0}};
  return ::utimensat(AT_FDCWD, path.c_str(), times, 0) == 0;
}

}  // namespace epochflow::testing
