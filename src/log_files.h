#pragma once

// Log file paths of the component (specs/logging-76.md, R1-R4).
// One place builds "<dir><prefix><client.id>_<pid>_<date>.log" for every log the
// component writes, adds a missing directory separator and passes the UTF-8 path
// to the file system as Unicode, so Cyrillic directories work on Windows.

#include <filesystem>
#include <fstream>
#include <string>

namespace log_files
{
// Directory with a trailing separator; "" stays "".
std::string withSeparator(const std::string& dir);

// UTF-8 path -> filesystem path (wide on Windows, bytes unchanged on Linux).
std::filesystem::path fromUtf8(const std::string& utf8);

// File name part: "<prefix>[<clientId>_]<pid>_<date>.log"; date is already formatted.
std::string fileName(const std::string& prefix, const std::string& clientId, unsigned pid, const std::string& date);

// Full path; empty path when dir is empty (logging is off).
std::filesystem::path path(const std::string& dir, const std::string& prefix, const std::string& clientId,
                           unsigned pid, const std::string& date);

// Opens the log for appending. Does nothing when dir is empty; never throws (R4).
void openAppend(std::ofstream& file, const std::string& dir, const std::string& prefix,
                const std::string& clientId, unsigned pid, const std::string& date);
} // namespace log_files
