#include "log_files.h"

namespace log_files
{
std::string withSeparator(const std::string& dir)
{
	if (dir.empty())
		return dir;
	const char last = dir.back();
	if (last == '/' || last == '\\')
		return dir;
#ifdef _WIN32
	// keep the user's style: a path written with '/' gets '/'
	return dir + (dir.find('\\') == std::string::npos && dir.find('/') != std::string::npos ? '/' : '\\');
#else
	return dir + '/';
#endif
}

std::filesystem::path fromUtf8(const std::string& utf8)
{
#ifdef _WIN32
	// u8path is deprecated in C++20; the project is C++17 (replace with path(std::u8string) on upgrade)
	return std::filesystem::u8path(utf8);
#else
	return std::filesystem::path(utf8);
#endif
}

std::string fileName(const std::string& prefix, const std::string& clientId, unsigned pid, const std::string& date)
{
	std::string name = prefix;
	if (!clientId.empty())
		name += clientId + "_";
	return name + std::to_string(pid) + "_" + date + ".log";
}

std::filesystem::path path(const std::string& dir, const std::string& prefix, const std::string& clientId,
                           unsigned pid, const std::string& date)
{
	if (dir.empty())
		return {};
	return fromUtf8(withSeparator(dir) + fileName(prefix, clientId, pid, date));
}

void openAppend(std::ofstream& file, const std::string& dir, const std::string& prefix,
                const std::string& clientId, unsigned pid, const std::string& date)
{
	if (dir.empty())
		return;
	try
	{
		file.open(path(dir, prefix, clientId, pid, date), std::ios_base::app);
	}
	catch (...)
	{
		// invalid UTF-8 or similar: logging is best effort
	}
}
} // namespace log_files
