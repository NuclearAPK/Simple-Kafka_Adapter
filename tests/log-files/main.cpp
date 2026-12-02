// Unit test of src/log_files.* (specs/logging-76.md, R1-R4)
#include "log_files.h"

#include <cstdio>
#include <filesystem>
#include <fstream>
#include <string>

namespace fs = std::filesystem;

namespace
{
int g_checks = 0;
int g_failures = 0;

void check(bool ok, const std::string& what)
{
	++g_checks;
	if (!ok)
		++g_failures;
	std::printf("  %s %s\n", ok ? "ok  " : "FAIL", what.c_str());
}

std::string sep()
{
#ifdef _WIN32
	return "\\";
#else
	return "/";
#endif
}

// writes one line through openAppend and checks the file appeared inside dir
void writesInside(const std::string& dirUtf8, const std::string& label)
{
	const fs::path dir = log_files::fromUtf8(dirUtf8);
	fs::remove_all(dir);
	fs::create_directories(dir);
	{
		std::ofstream f;
		log_files::openAppend(f, dirUtf8, "service_", "cid", 42, "20261202");
		check(f.is_open(), label + ": opened");
		if (f.is_open())
			f << "line" << std::endl;
	}
	check(fs::exists(dir / "service_cid_42_20261202.log"), label + ": file is inside the directory");
	fs::remove_all(dir);
}
} // namespace

int main()
{
	std::printf("R2 separator\n");
	check(log_files::withSeparator("").empty(), "empty stays empty");
	check(log_files::withSeparator("C:\\logs\\") == "C:\\logs\\", "backslash kept");
	check(log_files::withSeparator("/var/log/") == "/var/log/", "slash kept");
#ifdef _WIN32
	check(log_files::withSeparator("C:\\logs") == "C:\\logs\\", "backslash added");
	check(log_files::withSeparator("C:/logs") == "C:/logs/", "slash style kept");
#else
	check(log_files::withSeparator("/var/log") == "/var/log/", "slash added");
#endif

	std::printf("R1 file name\n");
	check(log_files::fileName("consumer_", "", 7, "20230925") == "consumer_7_20230925.log", "without client.id");
	check(log_files::fileName("consumer_", "cls", 7, "20230925") == "consumer_cls_7_20230925.log", "with client.id");
	check(log_files::path("", "consumer_", "", 7, "d").empty(), "no directory: no path");

	std::printf("R3/R4 files\n");
	const std::string base = fs::temp_directory_path().u8string() + sep();
	writesInside(base + "sk-log-files-plain" + sep(), "plain with separator");
	writesInside(base + "sk-log-files-nosep", "plain without separator");
	writesInside(base + u8"sk-log-files Логи журнала" + sep(), "Cyrillic and space");
	writesInside(base + u8"sk-log-files Логи", "Cyrillic without separator");
	{
		std::ofstream f;
		log_files::openAppend(f, "", "service_", "", 1, "d");
		check(!f.is_open(), "empty directory: nothing opened");
		log_files::openAppend(f, base + "sk-log-files-missing" + sep() + "nested" + sep(), "service_", "", 1, "d");
		check(!f.is_open(), "missing directory: not opened, no exception");
	}

	std::printf("\n%d checks, %d failures\n", g_checks, g_failures);
	return g_failures == 0 ? 0 : 1;
}
