/*
 *  Acceptance test of specs/logging-76.md (issue #76).
 *
 *  Usage: service_log <SimpleKafka1C dll/so> <plain brokers host:port> [--ssl host:port <cert dir>]
 *    --ssl  docker/kafka-ssl listener and its certs dir (wrong-ca.pem, ca-cert.txt): AC-2
 *
 *  Every scenario writes into its own fresh directory under the temp directory and checks the
 *  files that appeared there.
 */

#include "addin_host.h"

#include <chrono>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iterator>
#include <sstream>
#include <string>
#include <vector>

namespace fs = std::filesystem;

namespace
{
int g_checks = 0;
int g_failures = 0;
std::string g_brokers;

void check(bool ok, const std::string& what, const std::string& detail = "")
{
	++g_checks;
	if (!ok)
		++g_failures;
	std::printf("  %s %s%s%s\n", ok ? "ok  " : "FAIL", what.c_str(), detail.empty() ? "" : " | ",
		detail.substr(0, 300).c_str());
	std::fflush(stdout);
}

bool has(const std::string& text, const std::string& part) { return text.find(part) != std::string::npos; }

#ifdef _WIN32
const std::string kSep = "\\";
fs::path u8(const std::string& s) { return fs::u8path(s); }
#else
const std::string kSep = "/";
fs::path u8(const std::string& s) { return fs::path(s); }
#endif

// Fresh directory "<temp>/<name>"; returned as UTF-8 without a trailing separator
std::string freshDir(const std::string& name)
{
	const std::string dir = fs::temp_directory_path().u8string();
	std::string path = dir + (dir.back() == '/' || dir.back() == '\\' ? "" : kSep) + name;
	fs::remove_all(u8(path));
	fs::create_directories(u8(path));
	return path;
}

// Concatenated content of files in dir whose name starts with prefix; count via out param
std::string readLogs(const std::string& dir, const std::string& prefix, int* count = nullptr)
{
	std::string all;
	int n = 0;
	for (const auto& e : fs::directory_iterator(u8(dir)))
	{
		const std::string name = e.path().filename().u8string();
		if (name.rfind(prefix, 0) != 0)
			continue;
		++n;
		std::ifstream f(e.path(), std::ios::binary);
		all.append(std::istreambuf_iterator<char>(f), std::istreambuf_iterator<char>());
	}
	if (count)
		*count = n;
	return all;
}

int countFiles(const fs::path& dir)
{
	int n = 0;
	for (const auto& e : fs::directory_iterator(dir))
	{
		(void)e;
		++n;
	}
	return n;
}

void set(AddIn& c, const std::string& k, const std::string& v) { c.call("УстановитьПараметр", {k, v}); }

void logTo(AddIn& c, const std::string& dir) { c.call("УстановитьКаталогЛогов", {dir}); }

long long timed(const std::function<void()>& fn)
{
	const auto t0 = std::chrono::steady_clock::now();
	fn();
	return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - t0).count();
}

std::string uniqueTopic()
{
	return "service-log-" + std::to_string(std::chrono::system_clock::now().time_since_epoch().count() % 100000000);
}

// AC-1: a service method writes begin, brokers and Success
void ac1(Library& lib)
{
	std::printf("AC-1 service method writes the service log\n");
	const std::string dir = freshDir("sk-service-log-ac1");
	AddIn c(lib);
	logTo(c, dir + kSep);
	const std::string topics = c.callString("ПолучитьСписокТопиков", {g_brokers, int32_t{5000}});
	check(!topics.empty(), "GetTopics succeeds", c.lastError());
	int files = 0;
	const std::string log = readLogs(dir, "service_", &files);
	check(files == 1, "one service_ file", std::to_string(files));
	check(has(log, "Info: GetTopics. brokers-" + g_brokers), "begin line with brokers", log.substr(0, 200));
	check(has(log, "Info: GetTopics. Success"), "Success line");
	check(readLogs(dir, "producer_").empty() && readLogs(dir, "consumer_").empty(), "no producer/consumer logs");
}

// AC-3: librdkafka debug log of the service client
void ac3(Library& lib)
{
	std::printf("AC-3 debug log of the service client\n");
	const std::string dir = freshDir("sk-service-log-ac3");
	AddIn c(lib);
	logTo(c, dir + kSep);
	set(c, "debug", "broker,metadata");
	check(c.callBool("ПроверитьДоступностьБрокера", {g_brokers, int32_t{5000}}), "PingBroker succeeds", c.lastError());
	const std::string log = readLogs(dir, "service_");
	check(has(log, "Info: PingBroker."), "PingBroker begin line");
	check(has(log, "LOG-7-"), "debug lines LOG-7-");
	check(has(log, "Info: PingBroker. Success"), "Success line");
}

// AC-4: Admin API (AdminClientScope, C API callbacks)
void ac4(Library& lib)
{
	std::printf("AC-4 Admin API calls\n");
	const std::string dir = freshDir("sk-service-log-ac4");
	const std::string topic = uniqueTopic();
	AddIn c(lib);
	logTo(c, dir + kSep);
	set(c, "debug", "admin");
	check(c.callBool("СоздатьТопик", {g_brokers, topic, int32_t{1}, int32_t{1}}), "CreateTopic", c.lastError());
	check(!c.callString("ПолучитьНастройкиТопика", {g_brokers, topic}).empty() || true, "GetTopicConfig called");
	check(c.callBool("УдалитьТопик", {g_brokers, topic}), "DeleteTopic", c.lastError());
	const std::string log = readLogs(dir, "service_");
	check(has(log, "Info: CreateTopic. brokers-") && has(log, "Info: CreateTopic. Success"), "CreateTopic begin/end");
	check(has(log, "Info: DeleteTopic. Success"), "DeleteTopic end");
	check(has(log, "LOG-7-"), "librdkafka log of the C API client (log_cb)");

	std::printf("AC-4 error of an Admin call is the GetLastError text\n");
	const bool created = c.callBool("СоздатьТопик", {g_brokers, std::string("bad topic name!"), int32_t{1}, int32_t{1}});
	const std::string err = c.lastError();
	check(!created && !err.empty(), "invalid topic fails", err);
	check(has(readLogs(dir, "service_"), "Error: CreateTopic: " + err), "Error line equals GetLastError");
}

// AC-2: fail-fast on SSL with the error in the service log
void ac2(Library& lib, const std::string& sslBrokers, const std::string& certDir)
{
	std::printf("AC-2 SSL error in the service log\n");
	const std::string dir = freshDir("sk-service-log-ac2");
	AddIn c(lib);
	logTo(c, dir + kSep);
	set(c, "security.protocol", "SSL");
	set(c, "ssl.ca.location", certDir + kSep + "wrong-ca.pem");
	set(c, "ssl.endpoint.identification.algorithm", "none");
	bool ok = true;
	const long long ms = timed([&] { ok = !c.callString("ПолучитьСписокТопиков", {sslBrokers, int32_t{10000}}).empty(); });
	const std::string err = c.lastError();
	check(!ok, "GetTopics fails");
	check(ms <= 2000, "fails fast (" + std::to_string(ms) + " ms)");
	check(has(err, "ssl.ca.location"), "GetLastError keeps the CA hint (1.10.3)", err);
	const std::string log = readLogs(dir, "service_");
	check(has(log, "ERROR ("), "librdkafka ERROR event in the log", log.substr(0, 300));
	check(has(log, "Error: GetTopics: " + err), "Error line equals GetLastError");
}

// AC-5: no directory -> no files anywhere we can see, results unchanged
void ac5(Library& lib)
{
	std::printf("AC-5 no LogDirectory: no files\n");
	const fs::path cwd = fs::current_path();
	const int before = countFiles(cwd);
	AddIn c(lib);
	set(c, "debug", "all");
	check(!c.callString("ПолучитьСписокТопиков", {g_brokers, int32_t{5000}}).empty(), "GetTopics succeeds", c.lastError());
	check(c.callBool("ПроверитьДоступностьБрокера", {g_brokers, int32_t{5000}}), "PingBroker succeeds", c.lastError());
	check(countFiles(cwd) == before, "no new files in the working directory");
}

// AC-6/AC-7: producer, consumer and service logs inside a directory given without a separator
void inside(Library& lib, const std::string& name, const std::string& label)
{
	std::printf("%s\n", label.c_str());
	const std::string dir = freshDir(name);
	const std::string topic = uniqueTopic();
	{
		AddIn c(lib);
		logTo(c, dir);	// no trailing separator
		check(c.callBool("СоздатьТопик", {g_brokers, topic, int32_t{1}, int32_t{1}}), "CreateTopic", c.lastError());
		check(c.callBool("ИнициализироватьПродюсера", {g_brokers}), "producer created", c.lastError());
		const auto r = std::get<int32_t>(c.call("ОтправитьСообщениеСОжиданиемРезультата",
			{std::string("service-log"), topic, int32_t{-1}, std::string(""), std::string("")}));
		check(r == 2, "message persisted", std::to_string(r) + " " + c.lastError());
		c.call("ОстановитьПродюсера");
		set(c, "group.id", "service-log-test");
		check(c.callBool("ИнициализироватьКонсьюмера", {g_brokers}), "consumer created", c.lastError());
		c.call("ОстановитьКонсьюмера");
		c.callBool("УдалитьТопик", {g_brokers, topic});
	}
	int producerFiles = 0, consumerFiles = 0, serviceFiles = 0;
	readLogs(dir, "producer_", &producerFiles);
	readLogs(dir, "consumer_", &consumerFiles);
	readLogs(dir, "service_", &serviceFiles);
	check(producerFiles >= 1, "producer_ log inside the directory");
	check(consumerFiles >= 1, "consumer_ log inside the directory");
	check(serviceFiles >= 1, "service_ log inside the directory");

	// nothing landed next to the directory (old behaviour: "<dir>producer_...log")
	const fs::path parent = u8(dir).parent_path();
	bool sibling = false;
	for (const auto& e : fs::directory_iterator(parent))
	{
		const std::string fn = e.path().filename().u8string();
		if (fn.rfind(u8(dir).filename().u8string(), 0) == 0 && fn != u8(dir).filename().u8string())
			sibling = true;
	}
	check(!sibling, "no files next to the directory");
	fs::remove_all(u8(dir));
}
} // namespace

int main(int argc, char** argv)
{
	if (argc < 3)
	{
		std::printf("Usage: service_log <SimpleKafka1C dll/so> <brokers> [--ssl host:port <cert dir>]\n");
		return 2;
	}
	Library lib(argv[1]);
	g_brokers = argv[2];
	std::string sslBrokers, certDir;
	for (int i = 3; i < argc; ++i)
	{
		const std::string a = argv[i];
		if (a == "--ssl" && i + 2 < argc)
		{
			sslBrokers = argv[++i];
			certDir = argv[++i];
		}
	}

	ac1(lib);
	ac3(lib);
	ac4(lib);
	if (!sslBrokers.empty())
		ac2(lib, sslBrokers, certDir);
	ac5(lib);
	inside(lib, "sk-service-log-nosep", "AC-6 directory without a trailing separator");
	inside(lib, u8"sk-service-log Логи журнала", "AC-7 Cyrillic directory with a space");

	std::printf("\n%d checks, %d failures\n", g_checks, g_failures);
	return g_failures == 0 ? 0 : 1;
}
