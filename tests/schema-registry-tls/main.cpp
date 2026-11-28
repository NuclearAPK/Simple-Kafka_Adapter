/*
 *  Acceptance test of specs/schema-registry-tls-auth.md (AC-1...AC-12) against the Schema
 *  Registry stub tests/schema-registry-stub/stub.py, which the test starts itself in each mode.
 *
 *  Usage: schema_registry_tls <SimpleKafka1C dll/so> <repo dir> [--brokers host:port]
 *    certificates: <repo>/docker/kafka-ssl/certs (sh gen-certs.sh)
 *    --brokers  a PLAINTEXT broker for AC-11 (schema.registry.* must not reach librdkafka)
 */

#include "addin_host.h"

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <functional>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#ifdef _WIN32
#include <windows.h>
#include <winsock2.h>
#pragma comment(lib, "ws2_32.lib")
#else
#include <arpa/inet.h>
#include <netinet/in.h>
#include <signal.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>
#endif

namespace
{
	int g_checks = 0;
	int g_failures = 0;
	std::string g_repo;
	std::string g_certs;
	std::string g_brokers;
	constexpr int kPort = 18081;
	const std::string kSubject = "orders-value";

#ifdef _WIN32
	const std::string kSep = "\\";
	const std::string kPython = "python";
#else
	const std::string kSep = "/";
	const std::string kPython = "python3";
#endif

	void check(bool ok, const std::string& what, const std::string& detail = "")
	{
		++g_checks;
		if (!ok) ++g_failures;
		std::printf("  %s %s%s%s\n", ok ? "ok  " : "FAIL", what.c_str(), detail.empty() ? "" : " | ", detail.substr(0, 240).c_str());
		std::fflush(stdout);
	}

	bool has(const std::string& text, const std::string& part) { return text.find(part) != std::string::npos; }

	std::string cert(const std::string& name) { return g_certs + kSep + name; }

	std::string readFile(const std::string& path)
	{
		std::ifstream f(path, std::ios::binary);
		std::stringstream s;
		s << f.rdbuf();
		return s.str();
	}

	bool portOpen(int port)
	{
#ifdef _WIN32
		static bool init = [] { WSADATA d; return WSAStartup(MAKEWORD(2, 2), &d) == 0; }();
		(void)init;
		SOCKET s = socket(AF_INET, SOCK_STREAM, 0);
#else
		int s = socket(AF_INET, SOCK_STREAM, 0);
#endif
		sockaddr_in a{};
		a.sin_family = AF_INET;
		a.sin_port = htons(static_cast<unsigned short>(port));
		a.sin_addr.s_addr = htonl(0x7F000001);
		const bool ok = connect(s, reinterpret_cast<sockaddr*>(&a), sizeof(a)) == 0;
#ifdef _WIN32
		closesocket(s);
#else
		close(s);
#endif
		return ok;
	}

	// Stub process in one mode; stopped on destruction
	class Stub
	{
	public:
		explicit Stub(const std::vector<std::string>& extra)
		{
			std::vector<std::string> args = {kPython, g_repo + kSep + "tests" + kSep + "schema-registry-stub" + kSep + "stub.py",
			                                 "--port", std::to_string(kPort)};
			args.insert(args.end(), extra.begin(), extra.end());
#ifdef _WIN32
			std::string cmd;
			for (const auto& a : args) cmd += "\"" + a + "\" ";
			STARTUPINFOA si{};
			si.cb = sizeof(si);
			si.dwFlags = STARTF_USESTDHANDLES;
			si.hStdOutput = nullptr;  // log discarded: the test checks behaviour through the component
			si.hStdError = nullptr;
			running = CreateProcessA(nullptr, &cmd[0], nullptr, nullptr, FALSE, CREATE_NO_WINDOW, nullptr, nullptr, &si, &pi) != 0;
#else
			std::fflush(stdout);  // the child must not flush a copy of our buffered output
			pid = fork();
			if (pid == 0)
			{
				freopen("/dev/null", "w", stdout);
				std::vector<char*> argv;
				for (auto& a : args) argv.push_back(&a[0]);
				argv.push_back(nullptr);
				execvp(argv[0], argv.data());
				_exit(127);
			}
			running = pid > 0;
#endif
			for (int i = 0; running && i < 300 && !portOpen(kPort); ++i)  // up to 15 s: cold Python start
				std::this_thread::sleep_for(std::chrono::milliseconds(50));
		}
		~Stub()
		{
#ifdef _WIN32
			if (running)
			{
				TerminateProcess(pi.hProcess, 0);
				WaitForSingleObject(pi.hProcess, 3000);
				CloseHandle(pi.hProcess);
				CloseHandle(pi.hThread);
			}
#else
			if (running)
			{
				kill(pid, SIGTERM);
				waitpid(pid, nullptr, 0);
			}
#endif
			for (int i = 0; i < 40 && portOpen(kPort); ++i)
				std::this_thread::sleep_for(std::chrono::milliseconds(50));
		}
		bool ok() const { return running && portOpen(kPort); }

	private:
		bool running = false;
#ifdef _WIN32
		PROCESS_INFORMATION pi{};
#else
		pid_t pid = -1;
#endif
	};

	std::vector<std::string> tls() { return {"--cert", cert("registry.crt"), "--key", cert("registry.key")}; }
	std::vector<std::string> plus(std::vector<std::string> a, const std::vector<std::string>& b)
	{
		a.insert(a.end(), b.begin(), b.end());
		return a;
	}

	const std::string kHttp = "http://127.0.0.1:" + std::to_string(kPort);
	const std::string kHttps = "https://127.0.0.1:" + std::to_string(kPort);

	void set(AddIn& c, const char* k, const std::string& v) { c.call("УстановитьПараметр", {std::string(k), v}); }

	// The test CA has no CRL distribution point: schannel cannot check revocation and, with the
	// default "full", rejects the server. Linux (OpenSSL) does not check revocation at all.
	void trustTestCa(AddIn& c)
	{
		set(c, "schema.registry.ssl.ca.location", cert("ca-cert.pem"));
#ifdef _WIN32
		set(c, "schema.registry.ssl.revocation.check", "best_effort");
#endif
	}

	std::string latest(AddIn& c, const std::string& url) { return c.callString("ПолучитьПоследнююСхему", {url, kSubject}); }

	bool schemaOk(const std::string& r) { return has(r, "\"subject\"") && has(r, "Order"); }

	void ac1_http(Library& lib)
	{
		std::printf("AC-1 HTTP without settings\n");
		Stub s({});
		check(s.ok(), "stub started");
		AddIn c(lib);
		check(schemaOk(latest(c, kHttp)), "GetLatestSchema", c.lastError());
		check(has(c.callString("ПолучитьСхемуПоИД", {kHttp, int32_t{1}}), "Order"), "GetSchemaById", c.lastError());
		check(has(c.callString("ЗарегистрироватьСхему", {kHttp, kSubject, std::string("{\"type\":\"string\"}")}), "1"), "RegisterSchema", c.lastError());
	}

	void ac2_ac3_ca(Library& lib)
	{
		Stub s(tls());
		check(s.ok(), "TLS stub started");
		std::printf("AC-2 HTTPS, CA not trusted by the system\n");
		{
			AddIn c(lib);
			const std::string r = latest(c, kHttps);
			check(r.empty() && has(c.lastError(), "schema.registry.ssl.ca.location"), "error with CA hint", c.lastError());
		}
		std::printf("AC-3 HTTPS with schema.registry.ssl.ca.location / ssl.ca.pem\n");
		{
			AddIn c(lib);
			trustTestCa(c);
			check(schemaOk(latest(c, kHttps)), "CA file", c.lastError());
		}
		{
			AddIn c(lib);
			set(c, "schema.registry.ssl.ca.pem", readFile(cert("ca-cert.pem")));
#ifdef _WIN32
			set(c, "schema.registry.ssl.revocation.check", "best_effort");
#endif
			check(schemaOk(latest(c, kHttps)), "CA PEM text", c.lastError());
		}
	}

	void ac4_basic(Library& lib)
	{
		std::printf("AC-4 HTTPS + Basic\n");
		Stub s(plus(tls(), {"--basic", "api-key:se:cret"}));
		check(s.ok(), "stub started");
		{
			AddIn c(lib);
			trustTestCa(c);
			set(c, "schema.registry.basic.auth.user.info", "api-key:se:cret");
			check(schemaOk(latest(c, kHttps)), "password with ':' accepted", c.lastError());
		}
		{
			AddIn c(lib);
			trustTestCa(c);
			set(c, "schema.registry.basic.auth.user.info", "api-key:Wr0ngSecret");
			const std::string r = latest(c, kHttps);
			const std::string e = c.lastError();
			check(r.empty() && has(e, "HTTP error 401") && has(e, "basic.auth.user.info"), "wrong password: 401 with hint", e);
			check(!has(e, "Wr0ngSecret"), "R8 password not in error text");
		}
	}

	void ac5_bearer(Library& lib)
	{
		std::printf("AC-5 HTTPS + Bearer\n");
		Stub s(plus(tls(), {"--bearer", "t0ken-value"}));
		check(s.ok(), "stub started");
		AddIn c(lib);
		trustTestCa(c);
		set(c, "schema.registry.bearer.auth.token", "t0ken-value");
		check(schemaOk(latest(c, kHttps)), "token accepted", c.lastError());
		AddIn bad(lib);
		trustTestCa(bad);
		set(bad, "schema.registry.bearer.auth.token", "other");
		check(latest(bad, kHttps).empty() && has(bad.lastError(), "bearer.auth.token"), "wrong token: 401 with hint", bad.lastError());
	}

	void ac6_ac7_mtls(Library& lib)
	{
		Stub s(plus(tls(), {"--client-ca", cert("ca-cert.pem")}));
		check(s.ok(), "mTLS stub started");
		std::printf("AC-6 mTLS with PKCS#12\n");
		{
			AddIn c(lib);
			trustTestCa(c);
			set(c, "schema.registry.ssl.keystore.location", cert("client.p12"));
			set(c, "schema.registry.ssl.keystore.password", "test-p12");
			const std::string r = latest(c, kHttps);
			check(schemaOk(r), "client certificate PKCS#12", r + " / " + c.lastError());
		}
#ifdef _WIN32
		// Optional: client.p12 imported into CurrentUser\MY, thumbprint in SR_TEST_STORE_THUMBPRINT
		if (const char* thumb = std::getenv("SR_TEST_STORE_THUMBPRINT"); thumb && *thumb)
		{
			std::printf("AC-6 mTLS with certificate store reference\n");
			AddIn c(lib);
			trustTestCa(c);
			set(c, "schema.registry.ssl.keystore.location", std::string("CurrentUser\\MY\\") + thumb);
			const std::string r = latest(c, kHttps);
			check(schemaOk(r), "client certificate from CurrentUser\\MY", r + " / " + c.lastError());
		}
#endif
		{
			AddIn c(lib);
			trustTestCa(c);
			check(latest(c, kHttps).empty(), "without client certificate: error", c.lastError());
		}
		std::printf("AC-7 mTLS with PEM pair\n");
		{
			AddIn c(lib);
			trustTestCa(c);
			set(c, "schema.registry.ssl.certificate.location", cert("client.crt"));
			set(c, "schema.registry.ssl.key.location", cert("client.key"));
			const std::string r = latest(c, kHttps);
#ifdef _WIN32
			check(r.empty() && has(c.lastError(), "PKCS#12"), "Windows: error with PKCS#12 advice", c.lastError());
#else
			check(schemaOk(r), "Linux: PEM client certificate", c.lastError());
#endif
		}
	}

	void ac8_host(Library& lib)
	{
		std::printf("AC-8 certificate without SAN\n");
		Stub s({"--cert", cert("broker.crt"), "--key", cert("broker.key")});
		check(s.ok(), "stub with CN=kafka started");
		{
			AddIn c(lib);
			trustTestCa(c);
			const std::string r = latest(c, kHttps);
			check(r.empty() && has(c.lastError(), "identification.algorithm=none"), "host mismatch: error with hint", c.lastError());
		}
		{
			AddIn c(lib);
			trustTestCa(c);
			set(c, "schema.registry.ssl.endpoint.identification.algorithm", "none");
			check(schemaOk(latest(c, kHttps)), "identification none", c.lastError());
		}
	}

	void ac9_conflicts(Library& lib)
	{
		std::printf("AC-9 conflicting settings, no request sent\n");
		struct Case { const char* what; std::vector<std::pair<const char*, std::string>> s; const char* expect; };
		const std::vector<Case> cases = {
			{"Basic and Bearer", {{"schema.registry.basic.auth.user.info", "u:p"}, {"schema.registry.bearer.auth.token", "t"}}, "not both"},
			{"CA file and PEM", {{"schema.registry.ssl.ca.location", cert("ca-cert.pem")}, {"schema.registry.ssl.ca.pem", readFile(cert("ca-cert.pem"))}}, "not both"},
			{"missing CA file", {{"schema.registry.ssl.ca.location", cert("nope.pem")}}, "not found"},
			{"bad timeout", {{"schema.registry.request.timeout.ms", "fast"}}, "positive"},
		};
		for (const auto& tc : cases)
		{
			AddIn c(lib);
			for (const auto& kv : tc.s) set(c, kv.first, kv.second);
			const auto t0 = std::chrono::steady_clock::now();
			const std::string r = latest(c, "http://127.0.0.1:1");  // nothing listens: a sent request would fail differently
			const auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - t0).count();
			check(r.empty() && has(c.lastError(), tc.expect) && !has(c.lastError(), "CURL"), std::string(tc.what) + " (" + std::to_string(ms) + " ms)", c.lastError());
		}
	}

	void ac10_timeout(Library& lib)
	{
		std::printf("AC-10 request timeout\n");
		Stub s({"--delay-ms", "3000"});
		check(s.ok(), "slow stub started");
		AddIn c(lib);
		set(c, "schema.registry.request.timeout.ms", "1000");
		const auto t0 = std::chrono::steady_clock::now();
		const std::string r = latest(c, kHttp);
		const auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - t0).count();
		check(r.empty() && ms <= 1500, "timed out in " + std::to_string(ms) + " ms", c.lastError());
	}

	void ac11_librdkafka(Library& lib)
	{
		std::printf("AC-11 schema.registry.* do not reach librdkafka\n");
		AddIn c(lib);
		set(c, "schema.registry.basic.auth.user.info", "u:p");
		trustTestCa(c);
		set(c, "schema.registry.request.timeout.ms", "5000");
		check(c.callBool("ИнициализироватьПродюсера", {g_brokers}), "InitializeProducer", c.lastError());
		c.callBool("ОстановитьПродюсера");
		c.call("УстановитьПараметр", {std::string("group.id"), std::string("schema-registry-tls")});
		check(c.callBool("ИнициализироватьКонсьюмера", {g_brokers}), "InitializeConsumer", c.lastError());
		c.callBool("ОстановитьКонсьюмера");
		const std::string topics = c.callString("ПолучитьСписокТопиков", {g_brokers, int32_t{5000}});
		check(!topics.empty(), "GetTopics", topics + " / " + c.lastError());
	}

	void ac12_mask(Library& lib)
	{
		std::printf("AC-12 secrets masked in GetParameters\n");
		AddIn c(lib);
		set(c, "schema.registry.basic.auth.user.info", "api-key:S3cret");
		set(c, "schema.registry.bearer.auth.token", "T0ken");
		set(c, "sasl.password", "SaslPw");
		set(c, "ssl.key.password", "KeyPw");
		set(c, "sasl.username", "alice");
		const std::string p = c.callString("ПолучитьПараметры");
		check(!has(p, "S3cret") && !has(p, "T0ken") && !has(p, "SaslPw") && !has(p, "KeyPw"), "secret values hidden", p);
		check(has(p, "***") && has(p, "alice"), "*** shown, other values intact", p);
	}
}

int main(int argc, char** argv)
{
	if (argc < 3)
	{
		std::printf("Usage: schema_registry_tls <SimpleKafka1C dll/so> <repo dir> [--brokers host:port]\n");
		return 2;
	}
	Library lib(argv[1]);
	g_repo = argv[2];
	g_certs = g_repo + kSep + "docker" + kSep + "kafka-ssl" + kSep + "certs";
	for (int i = 3; i + 1 < argc; ++i)
		if (std::string(argv[i]) == "--brokers") g_brokers = argv[++i];

	ac1_http(lib);
	ac2_ac3_ca(lib);
	ac4_basic(lib);
	ac5_bearer(lib);
	ac6_ac7_mtls(lib);
	ac8_host(lib);
	ac9_conflicts(lib);
	ac10_timeout(lib);
	if (!g_brokers.empty()) ac11_librdkafka(lib);
	ac12_mask(lib);

	std::printf("\n%d checks, %d failures\n", g_checks, g_failures);
	return g_failures == 0 ? 0 : 1;
}
