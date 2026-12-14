/*
 *  Every compression codec librdkafka supports must work in both directions: a message
 *  produced with compression.type=<codec> is delivered and read back unchanged.
 *  Regression for "Decompression (codec 0x2) ... Local: Not implemented" on Windows
 *  (librdkafka built without snappy).
 *
 *  Usage: compression <SimpleKafka1C dll/so> <brokers host:port>
 */

#include "addin_host.h"

#include <chrono>
#include <cstdio>
#include <string>

namespace
{
int g_checks = 0;
int g_failures = 0;

void check(bool ok, const std::string& what, const std::string& detail = "")
{
	++g_checks;
	if (!ok)
		++g_failures;
	std::printf("  %s %s%s%s\n", ok ? "ok  " : "FAIL", what.c_str(), detail.empty() ? "" : " | ",
		detail.substr(0, 250).c_str());
	std::fflush(stdout);
}

bool has(const std::string& text, const std::string& part) { return text.find(part) != std::string::npos; }

void set(AddIn& c, const std::string& k, const std::string& v) { c.call("УстановитьПараметр", {k, v}); }
} // namespace

int main(int argc, char** argv)
{
	if (argc < 3)
	{
		std::printf("Usage: compression <SimpleKafka1C dll/so> <brokers>\n");
		return 2;
	}
	Library lib(argv[1]);
	const std::string brokers = argv[2];
	const std::string stamp = std::to_string(std::chrono::system_clock::now().time_since_epoch().count() % 100000000);

	for (const char* codec : {"gzip", "snappy", "lz4", "zstd"})
	{
		std::printf("%s\n", codec);
		const std::string topic = std::string("compression-") + codec + "-" + stamp;
		const std::string payload = std::string("payload ") + codec + " " + std::string(2000, 'x');

		AddIn c(lib);
		check(c.callBool("СоздатьТопик", {brokers, topic, int32_t{1}, int32_t{1}}), "CreateTopic", c.lastError());

		set(c, "compression.type", codec);
		check(c.callBool("ИнициализироватьПродюсера", {brokers}), "producer with compression.type", c.lastError());
		const auto r = std::get<int32_t>(c.call("ОтправитьСообщениеСОжиданиемРезультата",
			{payload, topic, int32_t{-1}, std::string("key"), std::string("")}));
		check(r == 2, "message persisted", std::to_string(r) + " " + c.lastError());
		c.call("ОстановитьПродюсера");

		AddIn r2(lib);
		set(r2, "group.id", "compression-test-" + stamp);
		set(r2, "auto.offset.reset", "earliest");
		check(r2.callBool("ИнициализироватьКонсьюмера", {brokers}), "consumer", r2.lastError());
		check(r2.callBool("Подписаться", {topic}), "subscribed", r2.lastError());
		std::string meta;
		for (int i = 0; i < 20 && meta.empty(); ++i)
			meta = r2.callString("Слушать");
		const std::string err = r2.lastError();
		// Слушать returns JSON with the body in "message" (the payload has no characters JSON escapes)
		check(has(meta, "\"message\": \"" + payload + "\""), "read back unchanged", meta.empty() ? err : meta.substr(0, 80));
		check(!has(err, "Not implemented") && !has(err, "Decompression"), "no decompression error", err);
		r2.call("ОстановитьКонсьюмера");
		c.callBool("УдалитьТопик", {brokers, topic});
	}

	std::printf("\n%d checks, %d failures\n", g_checks, g_failures);
	return g_failures == 0 ? 0 : 1;
}
