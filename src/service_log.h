#pragma once

// Log of service methods: metadata, Admin API, groups, ACL, broker check
// (specs/logging-76.md, R5-R10). File "service_<client.id>_<pid>_<date>.log".
// Lines come from the 1C thread (call begin/end) and from librdkafka threads
// (events of the service client), so every write is serialized.

#include <librdkafka/rdkafka.h>
#include <librdkafka/rdkafkacpp.h>

#include <memory>
#include <mutex>
#include <string>

namespace connect_failure
{
class ConnectFailureState;
}

class ServiceLog
{
public:
	static constexpr char FilePrefix[] = "service_";

	// Snapshot of the log settings at the start of a call; empty dir disables the log (R8)
	ServiceLog(std::string dir, std::string dateFormat, std::string clientId, unsigned pid);

	bool enabled() const { return !dir.empty(); }

	// "<datetime> <text>"
	void write(const std::string& text);

	// librdkafka C++ event in the format of the producer/consumer logs
	void writeEvent(RdKafka::Event& event);

	// librdkafka C API log line (log_cb) and error (error_cb)
	void writeLog(int level, const char* fac, const char* buf);
	void writeError(int err, const char* reason, bool fatal);

private:
	std::string dir;
	std::string dateFormat;
	std::string clientId;
	unsigned pid;
	// one per process: several component objects with the same client.id share the file
	static std::mutex mtx;
};

// Opaque of a C API service client: fail-fast state plus the optional log.
// Must outlive the rd_kafka_t it is attached to.
struct ServiceCallbackContext
{
	connect_failure::ConnectFailureState* state = nullptr;
	std::shared_ptr<ServiceLog> log;

	// Sets opaque, error_cb and (when the log is enabled) log_cb on conf
	void attach(rd_kafka_conf_t* conf);

	static void errorCallback(rd_kafka_t* rk, int err, const char* reason, void* opaque);
	static void logCallback(const rd_kafka_t* rk, int level, const char* fac, const char* buf);
};
