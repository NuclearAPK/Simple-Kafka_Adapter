#include "service_log.h"

#include "connect_failure.h"
#include "log_files.h"
#include "utils.h"

#include <fstream>

std::mutex ServiceLog::mtx;

ServiceLog::ServiceLog(std::string dir_, std::string dateFormat_, std::string clientId_, unsigned pid_)
	: dir(std::move(dir_)), dateFormat(std::move(dateFormat_)), clientId(std::move(clientId_)), pid(pid_)
{
}

void ServiceLog::write(const std::string& text)
{
	if (!enabled())
		return;
	try
	{
		std::lock_guard<std::mutex> lk(mtx);
		std::ofstream file;
		log_files::openAppend(file, dir, FilePrefix, clientId, pid, currentDateTime(dateFormat.c_str()));
		if (file.is_open())
			file << currentDateTime() << " " << text << std::endl;
	}
	catch (...)
	{
		// logging is best effort (R4)
	}
}

void ServiceLog::writeEvent(RdKafka::Event& event)
{
	if (!enabled())
		return;
	switch (event.type())
	{
	case RdKafka::Event::EVENT_ERROR:
		write(std::string(event.fatal() ? "FATAL " : "") + "ERROR (" + RdKafka::err2str(event.err()) + "): " + event.str());
		break;
	case RdKafka::Event::EVENT_LOG:
		write("LOG-" + std::to_string(static_cast<int>(event.severity())) + "-" + event.fac() + ": " + event.str());
		break;
	case RdKafka::Event::EVENT_THROTTLE:
		write("THROTTLED: " + std::to_string(event.throttle_time()) + "ms by " + event.broker_name()
			+ " id " + std::to_string(event.broker_id()));
		break;
	case RdKafka::Event::EVENT_STATS:
		break;	// statistics of service clients are not collected
	default:
		write("EVENT: " + std::to_string(static_cast<int>(event.type())) + " (" + RdKafka::err2str(event.err())
			+ "): " + event.str());
		break;
	}
}

void ServiceLog::writeLog(int level, const char* fac, const char* buf)
{
	write("LOG-" + std::to_string(level) + "-" + (fac ? fac : "") + ": " + (buf ? buf : ""));
}

void ServiceLog::writeError(int err, const char* reason, bool fatal)
{
	write(std::string(fatal ? "FATAL " : "") + "ERROR ("
		+ rd_kafka_err2str(static_cast<rd_kafka_resp_err_t>(err)) + "): " + (reason ? reason : ""));
}

//======================================================================================

void ServiceCallbackContext::attach(rd_kafka_conf_t* conf)
{
	rd_kafka_conf_set_opaque(conf, this);
	rd_kafka_conf_set_error_cb(conf, &ServiceCallbackContext::errorCallback);
	if (log && log->enabled())
		rd_kafka_conf_set_log_cb(conf, &ServiceCallbackContext::logCallback);
}

void ServiceCallbackContext::errorCallback(rd_kafka_t* rk, int err, const char* reason, void* opaque)
{
	auto* ctx = static_cast<ServiceCallbackContext*>(opaque);
	if (!ctx)
		return;
	// fail-fast state first, exactly as before (R9)
	connect_failure::rdkafkaErrorCallback(rk, err, reason, ctx->state);
	if (ctx->log)
		ctx->log->writeError(err, reason, err == RD_KAFKA_RESP_ERR__FATAL);
}

void ServiceCallbackContext::logCallback(const rd_kafka_t* rk, int level, const char* fac, const char* buf)
{
	auto* ctx = static_cast<ServiceCallbackContext*>(rd_kafka_opaque(rk));
	if (ctx && ctx->log)
		ctx->log->writeLog(level, fac, buf);
}
