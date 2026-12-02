#include <boost/algorithm/string/split.hpp>          // boost::algorithm::split
#include <boost/algorithm/string/replace.hpp>
#include <boost/algorithm/string/classification.hpp>
#include <boost/property_tree/json_parser.hpp>
#include <boost/json.hpp>
#ifdef _WIN32
#include <process.h>
#else
#include <unistd.h>     // getpid()
#endif

#include <thread>
#include <chrono>
#include <set>
#include <atomic>
#include <algorithm>
#include <cctype>
#include <fstream>
#include <sstream>
#include <cerrno>
#include <cstring>

#include "md5.h"
#include "SimpleKafka1C.h"
#include "schema_registry_config.h"
#include "utils.h"

#ifdef SIMPLEKAFKA_HAS_OPENSSL
#include <openssl/err.h>
#include <openssl/pem.h>
#include <openssl/provider.h>
#include <openssl/ssl.h>
#include <openssl/x509.h>
#endif

// Protobuf helpers moved to protobuf_methods.cpp

namespace {
std::string trimCopy(const std::string& value)
{
	size_t begin = 0;
	size_t end = value.size();
	while (begin < end && std::isspace(static_cast<unsigned char>(value[begin])) != 0)
	{
		++begin;
	}
	while (end > begin && std::isspace(static_cast<unsigned char>(value[end - 1])) != 0)
	{
		--end;
	}
	return value.substr(begin, end - begin);
}

std::string toLowerCopy(std::string value)
{
	std::transform(value.begin(), value.end(), value.begin(), [](unsigned char c) {
		return static_cast<char>(std::tolower(c));
	});
	return value;
}

bool readTextFile(const std::string& path, std::string& content, std::string& error)
{
	std::ifstream input(path, std::ios::in | std::ios::binary);
	if (!input.is_open())
	{
		error = "Cannot open file: " + path + " (" + std::strerror(errno) + ")";
		return false;
	}

	std::ostringstream buffer;
	buffer << input.rdbuf();
	if (input.bad())
	{
		error = "Cannot read file: " + path;
		return false;
	}

	content = buffer.str();
	if (content.empty())
	{
		error = "File is empty: " + path;
		return false;
	}

	return true;
}

#ifdef SIMPLEKAFKA_HAS_OPENSSL
std::string collectOpenSslErrors()
{
	std::string details;
	for (unsigned long err = ERR_get_error(); err != 0; err = ERR_get_error())
	{
		char text[256] = {0};
		ERR_error_string_n(err, text, sizeof(text));
		if (!details.empty())
		{
			details += "; ";
		}
		details += text;
	}
	return details;
}

bool containsWeakSha1Cert(const std::string& pemPath, std::string& details)
{
	if (pemPath.empty())
	{
		return false;
	}

	BIO* bio = BIO_new_file(pemPath.c_str(), "r");
	if (bio == nullptr)
	{
		return false;
	}

	bool found = false;
	while (true)
	{
		X509* cert = PEM_read_bio_X509(bio, nullptr, nullptr, nullptr);
		if (cert == nullptr)
		{
			break;
		}

		const int sigNid = X509_get_signature_nid(cert);
		const char* sigName = OBJ_nid2sn(sigNid);
		if (sigName != nullptr)
		{
			std::string sign = toLowerCopy(sigName);
			if (sign.find("sha1") != std::string::npos)
			{
				found = true;
				if (details.empty())
				{
					details = pemPath + " uses weak signature algorithm: " + sigName;
				}
			}
		}
		X509_free(cert);
	}

	BIO_free(bio);
	ERR_clear_error();
	return found;
}
#endif
} // namespace

//================================== Events callback ===================================

void SimpleKafka1C::clEventCb::event_cb(RdKafka::Event& event)
{
	std::ofstream eventFile{};
	std::ofstream statFile{};

	if (!logDir.empty())
	{
		const std::string date = currentDateTime(formatLogFiles.c_str());
		log_files::openAppend(eventFile, logDir, consumerLogName, clientid, pid, date);
		if (statisticsOn)
			log_files::openAppend(statFile, logDir, statLogName, clientid, pid, date);
	}

	switch (event.type())
	{
	case RdKafka::Event::EVENT_ERROR:
		// Пробрасываем асинхронную ошибку в общий слот (доступен через GetLastError
		// независимо от того, задан ли LogDirectory)
		if (asyncError)
		{
			std::lock_guard<std::mutex> lk(asyncError->mtx);
			asyncError->lastError = std::string(event.fatal() ? "FATAL " : "")
				+ "ERROR (" + RdKafka::err2str(event.err()) + "): " + event.str();
			asyncError->fatal = event.fatal();
		}
		if (eventFile.is_open())
		{
			if (event.fatal())
			{
				eventFile << currentDateTime() << "FATAL ";
			}
			eventFile << "ERROR (" << RdKafka::err2str(event.err())
				<< "): " << event.str() << std::endl;
		}
		break;

	case RdKafka::Event::EVENT_STATS:
		if (statisticsOn && statFile.is_open()) statFile << currentDateTime() << "\"STATS\": " << event.str() << std::endl;
		break;

	case RdKafka::Event::EVENT_LOG:
		if (eventFile.is_open())
			eventFile << currentDateTime() << " LOG-" << event.severity() << "-"
				<< event.fac() << ": " << event.str() << std::endl;
		break;

	case RdKafka::Event::EVENT_THROTTLE:
		if (eventFile.is_open())
			eventFile << currentDateTime() << "THROTTLED: " << event.throttle_time() << "ms by "
				<< event.broker_name() << " id " << (int)event.broker_id()
				<< std::endl;
		break;

	default:
		if (eventFile.is_open())
			eventFile << currentDateTime() << "EVENT: " << event.type() << " ("
				<< RdKafka::err2str(event.err()) << "): " << event.str()
				<< std::endl;
		break;
	}
}

void SimpleKafka1C::clDeliveryReportCb::dr_cb(RdKafka::Message& message)
{
	std::ofstream eventFile{};
	std::string status_name;

	delivered = message.status();

	// Fill per-message BatchMessageResult if supplied via msg_opaque
	if (auto* br = static_cast<SimpleKafka1C::BatchMessageResult*>(message.msg_opaque()))
	{
		br->status = static_cast<int32_t>(message.status());
		br->partition = message.partition();
		br->offset = message.offset();
		br->delivered = (message.err() == RdKafka::ERR_NO_ERROR);
		if (message.err() != RdKafka::ERR_NO_ERROR)
			br->errorMsg = message.errstr();
	}

	// Пробрасываем ошибку доставки в общий слот (доступен через GetLastError
	// независимо от LogDirectory и пакетного режима)
	if (message.err() != RdKafka::ERR_NO_ERROR && asyncError)
	{
		// Причина отказа известна только здесь: без топика, партиции и кода
		// вызывающая сторона в 1С может опереться лишь на лог librdkafka,
		// который в промышленной среде обычно недоступен.
		std::string detail = std::string("Delivery failed: ") + message.errstr()
			+ " (topic=" + message.topic_name()
			+ ", partition=" + std::to_string(message.partition())
			+ ", code=" + std::to_string(static_cast<int>(message.err())) + ")";

		std::lock_guard<std::mutex> lk(asyncError->mtx);
		asyncError->lastError = detail;
	}

	log_files::openAppend(eventFile, logDir, producerLogName, clientid, pid, currentDateTime(formatLogFiles.c_str()));

	if (eventFile.is_open())
	{
		switch (message.status())
		{
		case RdKafka::Message::MSG_STATUS_NOT_PERSISTED:
			status_name = "NotPersisted";
			break;
		case RdKafka::Message::MSG_STATUS_POSSIBLY_PERSISTED:
			status_name = "PossiblyPersisted";
			break;
		case RdKafka::Message::MSG_STATUS_PERSISTED:
			status_name = "Persisted";
			break;
		default:
			status_name = "Unknown?";
			break;
		}

		eventFile << currentDateTime();

		if (message.key() != nullptr && message.key()->length())
		{
			eventFile << " Key:" << *(message.key()) << ", ";
		}
		else if (message.payload() != nullptr && message.len() > 0)
		{
			MD5 payloadHash;
			payloadHash.update(static_cast<const char*>(message.payload()),
			                   static_cast<MD5::size_type>(message.len()));
			payloadHash.finalize();
			eventFile << " PayloadMD5:" << payloadHash.hexdigest() << ", ";
		}
		else
		{
			eventFile << " PayloadMD5:<empty>, ";
		}

		auto result = message.errstr();
		if (result.find(":") > 0) {
			boost::replace_all(result, ":", "");
		}

		eventFile << "Status:" << status_name << ", "
			<< "Details:" << result << ", "
			<< "Size:" << message.len() << ", "
			<< "Topic:" << message.topic_name() << ", "
			<< "Offset:" << message.offset() << ", "
			<< "Partition:" << message.partition() << ", "
			<< "BrokerID:" << message.broker_id() << std::endl;
	}
}

void SimpleKafka1C::clRebalanceCb::rebalance_cb(RdKafka::KafkaConsumer* consumer,
	RdKafka::ErrorCode err,
	std::vector<RdKafka::TopicPartition*>& partitions)
{
	std::lock_guard<std::mutex> lk(offsetsMtx);

	// With a rebalance_cb the application must apply every assignment change itself.
	// COOPERATIVE (cooperative-sticky, group.protocol=consumer) passes only the delta
	// and requires incremental_assign/incremental_unassign; EAGER requires assign/unassign.
	const bool cooperative = consumer->rebalance_protocol() == "COOPERATIVE";

	if (err == RdKafka::ERR__ASSIGN_PARTITIONS)
	{
		// Reading positions are applied once, on the first non-empty assignment
		if (!offsets.empty() && !partitions.empty())
		{
			for (auto* partition : partitions)
			{
				for (auto* offset : offsets)
				{
					if (partition->topic() == offset->topic() &&
						partition->partition() == offset->partition())
					{
						partition->set_offset(offset->offset());
						break;
					}
				}
			}

			for (auto* offset : offsets)
			{
				delete offset;
			}
			offsets.clear();
		}

		bool assigned = true;
		if (cooperative)
		{
			if (RdKafka::Error* error = consumer->incremental_assign(partitions))
			{
				reportError("Rebalance incremental_assign failed: " + error->str());
				delete error;
				assigned = false;
			}
		}
		else
		{
			RdKafka::ErrorCode assignErr = consumer->assign(partitions);
			if (assignErr != RdKafka::ERR_NO_ERROR)
			{
				reportError("Rebalance assign failed: " + RdKafka::err2str(assignErr));
				assigned = false;
			}
		}

		// Keep the application pause on partitions that came (back) to this consumer
		if (assigned && !paused.empty())
		{
			std::vector<RdKafka::TopicPartition*> toPause;
			for (auto* partition : partitions)
			{
				if (paused.count({ partition->topic(), partition->partition() }))
					toPause.push_back(partition);
			}
			if (!toPause.empty())
			{
				RdKafka::ErrorCode pauseErr = consumer->pause(toPause);
				if (pauseErr != RdKafka::ERR_NO_ERROR)
					reportError("Rebalance pause failed: " + RdKafka::err2str(pauseErr));
			}
		}
	}
	else
	{
		// ERR__REVOKE_PARTITIONS or a rebalance error: drop the partitions
		if (err != RdKafka::ERR__REVOKE_PARTITIONS)
			reportError("Rebalance error: " + RdKafka::err2str(err));

		if (cooperative)
		{
			if (RdKafka::Error* error = consumer->incremental_unassign(partitions))
			{
				reportError("Rebalance incremental_unassign failed: " + error->str());
				delete error;
			}
		}
		else
		{
			RdKafka::ErrorCode unassignErr = consumer->unassign();
			if (unassignErr != RdKafka::ERR_NO_ERROR)
				reportError("Rebalance unassign failed: " + RdKafka::err2str(unassignErr));
		}
	}
}

void SimpleKafka1C::clRebalanceCb::reportError(const std::string& error) const
{
	if (!events)
		return;

	if (events->asyncError)
	{
		std::lock_guard<std::mutex> lk(events->asyncError->mtx);
		events->asyncError->lastError = error;
	}

	if (!events->logDir.empty())
	{
		std::ofstream eventFile;
		log_files::openAppend(eventFile, events->logDir, events->consumerLogName, events->clientid, events->pid,
			currentDateTime(events->formatLogFiles.c_str()));
		if (eventFile.is_open())
			eventFile << currentDateTime() << "ERROR: " << error << std::endl;
	}
}

//======================================================================================

std::string SimpleKafka1C::extensionName()
{
	return u8"SimpleKafka1C";
}

// Возвращает последнюю синхронную ошибку (msg_err); если её нет — последнюю
// асинхронную ошибку из event_cb/dr_cb (SASL auth fail, недоступный брокер,
// SSL handshake, сбой доставки), которая иначе была бы не видна на стороне 1С.
std::string SimpleKafka1C::getLastError()
{
	if (!msg_err.empty())
		return msg_err;
	if (asyncErrorState)
	{
		std::lock_guard<std::mutex> lk(asyncErrorState->mtx);
		if (!asyncErrorState->lastError.empty())
			return asyncErrorState->lastError;
	}
	return msg_err;
}

SimpleKafka1C::SimpleKafka1C()
{
	hProducer = nullptr;
	hConsumer = nullptr;

	// Подключаем общий потокобезопасный слот асинхронных ошибок к колбэкам
	cl_event_cb.asyncError = asyncErrorState;
	cl_dr_cb.asyncError = asyncErrorState;
	cl_rebalance_cb.events = &cl_event_cb;

	clearMessageMetadata();

	logDirectory = std::make_shared<variant_t>(std::string(""));
	formatLogFiles = std::make_shared<variant_t>(std::string("%Y%m%d")); // format date in log files

	AddProperty(L"LogDirectory", L"КаталогЛогов", logDirectory);
	AddProperty(L"FormatLogFiles", L"ФорматИмениФайловЛога", formatLogFiles);
	AddProperty(L"Version", L"ВерсияКомпоненты", [&]()
		{
			auto s = std::string(Version);
			return std::make_shared<variant_t>(std::move(s)); });

    // The first method must be GetLastError
	AddMethod(L"GetLastError", L"ПолучитьСообщениеОбОшибке", this, &SimpleKafka1C::getLastError);
	AddMethod(L"SetParameter", L"УстановитьПараметр", this, &SimpleKafka1C::setParameter);
	AddMethod(L"GetParameters", L"ПолучитьПараметры", this, &SimpleKafka1C::getParameters);
	AddMethod(L"SetPartitioner", L"УстановитьПартишионер", this, &SimpleKafka1C::setPartitioner);
	AddMethod(L"InitializeProducer", L"ИнициализироватьПродюсера", this, &SimpleKafka1C::initProducer);
	AddMethod(L"Produce", L"ОтправитьСообщение", this, &SimpleKafka1C::produce,
		{ {2, -1}, {3, std::string("")}, {4, std::string("")} });
	AddMethod(L"ProduceWithWaitResult", L"ОтправитьСообщениеСОжиданиемРезультата", this, &SimpleKafka1C::produceWithWaitResult,
		{ {2, -1}, {3, std::string("")}, {4, std::string("")} });
	AddMethod(L"ProduceBatch", L"ОтправитьПакетСообщений", this, &SimpleKafka1C::produceBatch);
	AddMethod(L"StopProducer", L"ОстановитьПродюсера", this, &SimpleKafka1C::stopProducer);

	// + transactional producer
	AddMethod(L"InitTransactionalProducer", L"ИнициализироватьТранзакционногоПродюсера", this, &SimpleKafka1C::initTransactionalProducer);
	AddMethod(L"BeginTransaction", L"НачатьТранзакцию", this, &SimpleKafka1C::beginTransaction);
	AddMethod(L"CommitTransaction", L"ЗафиксироватьТранзакцию", this, &SimpleKafka1C::commitTransaction);
	AddMethod(L"AbortTransaction", L"ОтменитьТранзакцию", this, &SimpleKafka1C::abortTransaction);
	AddMethod(L"SendOffsetsToTransaction", L"ОтправитьОфсетыВТранзакцию", this, &SimpleKafka1C::sendOffsetsToTransaction);
	// - transactional producer

	AddMethod(L"InitializeConsumer", L"ИнициализироватьКонсьюмера", this, &SimpleKafka1C::initConsumer);
	AddMethod(L"Subscribe", L"Подписаться", this, &SimpleKafka1C::subscribe); // experimental
	AddMethod(L"Consume", L"Слушать", this, &SimpleKafka1C::consume);
	AddMethod(L"CommitOffset", L"ЗафиксироватьСмещение", this, &SimpleKafka1C::commitOffset, { {2, 0} });
	AddMethod(L"SetReadingPosition", L"УстановитьПозициюЧтения", this, &SimpleKafka1C::setReadingPosition, { {2, 0}, {3, std::string("")} });
	AddMethod(L"SetReadingPositions", L"УстановитьПозицииЧтения", this, &SimpleKafka1C::setReadingPositions, { {1, std::string("")} }); // experimental
	AddMethod(L"StopConsumer", L"ОстановитьКонсьюмера", this, &SimpleKafka1C::stopConsumer);
	AddMethod(L"PauseConsumption", L"ПриостановитьЧтение", this, &SimpleKafka1C::pauseConsumption, { {0, std::string("")}, {1, -1} });
	AddMethod(L"ResumeConsumption", L"ВозобновитьЧтение", this, &SimpleKafka1C::resumeConsumption, { {0, std::string("")}, {1, -1} });
	AddMethod(L"SetWaitingTimeout", L"УстановитьТаймаутОжидания", this, &SimpleKafka1C::setWaitingTimeout);
	AddMethod(L"SetProducerFlushTimeout", L"УстановитьТаймаутОчисткиПродюсера", this, &SimpleKafka1C::setProducerFlushTimeout);
	AddMethod(L"SetConsumerCloseTimeout", L"УстановитьТаймаутОчисткиКонсьюмера", this, &SimpleKafka1C::setConsumerCloseTimeout);
	AddMethod(L"SetAdminOperationTimeout", L"УстановитьТаймаутАдминОпераций", this, &SimpleKafka1C::setAdminOperationTimeout);
	// + modern methods
	AddMethod(L"ReadMessage", L"ПрочитатьСообщение", this, &SimpleKafka1C::getMessage);
	AddMethod(L"ConsumeBatch", L"ЧитатьПакетСообщений", this, &SimpleKafka1C::consumeBatch,
		{ {0, 100}, {1, 1000}, {2, false} });
	AddMethod(L"StartPushConsumer", L"ЗапуститьФоновоеЧтение", this, &SimpleKafka1C::startPushConsumer,
		{ {0, 100}, {1, 1000}, {2, false}, {3, 100} });
	AddMethod(L"StopPushConsumer", L"ОстановитьФоновоеЧтение", this, &SimpleKafka1C::stopPushConsumer);
	AddMethod(L"IsPushConsumerRunning", L"ФоновоеЧтениеЗапущено", this, &SimpleKafka1C::isPushConsumerRunning);

	// share consumer (KIP-932, Queues for Kafka) — experimental
	AddMethod(L"InitializeShareConsumer", L"ИнициализироватьКонсьюмераОчереди", this, &SimpleKafka1C::initShareConsumer);
	AddMethod(L"ShareSubscribe", L"ПодписатьсяНаОчередь", this, &SimpleKafka1C::shareSubscribe);
	AddMethod(L"ShareUnsubscribe", L"ОтписатьсяОтОчереди", this, &SimpleKafka1C::shareUnsubscribe);
	AddMethod(L"ShareReadBatch", L"ПрочитатьПакетИзОчереди", this, &SimpleKafka1C::shareReadBatch,
		{ {0, 1000}, {1, false}, {2, false} });
	AddMethod(L"ShareAcknowledge", L"ПодтвердитьСообщениеОчереди", this, &SimpleKafka1C::shareAcknowledge);
	AddMethod(L"ShareAcknowledgeBatch", L"ПодтвердитьСообщенияОчереди", this, &SimpleKafka1C::shareAcknowledgeBatch);
	AddMethod(L"ShareCommit", L"ЗафиксироватьПодтвержденияОчереди", this, &SimpleKafka1C::shareCommit, { {0, 5000} });
	AddMethod(L"StopShareConsumer", L"ОстановитьКонсьюмераОчереди", this, &SimpleKafka1C::stopShareConsumer);

	AddMethod(L"GetMessageData", L"ПолучитьДанныеСообщения", this, &SimpleKafka1C::getMessageData, { {0, false} });
	AddMethod(L"GetMessageKey", L"ПолучитьКлючСообщения", this, &SimpleKafka1C::getMessageKey);
	AddMethod(L"GetMessageHeaders", L"ПолучитьЗаголовкиСообщения", this, &SimpleKafka1C::getMessageHeaders);
	AddMethod(L"GetMessageTopic", L"ПолучитьТопикСообщения", this, &SimpleKafka1C::getMessageTopicName);
	AddMethod(L"GetMessageBrokerID", L"ПолучитьИдентификаторБрокераСообщения", this, &SimpleKafka1C::getMessageBrokerID);
	AddMethod(L"GetMessageTimestamp", L"ПолучитьВременнуюМеткуСообщения", this, &SimpleKafka1C::getMessageTimestamp);
	AddMethod(L"GetMessageTimestampISO", L"ПолучитьВременнуюМеткуСообщенияISO", this, &SimpleKafka1C::getMessageTimestampISO);
	AddMethod(L"GetMessagePartition", L"ПолучитьРазделСообщения", this, &SimpleKafka1C::getMessagePartition);
	AddMethod(L"GetMessageOffset", L"ПолучитьСмещениеСообщения", this, &SimpleKafka1C::getMessageOffset);
	// - modern methods

	// + admin api
	AddMethod(L"GetTopics", L"ПолучитьСписокТопиков", this, &SimpleKafka1C::getListOfTopics, { {1, 5000} });
	AddMethod(L"GetTopicMetadata", L"ПолучитьМетаданныеТопика", this, &SimpleKafka1C::getTopicMetadata, { {2, 5000} });
	AddMethod(L"getConsumerCurrentGroupOffset", L"ПолучитьСмещенияТекущегоКонсьюмера", this, &SimpleKafka1C::getConsumerCurrentGroupOffset, { {0, std::string("")}, {1, 5000}});
	AddMethod(L"getConsumerGroupOffsets", L"ПолучитьСмещенияГруппыКонсьюмеров", this, &SimpleKafka1C::getConsumerGroupOffsets, { {1, std::string("")}, {2, 5000}});
	AddMethod(L"CreateTopic", L"СоздатьТопик", this, &SimpleKafka1C::createTopic);
	AddMethod(L"DeleteTopic", L"УдалитьТопик", this, &SimpleKafka1C::deleteTopic);
	AddMethod(L"CreatePartitions", L"УвеличитьЧислоПартиций", this, &SimpleKafka1C::createPartitions, { {3, 10000} });
	AddMethod(L"DeleteRecords", L"УдалитьЗаписи", this, &SimpleKafka1C::deleteRecords, { {3, 10000} });
	AddMethod(L"GetTopicConfig", L"ПолучитьНастройкиТопика", this, &SimpleKafka1C::getTopicConfig, { {2, 5000} });
	AddMethod(L"SetTopicConfig", L"УстановитьНастройкиТопика", this, &SimpleKafka1C::setTopicConfig, { {3, 10000} });
	AddMethod(L"GetBrokerConfig", L"ПолучитьНастройкиБрокера", this, &SimpleKafka1C::getBrokerConfig, { {1, -1}, {2, 5000} });
	AddMethod(L"SetBrokerConfig", L"УстановитьНастройкиБрокера", this, &SimpleKafka1C::setBrokerConfig, { {3, 10000} });
	AddMethod(L"GetConsumerLag", L"ПолучитьОтставаниеКонсьюмера", this, &SimpleKafka1C::getConsumerLag, { {3, 5000} });
	AddMethod(L"GetTopicConsumerGroups", L"ПолучитьКонсьюмеровТопика", this, &SimpleKafka1C::getTopicConsumerGroups, { {2, 5000} });

	// + cluster and broker information
	AddMethod(L"GetClusterInfo", L"ПолучитьИнформациюОКластере", this, &SimpleKafka1C::getClusterInfo);
	AddMethod(L"GetBrokerInfo", L"ПолучитьИнформациюОБрокере", this, &SimpleKafka1C::getBrokerInfo);
	AddMethod(L"GetPartitionWatermarks", L"ПолучитьГраницыПартиции", this, &SimpleKafka1C::getPartitionWatermarks, { {3, false} });
	AddMethod(L"PingBroker", L"ПроверитьДоступностьБрокера", this, &SimpleKafka1C::pingBroker);
	AddMethod(L"GetPartitionMessageCount", L"ПолучитьКоличествоСообщенийВПартиции", this, &SimpleKafka1C::getPartitionMessageCount);
	AddMethod(L"GetBuiltinFeatures", L"ПолучитьВозможностиБиблиотеки", this, &SimpleKafka1C::getBuiltinFeatures);
	AddMethod(L"GetTopicSize", L"ПолучитьРазмерТопика", this, &SimpleKafka1C::getTopicSize, { {2, 30000} });
	// - cluster and broker information

	// + consumer group management
	AddMethod(L"DeleteConsumerGroup", L"УдалитьГруппуКонсьюмеров", this, &SimpleKafka1C::deleteConsumerGroup);
	AddMethod(L"ResetConsumerGroupOffsets", L"СброситьОфсетыГруппыКонсьюмеров", this, &SimpleKafka1C::resetConsumerGroupOffsets);
	AddMethod(L"GetConsumerGroupList", L"ПолучитьСписокГруппКонсьюмеров", this, &SimpleKafka1C::getConsumerGroupList, { {1, 5000} });
	AddMethod(L"DescribeConsumerGroup", L"ОписатьГруппуКонсьюмеров", this, &SimpleKafka1C::describeConsumerGroup, { {2, 10000} });
	// - consumer group management

	// + ACL management
	AddMethod(L"AddAcl", L"ДобавитьACL", this, &SimpleKafka1C::addAcl, { {8, 10000} });
	AddMethod(L"DescribeAcls", L"ОписатьACL", this, &SimpleKafka1C::describeAcls, { {1, std::string("ANY")}, {2, std::string("")}, {3, std::string("ANY")}, {4, std::string("")}, {5, std::string("")}, {6, std::string("ANY")}, {7, std::string("ANY")}, {8, 10000} });
	AddMethod(L"DeleteAcl", L"УдалитьACL", this, &SimpleKafka1C::deleteAcl, { {1, std::string("ANY")}, {2, std::string("")}, {3, std::string("ANY")}, {4, std::string("")}, {5, std::string("")}, {6, std::string("ANY")}, {7, std::string("ANY")}, {8, 10000} });
	// - ACL management

	AddMethod(L"ProduceBatchWithResult", L"ОтправитьПакетСРезультатом", this, &SimpleKafka1C::produceBatchWithResult, { {2, 20000} });

	AddMethod(L"ReadMessageByOffset", L"ПрочитатьСообщениеПоСмещению", this, &SimpleKafka1C::readMessageByOffset, { {4, 10000} });

	// + advanced consumer position management
	AddMethod(L"SeekToBeginning", L"ПерейтиКНачалу", this, &SimpleKafka1C::seekToBeginning);
	AddMethod(L"SeekToEnd", L"ПерейтиККонцу", this, &SimpleKafka1C::seekToEnd);
	AddMethod(L"SeekToTimestamp", L"ПерейтиКВременнойМетке", this, &SimpleKafka1C::seekToTimestamp);
	// - advanced consumer position management

	// + consumer assignment (manual partition assignment)
	AddMethod(L"Assign", L"НазначитьПартиции", this, &SimpleKafka1C::assign);
	AddMethod(L"GetAssignment", L"ПолучитьНазначение", this, &SimpleKafka1C::getAssignment);
	AddMethod(L"Unassign", L"ОтменитьНазначение", this, &SimpleKafka1C::unassign);
	// - consumer assignment
	// - admin api

	AddMethod(L"Sleep", L"Пауза", this, &SimpleKafka1C::sleep);
	AddMethod(L"GetProcessId", L"ПолучитьИдентификаторПроцесса", this, &SimpleKafka1C::getProcessId);
	AddMethod(L"SetLogDirectory", L"УстановитьКаталогЛогов", this, &SimpleKafka1C::setLogDirectory);
	AddMethod(L"SetFormatLogFiles", L"УстановитьФорматЛогов", this, &SimpleKafka1C::setFormatLogFiles);

	// Metrics API
	AddMethod(L"GetProducerMetrics", L"ПолучитьМетрикиПродюсера", this, &SimpleKafka1C::getProducerMetrics);
	AddMethod(L"GetConsumerMetrics", L"ПолучитьМетрикиКонсьюмера", this, &SimpleKafka1C::getConsumerMetrics);
	AddMethod(L"ResetMetrics", L"СброситьМетрики", this, &SimpleKafka1C::resetMetrics);

	// AVRO
	AddMethod(L"PutAvroSchema", L"СохранитьСхемуAVRO", this, &SimpleKafka1C::putAvroSchema);
	AddMethod(L"ConvertToAvroFormat", L"ПреобразоватьВФорматAVRO", this, &SimpleKafka1C::convertToAvroFormat,
		{ {2, std::string("")}, {3, int32_t(0)} });
	AddMethod(L"ProduceAvro", L"ОтправитьСообщениеAVRO", this, &SimpleKafka1C::produceAvro,
		{ {1, -1}, {3, std::string("")}, {4, std::string("")} });
	AddMethod(L"ProduceAvroWithWaitResult", L"ОтправитьСообщениеAVROСОжиданиемРезультата", this, &SimpleKafka1C::produceAvroWithWaitResult,
		{ {1, -1}, {3, std::string("")}, {4, std::string("")} });
	AddMethod(L"SaveAvroFile", L"СохранитьФайлAVRO", this, &SimpleKafka1C::saveAvroFile);
	AddMethod(L"DecodeAvroMessage", L"ДекодироватьСообщениеAVRO", this, &SimpleKafka1C::decodeAvroMessage,
		{ {1, std::string("")}, {2, true}, {3, false} });
	AddMethod(L"GetAvroSchema", L"ПолучитьСхемуAVRO", this, &SimpleKafka1C::getAvroSchema,
		{ {1, false} });

	// Protobuf
	AddMethod(L"PutProtoSchema", L"СохранитьСхемуProtobuf", this, &SimpleKafka1C::putProtoSchema);
	AddMethod(L"ConvertToProtobufFormat", L"ПреобразоватьВФорматProtobuf", this, &SimpleKafka1C::convertToProtobufFormat);
	AddMethod(L"SaveProtobufFile", L"СохранитьФайлProtobuf", this, &SimpleKafka1C::saveProtobufFile);
	AddMethod(L"DecodeProtobufMessage", L"ДекодироватьСообщениеProtobuf", this, &SimpleKafka1C::decodeProtobufMessage,
		{ {1, std::string("")}, {2, true} });
	AddMethod(L"ProduceProtobuf", L"ОтправитьСообщениеProtobuf", this, &SimpleKafka1C::produceProtobuf,
		{ {1, -1}, {3, std::string("")}, {4, std::string("")} });
	AddMethod(L"ProduceProtobufWithWaitResult", L"ОтправитьСообщениеProtobufСОжиданиемРезультата", this, &SimpleKafka1C::produceProtobufWithWaitResult,
		{ {1, -1}, {3, std::string("")}, {4, std::string("")} });

	// Schema Registry API
	AddMethod(L"RegisterSchema", L"ЗарегистрироватьСхему", this, &SimpleKafka1C::registerSchema);
	AddMethod(L"GetSchemaById", L"ПолучитьСхемуПоИД", this, &SimpleKafka1C::getSchemaById);
	AddMethod(L"GetLatestSchema", L"ПолучитьПоследнююСхему", this, &SimpleKafka1C::getLatestSchema);
	AddMethod(L"GetSchemaVersions", L"ПолучитьВерсииСхемы", this, &SimpleKafka1C::getSchemaVersions);
	AddMethod(L"DeleteSchema", L"УдалитьСхему", this, &SimpleKafka1C::deleteSchema);

	waitMessageTimeout = 500;

#ifdef _WIN32
	pid = _getpid();
#else
	pid = getpid();
#endif
}

void SimpleKafka1C::Done()
{
	stopPushConsumer();
}

SimpleKafka1C::~SimpleKafka1C()
{
	clearMessageMetadata();

	// Must finish before the consumer is closed: the worker thread uses hConsumer.
	stopPushConsumer();
	stopConsumer();
	stopShareConsumer();
	stopProducer();

	// Очистка rebalance callback offsets для предотвращения утечки памяти
	{
		std::lock_guard<std::mutex> lk(cl_rebalance_cb.offsetsMtx);
		for (auto* offset : cl_rebalance_cb.offsets)
		{
			delete offset;
		}
		cl_rebalance_cb.offsets.clear();
	}

#ifdef SIMPLEKAFKA_HAS_OPENSSL
	for (OSSL_PROVIDER* provider : loadedSslProviderHandles)
	{
		(void)provider;
	}
	loadedSslProviderHandles.clear();
#endif

	// Очистка CURL handle
	if (curlHandle)
	{
		curl_easy_cleanup(curlHandle);
		curlHandle = nullptr;
	}
}

//================================== Settings ==========================================

void SimpleKafka1C::setParameter(const variant_t& key, const variant_t& value)
{
	if (!std::holds_alternative<std::string>(key) || !std::holds_alternative<std::string>(value))
	{
		msg_err = "SetParameter: key and value must be strings";
		return;
	}
	const std::string k = std::get<std::string>(key);
	const std::string v = std::get<std::string>(value);

	// Один ключ — одно значение. Иначе на переиспользуемом экземпляре компоненты
	// настройки копятся дублями, а clientID() (берёт первое значение) и
	// getSettingValue() (последнее) начинают расходиться.
	for (auto& s : settings)
	{
		if (s.Key == k)
		{
			s.Value = v;
			return;
		}
	}
	settings.push_back({ k, v });
}

std::string SimpleKafka1C::getParameters()
{
	boost::json::object result;
	boost::json::array parametersArray;

	for (const auto& setting : settings)
	{
		boost::json::object paramObj;
		paramObj["key"] = setting.Key;
		// Secrets are not returned (specs/schema-registry-tls-auth.md, R9)
		paramObj["value"] = schema_registry::isSecretKey(setting.Key) ? std::string("***") : setting.Value;
		parametersArray.push_back(paramObj);
	}

	result["parameters"] = parametersArray;
	return boost::json::serialize(result);
}

bool SimpleKafka1C::setPartitioner(const variant_t& partitionerType)
{
	std::string type = std::get<std::string>(partitionerType);

	// Валидация типа партиционера
	static const std::set<std::string> validPartitioners = {
		"consistent",
		"consistent_random",
		"murmur2",
		"murmur2_random",
		"fnv1a",
		"fnv1a_random",
		"random"
	};

	if (validPartitioners.find(type) == validPartitioners.end())
	{
		msg_err = "Unknown partitioner type: " + type +
			". Valid values: consistent, consistent_random, murmur2, murmur2_random, fnv1a, fnv1a_random, random";
		return false;
	}

	partitionerStrategy = type;
	// Применится при инициализации продюсера. Тоже upsert, чтобы повторные вызовы
	// не плодили дубли "partitioner".
	bool found = false;
	for (auto& s : settings)
	{
		if (s.Key == "partitioner")
		{
			s.Value = type;
			found = true;
			break;
		}
	}
	if (!found)
		settings.push_back({ "partitioner", type });
	return true;
}

std::string SimpleKafka1C::clientID()
{
	std::string result;

	for (size_t i = 0; i < settings.size(); i++)
	{
		if (settings[i].Key == "client.id")
		{
			result = settings[i].Value;
			break;
		}
	}

	return result;
}

//================================== Service log (specs/logging-76.md) =================

namespace
{
// 1C methods that create a short-lived service client (R7)
bool isServiceMethod(const std::wstring& alias)
{
	static const std::set<std::wstring> methods = {
		L"GetTopics", L"PingBroker", L"GetClusterInfo", L"GetBrokerInfo", L"GetTopicMetadata",
		L"GetPartitionWatermarks", L"GetPartitionMessageCount", L"GetTopicSize", L"GetTopicConfig",
		L"SetTopicConfig", L"GetBrokerConfig", L"SetBrokerConfig", L"CreateTopic", L"DeleteTopic",
		L"CreatePartitions", L"DeleteRecords", L"GetConsumerGroupList", L"DescribeConsumerGroup",
		L"DeleteConsumerGroup", L"GetTopicConsumerGroups", L"GetConsumerLag", L"AddAcl", L"DeleteAcl",
		L"DescribeAcls", L"ReadMessageByOffset", L"SetReadingPosition", L"SetReadingPositions"};
	return methods.count(alias) > 0;
}

std::string variantString(const std::shared_ptr<variant_t>& v)
{
	if (!v)
		return {};
	if (const auto* s = std::get_if<std::string>(v.get()))
		return *s;
	return {};
}

std::string asciiName(const std::wstring& alias)
{
	std::string name;
	for (wchar_t c : alias)
		name += static_cast<char>(c);	// English aliases are ASCII
	return name;
}
} // namespace

std::shared_ptr<ServiceLog> SimpleKafka1C::currentServiceLog()
{
	if (serviceLogCall)
		return serviceLogCall;
	static const auto disabled = std::make_shared<ServiceLog>("", "", "", 0);
	return disabled;
}

void SimpleKafka1C::onMethodBegin(const std::wstring& alias, const std::vector<variant_t>& args)
{
	serviceLogCall.reset();
	if (!isServiceMethod(alias))
		return;
	try
	{
		const std::string dir = variantString(logDirectory);
		if (dir.empty())
			return;	// R8: no directory, no service log
		std::string format = variantString(formatLogFiles);
		if (format.empty())
			format = "%Y%m%d";
		serviceLogCall = std::make_shared<ServiceLog>(dir, format, clientID(), pid);

		std::string line = "Info: " + asciiName(alias) + ".";
		// first argument of most service methods is the broker list
		if (!args.empty())
			if (const auto* s = std::get_if<std::string>(&args[0]); s && s->find(':') != std::string::npos)
				line += " brokers-" + *s;
		serviceLogCall->write(line);
	}
	catch (...)
	{
		serviceLogCall.reset();
	}
}

void SimpleKafka1C::onMethodEnd(const std::wstring& alias)
{
	if (!serviceLogCall)
		return;
	try
	{
		if (msg_err.empty())
			serviceLogCall->write("Info: " + asciiName(alias) + ". Success");
		else
			serviceLogCall->write("Error: " + asciiName(alias) + ": " + msg_err);
	}
	catch (...)
	{
	}
	serviceLogCall.reset();
}

std::string SimpleKafka1C::getSettingValue(std::string_view key) const
{
	for (auto it = settings.rbegin(); it != settings.rend(); ++it)
	{
		if (it->Key == key)
		{
			return it->Value;
		}
	}
	return "";
}

bool SimpleKafka1C::hasSettingKey(std::string_view key) const
{
	for (auto it = settings.rbegin(); it != settings.rend(); ++it)
	{
		if (it->Key == key)
		{
			return true;
		}
	}
	return false;
}

bool SimpleKafka1C::isSslProtocolConfigured() const
{
	const std::string securityProtocol = toLowerCopy(trimCopy(getSettingValue("security.protocol")));
	return securityProtocol == "ssl" || securityProtocol == "sasl_ssl";
}

std::string SimpleKafka1C::enrichSslError(std::string_view baseError) const
{
	std::string error(baseError);
#ifdef SIMPLEKAFKA_HAS_OPENSSL
	std::string sslDetails = collectOpenSslErrors();
	if (!sslDetails.empty())
	{
		if (!error.empty())
		{
			error += " | ";
		}
		error += "OpenSSL: ";
		error += sslDetails;
	}
#endif
	return error;
}

bool SimpleKafka1C::prepareSslRuntime(std::string& error)
{
#if defined(_WIN32)
	(void)error;
	return true;
#endif

	if (!isSslProtocolConfigured())
	{
		return true;
	}

#ifndef SIMPLEKAFKA_HAS_OPENSSL
	error = "SSL requested, but component was built without OpenSSL runtime integration";
	return false;
#else
	std::lock_guard<std::mutex> lock(sslRuntimeMutex);
	ERR_clear_error();

	const std::string verification = toLowerCopy(trimCopy(getSettingValue("enable.ssl.certificate.verification")));
	const bool verificationDisabled = (verification == "false" || verification == "0");
	const std::string ciphers = toLowerCopy(getSettingValue("ssl.cipher.suites"));
	const bool explicitSeclevelOverride =
	    (ciphers.find("@seclevel=0") != std::string::npos || ciphers.find("@seclevel=1") != std::string::npos);

	// Guard against known OpenSSL3/SECLEVEL crashes with legacy SHA1 chains.
	if (!verificationDisabled && !explicitSeclevelOverride)
	{
		std::string weakDetails;
		const std::string caLocation = trimCopy(getSettingValue("ssl.ca.location"));
		const std::string certLocation = trimCopy(getSettingValue("ssl.certificate.location"));
		bool hasWeakSha1 = false;
		hasWeakSha1 = containsWeakSha1Cert(caLocation, weakDetails) || hasWeakSha1;
		hasWeakSha1 = containsWeakSha1Cert(certLocation, weakDetails) || hasWeakSha1;
		if (hasWeakSha1)
		{
			error =
			    "TLS init blocked: weak SHA1 certificate detected (" + weakDetails +
			    "). On OpenSSL 3 with SECLEVEL=2 this may fail or crash. "
			    "Use stronger certificates, or explicitly lower SECLEVEL in ssl.cipher.suites, "
			    "or disable certificate verification.";
			return false;
		}
	}

	const std::string providers = trimCopy(getSettingValue("ssl.providers"));
	if (!providers.empty())
	{
		std::vector<std::string> parsedProviders;
		boost::algorithm::split(parsedProviders, providers, boost::is_any_of(","));
		for (std::string providerName : parsedProviders)
		{
			providerName = trimCopy(providerName);
			if (providerName.empty())
			{
				continue;
			}
			if (std::find(loadedSslProviders.begin(), loadedSslProviders.end(), providerName) != loadedSslProviders.end())
			{
				continue;
			}
			OSSL_PROVIDER* provider = OSSL_PROVIDER_load(nullptr, providerName.c_str());
			if (provider == nullptr)
			{
				error = "OpenSSL provider load failed: " + providerName;
				error = enrichSslError(error);
				return false;
			}
			loadedSslProviders.push_back(providerName);
			loadedSslProviderHandles.push_back(provider);
		}
	}

	std::string sigalgs = trimCopy(getSettingValue("ssl.sigalgs.list"));
	if (!sigalgs.empty())
	{
		SSL_CTX* sslCtx = SSL_CTX_new(TLS_client_method());
		if (sslCtx == nullptr)
		{
			error = enrichSslError("SSL_CTX_new() failed during ssl.sigalgs.list validation");
			return false;
		}

		const int setRes = SSL_CTX_set1_sigalgs_list(sslCtx, sigalgs.c_str());
		SSL_CTX_free(sslCtx);
		if (setRes != 1)
		{
			error = "Invalid ssl.sigalgs.list value: " + sigalgs;
			error = enrichSslError(error);
			return false;
		}
	}

	return true;
#endif
}

bool SimpleKafka1C::prepareFilteredSettings(FilteredSettings& out, std::string& error)
{
	if (!prepareSslRuntime(error))
	{
		return false;
	}

#if defined(__linux__) && !defined(_WIN32)
	const bool linuxSsl = isSslProtocolConfigured();
#else
	const bool linuxSsl = false;
#endif

	for (const auto& setting : settings)
	{
#if defined(_WIN32)
		// Linux-only tuning knobs: do not apply on Windows.
		if (setting.Key == "ssl.providers" || setting.Key == "ssl.sigalgs" || setting.Key == "ssl.sigalgs.list")
		{
			continue;
		}
#endif
		// Schema Registry client settings are used by curl only (specs/schema-registry-tls-auth.md, R1)
		if (schema_registry::isRegistryKey(setting.Key))
		{
			continue;
		}
		// On Linux feed PEM contents via ssl.*.pem to avoid file-based SSL_CTX_use_certificate_chain_file path.
		if (linuxSsl && (setting.Key == "ssl.ca.location" || setting.Key == "ssl.certificate.location" || setting.Key == "ssl.key.location"))
		{
			continue;
		}

		out.params.push_back({setting.Key, setting.Value});

		if (setting.Key == "statistics.interval.ms")
		{
			out.hasStatisticsInterval = true;
		}
	}

#if defined(__linux__) && !defined(_WIN32)
	if (isSslProtocolConfigured() && getSettingValue("ssl.providers").empty())
	{
		out.needDefaultSslProviders = true;
	}

	if (linuxSsl)
	{
		auto loadPemFromLocation = [&](const std::string& locationKey, const std::string& pemKey) -> bool {
			if (hasSettingKey(pemKey))
			{
				return true;
			}

			const std::string location = trimCopy(getSettingValue(locationKey));
			if (location.empty())
			{
				return true;
			}

			std::string pem;
			if (!readTextFile(location, pem, error))
			{
				error = enrichSslError(error);
				return false;
			}

			out.pemOverrides.push_back({pemKey, pem});
			return true;
		};

		if (!loadPemFromLocation("ssl.ca.location", "ssl.ca.pem") ||
		    !loadPemFromLocation("ssl.certificate.location", "ssl.certificate.pem") ||
		    !loadPemFromLocation("ssl.key.location", "ssl.key.pem"))
		{
			return false;
		}
	}
#endif

	return true;
}

bool SimpleKafka1C::applyKafkaSettings(RdKafka::Conf* conf, std::string& error, bool* statisticsOn)
{
	FilteredSettings fs;
	if (!prepareFilteredSettings(fs, error))
	{
		return false;
	}

	for (const auto& p : fs.params)
	{
		if (conf->set(p.key, p.value, error) != RdKafka::Conf::CONF_OK)
		{
			error = enrichSslError(error);
			return false;
		}
	}

	if (statisticsOn != nullptr && fs.hasStatisticsInterval)
	{
		*statisticsOn = true;
	}

	if (fs.needDefaultSslProviders)
	{
		if (conf->set("ssl.providers", "default,legacy", error) != RdKafka::Conf::CONF_OK)
		{
			error = enrichSslError(error);
			return false;
		}
	}

	for (const auto& pem : fs.pemOverrides)
	{
		if (conf->set(pem.key, pem.value, error) != RdKafka::Conf::CONF_OK)
		{
			error = enrichSslError(error);
			return false;
		}
	}

	return true;
}

bool SimpleKafka1C::applyKafkaSettings(rd_kafka_conf_t* conf, std::string& error,
                                       const std::set<std::string>* skipKeys,
                                       std::vector<std::string>* skippedKeys)
{
	FilteredSettings fs;
	if (!prepareFilteredSettings(fs, error))
	{
		return false;
	}

	char errstr[512] = {0};

	for (const auto& p : fs.params)
	{
		if (skipKeys != nullptr && skipKeys->count(p.key) > 0)
		{
			if (skippedKeys != nullptr)
			{
				skippedKeys->push_back(p.key);
			}
			continue;
		}
		if (rd_kafka_conf_set(conf, p.key.c_str(), p.value.c_str(), errstr, sizeof(errstr)) != RD_KAFKA_CONF_OK)
		{
			error = enrichSslError(errstr);
			return false;
		}
	}

	if (fs.needDefaultSslProviders)
	{
		if (rd_kafka_conf_set(conf, "ssl.providers", "default,legacy", errstr, sizeof(errstr)) != RD_KAFKA_CONF_OK)
		{
			error = enrichSslError(errstr);
			return false;
		}
	}

	for (const auto& pem : fs.pemOverrides)
	{
		if (rd_kafka_conf_set(conf, pem.key.c_str(), pem.value.c_str(), errstr, sizeof(errstr)) != RD_KAFKA_CONF_OK)
		{
			error = enrichSslError(errstr);
			return false;
		}
	}

	return true;
}

//================================== Utilites ==========================================

bool SimpleKafka1C::sleep(const variant_t& delay)
{
	using namespace std;
	this_thread::sleep_for(chrono::seconds(get<int32_t>(delay)));
	return true;
}

int32_t SimpleKafka1C::getProcessId()
{
	// Process ID of the running component (the 1C platform host process on
	// in-process loading, or the dedicated subprocess on out-of-process loading).
	// Useful for identifying/terminating the component in OS task managers.
	return static_cast<int32_t>(pid);
}

bool SimpleKafka1C::setLogDirectory(const variant_t& logDir)
{
	std::string ldir = std::get<std::string>(logDir);
	logDirectory = std::make_shared<variant_t>(ldir);
	return true;
}

bool SimpleKafka1C::setFormatLogFiles(const variant_t& format)
{
	std::string lformat = std::get<std::string>(format);
	formatLogFiles = std::make_shared<variant_t>(lformat);
	return true;
}

void SimpleKafka1C::openEventFile(const std::string& logName, std::ofstream& eventFile)
{
	log_files::openAppend(eventFile, cl_event_cb.logDir, logName, cl_event_cb.clientid, pid,
		currentDateTime(cl_event_cb.formatLogFiles.c_str()));
}

//================================== Metrics API ==========================================

std::string SimpleKafka1C::getProducerMetrics()
{
	boost::json::object result;

	result["messages_produced"] = producerMetrics.messagesProduced.load();
	result["bytes_produced"] = producerMetrics.bytesProduced.load();
	result["errors_count"] = producerMetrics.errorsCount.load();
	result["retries_count"] = producerMetrics.retriesCount.load();

	// Вычисляем время работы в секундах
	auto now = std::chrono::steady_clock::now();
	auto duration = std::chrono::duration_cast<std::chrono::seconds>(now - producerMetrics.startTime).count();
	result["uptime_seconds"] = duration;

	// Средняя скорость сообщений в секунду
	if (duration > 0)
	{
		result["messages_per_second"] = static_cast<double>(producerMetrics.messagesProduced.load()) / duration;
		result["bytes_per_second"] = static_cast<double>(producerMetrics.bytesProduced.load()) / duration;
	}
	else
	{
		result["messages_per_second"] = 0.0;
		result["bytes_per_second"] = 0.0;
	}

	return boost::json::serialize(result);
}

std::string SimpleKafka1C::getConsumerMetrics()
{
	boost::json::object result;

	result["messages_consumed"] = consumerMetrics.messagesConsumed.load();
	result["bytes_consumed"] = consumerMetrics.bytesConsumed.load();
	result["errors_count"] = consumerMetrics.errorsCount.load();
	result["poll_timeouts"] = consumerMetrics.pollTimeouts.load();

	// Вычисляем время работы в секундах
	auto now = std::chrono::steady_clock::now();
	auto duration = std::chrono::duration_cast<std::chrono::seconds>(now - consumerMetrics.startTime).count();
	result["uptime_seconds"] = duration;

	// Средняя скорость сообщений в секунду
	if (duration > 0)
	{
		result["messages_per_second"] = static_cast<double>(consumerMetrics.messagesConsumed.load()) / duration;
		result["bytes_per_second"] = static_cast<double>(consumerMetrics.bytesConsumed.load()) / duration;
	}
	else
	{
		result["messages_per_second"] = 0.0;
		result["bytes_per_second"] = 0.0;
	}

	return boost::json::serialize(result);
}

bool SimpleKafka1C::resetMetrics()
{
	producerMetrics.reset();
	consumerMetrics.reset();
	return true;
}

// Schema Registry API methods moved to schema_registry_methods.cpp
// Avro methods moved to avro_methods.cpp
// Protobuf methods moved to protobuf_methods.cpp
