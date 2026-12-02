/*
 *  Simple Kafka 1C - Consumer Methods
 *  Consumer implementation
 */

#include "SimpleKafka1C.h"
#include "utils.h"

#include <boost/algorithm/string/split.hpp>
#include <boost/algorithm/string/classification.hpp>
#include <boost/property_tree/json_parser.hpp>
#include <boost/property_tree/ptree.hpp>
#include <boost/json.hpp>

#include <fstream>
#include <sstream>
#include <cmath>
#include <limits>
#include <memory>

//================================== Consumer ==========================================

RdKafka::Message* SimpleKafka1C::consumeSliced(int timeoutMs)
{
	// consume() serves event_cb itself; a message with __TIMED_OUT means "nothing yet"
	RdKafka::Message* msg = nullptr;
	connect_failure::waitSliced(timeoutMs, *consumerEvents.state,
		[&](int32_t slice) {
			delete msg;
			msg = hConsumer->consume(slice);
			return !(msg && msg->err() == RdKafka::ERR__TIMED_OUT);
		},
		[] {});
	// No slice ran: either a known fatal error (R8, the caller reports it without reading,
	// so no message is consumed and lost) or a zero timeout (keep the old non-blocking read)
	if (!msg && !consumerEvents.failedFatal())
		msg = hConsumer->consume(0);
	return msg;
}

bool SimpleKafka1C::initConsumer(const variant_t& brokers)
{
	// Сбрасываем устаревшую асинхронную ошибку, чтобы она не маскировала успех новой инициализации
	if (asyncErrorState)
	{
		std::lock_guard<std::mutex> lk(asyncErrorState->mtx);
		asyncErrorState->lastError.clear();
		asyncErrorState->fatal = false;
	}

	// Фоновое чтение использует текущий консьюмер — останавливаем его до пересоздания
	stopPushConsumer();

	// Освобождаем предыдущий экземпляр консьюмера, если он существует
	if (hConsumer != nullptr)
	{
		stopConsumer();
	}

	std::string tBrokers = std::get<std::string>(brokers);

	// Валидация адреса брокеров
	if (!isValidBrokerList(tBrokers, msg_err))
	{
		return false;
	}

	std::ofstream eventFile{};
	RdKafkaConfPtr conf(RdKafka::Conf::create(RdKafka::Conf::CONF_GLOBAL));

	cl_event_cb.logDir = std::get<std::string>(*logDirectory);
	cl_event_cb.formatLogFiles = std::get<std::string>(*formatLogFiles);
	cl_event_cb.consumerLogName = consumerLogName;
	cl_event_cb.statLogName = statLogName;
	cl_event_cb.pid = pid;
	cl_event_cb.clientid = clientID();

	openEventFile(consumerLogName, eventFile);
	if (eventFile.is_open()) eventFile << currentDateTime() << " Simple Kafka version: " << Version << " (librdkafka version: " << RdKafka::version_str() << ")" << std::endl;

	// дополнительные параметры
	cl_event_cb.statisticsOn = false;
	if (!applyKafkaSettings(conf.get(), msg_err, &cl_event_cb.statisticsOn))
	{
		if (eventFile.is_open()) eventFile << currentDateTime() << msg_err << std::endl;
		return false;
	}
	// обязательный параметр
	if (conf->set("metadata.broker.list", tBrokers, msg_err) != RdKafka::Conf::CONF_OK)
	{
		if (eventFile.is_open()) eventFile << currentDateTime() << msg_err << std::endl;
		return false;
	}

	// обратные вызовы для получения статистики и получения ошибок для дальнейшей обработки
	consumerEvents.reset(&cl_event_cb, hintContext(tBrokers));
	conf->set("event_cb", static_cast<RdKafka::EventCb*>(&consumerEvents), msg_err);

	// The handler is always installed: it applies reading positions, and with
	// cooperative-sticky librdkafka 2.16.0 skips LeaveGroup on close() when the
	// application has no rebalance_cb (partitions then idle until session.timeout.ms)
	conf->set("rebalance_cb", &cl_rebalance_cb, msg_err);

	if (eventFile.is_open()) eventFile << currentDateTime() << " Info: initConsumer. brokers-" << tBrokers << std::endl;

	hConsumer = RdKafka::KafkaConsumer::create(conf.get(), msg_err);
	if (!hConsumer)
	{
		msg_err = enrichSslError(msg_err);
		if (eventFile.is_open()) eventFile << currentDateTime() << msg_err << std::endl;
		return false;
	}

	if (eventFile.is_open())
		eventFile << currentDateTime() << " Created consumer: " << hConsumer->name() << std::endl;

	return true;
}

bool SimpleKafka1C::subscribe(const variant_t& topic)
{
	if (pushConsumerActive())
	{
		return false;
	}

	std::ofstream eventFile{};
	openEventFile(consumerLogName, eventFile);
	if (hConsumer == nullptr)
	{
		msg_err = "Consumer not initialized";
		return false;
	}

	std::vector<std::string> topics;
	boost::algorithm::split(topics, std::get<std::string>(topic), boost::is_any_of(","));

	RdKafka::ErrorCode resp = hConsumer->subscribe(topics);

	if (resp != RdKafka::ERR_NO_ERROR)
	{
		msg_err = RdKafka::err2str(resp);
		if (eventFile.is_open()) eventFile << currentDateTime() << " Failed to start subscribe consumer: " << msg_err << std::endl;
		return false;
	}

	return true;
}

bool SimpleKafka1C::setWaitingTimeout(const variant_t& timeout)
{
	waitMessageTimeout = std::get<int32_t>(timeout);
	return true;
}

bool SimpleKafka1C::setProducerFlushTimeout(const variant_t& timeout)
{
	producerFlushTimeout = std::get<int32_t>(timeout);
	return true;
}

bool SimpleKafka1C::setConsumerCloseTimeout(const variant_t& timeout)
{
	consumerCloseTimeout = std::get<int32_t>(timeout);
	return true;
}

bool SimpleKafka1C::setAdminOperationTimeout(const variant_t& timeout)
{
	adminOperationTimeout = std::get<int32_t>(timeout);
	return true;
}

std::string SimpleKafka1C::getConfiguredBrokers() const
{
	std::string brokers = getSettingValue("bootstrap.servers");
	if (brokers.empty())
		brokers = getSettingValue("metadata.broker.list");
	return brokers;
}

bool SimpleKafka1C::checkReadingPosition(MetadataClient& producer,
	const std::string& topic, int32_t partition, int64_t offset)
{
	const int timeout = adminOperationTimeout;

	std::string handleErr;
	std::unique_ptr<RdKafka::Topic> topicHandle(RdKafka::Topic::create(producer.get(), topic, nullptr, handleErr));
	if (!topicHandle)
	{
		msg_err = "Topic handle creation error: " + handleErr;
		return false;
	}

	RdKafka::Metadata* metadata = nullptr;
	RdKafka::ErrorCode err = producer.metadata(false, topicHandle.get(), &metadata, timeout);
	if (err != RdKafka::ERR_NO_ERROR)
	{
		delete metadata;
		msg_err = producer.describe("", "Failed to get metadata for topic '" + topic + "': " + RdKafka::err2str(err));
		return false;
	}

	// Find requested topic in returned metadata
	const RdKafka::Metadata::TopicMetadataVector* topics = metadata->topics();
	const RdKafka::TopicMetadata* topicMeta = nullptr;
	for (auto it = topics->begin(); it != topics->end(); ++it)
	{
		if ((*it)->topic() == topic)
		{
			topicMeta = *it;
			break;
		}
	}

	if (!topicMeta || topicMeta->err() != RdKafka::ERR_NO_ERROR)
	{
		msg_err = "Topic '" + topic + "' does not exist";
		delete metadata;
		return false;
	}

	// Validate that the requested partition exists in the topic
	bool partitionFound = false;
	for (auto it = topicMeta->partitions()->begin(); it != topicMeta->partitions()->end(); ++it)
	{
		if ((*it)->id() == partition)
		{
			partitionFound = true;
			break;
		}
	}

	delete metadata;

	if (!partitionFound)
	{
		msg_err = "Partition " + std::to_string(partition) + " does not exist in topic '" + topic + "'";
		return false;
	}

	// Validate offset range only for explicit (non-negative) offsets. Negative values are special
	// librdkafka offsets (beginning/end/stored) and must be passed through unchanged.
	if (offset >= 0)
	{
		int64_t low = 0;
		int64_t high = 0;
		err = producer.queryWatermarks(topic, partition, &low, &high, timeout);
		if (err != RdKafka::ERR_NO_ERROR)
		{
			msg_err = producer.describe("", "Failed to query watermarks for topic '" + topic + "' partition "
				+ std::to_string(partition) + ": " + RdKafka::err2str(err));
			return false;
		}

		if (offset > high)
		{
			msg_err = "Offset " + std::to_string(offset) + " is out of range for topic '" + topic
				+ "' partition " + std::to_string(partition) + " (valid range: "
				+ std::to_string(low) + ".." + std::to_string(high) + ")";
			return false;
		}
	}

	return true;
}

bool SimpleKafka1C::setReadingPosition(const variant_t& topicName, const variant_t& offset, const variant_t& partition, const variant_t& brokers)
{
	int64_t assignOffset = 0;
	std::string assignTopic;
	int32_t assignPartition;
	std::string explicitBrokers;

	try
	{
		assignTopic = std::get<std::string>(topicName);
		assignPartition = std::get<int32_t>(partition);
	}
	catch (const std::exception& e)
	{
		msg_err = std::string("Invalid argument type: ") + e.what();
		return false;
	}

	// Offsets are int64 in Kafka; 1C passes values above int32 as double.
	// Negative values are left as is: they are special librdkafka offsets
	// (beginning/end/stored) and checkReadingPosition passes them through.
	std::string convErr;
	if (!variantToInt64(offset, assignOffset, convErr))
	{
		msg_err = "setReadingPosition: offset - " + convErr;
		return false;
	}

	if (std::holds_alternative<std::string>(brokers))
		explicitBrokers = std::get<std::string>(brokers);

	// Argument validation
	if (!isValidTopicName(assignTopic, msg_err))
		return false;

	if (assignPartition < 0)
	{
		msg_err = "Partition must be >= 0";
		return false;
	}

	// Topic/partition existence check via a temporary metadata client.
	// Broker address precedence: explicit parameter -> settings; if neither is set, the check is skipped.
	std::string brokerAddr = explicitBrokers;
	if (brokerAddr.empty())
		brokerAddr = getConfiguredBrokers();
	if (!brokerAddr.empty())
	{
		auto producer = createMetadataClient(brokerAddr);
		if (!producer)
			return false;

		if (!checkReadingPosition(producer, assignTopic, assignPartition, assignOffset))
			return false;
	}

	RdKafka::TopicPartition* ptr = RdKafka::TopicPartition::create(assignTopic, assignPartition, assignOffset);
	{
		std::lock_guard<std::mutex> lk(cl_rebalance_cb.offsetsMtx);
		cl_rebalance_cb.offsets.push_back(ptr);
	}
	return true;
}

bool SimpleKafka1C::setReadingPositions(const variant_t& jsonTopicPartitions, const variant_t& brokers)
{
	using namespace boost::json;

	std::string jsonString;
	std::string explicitBrokers;
	try
	{
		jsonString = std::get<std::string>(jsonTopicPartitions);
	}
	catch (const std::exception& e)
	{
		msg_err = std::string("Invalid argument type: ") + e.what();
		return false;
	}

	if (std::holds_alternative<std::string>(brokers))
		explicitBrokers = std::get<std::string>(brokers);

	struct PositionEntry {
		std::string topic;
		int32_t partition;
		long long offset;
	};
	std::vector<PositionEntry> entries;

	// Parse JSON safely
	try
	{
		auto parsed_data = parse(jsonString);
		if (!parsed_data.is_object() || !parsed_data.as_object().contains("metadata"))
		{
			msg_err = "JSON must contain 'metadata' array";
			return false;
		}

		auto meta = parsed_data.at("metadata");
		if (!meta.is_array())
		{
			msg_err = "'metadata' must be an array";
			return false;
		}

		for (size_t i = 0; i < meta.as_array().size(); i++)
		{
			PositionEntry entry;
			entry.topic = value_to<std::string>(meta.at(i).at("topic"));
			entry.partition = value_to<int>(meta.at(i).at("partition"));
			entry.offset = value_to<long long>(meta.at(i).at("offset"));
			entries.push_back(entry);
		}
	}
	catch (const std::exception& e)
	{
		msg_err = std::string("JSON parse error: ") + e.what();
		return false;
	}

	if (entries.empty())
	{
		msg_err = "'metadata' array is empty";
		return false;
	}

	// Argument validation for all entries before applying any of them
	for (const auto& entry : entries)
	{
		if (!isValidTopicName(entry.topic, msg_err))
			return false;

		if (entry.partition < 0)
		{
			msg_err = "Partition must be >= 0 (topic '" + entry.topic + "')";
			return false;
		}
	}

	// Topic/partition existence check via a single temporary metadata client.
	// Broker address precedence: explicit parameter -> settings; if neither is set, the check is skipped.
	std::string brokerAddr = explicitBrokers;
	if (brokerAddr.empty())
		brokerAddr = getConfiguredBrokers();
	if (!brokerAddr.empty())
	{
		auto producer = createMetadataClient(brokerAddr);
		if (!producer)
			return false;

		for (const auto& entry : entries)
		{
			if (!checkReadingPosition(producer, entry.topic, entry.partition, entry.offset))
				return false;
		}
	}

	// All entries valid - apply them
	{
		std::lock_guard<std::mutex> lk(cl_rebalance_cb.offsetsMtx);
		for (const auto& entry : entries)
		{
			RdKafka::TopicPartition* ptr = RdKafka::TopicPartition::create(entry.topic, entry.partition, entry.offset);
			cl_rebalance_cb.offsets.push_back(ptr);
		}
	}

	return true;
}

std::string SimpleKafka1C::consume()
{
	if (pushConsumerActive())
	{
		return "";
	}

	if (hConsumer == nullptr)
	{
		msg_err = "Consumer not initialized";
		return EMPTYSTR;
	}

	std::stringstream s{};
	msg_err = EMPTYSTR;
	std::ofstream eventFile{};
	boost::property_tree::ptree jsonObj;
	RdKafka::Headers* headers;
	std::unique_ptr<RdKafka::Message> msg(consumeSliced(waitMessageTimeout));
	if ((!msg || msg->err() == RdKafka::ERR__TIMED_OUT) && consumerEvents.failedFatal())
	{
		msg_err = consumerEvents.describe("Consume", "no messages");
		consumerMetrics.errorsCount++;
		return EMPTYSTR;
	}
	RdKafka::ErrorCode resultConsume = msg->err();

	openEventFile(consumerLogName, eventFile);
	if (resultConsume == RdKafka::ERR_NO_ERROR)
	{
		boost::property_tree::ptree headersChildren;
		auto payload = static_cast<char*>(msg->payload());

		if (msg->key() && (*msg->key()).length() > 0)
		{
			jsonObj.put("key", *msg->key());
		}

		headers = msg->headers();
		if (headers)
		{
			std::vector<RdKafka::Headers::Header> hdrs = headers->get_all();
			for (size_t i = 0; i < hdrs.size(); i++)
			{
				RdKafka::Headers::Header hdr = hdrs[i];
				const char* headerValue = static_cast<const char*>(hdr.value());

				boost::property_tree::ptree node;
				node.put("key", hdr.key().c_str());
				node.put("value", headerValue ? headerValue : "");

				headersChildren.push_back(boost::property_tree::ptree::value_type("", node));
			}
		}

		RdKafka::MessageTimestamp ts = msg->timestamp();

		jsonObj.put("partition", msg->partition());
		jsonObj.put("offset", (long)msg->offset());
		// Тело берём по паре (указатель, длина). Прежний slice(payload, 0, len)
		// копировал байты [0..len] включительно и дописывал завершающий ноль,
		// то есть читал payload[len] и писал payload[len+1] — за границу буфера
		// librdkafka. Плюс лишний проход по телу и обрыв на первом нуле.
		jsonObj.put("message", std::string(payload, msg->len()));
		jsonObj.put("topic", msg->topic_name());
		jsonObj.put("broker_id", msg->broker_id());
		jsonObj.put("timestamp", ts.timestamp);

		if (headersChildren.size())
		{
			jsonObj.put_child("headers", headersChildren);
		}
	}
	else
	{
		if (resultConsume != RdKafka::ERR__TIMED_OUT) {
			msg_err = msg->errstr();
			if (eventFile.is_open())
			{
				eventFile << currentDateTime() << " Error: " << msg_err << std::endl;
			}
		}
		return EMPTYSTR;
	}
	boost::property_tree::write_json(s, jsonObj, true);

	return s.str();
}

bool SimpleKafka1C::getMessage()
{
	if (pushConsumerActive())
	{
		return false;
	}

	if (hConsumer == nullptr)
	{
		msg_err = "Consumer not initialized";
		return false;
	}

	std::unique_ptr<RdKafka::Message> msg(consumeSliced(waitMessageTimeout));
	if ((!msg || msg->err() == RdKafka::ERR__TIMED_OUT) && consumerEvents.failedFatal())
	{
		msg_err = consumerEvents.describe("ReadMessage", "no messages");
		consumerMetrics.errorsCount++;
		return false;
	}
	RdKafka::ErrorCode resultConsume = msg->err();

	std::ofstream eventFile;

	openEventFile(consumerLogName, eventFile);
	clearMessageMetadata();
	if (resultConsume == RdKafka::ERR_NO_ERROR)
	{
		this->messageLen = msg->len();

		// Тело кладём сразу в messageData, без промежуточной копии вектора.
		const char* charBuf = static_cast<const char*>(msg->payload());
		messageData.assign(charBuf, charBuf + this->messageLen);

		if (msg->key() && (*msg->key()).length() > 0)
		{
			this->key = *msg->key();
		}

		RdKafka::Headers* headers;
		headers = msg->headers();
		if (headers)
		{
			std::vector<RdKafka::Headers::Header> hdrs = headers->get_all();
			for (size_t i = 0; i < hdrs.size(); i++) {
				RdKafka::Headers::Header hdr = hdrs[i];
				const char* headerValue = static_cast<const char*>(hdr.value());

				HeadersMessage mh{ hdr.key().c_str(), headerValue ? headerValue : "" };
				messageHeaders.push_back(mh);
			}
		}

		RdKafka::MessageTimestamp ts = msg->timestamp();

		this->timestamp = ts.timestamp;
		this->partition = msg->partition();
		this->offset = msg->offset();
		this->topic = msg->topic_name();
		this->broker_id = msg->broker_id();

		// Обновляем метрики консьюмера
		consumerMetrics.messagesConsumed++;
		consumerMetrics.bytesConsumed += this->messageLen;
	}
	else
	{
		if (resultConsume == RdKafka::ERR__TIMED_OUT) {
			consumerMetrics.pollTimeouts++;
		}
		else {
			msg_err = msg->errstr();
			consumerMetrics.errorsCount++;
			if (eventFile.is_open()) eventFile << currentDateTime() << " Error: " << msg_err << std::endl;
		}
		return false;
	}

	return true;
}

boost::json::object SimpleKafka1C::messageToJson(RdKafka::Message& msg, bool asBase64)
{
	return messageToJson(msg.c_ptr(), asBase64);
}

boost::json::object SimpleKafka1C::messageToJson(const rd_kafka_message_t* msg, bool asBase64)
{
	boost::json::object msgObj;
	auto putUtf8OrBase64 = [](boost::json::object& obj,
		const char* fieldName,
		const char* data,
		size_t size,
		const char* encodingFieldName)
	{
		if (!data || size == 0)
		{
			obj[fieldName] = "";
			return;
		}

		if (isValidUtf8(data, size))
		{
			obj[fieldName] = std::string(data, size);
		}
		else
		{
			obj[fieldName] = base64Encode(reinterpret_cast<const uint8_t*>(data), size);
			if (encodingFieldName && encodingFieldName[0] != '\0')
			{
				obj[encodingFieldName] = "base64";
			}
		}
	};

	// Данные сообщения
	const void* payloadRaw = msg->payload;
	const size_t payloadSize = msg->len;
	if (!payloadRaw || payloadSize == 0)
	{
		msgObj["message"] = "";
	}
	else if (asBase64)
	{
		msgObj["message"] = base64Encode(static_cast<const uint8_t*>(payloadRaw), payloadSize);
	}
	else
	{
		putUtf8OrBase64(msgObj, "message", static_cast<const char*>(payloadRaw), payloadSize, "message_encoding");
	}

	// Ключ
	if (msg->key && msg->key_len > 0)
	{
		putUtf8OrBase64(msgObj, "key", static_cast<const char*>(msg->key), msg->key_len, "key_encoding");
	}

	// Метаданные
	const std::string topicName = msg->rkt ? rd_kafka_topic_name(msg->rkt) : "";
	putUtf8OrBase64(msgObj, "topic", topicName.data(), topicName.size(), "topic_encoding");
	msgObj["partition"] = msg->partition;
	msgObj["offset"] = msg->offset;
	msgObj["broker_id"] = rd_kafka_message_broker_id(msg);

	msgObj["timestamp"] = rd_kafka_message_timestamp(msg, nullptr);

	// Заголовки
	rd_kafka_headers_t* headers = nullptr;
	if (rd_kafka_message_headers(msg, &headers) == RD_KAFKA_RESP_ERR_NO_ERROR && headers)
	{
		boost::json::array headersArray;
		const char* headerKey = nullptr;
		const void* headerValue = nullptr;
		size_t headerSize = 0;
		for (size_t idx = 0; rd_kafka_header_get_all(headers, idx, &headerKey, &headerValue, &headerSize) == RD_KAFKA_RESP_ERR_NO_ERROR; ++idx)
		{
			boost::json::object headerObj;
			putUtf8OrBase64(headerObj, "key", headerKey, headerKey ? std::strlen(headerKey) : 0, "key_encoding");
			if (headerValue && headerSize > 0)
			{
				putUtf8OrBase64(headerObj, "value", static_cast<const char*>(headerValue), headerSize, "encoding");
			}
			else
			{
				headerObj["value"] = "";
			}
			headersArray.push_back(headerObj);
		}
		msgObj["headers"] = headersArray;
	}

	return msgObj;
}

std::string SimpleKafka1C::consumeBatch(const variant_t& maxMessages, const variant_t& maxWaitMs, const variant_t& asBase64)
{
	if (pushConsumerActive())
	{
		return "";
	}

	if (hConsumer == nullptr)
	{
		msg_err = "Consumer not initialized";
		return "";
	}

	int32_t maxMsgCount = std::get<int32_t>(maxMessages);
	int32_t maxWait = std::get<int32_t>(maxWaitMs);

	bool encodeAsBase64 = std::get<bool>(asBase64);

	boost::json::array messagesArray;
	auto startTime = std::chrono::steady_clock::now();
	int32_t messagesRead = 0;

	while (messagesRead < maxMsgCount)
	{
		// Проверяем, не истекло ли время ожидания
		auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
			std::chrono::steady_clock::now() - startTime).count();

		if (elapsed >= maxWait)
			break;

		int32_t remainingWait = static_cast<int32_t>(maxWait - elapsed);
		if (remainingWait <= 0) remainingWait = 1;

		std::unique_ptr<RdKafka::Message> msg(consumeSliced(waitMessageTimeout));
		if ((!msg || msg->err() == RdKafka::ERR__TIMED_OUT) && consumerEvents.failedFatal())
		{
			msg_err = consumerEvents.describe("ConsumeBatch", "no messages");
			consumerMetrics.errorsCount++;
			if (messagesRead == 0)
				return "";
			break;
		}
		if (!msg)
		{
			msg_err = "Consumer returned null message";
			consumerMetrics.errorsCount++;
			break;
		}

		RdKafka::ErrorCode resultConsume = msg->err();

		if (resultConsume == RdKafka::ERR_NO_ERROR)
		{
			try
			{
				boost::json::object msgObj = messageToJson(*msg, encodeAsBase64);
				messagesArray.push_back(msgObj);
				messagesRead++;

				// Обновляем метрики
				consumerMetrics.messagesConsumed++;
				consumerMetrics.bytesConsumed += msg->len();
			}
			catch (const std::exception& e)
			{
				msg_err = std::string("Failed to process consumed message: ") + e.what();
				consumerMetrics.errorsCount++;
			}
		}
		else if (resultConsume == RdKafka::ERR__TIMED_OUT)
		{
			consumerMetrics.pollTimeouts++;
			// Таймаут poll сам по себе не означает конец батча:
			// продолжаем до достижения maxWait/maxMessages.
		}
		else if (resultConsume == RdKafka::ERR__PARTITION_EOF)
		{
			// Достигнут конец партиции — это не ошибка, новых сообщений просто нет.
			// Не пишем в msg_err, иначе успешный батч выглядел бы как ошибка в GetLastError.
		}
		else
		{
			// Ошибка доставки (не таймаут и не EOF) — сохраняем реальный текст librdkafka
			msg_err = msg->errstr();
			consumerMetrics.errorsCount++;
		}
	}

	boost::json::object result;
	result["messages"] = messagesArray;
	result["count"] = messagesRead;

	return boost::json::serialize(result);
}

variant_t SimpleKafka1C::getMessageData(const variant_t& binaryResult)
{
	bool res = std::get<bool>(binaryResult);
	if (res)
	{
		return this->messageData;
	}
	else
	{
		return std::string(messageData.begin(), messageData.end());
	}
}

std::string SimpleKafka1C::getMessageKey()
{
	return this->key;
}

std::string SimpleKafka1C::getMessageHeaders()
{
	std::stringstream s{};
	boost::property_tree::ptree jsonObj;
	boost::property_tree::ptree headersChildren;

	for (size_t i = 0; i < messageHeaders.size(); i++)
	{
		boost::property_tree::ptree node;
		node.put("key", messageHeaders[i].Key);
		node.put("value", messageHeaders[i].Value);

		headersChildren.push_back(boost::property_tree::ptree::value_type("", node));
	}

	if (headersChildren.size())
	{
		jsonObj.put_child("headers", headersChildren);
	}

	boost::property_tree::write_json(s, jsonObj, true);
	return s.str();
}

double SimpleKafka1C::getMessageOffset()
{
	return static_cast<double>(this->offset);
}

std::string SimpleKafka1C::getMessageTopicName()
{
	return this->topic;
}

int32_t SimpleKafka1C::getMessageBrokerID()
{
	return this->broker_id;
}

double SimpleKafka1C::getMessageTimestamp()
{
	return static_cast<double>(this->timestamp) / 1000.0;
}

std::string SimpleKafka1C::getMessageTimestampISO()
{
	auto seconds = std::chrono::seconds(this->timestamp / 1000);
	auto millis = std::chrono::milliseconds(this->timestamp % 1000);
	std::chrono::system_clock::time_point tp(seconds);

	std::time_t tt = std::chrono::system_clock::to_time_t(tp);
	std::tm utc_tm;
#ifdef _WIN32
	gmtime_s(&utc_tm, &tt);
#else
	gmtime_r(&tt, &utc_tm);
#endif

	char buf[32];
	std::snprintf(buf, sizeof(buf), "%04d-%02d-%02dT%02d:%02d:%02d.%03dZ",
		utc_tm.tm_year + 1900, utc_tm.tm_mon + 1, utc_tm.tm_mday,
		utc_tm.tm_hour, utc_tm.tm_min, utc_tm.tm_sec,
		static_cast<int>(millis.count()));

	return std::string(buf);
}

int32_t SimpleKafka1C::getMessagePartition()
{
	return this->partition;
}

std::string SimpleKafka1C::readMessageByOffset(const variant_t& brokers, const variant_t& topicName, const variant_t& partition, const variant_t& offset, const variant_t& timeout)
{
	std::string result;

	// Type checks first: a bare std::get would surface as bad_variant_access
	// instead of a readable message on the 1C side.
	if (!std::holds_alternative<std::string>(brokers) ||
		!std::holds_alternative<std::string>(topicName) ||
		!std::holds_alternative<int32_t>(partition) ||
		!std::holds_alternative<int32_t>(timeout))
	{
		msg_err = "readMessageByOffset: brokers/topicName must be strings, partition and timeout must be numbers";
		return result;
	}

	std::string tBrokers = std::get<std::string>(brokers);
	std::string tTopicName = std::get<std::string>(topicName);
	int32_t tPartition = std::get<int32_t>(partition);
	int32_t tTimeout = std::get<int32_t>(timeout);

	// Offsets are int64 in Kafka; 1C passes values above int32 as double.
	int64_t tOffset = 0;
	std::string convErr;
	if (!variantToInt64(offset, tOffset, convErr))
	{
		msg_err = "readMessageByOffset: offset - " + convErr;
		return result;
	}
	if (tOffset < 0)
	{
		msg_err = "Offset must be >= 0";
		return result;
	}

	if (!isValidBrokerList(tBrokers, msg_err))
		return result;
	if (!isValidTopicName(tTopicName, msg_err))
		return result;
	if (!isValidPartition(tPartition, msg_err))
		return result;

	RdKafkaConfPtr conf(RdKafka::Conf::create(RdKafka::Conf::CONF_GLOBAL));

	if (!applyKafkaSettings(conf.get(), msg_err))
		return result;

	if (conf->set("metadata.broker.list", tBrokers, msg_err) != RdKafka::Conf::CONF_OK)
		return result;

	std::string groupId = "__readMessageByOffset_" + clientID() + "_" + std::to_string(pid) + "_" + std::to_string(getTimeStamp());
	if (conf->set("group.id", groupId, msg_err) != RdKafka::Conf::CONF_OK)
		return result;

	if (conf->set("enable.auto.commit", "false", msg_err) != RdKafka::Conf::CONF_OK)
		return result;

	// SSL/auth failures stop the wait early (specs/ssl-fail-fast.md); the callback
	// outlives the consumer declared below
	auto connState = std::make_shared<connect_failure::ConnectFailureState>();
	ServiceEventCb connEvents(connState, currentServiceLog());
	const connect_failure::HintContext connHint = hintContext(tBrokers);
	if (conf->set("event_cb", static_cast<RdKafka::EventCb*>(&connEvents), msg_err) != RdKafka::Conf::CONF_OK)
		return result;

	std::unique_ptr<RdKafka::KafkaConsumer> consumer(RdKafka::KafkaConsumer::create(conf.get(), msg_err));
	if (!consumer)
	{
		msg_err = enrichSslError(std::string("Consumer creation error: ") + msg_err);
		return result;
	}

	std::vector<RdKafka::TopicPartition*> partitions;
	partitions.push_back(RdKafka::TopicPartition::create(tTopicName, tPartition, tOffset));

	RdKafka::ErrorCode assignErr = consumer->assign(partitions);
	if (assignErr != RdKafka::ERR_NO_ERROR)
	{
		msg_err = "Assign error: " + RdKafka::err2str(assignErr);
		for (auto* tp : partitions) delete tp;
		consumer->close();
		return result;
	}

	std::unique_ptr<RdKafka::Message> msg;
	connect_failure::waitSliced(tTimeout, *connState,
		[&](int32_t slice) {
			msg.reset(consumer->consume(slice));
			return !(msg && msg->err() == RdKafka::ERR__TIMED_OUT);
		},
		[] {});

	if ((!msg || msg->err() == RdKafka::ERR__TIMED_OUT) && connState->hasFatal())
	{
		msg_err = connect_failure::formatConnectError("ReadMessageByOffset", "", *connState, connHint);
	}
	else if (!msg)
	{
		msg_err = "Consumer returned null message";
	}
	else if (msg->err() == RdKafka::ERR_NO_ERROR)
	{
		try
		{
			boost::json::object msgObj;

			auto putUtf8OrBase64 = [](boost::json::object& obj, const char* fieldName,
			                          const char* data, size_t size, const char* encodingFieldName)
			{
				if (!data || size == 0) { obj[fieldName] = ""; return; }
				if (isValidUtf8(data, size)) { obj[fieldName] = std::string(data, size); }
				else
				{
					obj[fieldName] = base64Encode(reinterpret_cast<const uint8_t*>(data), size);
					if (encodingFieldName && encodingFieldName[0] != '\0')
						obj[encodingFieldName] = "base64";
				}
			};

			const void* payloadRaw = msg->payload();
			const size_t payloadSize = msg->len();
			if (!payloadRaw || payloadSize == 0)
				msgObj["message"] = "";
			else
				putUtf8OrBase64(msgObj, "message", static_cast<const char*>(payloadRaw), payloadSize, "message_encoding");

			if (msg->key() && !msg->key()->empty())
			{
				const std::string& keyValue = *msg->key();
				putUtf8OrBase64(msgObj, "key", keyValue.data(), keyValue.size(), "key_encoding");
			}
			else
			{
				msgObj["key"] = "";
			}

			msgObj["topic"] = msg->topic_name();
			msgObj["partition"] = msg->partition();
			msgObj["offset"] = msg->offset();
			msgObj["broker_id"] = msg->broker_id();

			RdKafka::MessageTimestamp ts = msg->timestamp();
			msgObj["timestamp"] = ts.timestamp;

			RdKafka::Headers* headers = msg->headers();
			if (headers)
			{
				boost::json::array headersArray;
				for (const auto& hdr : headers->get_all())
				{
					boost::json::object headerObj;
					const std::string headerKey = hdr.key();
					putUtf8OrBase64(headerObj, "key", headerKey.data(), headerKey.size(), "key_encoding");
					const void* headerValue = hdr.value();
					const size_t headerSize = hdr.value_size();
					if (headerValue && headerSize > 0)
						putUtf8OrBase64(headerObj, "value", static_cast<const char*>(headerValue), headerSize, "encoding");
					else
						headerObj["value"] = "";
					headersArray.push_back(headerObj);
				}
				msgObj["headers"] = headersArray;
			}

			result = boost::json::serialize(msgObj);
		}
		catch (const std::exception& e)
		{
			msg_err = std::string("Failed to process message: ") + e.what();
		}
	}
	else if (msg->err() == RdKafka::ERR__TIMED_OUT)
	{
		msg_err = "Timeout waiting for message at offset " + std::to_string(tOffset);
	}
	else if (msg->err() == RdKafka::ERR__PARTITION_EOF)
	{
		msg_err = "No message at offset " + std::to_string(tOffset) + " (end of partition)";
	}
	else
	{
		msg_err = "Consume error: " + RdKafka::err2str(msg->err());
	}

	for (auto* tp : partitions) delete tp;
	consumer->close();
	return result;
}

bool SimpleKafka1C::commitOffset(const variant_t& topicName, const variant_t& offset, const variant_t& partition)
{
	if (hConsumer == nullptr)
	{
		msg_err = "Consumer not initialized";
		return false;
	}

	if (!std::holds_alternative<std::string>(topicName))
	{
		msg_err = "commitOffset: topic name must be a string";
		return false;
	}
	std::string tTopicName = std::get<std::string>(topicName);
	if (!isValidTopicName(tTopicName, msg_err))
		return false;

	if (!std::holds_alternative<std::int32_t>(partition))
	{
		msg_err = "commitOffset: partition must be a number";
		return false;
	}
	std::int32_t tPartition = std::get<std::int32_t>(partition);
	if (tPartition < 0)
	{
		msg_err = "Partition must be >= 0";
		return false;
	}

	// Offsets are int64 in Kafka; 1C passes values above int32 as double.
	std::int64_t tOffset = 0;
	std::string convErr;
	if (!variantToInt64(offset, tOffset, convErr))
	{
		msg_err = "commitOffset: offset - " + convErr;
		return false;
	}
	if (tOffset < 0)
	{
		// Special positions are set by SeekToBeginning/SeekToEnd/SeekToTimestamp,
		// committing a negative offset would store a meaningless position.
		msg_err = "Offset must be >= 0";
		return false;
	}

	std::vector<RdKafka::TopicPartition*> offsets;
	RdKafka::TopicPartition* ptr = RdKafka::TopicPartition::create(tTopicName, tPartition, tOffset);
	offsets.push_back(ptr);

	RdKafka::ErrorCode err = hConsumer->commitSync(offsets);

	// Очистка TopicPartition* для предотвращения утечки памяти
	for (auto tp : offsets) {
		delete tp;
	}

	if (err != RdKafka::ERR_NO_ERROR)
	{
		msg_err = RdKafka::err2str(err);
		return false;
	}
	return true;
}

bool SimpleKafka1C::stopConsumer()
{
	// Фоновый поток должен завершиться до закрытия консьюмера
	stopPushConsumer();

	if (hConsumer != nullptr)
	{
		RdKafka::ErrorCode closeErr = hConsumer->close();

		delete hConsumer;
		hConsumer = nullptr;

		{
			std::lock_guard<std::mutex> lk(cl_rebalance_cb.offsetsMtx);
			cl_rebalance_cb.paused.clear();
		}

		if (closeErr != RdKafka::ERR_NO_ERROR)
		{
			msg_err = "Consumer close error: " + RdKafka::err2str(closeErr);
			return false;
		}
	}
	return true;
}

bool SimpleKafka1C::pauseConsumption(const variant_t& topicName, const variant_t& partition)
{
	return setConsumptionPaused(std::get<std::string>(topicName), std::get<int32_t>(partition), true);
}

bool SimpleKafka1C::resumeConsumption(const variant_t& topicName, const variant_t& partition)
{
	return setConsumptionPaused(std::get<std::string>(topicName), std::get<int32_t>(partition), false);
}

// Pauses or resumes the assigned partitions in scope: all ("" topic), all of a topic
// (partition -1) or one partition. The consumer stays in the group; librdkafka drops
// messages of a paused partition that were already fetched and refetches them on resume.
bool SimpleKafka1C::setConsumptionPaused(const std::string& topic, int32_t partition, bool pause)
{
	if (hConsumer == nullptr)
	{
		msg_err = "Consumer is not initialized";
		return false;
	}
	if (topic.empty() && partition >= 0)
	{
		msg_err = "Topic is required when a partition is specified";
		return false;
	}

	std::vector<RdKafka::TopicPartition*> assignment;
	RdKafka::ErrorCode err = hConsumer->assignment(assignment);
	if (err != RdKafka::ERR_NO_ERROR)
	{
		msg_err = "Cannot get the consumer assignment: " + RdKafka::err2str(err);
		RdKafka::TopicPartition::destroy(assignment);
		return false;
	}

	std::vector<RdKafka::TopicPartition*> scope;
	for (auto* tp : assignment)
	{
		if ((topic.empty() || tp->topic() == topic) && (partition < 0 || tp->partition() == partition))
			scope.push_back(tp);
	}

	bool success = false;
	if (scope.empty())
	{
		if (partition >= 0)
			msg_err = "Partition " + topic + " [" + std::to_string(partition) + "] is not assigned to this consumer";
		else if (!topic.empty())
			msg_err = "No partitions of topic " + topic + " are assigned to this consumer";
		else
			msg_err = "No partitions are assigned to this consumer";
	}
	else
	{
		// Held across the call so a concurrent rebalance sees a consistent paused set
		std::lock_guard<std::mutex> lk(cl_rebalance_cb.offsetsMtx);

		err = pause ? hConsumer->pause(scope) : hConsumer->resume(scope);
		if (err != RdKafka::ERR_NO_ERROR)
		{
			msg_err = std::string(pause ? "Pause" : "Resume") + " failed: " + RdKafka::err2str(err);
		}
		else
		{
			std::string errors;
			for (auto* tp : scope)
			{
				if (tp->err() != RdKafka::ERR_NO_ERROR)
				{
					errors += (errors.empty() ? "" : "; ") + tp->topic() + " [" + std::to_string(tp->partition()) + "]: "
						+ RdKafka::err2str(tp->err());
					continue;
				}
				if (pause)
					cl_rebalance_cb.paused.insert({ tp->topic(), tp->partition() });
				else
					cl_rebalance_cb.paused.erase({ tp->topic(), tp->partition() });
			}

			if (errors.empty())
				success = true;
			else
				msg_err = std::string(pause ? "Pause" : "Resume") + " failed for " + errors;
		}
	}

	// Resume of a whole scope also forgets paused partitions that are not assigned right now
	if (!pause && partition < 0)
	{
		std::lock_guard<std::mutex> lk(cl_rebalance_cb.offsetsMtx);
		auto& pausedSet = cl_rebalance_cb.paused;
		for (auto it = pausedSet.begin(); it != pausedSet.end();)
		{
			if (topic.empty() || it->first == topic)
				it = pausedSet.erase(it);
			else
				++it;
		}
	}

	RdKafka::TopicPartition::destroy(assignment);
	return success;
}

void SimpleKafka1C::clearMessageMetadata()
{
	this->messageData.clear();
	this->messageHeaders.clear();

	this->messageLen = 0;
	this->timestamp = 0;
	this->key = EMPTYSTR;
	this->topic = EMPTYSTR;
	this->broker_id = 0;
	this->partition = 0;
	this->offset = 0;
}
