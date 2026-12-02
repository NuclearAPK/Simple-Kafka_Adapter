#ifndef SIMPLEKAFKA1C_H
#define SIMPLEKAFKA1C_H

#include <librdkafka/rdkafkacpp.h>
#include <librdkafka/rdkafka.h>
#include <avro/ValidSchema.hh>
#include <avro/Stream.hh>
#include <avro/LogicalType.hh>
#include <curl/curl.h>
#include <boost/json/fwd.hpp>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <memory>
#include <mutex>
#include <set>
#include <string_view>
#include <thread>
#include "Component.h"
#include "connect_failure.h"
#include "log_files.h"
#include "service_log.h"

#ifdef SIMPLEKAFKA_HAS_OPENSSL
#include <openssl/provider.h>
#endif

// RAII wrapper for RdKafka::Conf to prevent memory leaks
struct RdKafkaConfDeleter {
	void operator()(RdKafka::Conf* conf) const { delete conf; }
};
using RdKafkaConfPtr = std::unique_ptr<RdKafka::Conf, RdKafkaConfDeleter>;

// Records librdkafka error events of a short-lived service client into its
// ConnectFailureState (specs/ssl-fail-fast.md, R2). Served by poll()/flush()/consume().
class ServiceEventCb : public RdKafka::EventCb
{
public:
	explicit ServiceEventCb(std::shared_ptr<connect_failure::ConnectFailureState> s,
	                        std::shared_ptr<ServiceLog> l = nullptr)
		: state(std::move(s)), log(std::move(l)) {}
	void event_cb(RdKafka::Event& event) override
	{
		if (event.type() == RdKafka::Event::EVENT_ERROR)
			state->record(static_cast<int>(event.err()), event.str(), event.fatal());
		// specs/logging-76.md, R6: events of the service client go to the service log
		if (log)
			log->writeEvent(event);
	}

private:
	std::shared_ptr<connect_failure::ConnectFailureState> state;
	std::shared_ptr<ServiceLog> log;
};

// Event callback of a long-lived client (producer, consumer): records connection failures
// of this client into its own state and forwards every event to the shared logging
// callback (cl_event_cb), so logging and GetLastError behave as before.
class TrackingEventCb : public RdKafka::EventCb
{
public:
	RdKafka::EventCb* inner = nullptr;
	std::shared_ptr<connect_failure::ConnectFailureState> state = std::make_shared<connect_failure::ConnectFailureState>();
	connect_failure::HintContext hint;

	void event_cb(RdKafka::Event& event) override
	{
		if (event.type() == RdKafka::Event::EVENT_ERROR)
			state->record(static_cast<int>(event.err()), event.str(), event.fatal());
		if (inner)
			inner->event_cb(event);
	}

	// Prepares the callback for a new client instance (R8: state lives until re-init)
	void reset(RdKafka::EventCb* innerCb, connect_failure::HintContext h)
	{
		inner = innerCb;
		hint = std::move(h);
		state->reset();
	}

	bool failedFatal() const { return state->hasFatal(); }
	std::string describe(std::string_view operation, std::string_view baseError) const
	{
		return connect_failure::formatConnectError(operation, baseError, *state, hint);
	}
};

// Temporary producer for metadata queries with fail-fast on SSL/auth errors.
// Member order matters: the producer is destroyed before the callback it uses.
struct MetadataClient
{
	std::shared_ptr<connect_failure::ConnectFailureState> state = std::make_shared<connect_failure::ConnectFailureState>();
	std::unique_ptr<ServiceEventCb> eventCb;
	std::unique_ptr<RdKafka::Producer> producer;
	connect_failure::HintContext hint;

	explicit operator bool() const { return producer != nullptr; }
	RdKafka::Producer* operator->() const { return producer.get(); }
	RdKafka::Producer* get() const { return producer.get(); }

	// Sliced equivalents of the blocking producer calls (R6). On a fatal connection
	// error they return RdKafka::ERR__SSL/ERR__AUTHENTICATION-like codes early.
	RdKafka::ErrorCode metadata(bool allTopics, const RdKafka::Topic* topic, RdKafka::Metadata** out, int timeoutMs);
	RdKafka::ErrorCode queryWatermarks(const std::string& topic, int32_t partition, int64_t* low, int64_t* high, int timeoutMs);

	// R3/R5 text for msg_err
	std::string describe(std::string_view operation, std::string_view baseError) const;
};

class SimpleKafka1C final : public Component
{
public:
	static constexpr char Version[] = u8"1.10.4";

	SimpleKafka1C();
	~SimpleKafka1C();

	// 1C calls Done() before releasing the object; connection is invalid afterwards,
	// so the push consumer thread must be stopped here.
	void ADDIN_API Done() override;

private:
	static constexpr char EMPTYSTR[] = u8"";

	// property
	std::shared_ptr<variant_t> logDirectory;
	std::shared_ptr<variant_t> formatLogFiles;

	RdKafka::Producer *hProducer;
	RdKafka::KafkaConsumer *hConsumer;

	int32_t waitMessageTimeout;
	int32_t producerFlushTimeout = 20000;
	int32_t consumerCloseTimeout = 10000;
	int32_t adminOperationTimeout = 10000;
	std::string partitionerStrategy = "consistent_random";
	CURL* curlHandle = nullptr;
	unsigned pid;

	static constexpr char consumerLogName[] = "consumer_";
	static constexpr char producerLogName[] = "producer_";
	static constexpr char statLogName[] = "statistics_";

	// message
	std::string key;
	std::string topic;
	int32_t broker_id;
	int64_t timestamp;
	int32_t partition;
	int64_t offset;
	std::vector<char> messageData;
	size_t messageLen;

	struct HeadersMessage
	{
		std::string Key;
		std::string Value;
	};

	// Metrics structures
	struct ProducerMetrics {
		std::atomic<uint64_t> messagesProduced{0};
		std::atomic<uint64_t> bytesProduced{0};
		std::atomic<uint64_t> errorsCount{0};
		std::atomic<uint64_t> retriesCount{0};
		std::chrono::steady_clock::time_point startTime;

		ProducerMetrics() : startTime(std::chrono::steady_clock::now()) {}

		void reset() {
			messagesProduced = 0;
			bytesProduced = 0;
			errorsCount = 0;
			retriesCount = 0;
			startTime = std::chrono::steady_clock::now();
		}
	};

	struct ConsumerMetrics {
		std::atomic<uint64_t> messagesConsumed{0};
		std::atomic<uint64_t> bytesConsumed{0};
		std::atomic<uint64_t> errorsCount{0};
		std::atomic<uint64_t> pollTimeouts{0};
		std::chrono::steady_clock::time_point startTime;

		ConsumerMetrics() : startTime(std::chrono::steady_clock::now()) {}

		void reset() {
			messagesConsumed = 0;
			bytesConsumed = 0;
			errorsCount = 0;
			pollTimeouts = 0;
			startTime = std::chrono::steady_clock::now();
		}
	};

	ProducerMetrics producerMetrics;
	ConsumerMetrics consumerMetrics;

	std::vector<HeadersMessage> messageHeaders;

	// avro
	std::map<std::string, avro::ValidSchema> schemesMap;	// кеш для хранение компилированных схем Avro
	std::map<std::string, std::string> schemaTexts;	// исходный текст схемы по имени — чтобы не компилировать неизменившуюся
	std::vector<uint8_t> avroFile;		// формируемый avro

	// protobuf - using forward declarations to avoid including protobuf headers in .h
	class ProtobufContext;	// forward declaration
	std::shared_ptr<ProtobufContext> protoContext;	// контекст для работы с protobuf
	std::string protobufData;		// формируемый protobuf

	// parameters set
	// https://github.com/edenhill/librdkafka/blob/master/CONFIGURATION.md
	void setParameter(const variant_t &key, const variant_t &value);
	std::string getParameters();
	bool setPartitioner(const variant_t &partitionerType);

		std::string clientID();
		std::string extensionName() override;
		bool isSslProtocolConfigured() const;
		std::string getSettingValue(std::string_view key) const;
		bool hasSettingKey(std::string_view key) const;
		bool prepareSslRuntime(std::string& error);
		bool applyKafkaSettings(RdKafka::Conf* conf, std::string& error, bool* statisticsOn = nullptr);
		// skipKeys: settings not passed to librdkafka (their names are appended to skippedKeys)
		bool applyKafkaSettings(rd_kafka_conf_t* conf, std::string& error,
		                        const std::set<std::string>* skipKeys = nullptr,
		                        std::vector<std::string>* skippedKeys = nullptr);
		std::string enrichSslError(std::string_view baseError) const;

		// Helper: parse "key1,val1;key2,val2" header string into RdKafka::Headers
		RdKafka::Headers* parseKafkaHeaders(const std::string& headerString);

		// Helper: retry produce on ERR__QUEUE_FULL with max retries
		static constexpr int MAX_QUEUE_FULL_RETRIES = 60;
		RdKafka::ErrorCode produceWithRetry(std::function<RdKafka::ErrorCode()> produceFn,
		                                     std::ofstream& eventFile);

		// Fail-fast helpers of the long-lived producer (specs/ssl-fail-fast.md)
		RdKafka::ErrorCode flushSliced(int timeoutMs);
		// Runs a transactional call in slices while it times out retriably
		RdKafka::Error* transactionalCallSliced(int timeoutMs, const std::function<RdKafka::Error*(int)>& call);
		std::string producerErrorText(std::string_view baseError) const;
		// consume() in slices; stops early on an SSL/auth failure (check consumerEvents.failedFatal())
		RdKafka::Message* consumeSliced(int timeoutMs);

		// Service log of the current 1C call (specs/logging-76.md); a disabled log outside
		// service methods or without LogDirectory. Never null.
		std::shared_ptr<ServiceLog> currentServiceLog();

		// Component hooks: begin/end lines of service methods in the service log (R6)
		void onMethodBegin(const std::wstring& alias, const std::vector<variant_t>& args) override;
		void onMethodEnd(const std::wstring& alias) override;

		std::shared_ptr<ServiceLog> serviceLogCall;	// set for the duration of a service method

		// Helper: create a temporary Producer for metadata/admin queries
		// extra: additional librdkafka properties of the temporary client
		MetadataClient createMetadataClient(const std::string& brokers,
		                                    const std::vector<std::pair<std::string, std::string>>& extra = {});

		// Settings that influence connection error hints (specs/ssl-fail-fast.md, R4)
		connect_failure::HintContext hintContext(const std::string& brokers) const;

		// Helper: broker list from settings (bootstrap.servers / metadata.broker.list), empty if not configured
		std::string getConfiguredBrokers() const;

		// Helper: validate topic/partition existence and offset range via a temporary metadata client.
		// Sets msg_err and returns false on validation failure.
		bool checkReadingPosition(MetadataClient& producer,const std::string& topic, int32_t partition, int64_t offset);

		// Helper: common logic for produceWithWaitResult / produceAvroWithWaitResult / produceProtobufWithWaitResult
		int32_t produceAndWaitResult(std::function<int32_t()> produceFn, const std::string& methodLogName);

		// Helper: prepare filtered settings for applyKafkaSettings overloads
		struct FilteredSettings {
			struct Param { std::string key; std::string value; };
			std::vector<Param> params;
			std::vector<Param> pemOverrides;  // ssl.*.pem read from files
			bool hasStatisticsInterval = false;
			bool needDefaultSslProviders = false;
		};
		bool prepareFilteredSettings(FilteredSettings& out, std::string& error);

	// producer
	bool initProducer(const variant_t &brokers);
	int32_t produce(const variant_t &msg, const variant_t &topicName, const variant_t &partition, const variant_t &key, const variant_t &heads);
	int32_t produceWithWaitResult(const variant_t &msg, const variant_t &topicName, const variant_t &partition, const variant_t &key, const variant_t &heads);
	int32_t produceAvro(const variant_t &topicName, const variant_t &partition, const variant_t &key, const variant_t &heads);
	int32_t produceAvroWithWaitResult(const variant_t &topicName, const variant_t &partition, const variant_t &key, const variant_t &heads);
	int32_t produceBatch(const variant_t &messagesJson, const variant_t &topicName);
	std::string produceBatchWithResult(const variant_t &messagesJson, const variant_t &topicName, const variant_t &flushTimeout);
	bool stopProducer();

	// Per-message result used by ProduceBatchWithResult; passed via msg_opaque to produce().
	struct BatchMessageResult {
		int32_t index = -1;
		bool delivered = false;
		int32_t partition = -1;
		int64_t offset = -1;
		int32_t status = -1;
		std::string errorMsg;
		std::string key;
	};

	// transactional producer
	bool initTransactionalProducer(const variant_t &brokers, const variant_t &transactionalId);
	bool beginTransaction();
	bool commitTransaction();
	bool abortTransaction();
	bool sendOffsetsToTransaction(const variant_t &offsetsJson, const variant_t &consumerGroupId);

	// consumer
	void clearMessageMetadata(); 
	bool initConsumer(const variant_t& brokers);
	bool subscribe(const variant_t& topic);
	std::string consume();	// устарела. рекомендуется использовать getMessage + getMessageMetadata + getMessageData
	bool getMessage();	// чтение с подтверждением
	std::string consumeBatch(const variant_t &maxMessages, const variant_t &maxWaitMs, const variant_t &asBase64);	// пакетное чтение
	// Serializes a consumed message to the ConsumeBatch JSON element. Thread-safe (no member state).
	static boost::json::object messageToJson(RdKafka::Message& msg, bool asBase64);
	// Shared by the regular and the share consumer so both produce the same JSON format
	static boost::json::object messageToJson(const rd_kafka_message_t* msg, bool asBase64);
	variant_t getMessageData(const variant_t &binaryResult);	// данные, как они есть в kafka
	std::string getMessageKey();
	std::string getMessageHeaders();
	// Returned as double: variant_t has no int64 alternative, and 1C receives
	// VTYPE_R8 as a plain Number. Offsets are int64 in Kafka, so narrowing to
	// int32 corrupted values above 2^31.
	double getMessageOffset();
	std::string getMessageTopicName();
	int32_t getMessageBrokerID();
	double getMessageTimestamp();
	std::string getMessageTimestampISO();
	int32_t getMessagePartition();

	std::string readMessageByOffset(const variant_t &brokers, const variant_t &topicName, const variant_t &partition, const variant_t &offset, const variant_t &timeout);
	bool commitOffset(const variant_t &topicName, const variant_t &offset, const variant_t &partition);
	bool setReadingPosition(const variant_t &topicName, const variant_t &offset, const variant_t &partition, const variant_t &brokers);
	bool setReadingPositions(const variant_t& jsonTopicPartitions, const variant_t& brokers);
	bool stopConsumer();
	bool pauseConsumption(const variant_t& topicName, const variant_t& partition);
	bool resumeConsumption(const variant_t& topicName, const variant_t& partition);
	bool setConsumptionPaused(const std::string& topic, int32_t partition, bool pause);
	bool setWaitingTimeout(const variant_t &timeout);
	bool setProducerFlushTimeout(const variant_t &timeout);
	bool setConsumerCloseTimeout(const variant_t &timeout);
	bool setAdminOperationTimeout(const variant_t &timeout);

	// push consumer: background thread delivers messages via ExternalEvent
	struct PushConsumerState
	{
		std::thread worker;
		std::atomic<bool> stopRequested{false};
		std::atomic<bool> running{false};
		std::mutex mtx;					// guards cv waits
		std::condition_variable cv;		// wakes the worker on stop
		int32_t maxMessages = 100;
		int32_t maxWaitMs = 1000;
		bool asBase64 = false;
		// log settings snapshot: cl_event_cb fields may be rewritten by the 1C thread
		std::string logDir;
		std::string logFormat;
		std::string clientId;
	};
	PushConsumerState pushState;

	bool startPushConsumer(const variant_t& maxMessages, const variant_t& maxWaitMs, const variant_t& asBase64, const variant_t& bufferDepth);
	bool stopPushConsumer();
	bool isPushConsumerRunning();
	void pushConsumerLoop();
	// Returns true and sets msg_err if the push consumer owns the consumer.
	bool pushConsumerActive();

	// share consumer (KIP-932, Queues for Kafka): queue-style reading through a share group.
	// librdkafka exposes it through the C API only, so it is independent of hConsumer.
	struct AsyncErrorState;
	struct ShareLogContext
	{
		// snapshot taken at init: log_cb/error_cb run on librdkafka threads
		std::string logDir;
		std::string logFormat;
		std::string clientId;
		unsigned pid = 0;
		std::shared_ptr<AsyncErrorState> asyncError;
		// SSL/auth failures of this share consumer (specs/ssl-fail-fast.md)
		connect_failure::ConnectFailureState connState;
		connect_failure::HintContext hint;

		void openLog(std::ofstream& file) const;

		// librdkafka callbacks; the context is the rd_kafka opaque
		static void logCallback(const rd_kafka_t* rk, int level, const char* fac, const char* buf);
		static void errorCallback(rd_kafka_t* rk, int err, const char* reason, void* opaque);
	};

	// Record of the last batch. ack: 0 - not acknowledged yet, RD_KAFKA_SHARE_ACKNOWLEDGE_TYPE_*
	// - acknowledged by the application, SHARE_ACK_AUTO - record-level error, librdkafka
	// acknowledges it itself.
	static constexpr int SHARE_ACK_AUTO = -1;
	struct ShareHeldRecord
	{
		const rd_kafka_message_t* msg = nullptr;
		int ack = 0;
	};

	struct ShareConsumerState
	{
		rd_kafka_share_t* handle = nullptr;
		std::shared_ptr<ShareLogContext> log;	// rd_kafka opaque; outlives the handle
		std::mutex mtx;							// serializes share consumer API calls
		// The last batch is held until the next read or stop: records are acknowledged
		// by topic, partition and offset through their rd_kafka_message_t
		rd_kafka_messages_t* batch = nullptr;
		std::vector<ShareHeldRecord> records;
	};
	ShareConsumerState shareState;

	bool initShareConsumer(const variant_t& brokers, const variant_t& groupId);
	bool shareSubscribe(const variant_t& topics);
	bool shareUnsubscribe();
	std::string shareReadBatch(const variant_t& maxWaitMs, const variant_t& asBase64, const variant_t& releaseUnacked);
	bool shareAcknowledge(const variant_t& topic, const variant_t& partition, const variant_t& offset, const variant_t& ackType);
	bool shareAcknowledgeBatch(const variant_t& acksJson);
	bool shareCommit(const variant_t& timeoutMs);
	// marks one record of the held batch; caller holds shareState.mtx
	bool acknowledgeShareRecordLocked(const std::string& topic, int32_t partition, int64_t offset,
		const std::string& ackType, std::string& error);
	bool stopShareConsumer();
	// destroys the held batch; caller holds shareState.mtx
	void dropShareBatchLocked();
	// close + destroy; caller holds shareState.mtx
	bool closeShareConsumerLocked();

	// consumer assignment (manual partition assignment)
	bool assign(const variant_t& jsonTopicPartitions);
	std::string getAssignment();
	bool unassign();

	// admin
	std::string getListOfTopics(const variant_t& brokers, const variant_t& timeout);
	std::string getTopicMetadata(const variant_t& brokers, const variant_t& topicName, const variant_t& timeout);
	std::string getConsumerCurrentGroupOffset(const variant_t& times, const variant_t& timeout);
	std::string getConsumerGroupOffsets(const variant_t& brokers, const variant_t& times, const variant_t& timeout);
	bool createTopic(const variant_t& brokers, const variant_t& topicName, const variant_t& partition, const variant_t& replication_factor);
	bool deleteTopic(const variant_t& brokers, const variant_t& topicName);
	bool createPartitions(const variant_t& brokers, const variant_t& topicName, const variant_t& partitionCount, const variant_t& timeout);
	bool deleteRecords(const variant_t& brokers, const variant_t& topicName, const variant_t& partitionsJson, const variant_t& timeout);
	std::string getTopicConfig(const variant_t& brokers, const variant_t& topicName, const variant_t& timeout);
	bool setTopicConfig(const variant_t& brokers, const variant_t& topicName, const variant_t& configJson, const variant_t& timeout);
	std::string getBrokerConfig(const variant_t& brokers, const variant_t& brokerId, const variant_t& timeout);
	bool setBrokerConfig(const variant_t& brokers, const variant_t& brokerId, const variant_t& configJson, const variant_t& timeout);
	std::string getConsumerLag(const variant_t& brokers, const variant_t& topicName, const variant_t& consumerGroup, const variant_t& timeout);
	std::string getTopicConsumerGroups(const variant_t& brokers, const variant_t& topicName, const variant_t& timeout);

	// cluster and broker information
	std::string getClusterInfo(const variant_t& brokers);
	std::string getBrokerInfo(const variant_t& brokers, const variant_t& brokerId);
	std::string getPartitionWatermarks(const variant_t& brokers, const variant_t& topicName, const variant_t& partition, const variant_t& includeLastTimestamp);
	bool pingBroker(const variant_t& brokers, const variant_t& timeout);
	double getPartitionMessageCount(const variant_t& brokers, const variant_t& topicName, const variant_t& partition);
	std::string getBuiltinFeatures();
	std::string getTopicSize(const variant_t& brokers, const variant_t& topicName, const variant_t& timeout);

	// consumer group management
	bool deleteConsumerGroup(const variant_t& brokers, const variant_t& groupId);
	bool resetConsumerGroupOffsets(const variant_t& brokers, const variant_t& groupId, const variant_t& topicName, const variant_t& resetTo);
	std::string getConsumerGroupList(const variant_t& brokers, const variant_t& timeout);
	std::string describeConsumerGroup(const variant_t& brokers, const variant_t& groupId, const variant_t& timeout);

	// ACL management
	bool addAcl(const variant_t& brokers, const variant_t& resourceType, const variant_t& resourceName,
	            const variant_t& patternType, const variant_t& principal, const variant_t& host,
	            const variant_t& operation, const variant_t& permissionType, const variant_t& timeout);
	std::string describeAcls(const variant_t& brokers, const variant_t& resourceType, const variant_t& resourceName,
	                         const variant_t& patternType, const variant_t& principal, const variant_t& host,
	                         const variant_t& operation, const variant_t& permissionType, const variant_t& timeout);
	std::string deleteAcl(const variant_t& brokers, const variant_t& resourceType, const variant_t& resourceName,
	                      const variant_t& patternType, const variant_t& principal, const variant_t& host,
	                      const variant_t& operation, const variant_t& permissionType, const variant_t& timeout);

	// advanced consumer position management
	bool seekToBeginning(const variant_t& topicName, const variant_t& partition);
	bool seekToEnd(const variant_t& topicName, const variant_t& partition);
	bool seekToTimestamp(const variant_t& topicName, const variant_t& partition, const variant_t& timestamp);

	// Utilites
	bool sleep(const variant_t &delay);
	int32_t getProcessId();
	bool setLogDirectory(const variant_t& logDir);
	bool setFormatLogFiles(const variant_t& format);
	std::string getLastError();
	void openEventFile(const std::string& logName, std::ofstream& eventFile);

	// Metrics API
	std::string getProducerMetrics();
	std::string getConsumerMetrics();
	bool resetMetrics();

	// Schema Registry API
	std::string httpRequest(const std::string& url, const std::string& method,
	                        const std::string& body = "", const std::string& contentType = "application/json");
	std::string registerSchema(const variant_t& registryUrl, const variant_t& subject, const variant_t& schema);
	std::string getSchemaById(const variant_t& registryUrl, const variant_t& schemaId);
	std::string getLatestSchema(const variant_t& registryUrl, const variant_t& subject);
	std::string getSchemaVersions(const variant_t& registryUrl, const variant_t& subject);
	bool deleteSchema(const variant_t& registryUrl, const variant_t& subject, const variant_t& version);

	// converting a message to avro format
	bool putAvroSchema(const variant_t &schemaJsonName, const variant_t &schemaJson);
	bool convertToAvroFormat(const variant_t &msgJson, const variant_t &schemaJsonName, const variant_t &format, const variant_t &schemaId);
	bool saveAvroFile(const variant_t &fileName);
	variant_t decodeAvroMessage(const variant_t &avroData, const variant_t &schemaJsonName, const variant_t &asJson, const variant_t &isBase64);
	variant_t getAvroSchema(const variant_t &avroData, const variant_t &isBase64);

	// converting a message to protobuf format
	bool putProtoSchema(const variant_t &schemaName, const variant_t &protoSchema);
	bool convertToProtobufFormat(const variant_t &msgJson, const variant_t &schemaName);
	bool saveProtobufFile(const variant_t &fileName);
	variant_t decodeProtobufMessage(const variant_t &protobufData, const variant_t &schemaName, const variant_t &asJson);
	int32_t produceProtobuf(const variant_t &topicName, const variant_t &partition, const variant_t &key, const variant_t &heads);
	int32_t produceProtobufWithWaitResult(const variant_t &topicName, const variant_t &partition, const variant_t &key, const variant_t &heads);

	struct KafkaSettings {
		std::string Key;
		std::string Value;
	};

		// RAII class для управления Admin API ресурсами
		class AdminClientScope {
		public:
			AdminClientScope(SimpleKafka1C* owner,
			                 const std::string& brokers,
			                 const std::vector<KafkaSettings>& settings,
			                 rd_kafka_type_t type = RD_KAFKA_PRODUCER);
			~AdminClientScope();

		bool isValid() const { return rk != nullptr; }
		rd_kafka_t* get() const { return rk; }
		rd_kafka_queue_t* queue() const { return rkqu; }
		const std::string& error() const { return errstr_msg; }

		// Sliced waits with fail-fast on SSL/auth errors (specs/ssl-fail-fast.md, R6).
		// pollResult returns nullptr on timeout or on a fatal connection error.
		rd_kafka_event_t* pollResult(int timeoutMs);
		rd_kafka_event_t* pollResult(rd_kafka_queue_t* queue, int timeoutMs);
		rd_kafka_resp_err_t metadata(int allTopics, rd_kafka_topic_t* topic,
		                             const rd_kafka_metadata_t** out, int timeoutMs);
		rd_kafka_resp_err_t queryWatermarks(const char* topic, int32_t partition,
		                                    int64_t* low, int64_t* high, int timeoutMs);
		bool failedFatal() const { return state->hasFatal(); }
		// R3/R5 text for msg_err: the fatal error with a hint, or baseError + last async error
		std::string describeFailure(std::string_view baseError) const;

		private:
			SimpleKafka1C* owner = nullptr;
			rd_kafka_t* rk = nullptr;
			rd_kafka_queue_t* rkqu = nullptr;
			std::string errstr_msg;
			std::shared_ptr<connect_failure::ConnectFailureState> state = std::make_shared<connect_failure::ConnectFailureState>();
			connect_failure::HintContext hint;
			// opaque of rk: destroyed after rk (rk is released in the destructor body)
			ServiceCallbackContext callbacks;
		};

	// Потокобезопасный слот для последней АСИНХРОННОЙ ошибки librdkafka.
	// librdkafka доставляет асинхронные ошибки (SASL auth fail, недоступный брокер,
	// SSL handshake, сбой доставки) в фоновом потоке через event_cb/dr_cb. Раньше они
	// попадали только в лог-файл и не доходили до GetLastError (а при пустом LogDirectory
	// терялись полностью). Этот слот делает их доступными через GetLastError независимо от лога.
	struct AsyncErrorState
	{
		std::mutex mtx;
		std::string lastError;
		bool fatal = false;
	};
	std::shared_ptr<AsyncErrorState> asyncErrorState = std::make_shared<AsyncErrorState>();

	class clEventCb : public RdKafka::EventCb
	{
	public:
		unsigned pid;
		std::string formatLogFiles;
		std::string logDir;
		std::string consumerLogName;
		std::string statLogName;
		bool statisticsOn = false;
		std::string clientid;
		std::shared_ptr<AsyncErrorState> asyncError;  // общий слот с владельцем

		void event_cb(RdKafka::Event &event);
	};

	class clDeliveryReportCb : public RdKafka::DeliveryReportCb
	{
	public:
		unsigned pid;
		int32_t delivered;
		std::string formatLogFiles;
		std::string logDir;
		std::string producerLogName;
		std::string clientid;
		std::shared_ptr<AsyncErrorState> asyncError;  // общий слот с владельцем

		void dr_cb(RdKafka::Message &message);
	};

	class clRebalanceCb : public RdKafka::RebalanceCb
	{
	public:

		std::vector<RdKafka::TopicPartition*> offsets;
		// offsets трогают два потока: поток 1С (SetReadingPosition/SetReadingPositions,
		// деструктор компоненты) и фоновый поток librdkafka (rebalance_cb). Без защиты
		// возможны гонка на векторе и двойное освобождение TopicPartition.
		std::mutex offsetsMtx;
		// Partitions paused by PauseConsumption (topic, partition), also guarded by offsetsMtx.
		// Re-paused after every assignment, so the pause survives a rebalance.
		std::set<std::pair<std::string, int32_t>> paused;
		// Log file settings and async error slot of the owner (errors of assign/unassign)
		const clEventCb* events = nullptr;

		void rebalance_cb(RdKafka::KafkaConsumer* consumer,
			RdKafka::ErrorCode err,
			std::vector<RdKafka::TopicPartition *> &partitions);

	private:
		void reportError(const std::string& error) const;
	};

		std::vector<KafkaSettings> settings;

#ifdef SIMPLEKAFKA_HAS_OPENSSL
		std::vector<std::string> loadedSslProviders;
		std::vector<OSSL_PROVIDER*> loadedSslProviderHandles;
		mutable std::mutex sslRuntimeMutex;
#endif

		clEventCb cl_event_cb;
		// Per-client wrappers around cl_event_cb tracking SSL/auth failures (specs/ssl-fail-fast.md)
		TrackingEventCb producerEvents;
		TrackingEventCb consumerEvents;
	clDeliveryReportCb cl_dr_cb;
	clRebalanceCb cl_rebalance_cb;
};

// internal class from avro-cpp (Stream.cc)
class MemoryOutputStream : public avro::OutputStream
{
public:
	const size_t chunkSize_;
	std::vector<uint8_t *> data_;
	size_t available_;
	size_t byteCount_;

	explicit MemoryOutputStream(size_t chunkSize) : chunkSize_(chunkSize),
		available_(0), byteCount_(0) {}

	~MemoryOutputStream() final
	{
		for (std::vector<uint8_t *>::const_iterator it = data_.begin(); it != data_.end(); ++it)
			delete[] * it;
	}

	bool next(uint8_t **data, size_t *len) final
	{
		if (available_ == 0)
		{
			data_.push_back(new uint8_t[chunkSize_]);
			available_ = chunkSize_;
		}
		*data = &data_.back()[chunkSize_ - available_];
		*len = available_;
		byteCount_ += available_;
		available_ = 0;
		return true;
	}

	void backup(size_t len) final
	{
		available_ += len;
		byteCount_ -= len;
	}

	uint64_t byteCount() const final
	{
		return byteCount_;
	}

	void flush() final {}

	void snapshot(std::vector<uint8_t> &result)
	{
		size_t c = byteCount_;
		result.reserve(byteCount_);
		for (auto it = data_.begin(); it != data_.end(); ++it)
		{
			const size_t n = (std::min)(c, chunkSize_);
			std::copy(*it, *it + n, std::back_inserter(result));
			c -= n;
		}
	}
};

// internal class for reading from memory
class MemoryInputStream : public avro::InputStream
{
public:
	const uint8_t* data_;
	size_t size_;
	size_t position_;

	MemoryInputStream(const uint8_t* data, size_t size) : data_(data), size_(size), position_(0) {}

	bool next(const uint8_t** data, size_t* len) final
	{
		if (position_ >= size_)
		{
			return false;
		}
		*data = data_ + position_;
		*len = size_ - position_;
		position_ = size_;
		return true;
	}

	void backup(size_t len) final
	{
		position_ -= len;
	}

	void skip(size_t len) final
	{
		position_ += len;
		if (position_ > size_)
		{
			position_ = size_;
		}
	}

	size_t byteCount() const final
	{
		return position_;
	}
};

#endif //SIMPLEKAFKA1C_H
