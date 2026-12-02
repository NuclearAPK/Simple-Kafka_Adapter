/*
 *  Simple Kafka 1C - Admin Topic Methods
 *  Topic management: create, delete, config, list
 */

#include "SimpleKafka1C.h"
#include "utils.h"

#include <boost/property_tree/json_parser.hpp>
#include <boost/property_tree/ptree.hpp>
#include <boost/json.hpp>

#include <fstream>
#include <sstream>

//================================== AdminClientScope =========================================

SimpleKafka1C::AdminClientScope::AdminClientScope(SimpleKafka1C* owner_,
                                                   const std::string& brokers,
                                                   const std::vector<KafkaSettings>& settings,
                                                   rd_kafka_type_t type)
	: owner(owner_)
{
	char errstr[512];

	rd_kafka_conf_t* conf = rd_kafka_conf_new();

	if (!owner || !owner->applyKafkaSettings(conf, errstr_msg))
	{
		rd_kafka_conf_destroy(conf);
		return;
	}

	// Устанавливаем bootstrap.servers
	if (rd_kafka_conf_set(conf, "bootstrap.servers", brokers.c_str(), errstr, sizeof(errstr)) != RD_KAFKA_CONF_OK)
	{
		errstr_msg = errstr;
		rd_kafka_conf_destroy(conf);
		return;
	}

	hint = owner->hintContext(brokers);

	// SSL/auth failures arrive asynchronously; record them to stop waiting early
	// and log them with the client's librdkafka log to the service log (specs/logging-76.md)
	callbacks.state = state.get();
	callbacks.log = owner->currentServiceLog();
	callbacks.attach(conf);

	// Создаем клиента
	rk = rd_kafka_new(type, conf, errstr, sizeof(errstr));
	if (!rk)
	{
		errstr_msg = owner ? owner->enrichSslError(std::string("Client creation error: ") + errstr)
		                   : (std::string("Client creation error: ") + errstr);
		rd_kafka_conf_destroy(conf);
		return;
	}

	// Создаем очередь для получения результатов
	rkqu = rd_kafka_queue_new(rk);
}

SimpleKafka1C::AdminClientScope::~AdminClientScope()
{
	if (rkqu)
	{
		rd_kafka_queue_destroy(rkqu);
	}
	if (rk)
	{
		rd_kafka_destroy(rk);
	}
}

rd_kafka_event_t* SimpleKafka1C::AdminClientScope::pollResult(int timeoutMs)
{
	return connect_failure::slicedQueuePoll(rk, rkqu, *state, timeoutMs);
}

rd_kafka_event_t* SimpleKafka1C::AdminClientScope::pollResult(rd_kafka_queue_t* queue, int timeoutMs)
{
	return connect_failure::slicedQueuePoll(rk, queue, *state, timeoutMs);
}

rd_kafka_resp_err_t SimpleKafka1C::AdminClientScope::metadata(int allTopics, rd_kafka_topic_t* topic,
                                                               const rd_kafka_metadata_t** out, int timeoutMs)
{
	return connect_failure::slicedMetadata(rk, *state, allTopics, topic, out, timeoutMs);
}

rd_kafka_resp_err_t SimpleKafka1C::AdminClientScope::queryWatermarks(const char* topic, int32_t partition,
                                                                      int64_t* low, int64_t* high, int timeoutMs)
{
	return connect_failure::slicedWatermarks(rk, *state, topic, partition, low, high, timeoutMs);
}

std::string SimpleKafka1C::AdminClientScope::describeFailure(std::string_view baseError) const
{
	return connect_failure::formatConnectError("", baseError, *state, hint);
}

//================================== Topic List =========================================

std::string SimpleKafka1C::getListOfTopics(const variant_t& brokers, const variant_t& timeout)
{
	std::string result;
	std::stringstream s{};
	std::ofstream eventFile{};

	boost::property_tree::ptree jsonObj;

	std::string tBrokers = std::get<std::string>(brokers);
	int32_t tTimeout = std::get<int32_t>(timeout);

	// temporary producer; fails fast on SSL/auth errors (specs/ssl-fail-fast.md)
	auto producer = createMetadataClient(tBrokers);
	if (!producer)
	{
		return result;
	}

	RdKafka::Metadata* metadata = nullptr;
	RdKafka::ErrorCode err = producer.metadata(true, nullptr, &metadata, tTimeout);
	if (err != RdKafka::ERR_NO_ERROR)
	{
		delete metadata;
		msg_err = producer.describe("", RdKafka::err2str(err));
		return result;
	}

	RdKafka::Metadata::TopicMetadataIterator it;
	boost::property_tree::ptree topicsChildren;

	for (it = metadata->topics()->begin(); it != metadata->topics()->end(); ++it)
	{
		boost::property_tree::ptree node;
		node.put("topic", (*it)->topic().c_str());
		node.put("partitions", (*it)->partitions()->size());

		topicsChildren.push_back(boost::property_tree::ptree::value_type("", node));
	}

	delete metadata;

	if (topicsChildren.size())
	{
		jsonObj.put_child("topics", topicsChildren);
	}
	boost::property_tree::write_json(s, jsonObj, true);

	return s.str();
}

//================================== Topic Create/Delete =========================================

bool SimpleKafka1C::createTopic(const variant_t& brokers, const variant_t& topicName, const variant_t& partition, const variant_t& replication_factor)
{
	char errstr[512];
	int timeout_ms = adminOperationTimeout;

	std::string tBrokers = std::get<std::string>(brokers);
	std::string tTopicName = std::get<std::string>(topicName);
	int partition_cnt = std::get<int32_t>(partition);
	int rep_factor = std::get<int32_t>(replication_factor);

	// Валидация входных данных
	if (!isValidBrokerList(tBrokers, msg_err))
	{
		return false;
	}
	if (!isValidTopicName(tTopicName, msg_err))
	{
		return false;
	}
	if (!isValidPartition(partition_cnt, msg_err))
	{
		return false;
	}
	if (!isValidReplicationFactor(rep_factor, msg_err))
	{
		return false;
	}

	// Используем AdminClientScope для RAII управления ресурсами
		AdminClientScope admin(this, tBrokers, settings, RD_KAFKA_PRODUCER);
	if (!admin.isValid())
	{
		msg_err = admin.error();
		return false;
	}

	// создаем описание нового топика
	rd_kafka_NewTopic_t* newt = rd_kafka_NewTopic_new(tTopicName.c_str(), partition_cnt, rep_factor, errstr, sizeof(errstr));
	if (!newt)
	{
		msg_err = "Topic description creation error: " + std::string(errstr);
		return false;
	}

	// опции операции
	rd_kafka_AdminOptions_t* options = rd_kafka_AdminOptions_new(admin.get(), RD_KAFKA_ADMIN_OP_CREATETOPICS);
	if (rd_kafka_AdminOptions_set_operation_timeout(options, timeout_ms, errstr, sizeof(errstr)) != RD_KAFKA_RESP_ERR_NO_ERROR)
	{
		msg_err = errstr;
		rd_kafka_AdminOptions_destroy(options);
		rd_kafka_NewTopic_destroy(newt);
		return false;
	}

	// выполняем создание топика
	rd_kafka_NewTopic_t* newt_arr[1] = { newt };
	rd_kafka_CreateTopics(admin.get(), newt_arr, 1, options, admin.queue());

	// ожидаем результат
	rd_kafka_event_t* rkev = admin.pollResult(timeout_ms + 2000);

	bool success = false;
	if (rkev)
	{
		if (rd_kafka_event_error(rkev))
		{
			msg_err = admin.describeFailure(rd_kafka_event_error_string(rkev));
		}
		else
		{
			const rd_kafka_CreateTopics_result_t* res = rd_kafka_event_CreateTopics_result(rkev);
			if (res)
			{
				size_t res_cnt;
				const rd_kafka_topic_result_t** terr = rd_kafka_CreateTopics_result_topics(res, &res_cnt);

				if (res_cnt > 0 && terr[0])
				{
					rd_kafka_resp_err_t err = rd_kafka_topic_result_error(terr[0]);
					if (err != RD_KAFKA_RESP_ERR_NO_ERROR)
					{
						msg_err = rd_kafka_topic_result_error_string(terr[0]);
					}
					else
					{
						success = true;
					}
				}
			}
		}
		rd_kafka_event_destroy(rkev);
	}
	else
	{
		msg_err = admin.describeFailure("Response timeout");
	}

	// очистка ресурсов
	rd_kafka_AdminOptions_destroy(options);
	rd_kafka_NewTopic_destroy(newt);

	return success;
}

bool SimpleKafka1C::createPartitions(const variant_t& brokers, const variant_t& topicName, const variant_t& partitionCount, const variant_t& timeout)
{
	char errstr[512];

	std::string tBrokers = std::get<std::string>(brokers);
	std::string tTopicName = std::get<std::string>(topicName);
	int32_t tCount = std::get<int32_t>(partitionCount);
	int32_t tTimeout = std::get<int32_t>(timeout);

	if (!isValidBrokerList(tBrokers, msg_err))
		return false;
	if (!isValidTopicName(tTopicName, msg_err))
		return false;
	if (tCount < 1)
	{
		msg_err = "Partition count must be greater than 0 (new total number of partitions)";
		return false;
	}

	AdminClientScope admin(this, tBrokers, settings, RD_KAFKA_PRODUCER);
	if (!admin.isValid())
	{
		msg_err = admin.error();
		return false;
	}

	// new_total_cnt is the resulting number of partitions, not the increment
	rd_kafka_NewPartitions_t* newp = rd_kafka_NewPartitions_new(tTopicName.c_str(),
		static_cast<size_t>(tCount), errstr, sizeof(errstr));
	if (!newp)
	{
		msg_err = "Partitions description creation error: " + std::string(errstr);
		return false;
	}

	// CreatePartitions supports operation_timeout: the broker waits for the partitions to be created
	rd_kafka_AdminOptions_t* options = rd_kafka_AdminOptions_new(admin.get(), RD_KAFKA_ADMIN_OP_CREATEPARTITIONS);
	if (rd_kafka_AdminOptions_set_operation_timeout(options, tTimeout, errstr, sizeof(errstr)) != RD_KAFKA_RESP_ERR_NO_ERROR ||
		rd_kafka_AdminOptions_set_request_timeout(options, tTimeout, errstr, sizeof(errstr)) != RD_KAFKA_RESP_ERR_NO_ERROR)
	{
		msg_err = errstr;
		rd_kafka_AdminOptions_destroy(options);
		rd_kafka_NewPartitions_destroy(newp);
		return false;
	}

	rd_kafka_NewPartitions_t* newp_arr[1] = { newp };
	rd_kafka_CreatePartitions(admin.get(), newp_arr, 1, options, admin.queue());

	rd_kafka_event_t* rkev = admin.pollResult(tTimeout + 2000);

	bool success = false;
	if (rkev)
	{
		if (rd_kafka_event_error(rkev))
		{
			msg_err = admin.describeFailure(rd_kafka_event_error_string(rkev));
		}
		else
		{
			const rd_kafka_CreatePartitions_result_t* res = rd_kafka_event_CreatePartitions_result(rkev);
			size_t res_cnt = 0;
			const rd_kafka_topic_result_t** terr = res ? rd_kafka_CreatePartitions_result_topics(res, &res_cnt) : nullptr;

			if (res_cnt > 0 && terr[0])
			{
				if (rd_kafka_topic_result_error(terr[0]) != RD_KAFKA_RESP_ERR_NO_ERROR)
				{
					const char* text = rd_kafka_topic_result_error_string(terr[0]);
					msg_err = text ? text : rd_kafka_err2str(rd_kafka_topic_result_error(terr[0]));
				}
				else
				{
					success = true;
				}
			}
			else
			{
				msg_err = "Empty CreatePartitions result";
			}
		}
		rd_kafka_event_destroy(rkev);
	}
	else
	{
		msg_err = admin.describeFailure("Response timeout");
	}

	rd_kafka_AdminOptions_destroy(options);
	rd_kafka_NewPartitions_destroy(newp);
	return success;
}

bool SimpleKafka1C::deleteTopic(const variant_t& brokers, const variant_t& topicName)
{
	char errstr[512];
	int timeout_ms = adminOperationTimeout;

	std::string tBrokers = std::get<std::string>(brokers);
	std::string tTopicName = std::get<std::string>(topicName);

	// Валидация входных данных
	if (!isValidBrokerList(tBrokers, msg_err))
	{
		return false;
	}
	if (!isValidTopicName(tTopicName, msg_err))
	{
		return false;
	}

	// Используем AdminClientScope для RAII управления ресурсами
	AdminClientScope admin(this, tBrokers, settings, RD_KAFKA_PRODUCER);
	if (!admin.isValid())
	{
		msg_err = admin.error();
		return false;
	}

	// создаем описание топика для удаления
	rd_kafka_DeleteTopic_t* delt = rd_kafka_DeleteTopic_new(tTopicName.c_str());

	// опции операции
	rd_kafka_AdminOptions_t* options = rd_kafka_AdminOptions_new(admin.get(), RD_KAFKA_ADMIN_OP_DELETETOPICS);
	if (rd_kafka_AdminOptions_set_operation_timeout(options, timeout_ms, errstr, sizeof(errstr)) != RD_KAFKA_RESP_ERR_NO_ERROR)
	{
		msg_err = errstr;
		rd_kafka_AdminOptions_destroy(options);
		rd_kafka_DeleteTopic_destroy(delt);
		return false;
	}

	// выполняем удаление топика
	rd_kafka_DeleteTopic_t* delt_arr[1] = { delt };
	rd_kafka_DeleteTopics(admin.get(), delt_arr, 1, options, admin.queue());

	// ожидаем результат
	rd_kafka_event_t* rkev = admin.pollResult(timeout_ms + 2000);

	bool success = false;
	if (rkev)
	{
		if (rd_kafka_event_error(rkev))
		{
			msg_err = admin.describeFailure(rd_kafka_event_error_string(rkev));
		}
		else
		{
			const rd_kafka_DeleteTopics_result_t* res = rd_kafka_event_DeleteTopics_result(rkev);
			if (res)
			{
				size_t res_cnt;
				const rd_kafka_topic_result_t** terr = rd_kafka_DeleteTopics_result_topics(res, &res_cnt);

				if (res_cnt > 0 && terr[0])
				{
					rd_kafka_resp_err_t err = rd_kafka_topic_result_error(terr[0]);
					if (err != RD_KAFKA_RESP_ERR_NO_ERROR)
					{
						msg_err = rd_kafka_topic_result_error_string(terr[0]);
					}
					else
					{
						success = true;
					}
				}
			}
		}
		rd_kafka_event_destroy(rkev);
	}
	else
	{
		msg_err = admin.describeFailure("Response timeout");
	}

	// очистка ресурсов
	rd_kafka_AdminOptions_destroy(options);
	rd_kafka_DeleteTopic_destroy(delt);

	return success;
}

bool SimpleKafka1C::deleteRecords(const variant_t& brokers, const variant_t& topicName, const variant_t& partitionsJson, const variant_t& timeout)
{
	char errstr[512];

	std::string tBrokers = std::get<std::string>(brokers);
	std::string tTopicName = std::get<std::string>(topicName);
	std::string tPartitionsJson = std::get<std::string>(partitionsJson);
	int32_t tTimeout = std::get<int32_t>(timeout);

	// Валидация входных данных
	if (!isValidBrokerList(tBrokers, msg_err))
	{
		return false;
	}
	if (!isValidTopicName(tTopicName, msg_err))
	{
		return false;
	}
	if (!isValidJson(tPartitionsJson, msg_err))
	{
		return false;
	}

	// парсим JSON с партициями и офсетами
	boost::property_tree::ptree pt;
	std::stringstream ss(tPartitionsJson);

	try {
		boost::property_tree::read_json(ss, pt);
	}
	catch (const std::exception& e) {
		msg_err = "JSON parsing error: " + std::string(e.what());
		return false;
	}

	// Используем AdminClientScope для RAII управления ресурсами
	AdminClientScope admin(this, tBrokers, settings, RD_KAFKA_PRODUCER);
	if (!admin.isValid())
	{
		msg_err = admin.error();
		return false;
	}

	// создаем список партиций и офсетов для удаления
	rd_kafka_topic_partition_list_t* partitions = rd_kafka_topic_partition_list_new(1);

	try {
		for (const auto& partition_node : pt.get_child("partitions"))
		{
			int32_t partition = partition_node.second.get<int32_t>("partition");
			int64_t offset = partition_node.second.get<int64_t>("offset");

			rd_kafka_topic_partition_list_add(partitions, tTopicName.c_str(), partition)->offset = offset;
		}
	}
	catch (const std::exception& e) {
		msg_err = "Partition data reading error: " + std::string(e.what());
		rd_kafka_topic_partition_list_destroy(partitions);
		return false;
	}

	if (partitions->cnt == 0)
	{
		msg_err = "No partitions specified for record deletion";
		rd_kafka_topic_partition_list_destroy(partitions);
		return false;
	}

	// создаем описание для удаления записей
	rd_kafka_DeleteRecords_t* delr = rd_kafka_DeleteRecords_new(partitions);

	// опции операции
	rd_kafka_AdminOptions_t* options = rd_kafka_AdminOptions_new(admin.get(), RD_KAFKA_ADMIN_OP_DELETERECORDS);
	if (rd_kafka_AdminOptions_set_operation_timeout(options, tTimeout, errstr, sizeof(errstr)) != RD_KAFKA_RESP_ERR_NO_ERROR)
	{
		msg_err = errstr;
		rd_kafka_AdminOptions_destroy(options);
		rd_kafka_DeleteRecords_destroy(delr);
		rd_kafka_topic_partition_list_destroy(partitions);
		return false;
	}

	// выполняем удаление записей
	rd_kafka_DeleteRecords_t* delr_arr[1] = { delr };
	rd_kafka_DeleteRecords(admin.get(), delr_arr, 1, options, admin.queue());

	// ожидаем результат
	rd_kafka_event_t* rkev = admin.pollResult(tTimeout + 2000);

	bool success = false;
	if (rkev)
	{
		if (rd_kafka_event_error(rkev))
		{
			msg_err = admin.describeFailure(rd_kafka_event_error_string(rkev));
		}
		else
		{
			const rd_kafka_DeleteRecords_result_t* res = rd_kafka_event_DeleteRecords_result(rkev);
			if (res)
			{
				const rd_kafka_topic_partition_list_t* offsets = rd_kafka_DeleteRecords_result_offsets(res);

				if (offsets && offsets->cnt > 0)
				{
					// проверяем результаты для каждой партиции
					bool all_ok = true;
					std::stringstream error_details;

					for (int i = 0; i < offsets->cnt; i++)
					{
						const rd_kafka_topic_partition_t* part = &offsets->elems[i];
						if (part->err != RD_KAFKA_RESP_ERR_NO_ERROR)
						{
							all_ok = false;
							error_details << "Partition " << part->partition
								<< ": " << rd_kafka_err2str(part->err) << "; ";
						}
					}

					if (all_ok)
					{
						success = true;
					}
					else
					{
						msg_err = error_details.str();
					}
				}
				else
				{
					msg_err = "Empty record deletion result";
				}
			}
		}
		rd_kafka_event_destroy(rkev);
	}
	else
	{
		msg_err = admin.describeFailure("Response timeout");
	}

	// очистка ресурсов
	rd_kafka_AdminOptions_destroy(options);
	rd_kafka_DeleteRecords_destroy(delr);
	rd_kafka_topic_partition_list_destroy(partitions);

	return success;
}

//================================== Topic Config =========================================

std::string SimpleKafka1C::getTopicConfig(const variant_t& brokers, const variant_t& topicName, const variant_t& timeout)
{
	std::string result;
	std::stringstream s{};
	char errstr[512];

	std::string tBrokers = std::get<std::string>(brokers);
	std::string tTopicName = std::get<std::string>(topicName);
	int32_t tTimeout = std::get<int32_t>(timeout);

	// Используем AdminClientScope для RAII управления ресурсами
	AdminClientScope admin(this, tBrokers, settings, RD_KAFKA_PRODUCER);
	if (!admin.isValid())
	{
		msg_err = admin.error();
		return result;
	}

	// создаем ресурс конфигурации для топика
	rd_kafka_ConfigResource_t* config_resource = rd_kafka_ConfigResource_new(
		RD_KAFKA_RESOURCE_TOPIC, tTopicName.c_str());

	// опции операции
	rd_kafka_AdminOptions_t* options = rd_kafka_AdminOptions_new(admin.get(), RD_KAFKA_ADMIN_OP_DESCRIBECONFIGS);
	// DescribeConfigs supports only request_timeout (operation_timeout is disabled for this API)
	if (rd_kafka_AdminOptions_set_request_timeout(options, tTimeout, errstr, sizeof(errstr)) != RD_KAFKA_RESP_ERR_NO_ERROR)
	{
		msg_err = errstr;
		rd_kafka_AdminOptions_destroy(options);
		rd_kafka_ConfigResource_destroy(config_resource);
		return result;
	}

	// выполняем запрос конфигурации
	rd_kafka_ConfigResource_t* config_arr[1] = { config_resource };
	rd_kafka_DescribeConfigs(admin.get(), config_arr, 1, options, admin.queue());

	// ожидаем результат
	rd_kafka_event_t* rkev = admin.pollResult(tTimeout + 2000);

	if (rkev)
	{
		if (rd_kafka_event_error(rkev))
		{
			msg_err = admin.describeFailure(rd_kafka_event_error_string(rkev));
		}
		else
		{
			const rd_kafka_DescribeConfigs_result_t* res = rd_kafka_event_DescribeConfigs_result(rkev);
			if (res)
			{
				size_t res_cnt;
				const rd_kafka_ConfigResource_t** resources = rd_kafka_DescribeConfigs_result_resources(res, &res_cnt);

				if (res_cnt > 0)
				{
					boost::property_tree::ptree jsonObj;
					boost::property_tree::ptree configChildren;

					rd_kafka_resp_err_t err = rd_kafka_ConfigResource_error(resources[0]);
					if (err != RD_KAFKA_RESP_ERR_NO_ERROR)
					{
						msg_err = rd_kafka_ConfigResource_error_string(resources[0]);
					}
					else
					{
						jsonObj.put("topic", tTopicName);

						size_t config_cnt;
						const rd_kafka_ConfigEntry_t** entries = rd_kafka_ConfigResource_configs(resources[0], &config_cnt);

						for (size_t i = 0; i < config_cnt; i++)
						{
							const char* name = rd_kafka_ConfigEntry_name(entries[i]);
							const char* value = rd_kafka_ConfigEntry_value(entries[i]);
							rd_kafka_ConfigSource_t source = rd_kafka_ConfigEntry_source(entries[i]);
							int is_read_only = rd_kafka_ConfigEntry_is_read_only(entries[i]);
							int is_default = rd_kafka_ConfigEntry_is_default(entries[i]);
							int is_sensitive = rd_kafka_ConfigEntry_is_sensitive(entries[i]);

							boost::property_tree::ptree node;
							node.put("name", name ? name : "");
							node.put("value", (value && !is_sensitive) ? value : "");
							node.put("is_read_only", is_read_only ? true : false);
							node.put("is_default", is_default ? true : false);
							node.put("is_sensitive", is_sensitive ? true : false);

							std::string source_str;
							switch (source)
							{
							case RD_KAFKA_CONFIG_SOURCE_DYNAMIC_TOPIC_CONFIG:
								source_str = "DYNAMIC_TOPIC_CONFIG";
								break;
							case RD_KAFKA_CONFIG_SOURCE_DYNAMIC_BROKER_CONFIG:
								source_str = "DYNAMIC_BROKER_CONFIG";
								break;
							case RD_KAFKA_CONFIG_SOURCE_DYNAMIC_DEFAULT_BROKER_CONFIG:
								source_str = "DYNAMIC_DEFAULT_BROKER_CONFIG";
								break;
							case RD_KAFKA_CONFIG_SOURCE_STATIC_BROKER_CONFIG:
								source_str = "STATIC_BROKER_CONFIG";
								break;
							case RD_KAFKA_CONFIG_SOURCE_DEFAULT_CONFIG:
								source_str = "DEFAULT_CONFIG";
								break;
							default:
								source_str = "UNKNOWN";
								break;
							}
							node.put("source", source_str);

							configChildren.push_back(boost::property_tree::ptree::value_type("", node));
						}

						if (configChildren.size())
						{
							jsonObj.put_child("configs", configChildren);
						}

						boost::property_tree::write_json(s, jsonObj, true);
						result = s.str();
					}
				}
			}
		}
		rd_kafka_event_destroy(rkev);
	}
	else
	{
		msg_err = admin.describeFailure("Response timeout");
	}

	// очистка ресурсов
	rd_kafka_AdminOptions_destroy(options);
	rd_kafka_ConfigResource_destroy(config_resource);

	return result;
}

namespace
{
	// Fills the resource with incremental operations from a JSON object:
	// a scalar value is SET, null is DELETE (revert to the broker default).
	// Keys missing from the JSON are left unchanged by the broker.
	bool addIncrementalConfigs(rd_kafka_ConfigResource_t* resource, const std::string& configJson, std::string& error)
	{
		try
		{
			const boost::json::value parsed = boost::json::parse(configJson);
			if (!parsed.is_object())
			{
				error = "Config JSON must be an object";
				return false;
			}

			for (const auto& kv : parsed.as_object())
			{
				const std::string key(kv.key());
				const boost::json::value& v = kv.value();
				rd_kafka_AlterConfigOpType_t op = RD_KAFKA_ALTER_CONFIG_OP_TYPE_SET;
				std::string value;

				if (v.is_null())
					op = RD_KAFKA_ALTER_CONFIG_OP_TYPE_DELETE;
				else if (v.is_string())
					value = v.as_string().c_str();
				else if (v.is_int64())
					value = std::to_string(v.as_int64());
				else if (v.is_uint64())
					value = std::to_string(v.as_uint64());
				else if (v.is_bool())
					value = v.as_bool() ? "true" : "false";
				else if (v.is_double())
					value = std::to_string(v.as_double());
				else
				{
					error = "Unsupported value type for config \"" + key +
						"\": expected string, number, boolean or null";
					return false;
				}

				rd_kafka_error_t* err = rd_kafka_ConfigResource_add_incremental_config(
					resource, key.c_str(), op, op == RD_KAFKA_ALTER_CONFIG_OP_TYPE_DELETE ? nullptr : value.c_str());
				if (err)
				{
					error = "Config \"" + key + "\": " + rd_kafka_error_string(err);
					rd_kafka_error_destroy(err);
					return false;
				}
			}
		}
		catch (std::exception const& ex)
		{
			error = "JSON parsing error: " + std::string(ex.what());
			return false;
		}
		return true;
	}

	// Sends one resource to IncrementalAlterConfigs and waits for its result.
	// poll(timeout) waits for the result event (AdminClientScope::pollResult, fail-fast on
	// SSL/auth errors), describe(text) builds the timeout/connection error text.
	template <class Poll, class Describe>
	bool incrementalAlterConfigs(rd_kafka_t* rk, rd_kafka_queue_t* queue, rd_kafka_ConfigResource_t* resource,
		int32_t timeoutMs, std::string& error, Poll poll, Describe describe)
	{
		char errstr[512];

		rd_kafka_AdminOptions_t* options = rd_kafka_AdminOptions_new(rk, RD_KAFKA_ADMIN_OP_INCREMENTALALTERCONFIGS);
		// IncrementalAlterConfigs supports only request_timeout (operation_timeout is disabled for this API)
		if (rd_kafka_AdminOptions_set_request_timeout(options, timeoutMs, errstr, sizeof(errstr)) != RD_KAFKA_RESP_ERR_NO_ERROR)
		{
			error = errstr;
			rd_kafka_AdminOptions_destroy(options);
			return false;
		}

		rd_kafka_ConfigResource_t* config_arr[1] = { resource };
		rd_kafka_IncrementalAlterConfigs(rk, config_arr, 1, options, queue);

		rd_kafka_event_t* rkev = poll(timeoutMs + 2000);

		bool success = false;
		if (rkev)
		{
			if (rd_kafka_event_error(rkev))
			{
				error = describe(rd_kafka_event_error_string(rkev));
			}
			else
			{
				const rd_kafka_IncrementalAlterConfigs_result_t* res = rd_kafka_event_IncrementalAlterConfigs_result(rkev);
				if (res)
				{
					size_t res_cnt = 0;
					const rd_kafka_ConfigResource_t** resources =
						rd_kafka_IncrementalAlterConfigs_result_resources(res, &res_cnt);

					if (res_cnt > 0)
					{
						if (rd_kafka_ConfigResource_error(resources[0]) != RD_KAFKA_RESP_ERR_NO_ERROR)
							error = rd_kafka_ConfigResource_error_string(resources[0]);
						else
							success = true;
					}
					else
					{
						error = "Empty IncrementalAlterConfigs result";
					}
				}
				else
				{
					error = "Unexpected admin event: " + std::string(rd_kafka_event_name(rkev));
				}
			}
			rd_kafka_event_destroy(rkev);
		}
		else
		{
			error = describe("Response timeout");
		}

		rd_kafka_AdminOptions_destroy(options);
		return success;
	}
}

bool SimpleKafka1C::setTopicConfig(const variant_t& brokers, const variant_t& topicName, const variant_t& configJson, const variant_t& timeout)
{
	std::string tBrokers = std::get<std::string>(brokers);
	std::string tTopicName = std::get<std::string>(topicName);
	std::string tConfigJson = std::get<std::string>(configJson);
	int32_t tTimeout = std::get<int32_t>(timeout);

	// Валидация входных данных
	if (!isValidBrokerList(tBrokers, msg_err))
	{
		return false;
	}
	if (!isValidTopicName(tTopicName, msg_err))
	{
		return false;
	}
	if (!isValidJson(tConfigJson, msg_err))
	{
		return false;
	}

	// Используем AdminClientScope для RAII управления ресурсами
	AdminClientScope admin(this, tBrokers, settings, RD_KAFKA_PRODUCER);
	if (!admin.isValid())
	{
		msg_err = admin.error();
		return false;
	}

	// Incremental update: only the keys from the JSON change, null reverts a key to the default
	// Format: {"retention.ms": "86400000", "max.message.bytes": null}
	rd_kafka_ConfigResource_t* config_resource = rd_kafka_ConfigResource_new(
		RD_KAFKA_RESOURCE_TOPIC, tTopicName.c_str());

	bool success = addIncrementalConfigs(config_resource, tConfigJson, msg_err)
		&& incrementalAlterConfigs(admin.get(), admin.queue(), config_resource, tTimeout, msg_err,
			[&](int t) { return admin.pollResult(t); },
			[&](std::string_view text) { return admin.describeFailure(text); });

	rd_kafka_ConfigResource_destroy(config_resource);
	return success;
}

//================================== Broker Config ==========================================

std::string SimpleKafka1C::getBrokerConfig(const variant_t& brokers, const variant_t& brokerId, const variant_t& timeout)
{
	std::string result;
	std::stringstream s{};
	char errstr[512];

	std::string tBrokers = std::get<std::string>(brokers);
	int32_t tBrokerId = std::get<int32_t>(brokerId);
	int32_t tTimeout = std::get<int32_t>(timeout);

	if (!isValidBrokerList(tBrokers, msg_err))
		return result;

	AdminClientScope admin(this, tBrokers, settings, RD_KAFKA_PRODUCER);
	if (!admin.isValid())
	{
		msg_err = admin.error();
		return result;
	}

	// If brokerId == -1, auto-discover the first broker from metadata
	if (tBrokerId < 0)
	{
		const rd_kafka_metadata_t* meta = nullptr;
		rd_kafka_resp_err_t merr = admin.metadata(1, nullptr, &meta, tTimeout);
		if (merr != RD_KAFKA_RESP_ERR_NO_ERROR || !meta || meta->broker_cnt == 0)
		{
			msg_err = "Cannot discover broker id: ";
			msg_err += (merr != RD_KAFKA_RESP_ERR_NO_ERROR) ? admin.describeFailure(rd_kafka_err2str(merr)) : "no brokers";
			if (meta) rd_kafka_metadata_destroy(meta);
			return result;
		}
		tBrokerId = meta->brokers[0].id;
		rd_kafka_metadata_destroy(meta);
	}

	std::string brokerIdStr = std::to_string(tBrokerId);

	rd_kafka_ConfigResource_t* config_resource =
		rd_kafka_ConfigResource_new(RD_KAFKA_RESOURCE_BROKER, brokerIdStr.c_str());

	rd_kafka_AdminOptions_t* options =
		rd_kafka_AdminOptions_new(admin.get(), RD_KAFKA_ADMIN_OP_DESCRIBECONFIGS);
	// DescribeConfigs supports only request_timeout (operation_timeout is disabled for this API)
	if (rd_kafka_AdminOptions_set_request_timeout(options, tTimeout, errstr, sizeof(errstr)) != RD_KAFKA_RESP_ERR_NO_ERROR)
	{
		msg_err = errstr;
		rd_kafka_AdminOptions_destroy(options);
		rd_kafka_ConfigResource_destroy(config_resource);
		return result;
	}

	rd_kafka_ConfigResource_t* config_arr[1] = { config_resource };
	rd_kafka_DescribeConfigs(admin.get(), config_arr, 1, options, admin.queue());

	rd_kafka_event_t* rkev = admin.pollResult(tTimeout + 2000);

	if (rkev)
	{
		if (rd_kafka_event_error(rkev))
		{
			msg_err = admin.describeFailure(rd_kafka_event_error_string(rkev));
		}
		else
		{
			const rd_kafka_DescribeConfigs_result_t* res = rd_kafka_event_DescribeConfigs_result(rkev);
			if (res)
			{
				size_t res_cnt;
				const rd_kafka_ConfigResource_t** resources =
					rd_kafka_DescribeConfigs_result_resources(res, &res_cnt);

				if (res_cnt > 0)
				{
					rd_kafka_resp_err_t err = rd_kafka_ConfigResource_error(resources[0]);
					if (err != RD_KAFKA_RESP_ERR_NO_ERROR)
					{
						msg_err = rd_kafka_ConfigResource_error_string(resources[0]);
					}
					else
					{
						boost::property_tree::ptree jsonObj;
						boost::property_tree::ptree configChildren;

						jsonObj.put("broker_id", tBrokerId);

						size_t config_cnt;
						const rd_kafka_ConfigEntry_t** entries =
							rd_kafka_ConfigResource_configs(resources[0], &config_cnt);

						for (size_t i = 0; i < config_cnt; i++)
						{
							const char* name = rd_kafka_ConfigEntry_name(entries[i]);
							const char* value = rd_kafka_ConfigEntry_value(entries[i]);
							int is_sensitive = rd_kafka_ConfigEntry_is_sensitive(entries[i]);
							int is_default = rd_kafka_ConfigEntry_is_default(entries[i]);
							int is_read_only = rd_kafka_ConfigEntry_is_read_only(entries[i]);

							boost::property_tree::ptree node;
							node.put("name", name ? name : "");
							node.put("value", (value && !is_sensitive) ? value : "");
							node.put("is_sensitive", is_sensitive ? true : false);
							node.put("is_default", is_default ? true : false);
							node.put("is_read_only", is_read_only ? true : false);
							configChildren.push_back(boost::property_tree::ptree::value_type("", node));
						}

						jsonObj.put_child("configs", configChildren);
						boost::property_tree::write_json(s, jsonObj, true);
						result = s.str();
					}
				}
			}
		}
		rd_kafka_event_destroy(rkev);
	}
	else
	{
		msg_err = admin.describeFailure("Response timeout");
	}

	rd_kafka_AdminOptions_destroy(options);
	rd_kafka_ConfigResource_destroy(config_resource);
	return result;
}

bool SimpleKafka1C::setBrokerConfig(const variant_t& brokers, const variant_t& brokerId, const variant_t& configJson, const variant_t& timeout)
{
	std::string tBrokers = std::get<std::string>(brokers);
	int32_t tBrokerId = std::get<int32_t>(brokerId);
	std::string tConfigJson = std::get<std::string>(configJson);
	int32_t tTimeout = std::get<int32_t>(timeout);

	if (!isValidBrokerList(tBrokers, msg_err))
		return false;
	if (!isValidJson(tConfigJson, msg_err))
		return false;

	AdminClientScope admin(this, tBrokers, settings, RD_KAFKA_PRODUCER);
	if (!admin.isValid())
	{
		msg_err = admin.error();
		return false;
	}

	std::string brokerIdStr = std::to_string(tBrokerId);

	rd_kafka_ConfigResource_t* config_resource =
		rd_kafka_ConfigResource_new(RD_KAFKA_RESOURCE_BROKER, brokerIdStr.c_str());

	bool success = addIncrementalConfigs(config_resource, tConfigJson, msg_err)
		&& incrementalAlterConfigs(admin.get(), admin.queue(), config_resource, tTimeout, msg_err,
			[&](int t) { return admin.pollResult(t); },
			[&](std::string_view text) { return admin.describeFailure(text); });

	rd_kafka_ConfigResource_destroy(config_resource);
	return success;
}
