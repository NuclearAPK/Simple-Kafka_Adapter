/*
 *  Simple Kafka 1C - Admin Consumer Group Methods
 *  Consumer Group Management, Consumer Lag, Seek, Assignment
 */

#include "SimpleKafka1C.h"
#include "utils.h"

#include <boost/property_tree/json_parser.hpp>
#include <boost/property_tree/ptree.hpp>
#include <boost/json.hpp>

#include <sstream>
#include <stdexcept>

//================================== Consumer Lag and Group Info ==========================================

std::string SimpleKafka1C::getConsumerLag(const variant_t& brokers, const variant_t& topicName, const variant_t& consumerGroup, const variant_t& timeout)
{
	std::string result;
	std::stringstream s{};

	std::string tBrokers = std::get<std::string>(brokers);
	std::string tTopicName = std::get<std::string>(topicName);
	std::string tConsumerGroup = std::get<std::string>(consumerGroup);
	int32_t tTimeout = std::get<int32_t>(timeout);

	// Валидация входных данных
	if (!isValidBrokerList(tBrokers, msg_err))
	{
		return result;
	}
	if (!isValidTopicName(tTopicName, msg_err))
	{
		return result;
	}
	if (!isValidConsumerGroupId(tConsumerGroup, msg_err))
	{
		return result;
	}

	// создаем конфигурацию
	rd_kafka_conf_t* conf = rd_kafka_conf_new();

	if (!applyKafkaSettings(conf, msg_err))
	{
		rd_kafka_conf_destroy(conf);
		return result;
	}

	char errstr[512];
	if (rd_kafka_conf_set(conf, "bootstrap.servers", tBrokers.c_str(), errstr, sizeof(errstr)) != RD_KAFKA_CONF_OK)
	{
		msg_err = errstr;
		rd_kafka_conf_destroy(conf);
		return result;
	}

	if (rd_kafka_conf_set(conf, "group.id", tConsumerGroup.c_str(), errstr, sizeof(errstr)) != RD_KAFKA_CONF_OK)
	{
		msg_err = errstr;
		rd_kafka_conf_destroy(conf);
		return result;
	}

	// SSL/auth failures arrive asynchronously; record them to stop waiting early
	// (specs/ssl-fail-fast.md). The state outlives rk: it is destroyed after rd_kafka_destroy.
	connect_failure::ConnectFailureState connState;
	const connect_failure::HintContext connHint = hintContext(tBrokers);
	// The callback context logs the client's errors and librdkafka log (specs/logging-76.md)
	ServiceCallbackContext connCallbacks;
	connCallbacks.state = &connState;
	connCallbacks.log = currentServiceLog();
	connCallbacks.attach(conf);

	// создаем консьюмера для Admin API
	rd_kafka_t* rk = rd_kafka_new(RD_KAFKA_CONSUMER, conf, errstr, sizeof(errstr));
	if (!rk)
	{
		msg_err = enrichSslError(std::string("Client creation error: ") + errstr);
		rd_kafka_conf_destroy(conf);
		return result;
	}

	// получаем метаданные топика для определения партиций
	const rd_kafka_metadata_t* metadata;
	rd_kafka_topic_t* rkt = rd_kafka_topic_new(rk, tTopicName.c_str(), nullptr);
	if (!rkt)
	{
		// rd_kafka_topic_new при ошибке возвращает NULL; причину берём из rd_kafka_last_error()
		msg_err = std::string("Topic handle creation error: ") + rd_kafka_err2str(rd_kafka_last_error());
		rd_kafka_destroy(rk);
		return result;
	}

	rd_kafka_resp_err_t err = connect_failure::slicedMetadata(rk, connState, 0, rkt, &metadata, tTimeout);
	if (err != RD_KAFKA_RESP_ERR_NO_ERROR)
	{
		msg_err = connect_failure::formatConnectError("", rd_kafka_err2str(err), connState, connHint);
		rd_kafka_topic_destroy(rkt);
		rd_kafka_destroy(rk);
		return result;
	}

	// находим нужный топик в метаданных
	const rd_kafka_metadata_topic_t* topic_metadata = nullptr;
	for (int i = 0; i < metadata->topic_cnt; i++)
	{
		if (strcmp(metadata->topics[i].topic, tTopicName.c_str()) == 0)
		{
			topic_metadata = &metadata->topics[i];
			break;
		}
	}

	if (!topic_metadata)
	{
		msg_err = "Topic not found";
		rd_kafka_metadata_destroy(metadata);
		rd_kafka_topic_destroy(rkt);
		rd_kafka_destroy(rk);
		return result;
	}

	int partition_cnt = topic_metadata->partition_cnt;

	// создаем список партиций для запроса committed offsets
	rd_kafka_topic_partition_list_t* partitions = rd_kafka_topic_partition_list_new(partition_cnt);
	for (int i = 0; i < partition_cnt; i++)
	{
		rd_kafka_topic_partition_list_add(partitions, tTopicName.c_str(), metadata->topics[0].partitions[i].id);
	}

	// получаем committed offsets для группы консьюмеров
	err = connect_failure::slicedCommitted(rk, connState, partitions, tTimeout);
	if (err != RD_KAFKA_RESP_ERR_NO_ERROR)
	{
		msg_err = connect_failure::formatConnectError("", rd_kafka_err2str(err), connState, connHint);
		rd_kafka_topic_partition_list_destroy(partitions);
		rd_kafka_metadata_destroy(metadata);
		rd_kafka_topic_destroy(rkt);
		rd_kafka_destroy(rk);
		return result;
	}

	// формируем результат
	boost::property_tree::ptree jsonObj;
	boost::property_tree::ptree partitionsChildren;
	int64_t totalLag = 0;

	jsonObj.put("topic", tTopicName);
	jsonObj.put("consumer_group", tConsumerGroup);

	for (int i = 0; i < partitions->cnt; i++)
	{
		rd_kafka_topic_partition_t* part = &partitions->elems[i];

		// получаем watermark offsets для партиции
		int64_t low = 0, high = 0;
		err = connect_failure::slicedWatermarks(rk, connState, tTopicName.c_str(), part->partition, &low, &high, tTimeout);

		boost::property_tree::ptree partNode;
		partNode.put("partition", part->partition);
		partNode.put("low_watermark", low);
		partNode.put("high_watermark", high);

		if (part->offset >= 0)
		{
			partNode.put("committed_offset", part->offset);
			int64_t lag = high - part->offset;
			if (lag < 0) lag = 0;
			partNode.put("lag", lag);
			totalLag += lag;
		}
		else
		{
			// offset не зафиксирован (-1001 = RD_KAFKA_OFFSET_INVALID)
			partNode.put("committed_offset", "none");
			partNode.put("lag", high - low);
			totalLag += (high - low);
		}

		if (err != RD_KAFKA_RESP_ERR_NO_ERROR)
		{
			partNode.put("watermark_error", rd_kafka_err2str(err));
		}

		partitionsChildren.push_back(boost::property_tree::ptree::value_type("", partNode));
	}

	jsonObj.put("total_lag", totalLag);

	if (partitionsChildren.size())
	{
		jsonObj.put_child("partitions", partitionsChildren);
	}

	boost::property_tree::write_json(s, jsonObj, true);
	result = s.str();

	// очистка ресурсов
	rd_kafka_topic_partition_list_destroy(partitions);
	rd_kafka_metadata_destroy(metadata);
	rd_kafka_topic_destroy(rkt);
	rd_kafka_destroy(rk);

	return result;
}

std::string SimpleKafka1C::getTopicConsumerGroups(const variant_t& brokers, const variant_t& topicName, const variant_t& timeout)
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

	// опции для операции ListConsumerGroups
	rd_kafka_AdminOptions_t* list_options = rd_kafka_AdminOptions_new(admin.get(), RD_KAFKA_ADMIN_OP_LISTCONSUMERGROUPS);
	if (rd_kafka_AdminOptions_set_request_timeout(list_options, tTimeout, errstr, sizeof(errstr)) != RD_KAFKA_RESP_ERR_NO_ERROR)
	{
		msg_err = errstr;
		rd_kafka_AdminOptions_destroy(list_options);
		return result;
	}

	// получаем список всех consumer groups
	rd_kafka_ListConsumerGroups(admin.get(), list_options, admin.queue());

	// ожидаем результат
	rd_kafka_event_t* rkev = admin.pollResult(tTimeout + 2000);
	if (!rkev)
	{
		msg_err = admin.describeFailure("Timeout while retrieving group list");
		rd_kafka_AdminOptions_destroy(list_options);
		return result;
	}

	if (rd_kafka_event_error(rkev))
	{
		msg_err = admin.describeFailure(rd_kafka_event_error_string(rkev));
		rd_kafka_event_destroy(rkev);
		rd_kafka_AdminOptions_destroy(list_options);
		return result;
	}

	const rd_kafka_ListConsumerGroups_result_t* list_result = rd_kafka_event_ListConsumerGroups_result(rkev);
	if (!list_result)
	{
		msg_err = "Failed to get group list result";
		rd_kafka_event_destroy(rkev);
		rd_kafka_AdminOptions_destroy(list_options);
		return result;
	}

	// получаем список групп и их состояния
	size_t valid_cnt = 0;
	const rd_kafka_ConsumerGroupListing_t** listings = rd_kafka_ListConsumerGroups_result_valid(list_result, &valid_cnt);

	struct GroupInfo {
		std::string group_id;
		rd_kafka_consumer_group_state_t state;
	};
	std::vector<GroupInfo> allGroups;

	for (size_t i = 0; i < valid_cnt; i++)
	{
		const char* group_id = rd_kafka_ConsumerGroupListing_group_id(listings[i]);
		if (group_id)
		{
			GroupInfo info;
			info.group_id = group_id;
			info.state = rd_kafka_ConsumerGroupListing_state(listings[i]);
			allGroups.push_back(info);
		}
	}

	rd_kafka_event_destroy(rkev);
	rd_kafka_AdminOptions_destroy(list_options);

	if (allGroups.empty())
	{
		// Нет групп - возвращаем пустой результат
		boost::property_tree::ptree jsonObj;
		jsonObj.put("topic", tTopicName);
		jsonObj.put("groups_count", 0);
		boost::property_tree::ptree emptyGroups;
		jsonObj.put_child("consumer_groups", emptyGroups);
		boost::property_tree::write_json(s, jsonObj, true);
		return s.str();
	}

	// получаем метаданные топика для определения партиций
	const rd_kafka_metadata_t* metadata;
	rd_kafka_topic_t* rkt = rd_kafka_topic_new(admin.get(), tTopicName.c_str(), nullptr);
	if (!rkt)
	{
		// rd_kafka_topic_new при ошибке возвращает NULL; причину берём из rd_kafka_last_error()
		msg_err = std::string("Topic handle creation error: ") + rd_kafka_err2str(rd_kafka_last_error());
		return result;
	}

	rd_kafka_resp_err_t err = admin.metadata(0, rkt, &metadata, tTimeout);
	if (err != RD_KAFKA_RESP_ERR_NO_ERROR)
	{
		msg_err = admin.describeFailure(rd_kafka_err2str(err));
		rd_kafka_topic_destroy(rkt);
		return result;
	}

	// находим количество партиций топика
	int partition_cnt = 0;
	for (int i = 0; i < metadata->topic_cnt; i++)
	{
		if (strcmp(metadata->topics[i].topic, tTopicName.c_str()) == 0)
		{
			partition_cnt = metadata->topics[i].partition_cnt;
			break;
		}
	}

	rd_kafka_metadata_destroy(metadata);
	rd_kafka_topic_destroy(rkt);

	if (partition_cnt == 0)
	{
		msg_err = "Topic not found or has no partitions";
		return result;
	}

	// формируем результат
	boost::property_tree::ptree jsonObj;
	boost::property_tree::ptree groupsChildren;

	jsonObj.put("topic", tTopicName);

	// для каждой группы проверяем наличие committed offsets для топика
	for (size_t i = 0; i < allGroups.size(); i++)
	{
		const std::string& group_id = allGroups[i].group_id;

		// создаем список партиций для запроса
		rd_kafka_topic_partition_list_t* partitions = rd_kafka_topic_partition_list_new(partition_cnt);
		for (int p = 0; p < partition_cnt; p++)
		{
			rd_kafka_topic_partition_list_add(partitions, tTopicName.c_str(), p);
		}

		// создаем запрос ListConsumerGroupOffsets
		rd_kafka_ListConsumerGroupOffsets_t* grp_offsets = rd_kafka_ListConsumerGroupOffsets_new(group_id.c_str(), partitions);
		rd_kafka_ListConsumerGroupOffsets_t* grp_offsets_arr[1] = { grp_offsets };

		rd_kafka_AdminOptions_t* offsets_options = rd_kafka_AdminOptions_new(admin.get(), RD_KAFKA_ADMIN_OP_LISTCONSUMERGROUPOFFSETS);
		if (rd_kafka_AdminOptions_set_request_timeout(offsets_options, tTimeout, errstr, sizeof(errstr)) != RD_KAFKA_RESP_ERR_NO_ERROR)
		{
			msg_err = errstr;
			rd_kafka_AdminOptions_destroy(offsets_options);
			rd_kafka_ListConsumerGroupOffsets_destroy(grp_offsets);
			rd_kafka_topic_partition_list_destroy(partitions);
			continue;
		}

		rd_kafka_ListConsumerGroupOffsets(admin.get(), grp_offsets_arr, 1, offsets_options, admin.queue());

		rd_kafka_event_t* offset_ev = admin.pollResult(tTimeout + 1000);

		bool hasOffsets = false;
		boost::property_tree::ptree offsetsChildren;

		if (offset_ev)
		{
			if (!rd_kafka_event_error(offset_ev))
			{
				const rd_kafka_ListConsumerGroupOffsets_result_t* offset_result =
					rd_kafka_event_ListConsumerGroupOffsets_result(offset_ev);

				if (offset_result)
				{
					size_t res_cnt = 0;
					const rd_kafka_group_result_t** group_results =
						rd_kafka_ListConsumerGroupOffsets_result_groups(offset_result, &res_cnt);

					if (res_cnt > 0 && group_results[0])
					{
						const rd_kafka_topic_partition_list_t* result_partitions =
							rd_kafka_group_result_partitions(group_results[0]);

						if (result_partitions)
						{
							for (int p = 0; p < result_partitions->cnt; p++)
							{
								// offset >= 0 означает что группа имеет committed offset для этой партиции
								if (result_partitions->elems[p].offset >= 0)
								{
									hasOffsets = true;

									boost::property_tree::ptree offsetNode;
									offsetNode.put("partition", result_partitions->elems[p].partition);
									offsetNode.put("offset", result_partitions->elems[p].offset);
									offsetsChildren.push_back(boost::property_tree::ptree::value_type("", offsetNode));
								}
							}
						}
					}
				}
			}
			rd_kafka_event_destroy(offset_ev);
		}
		else
		{
			// queue_poll вернул NULL (таймаут) по этой группе: best-effort обход продолжается,
			// частичный результат возвращается. msg_err НЕ трогаем, иначе успешный вызов
			// выглядел бы как ошибка в GetLastError.
		}

		rd_kafka_AdminOptions_destroy(offsets_options);
		rd_kafka_ListConsumerGroupOffsets_destroy(grp_offsets);
		rd_kafka_topic_partition_list_destroy(partitions);

		// если группа имеет offsets для этого топика - добавляем её в результат
		if (hasOffsets)
		{
			boost::property_tree::ptree groupNode;
			groupNode.put("group_id", group_id);
			groupNode.put("state", rd_kafka_consumer_group_state_name(allGroups[i].state));

			if (offsetsChildren.size())
			{
				groupNode.put_child("offsets", offsetsChildren);
			}

			groupsChildren.push_back(boost::property_tree::ptree::value_type("", groupNode));
		}
	}

	jsonObj.put("groups_count", groupsChildren.size());
	jsonObj.put_child("consumer_groups", groupsChildren);

	boost::property_tree::write_json(s, jsonObj, true);
	result = s.str();

	return result;
}

std::string SimpleKafka1C::getConsumerCurrentGroupOffset(const variant_t& times, const variant_t& timeout)
{
	if (hConsumer == nullptr)
	{
		msg_err = "Consumer not initialized";
		return EMPTYSTR;
	}
	if (consumerEvents.failedFatal())  // R8: known SSL/auth failure, do not wait
	{
		msg_err = consumerEvents.describe("", "");
		return EMPTYSTR;
	}

	std::stringstream s{};
	long long timeline = 0;
	std::string str_timeline = std::get<std::string>(times);

	if (!str_timeline.empty())
	{
		timeline = std::stoll(str_timeline);
	}

	auto tm = std::get<int32_t>(timeout);

	boost::property_tree::ptree jsonObj;
	boost::property_tree::ptree topicsChildren;

	class RdKafka::Metadata* metadata = nullptr;
	RdKafka::ErrorCode metaErr = hConsumer->metadata(true, nullptr, &metadata, 1000);

	if (metaErr != RdKafka::ERR_NO_ERROR || metadata == nullptr)
	{
		msg_err = consumerEvents.describe("", "Failed to get metadata: " + RdKafka::err2str(metaErr));
		if (metadata) delete metadata;
		return EMPTYSTR;
	}

	std::vector<RdKafka::TopicPartition*> partitions;

	try
	{
		RdKafka::Metadata::TopicMetadataIterator it;
		typedef RdKafka::TopicMetadata::PartitionMetadataIterator PartitionIterator;

		for (it = metadata->topics()->begin(); it != metadata->topics()->end(); ++it)
		{
			for (PartitionIterator partIt = (*it)->partitions()->begin(); partIt != (*it)->partitions()->end(); ++partIt)
			{
				if (timeline > 0) {
					RdKafka::TopicPartition* tp = RdKafka::TopicPartition::create((*it)->topic().c_str(), (*partIt)->id(), timeline);
					partitions.push_back(tp);
				}
				else
				{
					RdKafka::TopicPartition* tp = RdKafka::TopicPartition::create((*it)->topic().c_str(), (*partIt)->id());
					partitions.push_back(tp);
				}
			}
		}

		RdKafka::ErrorCode err;

		const int maxRetries = 3;
		int retries = 0;

		if (timeline == 0) {
			do {
				err = hConsumer->committed(partitions, tm);
				retries++;
			} while (err && retries < maxRetries);
		}
		else
		{
			do {
				err = hConsumer->offsetsForTimes(partitions, tm);
				retries++;
			} while (err && retries < maxRetries);
		}

		if (err != RdKafka::ERR_NO_ERROR)
		{
			msg_err = RdKafka::err2str(err);
			for (auto tp : partitions) delete tp;
			delete metadata;
			return EMPTYSTR;
		}

		delete metadata;

		for (auto tp : partitions)
		{
			boost::property_tree::ptree node;
			node.put("topic", tp->topic());
			node.put("partition", tp->partition());
			node.put("offset", tp->offset());

			topicsChildren.push_back(boost::property_tree::ptree::value_type("", node));
			delete tp;
		}

		if (topicsChildren.size())
		{
			jsonObj.put_child("metadata", topicsChildren);
		}
		boost::property_tree::write_json(s, jsonObj, true);

		return s.str();
	}
	catch (const std::exception& e)
	{
		msg_err = std::string("Exception in getConsumerCurrentGroupOffset: ") + e.what();
		for (auto* tp : partitions) delete tp;
		delete metadata;
		return EMPTYSTR;
	}
}

std::string SimpleKafka1C::getConsumerGroupOffsets(const variant_t& brokers, const variant_t& times, const variant_t& timeout)
{
	initConsumer(brokers);
	std::string result = getConsumerCurrentGroupOffset(times, timeout);
	stopConsumer();

	return result;
}

//================================== Consumer Group Management ==========================================

bool SimpleKafka1C::deleteConsumerGroup(const variant_t& brokers, const variant_t& groupId)
{
	char errstr[512];
	std::string tBrokers = std::get<std::string>(brokers);
	std::string tGroupId = std::get<std::string>(groupId);

	// Валидация входных данных
	if (!isValidBrokerList(tBrokers, msg_err))
	{
		return false;
	}
	if (!isValidConsumerGroupId(tGroupId, msg_err))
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

	// Удаляем группу целиком через DeleteGroups (DeleteConsumerGroups в Java-клиенте).
	// rd_kafka_DeleteConsumerGroupOffsets_new() здесь применять нельзя: он требует
	// непустой список партиций (rd_assert(partitions) в rdkafka_admin.c) и при NULL
	// аварийно завершает процесс. Группа должна быть неактивной (без участников).
	rd_kafka_DeleteGroup_t* del_groups[1];
	del_groups[0] = rd_kafka_DeleteGroup_new(tGroupId.c_str());

	// опции для операции
	rd_kafka_AdminOptions_t* options = rd_kafka_AdminOptions_new(admin.get(), RD_KAFKA_ADMIN_OP_DELETEGROUPS);
	if (rd_kafka_AdminOptions_set_request_timeout(options, 10000, errstr, sizeof(errstr)) != RD_KAFKA_RESP_ERR_NO_ERROR)
	{
		msg_err = errstr;
		rd_kafka_DeleteGroup_destroy(del_groups[0]);
		rd_kafka_AdminOptions_destroy(options);
		return false;
	}

	// выполняем операцию удаления
	rd_kafka_DeleteGroups(admin.get(), del_groups, 1, options, admin.queue());

	// ожидаем результат
	rd_kafka_event_t* rkev = admin.pollResult(12000);

	// освобождаем ресурсы
	rd_kafka_DeleteGroup_destroy(del_groups[0]);
	rd_kafka_AdminOptions_destroy(options);

	if (!rkev)
	{
		msg_err = admin.describeFailure("Timeout while deleting consumer group");
		return false;
	}

	if (rd_kafka_event_error(rkev))
	{
		msg_err = admin.describeFailure(rd_kafka_event_error_string(rkev));
		rd_kafka_event_destroy(rkev);
		return false;
	}

	// разбираем результат по группе
	bool success = false;
	const rd_kafka_DeleteGroups_result_t* res = rd_kafka_event_DeleteGroups_result(rkev);
	if (!res)
	{
		msg_err = "Unexpected result type for DeleteGroups";
	}
	else
	{
		size_t res_cnt = 0;
		const rd_kafka_group_result_t** gres = rd_kafka_DeleteGroups_result_groups(res, &res_cnt);

		if (res_cnt == 0 || !gres || !gres[0])
		{
			msg_err = "Empty result for DeleteGroups";
		}
		else
		{
			const rd_kafka_error_t* gerr = rd_kafka_group_result_error(gres[0]);
			if (gerr && rd_kafka_error_code(gerr) != RD_KAFKA_RESP_ERR_NO_ERROR)
			{
				const char* errmsg = rd_kafka_error_string(gerr);
				msg_err = errmsg ? errmsg : "Unknown error while deleting consumer group";
			}
			else
			{
				success = true;
			}
		}
	}

	rd_kafka_event_destroy(rkev);

	return success;
}

bool SimpleKafka1C::resetConsumerGroupOffsets(const variant_t& brokers, const variant_t& groupId,
                                               const variant_t& topicName, const variant_t& resetTo)
{
	if (!hConsumer)
	{
		msg_err = "Consumer not initialized. Call InitializeConsumer first.";
		return false;
	}
	if (consumerEvents.failedFatal())  // R8: known SSL/auth failure, do not wait
	{
		msg_err = consumerEvents.describe("", "");
		return false;
	}

	try
	{
		std::string tTopicName = std::get<std::string>(topicName);
		std::string tGroupId = std::get<std::string>(groupId);
		std::string tBrokers;
		if (std::holds_alternative<std::string>(brokers))
			tBrokers = std::get<std::string>(brokers);

		// resetTo is documented as a string, but 1C may also pass a number for
		// the timestamp form, so both are accepted here.
		std::string tResetTo;
		int64_t tTimestamp = 0;
		bool byTimestamp = false;

		if (std::holds_alternative<std::string>(resetTo))
		{
			tResetTo = std::get<std::string>(resetTo);
		}
		else
		{
			std::string convErr;
			if (!variantToTimestampMs(resetTo, tTimestamp, convErr))
			{
				msg_err = "resetConsumerGroupOffsets: resetTo - " + convErr;
				return false;
			}
			byTimestamp = true;
		}

		if (!byTimestamp && tResetTo != "earliest" && tResetTo != "latest")
		{
			// Numeric value: a timestamp in milliseconds since epoch, not an offset
			try
			{
				size_t parsedTo = 0;
				tTimestamp = std::stoll(tResetTo, &parsedTo);
				if (parsedTo != tResetTo.size())
					throw std::invalid_argument("trailing characters");
			}
			catch (...)
			{
				msg_err = "Invalid resetTo value. Use 'earliest', 'latest', or a timestamp in milliseconds";
				return false;
			}
			byTimestamp = true;
		}

		if (byTimestamp && tTimestamp < 0)
		{
			msg_err = "Timestamp must be a non-negative number of milliseconds since epoch";
			return false;
		}

		// Argument validation
		if (!tBrokers.empty() && !isValidBrokerList(tBrokers, msg_err))
			return false;
		if (!isValidConsumerGroupId(tGroupId, msg_err))
			return false;
		if (!isValidTopicName(tTopicName, msg_err))
			return false;

		// The offsets are committed by the initialized consumer, so only its own
		// group can be reset.
		const std::string configuredGroup = getSettingValue("group.id");
		if (!configuredGroup.empty() && configuredGroup != tGroupId)
		{
			msg_err = "Consumer group mismatch: the offsets are committed by the initialized consumer, whose group.id is '"
				+ configuredGroup + "', not '" + tGroupId
				+ "'. Set group.id via SetParameter before InitializeConsumer.";
			return false;
		}

		const int timeout = adminOperationTimeout;

		// Получаем метаданные топика для определения количества партиций
		std::string handleErr;
		std::unique_ptr<RdKafka::Topic> topicHandle(RdKafka::Topic::create(hConsumer, tTopicName, nullptr, handleErr));
		if (!topicHandle)
		{
			msg_err = "Topic handle creation error: " + handleErr;
			return false;
		}

		RdKafka::Metadata* rawMetadata = nullptr;
		RdKafka::ErrorCode err = hConsumer->metadata(false, topicHandle.get(), &rawMetadata, timeout);

		if (err != RdKafka::ERR_NO_ERROR)
		{
			msg_err = consumerEvents.describe("", RdKafka::err2str(err));
			return false;
		}

		std::unique_ptr<RdKafka::Metadata> metadata(rawMetadata);

		// Находим топик в метаданных
		const RdKafka::Metadata::TopicMetadataVector* topics = metadata->topics();
		int partition_cnt = 0;

		for (auto it = topics->begin(); it != topics->end(); ++it)
		{
			if ((*it)->topic() == tTopicName)
			{
				if ((*it)->err() != RdKafka::ERR_NO_ERROR)
				{
					msg_err = RdKafka::err2str((*it)->err());
					return false;
				}
				partition_cnt = static_cast<int>((*it)->partitions()->size());
				break;
			}
		}

		if (partition_cnt == 0)
		{
			msg_err = "Topic not found or has no partitions";
			return false;
		}

		// Создаем список партиций для сброса офсетов
		std::vector<std::unique_ptr<RdKafka::TopicPartition>> owned;
		std::vector<RdKafka::TopicPartition*> partitions;

		owned.reserve(partition_cnt);
		partitions.reserve(partition_cnt);

		for (int i = 0; i < partition_cnt; i++)
		{
			owned.emplace_back(RdKafka::TopicPartition::create(tTopicName, i));
			partitions.push_back(owned.back().get());
		}

		if (byTimestamp)
		{
			// offsetsForTimes takes the timestamp in the offset field on input and
			// returns there the first offset with a timestamp at or after it
			for (auto* tp : partitions)
				tp->set_offset(tTimestamp);

			err = hConsumer->offsetsForTimes(partitions, timeout);

			if (err != RdKafka::ERR_NO_ERROR)
			{
				msg_err = consumerEvents.describe("", RdKafka::err2str(err));
				return false;
			}

			for (auto* tp : partitions)
			{
				if (tp->err() != RdKafka::ERR_NO_ERROR)
				{
					msg_err = "Partition " + std::to_string(tp->partition()) + ": " + RdKafka::err2str(tp->err());
					return false;
				}

				if (tp->offset() < 0)
				{
					// No message at or after the timestamp: fall back to the end of the
					// partition, the same way kafka-consumer-groups --to-datetime does
					int64_t low = 0, high = 0;
					err = hConsumer->query_watermark_offsets(tTopicName, tp->partition(), &low, &high, timeout);

					if (err != RdKafka::ERR_NO_ERROR)
					{
						msg_err = consumerEvents.describe("", "Partition " + std::to_string(tp->partition()) + ": " + RdKafka::err2str(err));
						return false;
					}

					tp->set_offset(high);
				}
			}
		}
		else
		{
			// commitSync needs absolute offsets: it skips the logical OFFSET_BEGINNING
			// and OFFSET_END and returns ERR__NO_OFFSET, so the real partition bounds
			// are queried from the broker
			for (auto* tp : partitions)
			{
				int64_t low = 0, high = 0;
				err = hConsumer->query_watermark_offsets(tTopicName, tp->partition(), &low, &high, timeout);

				if (err != RdKafka::ERR_NO_ERROR)
				{
					msg_err = consumerEvents.describe("", "Partition " + std::to_string(tp->partition()) + ": " + RdKafka::err2str(err));
					return false;
				}

				tp->set_offset(tResetTo == "earliest" ? low : high);
			}
		}

		// Фиксируем офсеты
		err = hConsumer->commitSync(partitions);

		if (err != RdKafka::ERR_NO_ERROR)
		{
			msg_err = RdKafka::err2str(err);
			return false;
		}

		return true;
	}
	catch (const std::exception& e)
	{
		msg_err = std::string("Exception in resetConsumerGroupOffsets: ") + e.what();
		return false;
	}
}

//================================== Advanced Consumer Position Management ==========================================

bool SimpleKafka1C::seekToBeginning(const variant_t& topicName, const variant_t& partition)
{
	if (!hConsumer)
	{
		msg_err = "Consumer not initialized. Call InitializeConsumer first.";
		return false;
	}

	try
	{
		std::string tTopicName = std::get<std::string>(topicName);
		int32_t tPartition = std::get<int32_t>(partition);

		// Создаем TopicPartition с offset BEGINNING
		std::unique_ptr<RdKafka::TopicPartition> tp(
			RdKafka::TopicPartition::create(tTopicName, tPartition, RdKafka::Topic::OFFSET_BEGINNING));

		// Выполняем seek
		RdKafka::ErrorCode err = hConsumer->seek(*tp, 5000);

		if (err != RdKafka::ERR_NO_ERROR)
		{
			msg_err = RdKafka::err2str(err);
			return false;
		}

		return true;
	}
	catch (const std::exception& e)
	{
		msg_err = std::string("Exception in seekToBeginning: ") + e.what();
		return false;
	}
}

bool SimpleKafka1C::seekToEnd(const variant_t& topicName, const variant_t& partition)
{
	if (!hConsumer)
	{
		msg_err = "Consumer not initialized. Call InitializeConsumer first.";
		return false;
	}

	try
	{
		std::string tTopicName = std::get<std::string>(topicName);
		int32_t tPartition = std::get<int32_t>(partition);

		// Создаем TopicPartition с offset END
		std::unique_ptr<RdKafka::TopicPartition> tp(
			RdKafka::TopicPartition::create(tTopicName, tPartition, RdKafka::Topic::OFFSET_END));

		// Выполняем seek
		RdKafka::ErrorCode err = hConsumer->seek(*tp, 5000);

		if (err != RdKafka::ERR_NO_ERROR)
		{
			msg_err = RdKafka::err2str(err);
			return false;
		}

		return true;
	}
	catch (const std::exception& e)
	{
		msg_err = std::string("Exception in seekToEnd: ") + e.what();
		return false;
	}
}

bool SimpleKafka1C::seekToTimestamp(const variant_t& topicName, const variant_t& partition, const variant_t& timestamp)
{
	if (!hConsumer)
	{
		msg_err = "Consumer not initialized. Call InitializeConsumer first.";
		return false;
	}
	if (consumerEvents.failedFatal())  // R8: known SSL/auth failure, do not wait
	{
		msg_err = consumerEvents.describe("", "");
		return false;
	}

	try
	{
		std::string tTopicName = std::get<std::string>(topicName);
		int32_t tPartition = std::get<int32_t>(partition);

		// Timestamps are milliseconds since epoch and do not fit into int32.
		// A String always survives the transfer from 1C intact, a Number only
		// while the platform marshals it as VTYPE_R8 - see variantToTimestampMs().
		int64_t tTimestamp = 0;
		std::string convErr;
		if (!variantToTimestampMs(timestamp, tTimestamp, convErr))
		{
			msg_err = "seekToTimestamp: timestamp - " + convErr;
			return false;
		}

		if (!isValidTopicName(tTopicName, msg_err))
			return false;

		if (tPartition < 0)
		{
			msg_err = "Partition number must be non-negative";
			return false;
		}

		// Создаем TopicPartition для поиска по timestamp
		std::unique_ptr<RdKafka::TopicPartition> tp(RdKafka::TopicPartition::create(tTopicName, tPartition));
		std::vector<RdKafka::TopicPartition*> partitions;
		partitions.push_back(tp.get());

		// Устанавливаем timestamp для поиска
		tp->set_offset(tTimestamp);

		// Получаем офсет для указанного timestamp
		RdKafka::ErrorCode err = hConsumer->offsetsForTimes(partitions, 5000);

		if (err != RdKafka::ERR_NO_ERROR)
		{
			msg_err = consumerEvents.describe("", RdKafka::err2str(err));
			return false;
		}

		// offsetsForTimes reports part of the errors per partition
		if (tp->err() != RdKafka::ERR_NO_ERROR)
		{
			msg_err = RdKafka::err2str(tp->err());
			return false;
		}

		// Получаем найденный офсет
		int64_t foundOffset = tp->offset();

		if (foundOffset < 0)
		{
			msg_err = "No offset found for the specified timestamp: the partition has no message with a timestamp at or after the given one";
			return false;
		}

		// Выполняем seek к найденному офсету
		err = hConsumer->seek(*tp, 5000);

		if (err != RdKafka::ERR_NO_ERROR)
		{
			msg_err = RdKafka::err2str(err);
			return false;
		}

		return true;
	}
	catch (const std::exception& e)
	{
		msg_err = std::string("Exception in seekToTimestamp: ") + e.what();
		return false;
	}
}

//================================== Consumer Assignment (Manual Partition Assignment) ==========================================

bool SimpleKafka1C::assign(const variant_t& jsonTopicPartitions)
{
	if (pushConsumerActive())
	{
		return false;
	}

	if (!hConsumer)
	{
		msg_err = "Consumer not initialized. Call InitializeConsumer first.";
		return false;
	}

	std::vector<RdKafka::TopicPartition*> partitions;

	try
	{
		std::string jsonStr = std::get<std::string>(jsonTopicPartitions);

		// Валидация JSON
		if (!isValidJson(jsonStr, msg_err))
		{
			return false;
		}

		boost::json::value jv = boost::json::parse(jsonStr);

		if (!jv.is_array())
		{
			msg_err = "JSON must contain an array of topics and partitions";
			return false;
		}

		boost::json::array topicPartitions = jv.as_array();

		for (const auto& item : topicPartitions)
		{
			if (!item.is_object())
				continue;

			const boost::json::object& obj = item.as_object();

			if (!obj.contains("topic") || !obj.contains("partition"))
			{
				msg_err = "Each element must contain 'topic' and 'partition'";
				for (auto* tp : partitions)
					delete tp;
				return false;
			}

			std::string topic = boost::json::value_to<std::string>(obj.at("topic"));
			int32_t partition = static_cast<int32_t>(obj.at("partition").as_int64());

			// Опционально: можно задать начальный offset
			int64_t offset = RdKafka::Topic::OFFSET_INVALID;
			if (obj.contains("offset"))
			{
				offset = obj.at("offset").as_int64();
			}

			RdKafka::TopicPartition* tp = RdKafka::TopicPartition::create(topic, partition, offset);
			partitions.push_back(tp);
		}

		if (partitions.empty())
		{
			msg_err = "No valid topics and partitions found for assignment";
			return false;
		}

		// Выполняем assign
		RdKafka::ErrorCode err = hConsumer->assign(partitions);

		// Освобождаем память
		for (auto* tp : partitions)
			delete tp;

		if (err != RdKafka::ERR_NO_ERROR)
		{
			msg_err = RdKafka::err2str(err);
			return false;
		}

		return true;
	}
	catch (const std::exception& e)
	{
		msg_err = std::string("Exception in assign: ") + e.what();
		for (auto* tp : partitions)
			delete tp;
		return false;
	}
}

std::string SimpleKafka1C::getAssignment()
{
	if (!hConsumer)
	{
		msg_err = "Consumer not initialized. Call InitializeConsumer first.";
		return "";
	}

	std::vector<RdKafka::TopicPartition*> partitions;

	try
	{
		RdKafka::ErrorCode err = hConsumer->assignment(partitions);

		if (err != RdKafka::ERR_NO_ERROR)
		{
			msg_err = RdKafka::err2str(err);
			return "";
		}

		// Формируем JSON с назначенными партициями
		std::stringstream s{};
		boost::property_tree::ptree jsonObj;
		boost::property_tree::ptree partitionsArray;

		jsonObj.put("count", partitions.size());

		for (const auto* tp : partitions)
		{
			boost::property_tree::ptree partitionObj;
			partitionObj.put("topic", tp->topic());
			partitionObj.put("partition", tp->partition());
			partitionObj.put("offset", tp->offset());
			partitionsArray.push_back(std::make_pair("", partitionObj));
		}

		jsonObj.put_child("partitions", partitionsArray);

		// Освобождаем память
		for (auto* tp : partitions)
			delete tp;

		boost::property_tree::write_json(s, jsonObj, true);
		return s.str();
	}
	catch (const std::exception& e)
	{
		msg_err = std::string("Exception in getAssignment: ") + e.what();
		for (auto* tp : partitions)
			delete tp;
		return "";
	}
}

bool SimpleKafka1C::unassign()
{
	if (pushConsumerActive())
	{
		return false;
	}

	if (!hConsumer)
	{
		msg_err = "Consumer not initialized. Call InitializeConsumer first.";
		return false;
	}

	try
	{
		// Передаем пустой список партиций для отмены назначения
		std::vector<RdKafka::TopicPartition*> empty;
		RdKafka::ErrorCode err = hConsumer->assign(empty);

		if (err != RdKafka::ERR_NO_ERROR)
		{
			msg_err = RdKafka::err2str(err);
			return false;
		}

		return true;
	}
	catch (const std::exception& e)
	{
		msg_err = std::string("Exception in unassign: ") + e.what();
		return false;
	}
}

//================================== Consumer Group List ==========================================

std::string SimpleKafka1C::getConsumerGroupList(const variant_t& brokers, const variant_t& timeout)
{
	std::string result;
	std::stringstream s{};
	char errstr[512];

	std::string tBrokers = std::get<std::string>(brokers);
	int32_t tTimeout = std::get<int32_t>(timeout);

	if (!isValidBrokerList(tBrokers, msg_err))
		return result;

	AdminClientScope admin(this, tBrokers, settings, RD_KAFKA_PRODUCER);
	if (!admin.isValid())
	{
		msg_err = admin.error();
		return result;
	}

	rd_kafka_AdminOptions_t* options = rd_kafka_AdminOptions_new(admin.get(), RD_KAFKA_ADMIN_OP_LISTCONSUMERGROUPS);
	if (rd_kafka_AdminOptions_set_request_timeout(options, tTimeout, errstr, sizeof(errstr)) != RD_KAFKA_RESP_ERR_NO_ERROR)
	{
		msg_err = errstr;
		rd_kafka_AdminOptions_destroy(options);
		return result;
	}

	rd_kafka_ListConsumerGroups(admin.get(), options, admin.queue());

	rd_kafka_event_t* rkev = admin.pollResult(tTimeout + 2000);

	if (!rkev)
	{
		msg_err = admin.describeFailure("Timeout while listing consumer groups");
		rd_kafka_AdminOptions_destroy(options);
		return result;
	}

	if (rd_kafka_event_error(rkev))
	{
		msg_err = admin.describeFailure(rd_kafka_event_error_string(rkev));
		rd_kafka_event_destroy(rkev);
		rd_kafka_AdminOptions_destroy(options);
		return result;
	}

	const rd_kafka_ListConsumerGroups_result_t* list_result =
		rd_kafka_event_ListConsumerGroups_result(rkev);

	if (!list_result)
	{
		msg_err = "Failed to get group list result";
		rd_kafka_event_destroy(rkev);
		rd_kafka_AdminOptions_destroy(options);
		return result;
	}

	boost::property_tree::ptree jsonObj;
	boost::property_tree::ptree groupsArray;

	size_t valid_cnt = 0;
	const rd_kafka_ConsumerGroupListing_t** listings =
		rd_kafka_ListConsumerGroups_result_valid(list_result, &valid_cnt);

	for (size_t i = 0; i < valid_cnt; i++)
	{
		const char* group_id = rd_kafka_ConsumerGroupListing_group_id(listings[i]);
		rd_kafka_consumer_group_state_t state = rd_kafka_ConsumerGroupListing_state(listings[i]);

		boost::property_tree::ptree groupNode;
		groupNode.put("group_id", group_id ? group_id : "");
		groupNode.put("state", rd_kafka_consumer_group_state_name(state));

		groupsArray.push_back(boost::property_tree::ptree::value_type("", groupNode));
	}

	// errors are informational; partial results are still valid
	size_t err_cnt = 0;
	rd_kafka_ListConsumerGroups_result_errors(list_result, &err_cnt);

	jsonObj.put("groups_count", valid_cnt);
	jsonObj.put("errors_count", err_cnt);
	jsonObj.put_child("groups", groupsArray);

	rd_kafka_event_destroy(rkev);
	rd_kafka_AdminOptions_destroy(options);

	boost::property_tree::write_json(s, jsonObj, true);
	result = s.str();
	return result;
}

//================================== Describe Consumer Group ==========================================

std::string SimpleKafka1C::describeConsumerGroup(const variant_t& brokers, const variant_t& groupId, const variant_t& timeout)
{
	std::string result;
	std::stringstream s{};
	char errstr[512];

	std::string tBrokers = std::get<std::string>(brokers);
	std::string tGroupId = std::get<std::string>(groupId);
	int32_t tTimeout = std::get<int32_t>(timeout);

	if (!isValidBrokerList(tBrokers, msg_err))
		return result;
	if (!isValidConsumerGroupId(tGroupId, msg_err))
		return result;

	AdminClientScope admin(this, tBrokers, settings, RD_KAFKA_PRODUCER);
	if (!admin.isValid())
	{
		msg_err = admin.error();
		return result;
	}

	const char* groups[1] = { tGroupId.c_str() };

	rd_kafka_AdminOptions_t* options = rd_kafka_AdminOptions_new(admin.get(), RD_KAFKA_ADMIN_OP_DESCRIBECONSUMERGROUPS);
	if (rd_kafka_AdminOptions_set_request_timeout(options, tTimeout, errstr, sizeof(errstr)) != RD_KAFKA_RESP_ERR_NO_ERROR)
	{
		msg_err = errstr;
		rd_kafka_AdminOptions_destroy(options);
		return result;
	}

	rd_kafka_DescribeConsumerGroups(admin.get(), groups, 1, options, admin.queue());

	rd_kafka_event_t* rkev = admin.pollResult(tTimeout + 2000);

	if (!rkev)
	{
		msg_err = admin.describeFailure("Timeout while describing consumer group");
		rd_kafka_AdminOptions_destroy(options);
		return result;
	}

	if (rd_kafka_event_error(rkev))
	{
		msg_err = admin.describeFailure(rd_kafka_event_error_string(rkev));
		rd_kafka_event_destroy(rkev);
		rd_kafka_AdminOptions_destroy(options);
		return result;
	}

	const rd_kafka_DescribeConsumerGroups_result_t* desc_result =
		rd_kafka_event_DescribeConsumerGroups_result(rkev);

	if (!desc_result)
	{
		msg_err = "Failed to get DescribeConsumerGroups result";
		rd_kafka_event_destroy(rkev);
		rd_kafka_AdminOptions_destroy(options);
		return result;
	}

	size_t grp_cnt = 0;
	const rd_kafka_ConsumerGroupDescription_t** grp_descs =
		rd_kafka_DescribeConsumerGroups_result_groups(desc_result, &grp_cnt);

	if (grp_cnt == 0 || !grp_descs || !grp_descs[0])
	{
		msg_err = "Group not found";
		rd_kafka_event_destroy(rkev);
		rd_kafka_AdminOptions_destroy(options);
		return result;
	}

	const rd_kafka_ConsumerGroupDescription_t* grp = grp_descs[0];

	// check group-level error
	const rd_kafka_error_t* grp_err = rd_kafka_ConsumerGroupDescription_error(grp);
	if (grp_err)
	{
		msg_err = rd_kafka_error_string(grp_err);
		rd_kafka_event_destroy(rkev);
		rd_kafka_AdminOptions_destroy(options);
		return result;
	}

	boost::property_tree::ptree jsonObj;
	const char* gid = rd_kafka_ConsumerGroupDescription_group_id(grp);
	jsonObj.put("group_id", gid ? gid : "");
	jsonObj.put("state", rd_kafka_consumer_group_state_name(rd_kafka_ConsumerGroupDescription_state(grp)));

	const char* partition_assignor = rd_kafka_ConsumerGroupDescription_partition_assignor(grp);
	jsonObj.put("partition_assignor", partition_assignor ? partition_assignor : "");

	int member_cnt = static_cast<int>(rd_kafka_ConsumerGroupDescription_member_count(grp));
	jsonObj.put("member_count", member_cnt);

	boost::property_tree::ptree membersArray;

	for (int i = 0; i < member_cnt; i++)
	{
		const rd_kafka_MemberDescription_t* member =
			rd_kafka_ConsumerGroupDescription_member(grp, i);

		boost::property_tree::ptree memberNode;

		const char* client_id = rd_kafka_MemberDescription_client_id(member);
		const char* consumer_id = rd_kafka_MemberDescription_consumer_id(member);
		const char* host = rd_kafka_MemberDescription_host(member);

		memberNode.put("client_id", client_id ? client_id : "");
		memberNode.put("consumer_id", consumer_id ? consumer_id : "");
		memberNode.put("host", host ? host : "");

		const rd_kafka_MemberAssignment_t* assignment =
			rd_kafka_MemberDescription_assignment(member);

		boost::property_tree::ptree partitionsArray;

		if (assignment)
		{
			const rd_kafka_topic_partition_list_t* parts =
				rd_kafka_MemberAssignment_partitions(assignment);

			if (parts)
			{
				for (int p = 0; p < parts->cnt; p++)
				{
					boost::property_tree::ptree partNode;
					partNode.put("topic", parts->elems[p].topic);
					partNode.put("partition", parts->elems[p].partition);
					partitionsArray.push_back(boost::property_tree::ptree::value_type("", partNode));
				}
			}
		}

		memberNode.put_child("assigned_partitions", partitionsArray);
		membersArray.push_back(boost::property_tree::ptree::value_type("", memberNode));
	}

	jsonObj.put_child("members", membersArray);

	rd_kafka_event_destroy(rkev);
	rd_kafka_AdminOptions_destroy(options);

	boost::property_tree::write_json(s, jsonObj, true);
	result = s.str();
	return result;
}
