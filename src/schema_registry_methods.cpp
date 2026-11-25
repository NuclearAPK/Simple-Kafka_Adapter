// Schema Registry API methods for SimpleKafka1C

#include <boost/json.hpp>
#include <curl/curl.h>
#include <string>

#include "SimpleKafka1C.h"
#include "schema_registry_config.h"
#include "utils.h"

//================================== Schema Registry API ==========================================

// Callback для записи данных от CURL
static size_t WriteCallback(void* contents, size_t size, size_t nmemb, std::string* userp)
{
	size_t totalSize = size * nmemb;
	userp->append(static_cast<char*>(contents), totalSize);
	return totalSize;
}

std::string SimpleKafka1C::httpRequest(const std::string& url, const std::string& method,
                                        const std::string& body, const std::string& contentType)
{
	std::string response;

	if (!curlHandle)
	{
		curlHandle = curl_easy_init();
	}

	if (!curlHandle)
	{
		msg_err = "CURL initialization error";
		return "";
	}

	// HTTPS trust, client certificate, authentication and timeouts from "schema.registry.*"
	// settings (specs/schema-registry-tls-auth.md); validated before any network call
	schema_registry::RegistryConfig cfg;
#ifdef _WIN32
	const bool windows = true;
#else
	const bool windows = false;
#endif
	if (!schema_registry::parseRegistryConfig(
			[this](std::string_view key) { return getSettingValue(key); }, cfg, msg_err, windows))
	{
		return "";
	}

	curl_easy_reset(curlHandle);

	curl_easy_setopt(curlHandle, CURLOPT_URL, url.c_str());
	curl_easy_setopt(curlHandle, CURLOPT_WRITEFUNCTION, WriteCallback);
	curl_easy_setopt(curlHandle, CURLOPT_WRITEDATA, &response);
	curl_easy_setopt(curlHandle, CURLOPT_TIMEOUT_MS, cfg.requestTimeoutMs);
	curl_easy_setopt(curlHandle, CURLOPT_CONNECTTIMEOUT_MS, cfg.connectTimeoutMs);
	char curlErrBuf[CURL_ERROR_SIZE] = {0};
	curl_easy_setopt(curlHandle, CURLOPT_ERRORBUFFER, curlErrBuf);

	// Authentication
	if (cfg.hasBasic)
	{
		curl_easy_setopt(curlHandle, CURLOPT_HTTPAUTH, CURLAUTH_BASIC);
		curl_easy_setopt(curlHandle, CURLOPT_USERNAME, cfg.basicUser.c_str());
		curl_easy_setopt(curlHandle, CURLOPT_PASSWORD, cfg.basicPassword.c_str());
	}
	else if (!cfg.bearerToken.empty())
	{
		curl_easy_setopt(curlHandle, CURLOPT_HTTPAUTH, CURLAUTH_BEARER);
		curl_easy_setopt(curlHandle, CURLOPT_XOAUTH2_BEARER, cfg.bearerToken.c_str());
	}

	// Trusted CA: explicit file or PEM text replaces the system store; on Linux without an
	// explicit CA the system bundle is probed (static OpenSSL looks only under /etc/ssl)
	if (!cfg.caPem.empty())
	{
		curl_blob blob{};
		blob.data = const_cast<char*>(cfg.caPem.data());
		blob.len = cfg.caPem.size();
		blob.flags = CURL_BLOB_COPY;
		curl_easy_setopt(curlHandle, CURLOPT_CAINFO_BLOB, &blob);
	}
	else if (!cfg.caLocation.empty())
	{
		curl_easy_setopt(curlHandle, CURLOPT_CAINFO, cfg.caLocation.c_str());
	}
#ifndef _WIN32
	else
	{
		const std::string bundle = schema_registry::defaultLinuxCaBundle();
		if (!bundle.empty())
			curl_easy_setopt(curlHandle, CURLOPT_CAINFO, bundle.c_str());
	}
#endif

	// Client certificate: PKCS#12 on every platform, PEM pair on Linux only
	if (!cfg.keystoreLocation.empty())
	{
		curl_easy_setopt(curlHandle, CURLOPT_SSLCERT, cfg.keystoreLocation.c_str());
		curl_easy_setopt(curlHandle, CURLOPT_SSLCERTTYPE, "P12");
		if (!cfg.keystorePassword.empty())
			curl_easy_setopt(curlHandle, CURLOPT_KEYPASSWD, cfg.keystorePassword.c_str());
	}
	else if (!cfg.certLocation.empty())
	{
		curl_easy_setopt(curlHandle, CURLOPT_SSLCERT, cfg.certLocation.c_str());
		curl_easy_setopt(curlHandle, CURLOPT_SSLCERTTYPE, "PEM");
		curl_easy_setopt(curlHandle, CURLOPT_SSLKEY, cfg.keyLocation.c_str());
		if (!cfg.keyPassword.empty())
			curl_easy_setopt(curlHandle, CURLOPT_KEYPASSWD, cfg.keyPassword.c_str());
	}

	curl_easy_setopt(curlHandle, CURLOPT_SSL_VERIFYPEER, cfg.verifyPeer ? 1L : 0L);
	curl_easy_setopt(curlHandle, CURLOPT_SSL_VERIFYHOST, cfg.verifyHost ? 2L : 0L);
#ifdef _WIN32
	// Revocation checking exists only in schannel
	if (cfg.revocation == schema_registry::RegistryConfig::Revocation::BestEffort)
		curl_easy_setopt(curlHandle, CURLOPT_SSL_OPTIONS, static_cast<long>(CURLSSLOPT_REVOKE_BEST_EFFORT));
	else if (cfg.revocation == schema_registry::RegistryConfig::Revocation::None)
		curl_easy_setopt(curlHandle, CURLOPT_SSL_OPTIONS, static_cast<long>(CURLSSLOPT_NO_REVOKE));
#endif

	struct curl_slist* headers = nullptr;
	headers = curl_slist_append(headers, ("Content-Type: " + contentType).c_str());
	headers = curl_slist_append(headers, "Accept: application/vnd.schemaregistry.v1+json");
	curl_easy_setopt(curlHandle, CURLOPT_HTTPHEADER, headers);

	if (method == "POST")
	{
		curl_easy_setopt(curlHandle, CURLOPT_POST, 1L);
		curl_easy_setopt(curlHandle, CURLOPT_POSTFIELDS, body.c_str());
		curl_easy_setopt(curlHandle, CURLOPT_POSTFIELDSIZE, body.size());
	}
	else if (method == "DELETE")
	{
		curl_easy_setopt(curlHandle, CURLOPT_CUSTOMREQUEST, "DELETE");
	}
	else if (method == "PUT")
	{
		curl_easy_setopt(curlHandle, CURLOPT_CUSTOMREQUEST, "PUT");
		curl_easy_setopt(curlHandle, CURLOPT_POSTFIELDS, body.c_str());
		curl_easy_setopt(curlHandle, CURLOPT_POSTFIELDSIZE, body.size());
	}

	CURLcode res = curl_easy_perform(curlHandle);

	curl_slist_free_all(headers);

	// The handle outlives the request: drop secrets and the stack error buffer right away
	curl_easy_setopt(curlHandle, CURLOPT_ERRORBUFFER, nullptr);
	curl_easy_setopt(curlHandle, CURLOPT_USERNAME, nullptr);
	curl_easy_setopt(curlHandle, CURLOPT_PASSWORD, nullptr);
	curl_easy_setopt(curlHandle, CURLOPT_XOAUTH2_BEARER, nullptr);
	curl_easy_setopt(curlHandle, CURLOPT_KEYPASSWD, nullptr);

	if (res != CURLE_OK)
	{
		msg_err = std::string("CURL error: ") + curl_easy_strerror(res);
		if (curlErrBuf[0] != '\0')
			msg_err += " (" + connect_failure::ensureUtf8(curlErrBuf) + ")";  // schannel text is in the system code page

		// R10: hint naming the schema.registry.* setting to change
		const std::string hint = schema_registry::registryHint(msg_err, 0, cfg);
		if (!hint.empty())
			msg_err += " | " + hint;
		return "";
	}

	long httpCode = 0;
	curl_easy_getinfo(curlHandle, CURLINFO_RESPONSE_CODE, &httpCode);

	if (httpCode >= 400)
	{
		msg_err = "HTTP error " + std::to_string(httpCode) + ": " + connect_failure::ensureUtf8(response);
		const std::string hint = schema_registry::registryHint("", httpCode, cfg);
		if (!hint.empty())
			msg_err += " | " + hint;
		return "";
	}

	return response;
}

std::string SimpleKafka1C::registerSchema(const variant_t& registryUrl, const variant_t& subject, const variant_t& schema)
{
	std::string url = std::get<std::string>(registryUrl);
	std::string subj = std::get<std::string>(subject);
	std::string schemaStr = std::get<std::string>(schema);

	// Валидация URL
	//if (!isValidUrl(url))
	//{
	//	msg_err = u8"Некорректный URL Schema Registry: " + url;
	//	return "";
	//}

	// Валидация JSON схемы
	//if (!isValidJson(schemaStr, msg_err))
	//{
	//	return "";
	//}

	// Убираем trailing slash
	if (!url.empty() && url.back() == '/')
		url.pop_back();

	std::string fullUrl = url + "/subjects/" + subj + "/versions";

	// Формируем JSON тело запроса
	boost::json::object requestBody;
	requestBody["schema"] = schemaStr;

	std::string body = boost::json::serialize(requestBody);

	std::string response = httpRequest(fullUrl, "POST", body, "application/vnd.schemaregistry.v1+json");

	return response;
}

std::string SimpleKafka1C::getSchemaById(const variant_t& registryUrl, const variant_t& schemaId)
{
	std::string url = std::get<std::string>(registryUrl);
	int32_t id = std::get<int32_t>(schemaId);

	// Валидация URL
	//if (!isValidUrl(url))
	//{
	//	msg_err = u8"Некорректный URL Schema Registry: " + url;
	//	return "";
	//}

	// Убираем trailing slash
	if (!url.empty() && url.back() == '/')
		url.pop_back();

	std::string fullUrl = url + "/schemas/ids/" + std::to_string(id);

	return httpRequest(fullUrl, "GET");
}

std::string SimpleKafka1C::getLatestSchema(const variant_t& registryUrl, const variant_t& subject)
{
	std::string url = std::get<std::string>(registryUrl);
	std::string subj = std::get<std::string>(subject);

	// Валидация URL
	//if (!isValidUrl(url))
	//{
	//	msg_err = u8"Некорректный URL Schema Registry: " + url;
	//	return "";
	//}

	// Убираем trailing slash
	if (!url.empty() && url.back() == '/')
		url.pop_back();

	std::string fullUrl = url + "/subjects/" + subj + "/versions/latest";

	return httpRequest(fullUrl, "GET");
}

std::string SimpleKafka1C::getSchemaVersions(const variant_t& registryUrl, const variant_t& subject)
{
	std::string url = std::get<std::string>(registryUrl);
	std::string subj = std::get<std::string>(subject);

	// Валидация URL
	//if (!isValidUrl(url))
	//{
	//	msg_err = u8"Некорректный URL Schema Registry: " + url;
	//	return "";
	//}

	// Убираем trailing slash
	if (!url.empty() && url.back() == '/')
		url.pop_back();

	std::string fullUrl = url + "/subjects/" + subj + "/versions";

	return httpRequest(fullUrl, "GET");
}

bool SimpleKafka1C::deleteSchema(const variant_t& registryUrl, const variant_t& subject, const variant_t& version)
{
	std::string url = std::get<std::string>(registryUrl);
	std::string subj = std::get<std::string>(subject);
	std::string ver = std::get<std::string>(version);

	// Валидация URL
	//if (!isValidUrl(url))
	//{
	//	msg_err = u8"Некорректный URL Schema Registry: " + url;
	//	return false;
	//}

	// Убираем trailing slash
	if (!url.empty() && url.back() == '/')
		url.pop_back();

	std::string fullUrl = url + "/subjects/" + subj + "/versions/" + ver;

	std::string response = httpRequest(fullUrl, "DELETE");

	return !response.empty();
}
