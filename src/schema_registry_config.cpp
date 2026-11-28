#include "schema_registry_config.h"

#include <algorithm>
#include <cctype>
#include <cstdlib>
#include <fstream>

namespace schema_registry
{

namespace
{
std::string trim(std::string s)
{
	s.erase(0, s.find_first_not_of(" \t\r\n"));
	s.erase(s.find_last_not_of(" \t\r\n") + 1);
	return s;
}

std::string lower(std::string s)
{
	std::transform(s.begin(), s.end(), s.begin(), [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
	return s;
}

bool endsWith(std::string_view s, std::string_view suffix)
{
	return s.size() >= suffix.size() && s.compare(s.size() - suffix.size(), suffix.size(), suffix) == 0;
}

bool contains(const std::string& text, std::string_view needle)
{
	auto it = std::search(text.begin(), text.end(), needle.begin(), needle.end(),
		[](char a, char b) { return std::tolower(static_cast<unsigned char>(a)) == std::tolower(static_cast<unsigned char>(b)); });
	return it != text.end();
}

std::string key(std::string_view name)
{
	return std::string(kPrefix) + std::string(name);
}

// Positive integer milliseconds; false on anything else
bool parseTimeout(const std::string& value, long& out)
{
	if (value.empty() || !std::all_of(value.begin(), value.end(), [](unsigned char c) { return std::isdigit(c) != 0; }))
		return false;
	if (value.size() > 9)
		return false;
	const long v = std::strtol(value.c_str(), nullptr, 10);
	if (v <= 0)
		return false;
	out = v;
	return true;
}
} // namespace

bool fileReadable(const std::string& path)
{
	std::ifstream f(path, std::ios::binary);
	return f.good();
}

bool isRegistryKey(std::string_view k)
{
	return k.size() > kPrefix.size() && k.compare(0, kPrefix.size(), kPrefix) == 0;
}

bool isWindowsStoreReference(const std::string& path)
{
	// Store locations recognised by curl's schannel backend
	static const char* const locations[] = {"currentuser", "localmachine", "currentservice", "services", "users",
		"currentusergrouppolicy", "localmachinegrouppolicy", "localmachineenterprise"};
	const auto first = path.find('\\');
	if (first == std::string::npos)
		return false;
	const auto second = path.find('\\', first + 1);
	if (second == std::string::npos || second == first + 1 || second + 1 >= path.size())
		return false;
	const std::string location = lower(path.substr(0, first));
	return std::any_of(std::begin(locations), std::end(locations), [&](const char* l) { return location == l; });
}

bool isSecretKey(std::string_view k)
{
	return k == key("basic.auth.user.info")
		|| k == key("bearer.auth.token")
		|| endsWith(k, ".password")
		|| k == "sasl.oauthbearer.client.secret";
}

bool parseRegistryConfig(const SettingGetter& get, RegistryConfig& out, std::string& error,
                         bool windows, const FileChecker& fileExists)
{
	out = RegistryConfig{};
	auto value = [&](std::string_view name) { return trim(get(key(name))); };

	// Authentication
	const std::string userInfo = get(key("basic.auth.user.info"));  // not trimmed: part of a secret
	const std::string bearer = trim(get(key("bearer.auth.token")));
	if (!userInfo.empty() && !bearer.empty())
	{
		error = "Schema Registry: set either schema.registry.basic.auth.user.info or schema.registry.bearer.auth.token, not both";
		return false;
	}
	if (!userInfo.empty())
	{
		const auto colon = userInfo.find(':');
		if (colon == std::string::npos || colon == 0)
		{
			error = "Schema Registry: schema.registry.basic.auth.user.info must be \"user:password\"";
			return false;
		}
		out.hasBasic = true;
		out.basicUser = userInfo.substr(0, colon);
		out.basicPassword = userInfo.substr(colon + 1);  // the password may contain ':'
	}
	out.bearerToken = bearer;

	// Trusted CA
	out.caLocation = value("ssl.ca.location");
	out.caPem = get(key("ssl.ca.pem"));
	if (!out.caLocation.empty() && !trim(out.caPem).empty())
	{
		error = "Schema Registry: set either schema.registry.ssl.ca.location or schema.registry.ssl.ca.pem, not both";
		return false;
	}
	if (trim(out.caPem).empty())
		out.caPem.clear();
	else if (out.caPem.find("-----BEGIN CERTIFICATE-----") == std::string::npos)
	{
		error = "Schema Registry: schema.registry.ssl.ca.pem must contain a PEM certificate (-----BEGIN CERTIFICATE-----)";
		return false;
	}

	// Client certificate
	out.keystoreLocation = value("ssl.keystore.location");
	out.keystorePassword = get(key("ssl.keystore.password"));
	out.certLocation = value("ssl.certificate.location");
	out.keyLocation = value("ssl.key.location");
	out.keyPassword = get(key("ssl.key.password"));
	if (!out.keystoreLocation.empty() && (!out.certLocation.empty() || !out.keyLocation.empty()))
	{
		error = "Schema Registry: set either schema.registry.ssl.keystore.location (PKCS#12) or "
			"schema.registry.ssl.certificate.location/ssl.key.location (PEM), not both";
		return false;
	}
	if (windows && (!out.certLocation.empty() || !out.keyLocation.empty()))
	{
		error = "Schema Registry: on Windows (schannel) a client certificate is accepted only as PKCS#12: "
			"use schema.registry.ssl.keystore.location and schema.registry.ssl.keystore.password";
		return false;
	}
	if (out.certLocation.empty() != out.keyLocation.empty())
	{
		error = "Schema Registry: schema.registry.ssl.certificate.location and schema.registry.ssl.key.location must be set together";
		return false;
	}

	for (const auto& [name, path] : {std::pair<const char*, const std::string*>{"ssl.ca.location", &out.caLocation},
	                                 {"ssl.keystore.location", &out.keystoreLocation},
	                                 {"ssl.certificate.location", &out.certLocation},
	                                 {"ssl.key.location", &out.keyLocation}})
	{
		// On Windows schannel takes "<StoreLocation>\<StoreName>\<thumbprint>" as a certificate store reference
		if (windows && path == &out.keystoreLocation && isWindowsStoreReference(*path))
			continue;
		if (!path->empty() && !fileExists(*path))
		{
			error = "Schema Registry: file of schema.registry." + std::string(name) + " is not found or not readable: " + *path;
			return false;
		}
	}

	// Verification switches
	const std::string identification = lower(value("ssl.endpoint.identification.algorithm"));
	if (identification == "none")
		out.verifyHost = false;
	else if (!identification.empty() && identification != "https")
	{
		error = "Schema Registry: schema.registry.ssl.endpoint.identification.algorithm must be \"https\" or \"none\"";
		return false;
	}

	const std::string verification = lower(value("enable.ssl.certificate.verification"));
	if (verification == "false")
		out.verifyPeer = false;
	else if (!verification.empty() && verification != "true")
	{
		error = "Schema Registry: schema.registry.enable.ssl.certificate.verification must be \"true\" or \"false\"";
		return false;
	}

	const std::string revocation = lower(value("ssl.revocation.check"));
	if (revocation == "best_effort")
		out.revocation = RegistryConfig::Revocation::BestEffort;
	else if (revocation == "none")
		out.revocation = RegistryConfig::Revocation::None;
	else if (!revocation.empty() && revocation != "full")
	{
		error = "Schema Registry: schema.registry.ssl.revocation.check must be \"full\", \"best_effort\" or \"none\"";
		return false;
	}

	// Timeouts
	for (const auto& [name, target] : {std::pair<const char*, long*>{"request.timeout.ms", &out.requestTimeoutMs},
	                                   {"connect.timeout.ms", &out.connectTimeoutMs}})
	{
		const std::string v = value(name);
		if (!v.empty() && !parseTimeout(v, *target))
		{
			error = "Schema Registry: schema.registry." + std::string(name) + " must be a positive number of milliseconds";
			return false;
		}
	}

	return true;
}

std::string defaultLinuxCaBundle(const FileChecker& fileExists)
{
	// The same candidates librdkafka probes: Debian/Ubuntu, RHEL/Fedora, SUSE, older RHEL, Alpine
	static const char* const candidates[] = {
		"/etc/ssl/certs/ca-certificates.crt",
		"/etc/pki/tls/certs/ca-bundle.crt",
		"/etc/ssl/ca-bundle.pem",
		"/etc/pki/tls/cacert.pem",
		"/etc/ssl/cert.pem",
	};
	for (const char* path : candidates)
		if (fileExists(path))
			return path;
	return {};
}

std::string registryHint(const std::string& errorText, long httpCode, const RegistryConfig& cfg)
{
	if (httpCode == 401)
	{
		if (cfg.hasBasic)
			return u8"Реестр отклонил логин или пароль: проверьте schema.registry.basic.auth.user.info";
		if (!cfg.bearerToken.empty())
			return u8"Реестр отклонил токен: проверьте schema.registry.bearer.auth.token, токен мог истечь";
		return u8"Реестр требует авторизации: задайте schema.registry.basic.auth.user.info или schema.registry.bearer.auth.token";
	}
	if (httpCode == 403)
		return u8"Недостаточно прав у учётной записи реестра на эту операцию";

	if (contains(errorText, "CRYPT_E_NO_REVOCATION_CHECK") || contains(errorText, "CRYPT_E_REVOCATION_OFFLINE")
		|| contains(errorText, "revocation"))
		return u8"Не удалось проверить отзыв сертификата сервера: задайте schema.registry.ssl.revocation.check=best_effort";

	const bool hostMismatch = contains(errorText, "SEC_E_WRONG_PRINCIPAL")
		|| contains(errorText, "CertFindExtension")  // schannel: no subjectAltName in the server certificate
		|| contains(errorText, "no alternative certificate subject name")
		|| contains(errorText, "does not match target host");  // "host name" and "hostname" variants
	if (hostMismatch)
		return u8"Имя хоста не совпадает с CN/SAN сертификата сервера: перевыпустите сертификат с SAN для этого имени "
			u8"или задайте schema.registry.ssl.endpoint.identification.algorithm=none (ослабляет защиту)";

	const bool untrusted = contains(errorText, "SEC_E_UNTRUSTED_ROOT") || contains(errorText, "CERT_E_UNTRUSTEDROOT")
		|| contains(errorText, "certificate verify failed") || contains(errorText, "unable to get local issuer")
		|| contains(errorText, "self-signed certificate") || contains(errorText, "SSL peer certificate");
	if (untrusted)
	{
		if (cfg.caLocation.empty() && cfg.caPem.empty())
			return u8"Сертификат сервера выдан CA, которому система не доверяет: укажите его в schema.registry.ssl.ca.location";
		return u8"Указанный CA не подтверждает сертификат сервера: проверьте schema.registry.ssl.ca.location / ssl.ca.pem, "
			u8"а также совпадение имени хоста с CN/SAN сертификата";
	}

	if (contains(errorText, "SEC_E_") || contains(errorText, "SSL certificate problem") || contains(errorText, "client certificate")
		|| contains(errorText, "alert") || contains(errorText, "SSL_CTX") || contains(errorText, "pkcs12"))
		return u8"Ошибка TLS: проверьте клиентский сертификат (schema.registry.ssl.keystore.location и пароль) "
			u8"и требования сервера к нему; на Windows сертификат из файла .p12 не работает — "
			u8"импортируйте его в хранилище и укажите CurrentUser\\MY\\<отпечаток>";

	return {};
}

} // namespace schema_registry
