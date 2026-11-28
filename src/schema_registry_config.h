#pragma once

// Connection settings of the Schema Registry client: HTTPS trust, client certificate,
// authentication and timeouts, set through SetParameter as "schema.registry.*" keys
// (specs/schema-registry-tls-auth.md). Independent of SimpleKafka1C so it can be unit-tested.

#include <functional>
#include <string>
#include <string_view>

namespace schema_registry
{

constexpr std::string_view kPrefix = "schema.registry.";

struct RegistryConfig
{
	// Authentication: Basic or Bearer, never both
	bool hasBasic = false;
	std::string basicUser;
	std::string basicPassword;
	std::string bearerToken;

	// Trusted CA: file or PEM text, never both; empty means the system trust store
	std::string caLocation;
	std::string caPem;

	// Client certificate: PKCS#12 (all platforms) or PEM pair (Linux only)
	std::string keystoreLocation;
	std::string keystorePassword;
	std::string certLocation;
	std::string keyLocation;
	std::string keyPassword;

	bool verifyHost = true;
	bool verifyPeer = true;

	enum class Revocation { Full, BestEffort, None };
	Revocation revocation = Revocation::Full;  // schannel only

	long requestTimeoutMs = 30000;
	long connectTimeoutMs = 10000;
};

// Reads a setting by full key; returns "" when the key is not set
using SettingGetter = std::function<std::string(std::string_view key)>;
// Tells whether a file exists and is readable (replaced in unit tests)
using FileChecker = std::function<bool(const std::string& path)>;

bool fileReadable(const std::string& path);

// R2/R3: parses "schema.registry.*" settings and validates them before any network call.
// windows selects the platform rules (PEM client certificates are Linux-only).
// On failure returns false and an error text that never contains secret values.
bool parseRegistryConfig(const SettingGetter& get, RegistryConfig& out, std::string& error,
                         bool windows, const FileChecker& fileExists = fileReadable);

// R1: "schema.registry.*" keys are component-only and never reach librdkafka
bool isRegistryKey(std::string_view key);

// Windows certificate store reference "<StoreLocation>\<StoreName>\<thumbprint>", e.g. "CurrentUser\MY\ab12..."
bool isWindowsStoreReference(const std::string& path);

// R9: keys whose values GetParameters must hide
bool isSecretKey(std::string_view key);

// R6: first existing system CA bundle on Linux, "" when none is found
std::string defaultLinuxCaBundle(const FileChecker& fileExists = fileReadable);

// R10: hint for a failed registry request (curl error text and/or HTTP status); "" if none
std::string registryHint(const std::string& errorText, long httpCode, const RegistryConfig& cfg);

} // namespace schema_registry
